from contextlib import suppress
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from celery.exceptions import Retry

from app.integrations.celery.tasks.emit_webhook_event_task import emit_webhook_event
from app.services.workout_owned_detail.hashing import stream_family_hash


def test_stream_family_hash_matches_native_unicode_fixture() -> None:
    assert (
        stream_family_hash(
            "heart_rate",
            "sensor",
            2,
            ["a" * 64],
            {"association": "exact_workout", "source_name": "Sensor’s HR/β", "device_model": None},
        )
        == "dc5df6927efe58bc32e2dac62d25363136162c5ce0fec453466b0813fb67bbf9"
    )


def _row(payload: dict[str, object], *, event_type: str = "published") -> MagicMock:
    row = MagicMock()
    row.id = uuid4()
    row.payload = payload
    row.event_type = event_type
    row.delivered_at = None
    return row


def test_ack_rejects_mismatched_identity() -> None:
    from app.services.outgoing_webhooks.workout_detail_events import ack_workout_detail_outbox

    payload = {
        "user_id": str(uuid4()),
        "event_record_id": str(uuid4()),
        "generation_number": 2,
        "root_content_hash": "a" * 64,
        "schema_version": 1,
        "provider": "apple",
    }
    row = _row(payload)
    with patch("app.services.outgoing_webhooks.workout_detail_events.SessionLocal") as session:
        session.return_value.__enter__.return_value.scalar.return_value = row
        ack_workout_detail_outbox(
            "workout.detail.updated",
            f"workout.detail.updated.{row.id}",
            {"type": "workout.detail.updated", "data": {**payload, "user_id": str(uuid4())}},
        )
    row.delivered_at = None
    session.return_value.__enter__.return_value.commit.assert_not_called()


def test_ack_accepts_matching_deleted_revision() -> None:
    from app.services.outgoing_webhooks.workout_detail_events import ack_workout_detail_outbox

    payload = {
        "user_id": str(uuid4()),
        "event_record_id": str(uuid4()),
        "generation_number": 0,
        "root_content_hash": None,
        "schema_version": 1,
        "provider": "apple",
    }
    row = _row(payload, event_type="deleted")
    db = MagicMock()
    db.scalar.return_value = row
    with patch("app.services.outgoing_webhooks.workout_detail_events.SessionLocal") as session:
        session.return_value.__enter__.return_value = db
        ack_workout_detail_outbox(
            "workout.detail.updated",
            f"workout.detail.updated.{row.id}",
            {"type": "workout.detail.updated", "data": {**payload, "deleted": True}},
        )
    assert row.delivered_at is not None
    db.commit.assert_called_once()


def test_relay_disabled_does_not_open_database_or_enqueue() -> None:
    from app.integrations.celery.tasks.workout_detail_revision_relay_task import relay_workout_detail_revisions

    with (
        patch(
            "app.integrations.celery.tasks.workout_detail_revision_relay_task.settings.workout_owned_detail_relay_enabled",
            False,
        ),
        patch("app.integrations.celery.tasks.workout_detail_revision_relay_task.SessionLocal") as session,
    ):
        assert relay_workout_detail_revisions.run(limit=1) == {"attempted": 0, "delivered": 0}
    session.assert_not_called()


def test_enqueue_does_not_acknowledge_revision() -> None:
    from app.integrations.celery.tasks.workout_detail_revision_relay_task import relay_workout_detail_revisions

    row = _row(
        {
            "user_id": str(uuid4()),
            "event_record_id": str(uuid4()),
            "generation_number": 1,
            "root_content_hash": "a" * 64,
            "schema_version": 1,
            "provider": "apple",
        }
    )
    row.attempts = 0
    db = MagicMock()
    db.execute.return_value.scalars.return_value = [row]
    with (
        patch(
            "app.integrations.celery.tasks.workout_detail_revision_relay_task.settings.workout_owned_detail_relay_enabled",
            True,
        ),
        patch("app.integrations.celery.tasks.workout_detail_revision_relay_task.SessionLocal") as session,
        patch(
            "app.integrations.celery.tasks.workout_detail_revision_relay_task.on_workout_detail_updated",
            return_value=True,
        ),
    ):
        session.return_value.__enter__.return_value = db
        result = relay_workout_detail_revisions.run(limit=1)
    assert result == {"attempted": 1, "delivered": 0}
    assert row.delivered_at is None
    assert row.attempts == 1
    db.commit.assert_called_once()


@pytest.mark.parametrize("starting_attempts", [0, 7])
def test_enqueue_exception_preserves_backoff_and_delivery_state(starting_attempts: int) -> None:
    from app.integrations.celery.tasks.workout_detail_revision_relay_task import relay_workout_detail_revisions

    row = _row({"user_id": str(uuid4()), "provider": "apple"})
    row.attempts = starting_attempts
    row.next_attempt_at = datetime.now(timezone.utc)
    db = MagicMock()
    db.execute.return_value.scalars.return_value = [row]
    before = row.next_attempt_at
    with (
        patch(
            "app.integrations.celery.tasks.workout_detail_revision_relay_task.settings.workout_owned_detail_relay_enabled",
            True,
        ),
        patch("app.integrations.celery.tasks.workout_detail_revision_relay_task.SessionLocal") as session,
        patch(
            "app.integrations.celery.tasks.workout_detail_revision_relay_task.on_workout_detail_updated",
            side_effect=RuntimeError("broker unavailable"),
        ),
    ):
        session.return_value.__enter__.return_value = db
        result = relay_workout_detail_revisions.run(limit=1)
    assert result == {"attempted": 1, "delivered": 0}
    assert row.attempts == starting_attempts + 1
    assert row.delivered_at is None
    assert row.next_attempt_at > before
    statement = str(db.execute.call_args.args[0])
    assert "workout_detail_revision_outbox.attempts" in statement
    db.commit.assert_called_once()


def test_emit_task_acks_only_after_all_apps_accept_or_deduplicate() -> None:
    payload = {"type": "workout.detail.updated", "data": {}}
    with (
        patch("app.integrations.celery.tasks.emit_webhook_event_task.svix_service") as svix,
        patch("app.integrations.celery.tasks.emit_webhook_event_task.developer_service") as developers,
        patch("app.integrations.celery.tasks.emit_webhook_event_task.ack_workout_detail_outbox") as ack,
    ):
        developers.crud.get_all.return_value = [MagicMock(id=uuid4(), email="one@example.com")]
        svix.send.return_value = MagicMock()
        result = emit_webhook_event("workout.detail.updated", payload, idempotency_key="workout.detail.updated.x")
        assert result["sent"] == 1
        ack.assert_called_once()

        ack.reset_mock()
        developers.crud.get_all.return_value = []
        result = emit_webhook_event("workout.detail.updated", payload, idempotency_key="workout.detail.updated.x")
        assert result["sent"] == 0
        ack.assert_not_called()


def test_emit_task_does_not_ack_partial_failure() -> None:
    with (
        patch("app.integrations.celery.tasks.emit_webhook_event_task.svix_service") as svix,
        patch("app.integrations.celery.tasks.emit_webhook_event_task.developer_service") as developers,
        patch("app.integrations.celery.tasks.emit_webhook_event_task.ack_workout_detail_outbox") as ack,
    ):
        developers.crud.get_all.return_value = [
            MagicMock(id=uuid4(), email="one@example.com"),
            MagicMock(id=uuid4(), email="two@example.com"),
        ]
        svix.send.side_effect = [MagicMock(), None]
        with suppress(Retry, RuntimeError):
            emit_webhook_event(
                "workout.detail.updated",
                {"type": "workout.detail.updated", "data": {}},
                idempotency_key="workout.detail.updated.x",
            )
        ack.assert_not_called()
