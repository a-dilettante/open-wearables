"""Replay cursors and delivery acknowledgement are independent of queue success."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException

from app.integrations.celery.tasks.emit_webhook_event_task import emit_webhook_event
from app.integrations.celery.tasks.workout_change_relay_task import relay_workout_changes
from app.services.outgoing_webhooks.workout_change_events import ack_workout_change
from app.services.workout_changes import decode_cursor, encode_cursor


def test_cursor_is_owner_bound_and_rejects_bad_revision() -> None:
    owner = uuid4()
    assert decode_cursor(owner, encode_cursor(owner, 123)) == 123
    for cursor in ("bad!", encode_cursor(uuid4(), 123), encode_cursor(owner, -1)):
        with pytest.raises(HTTPException) as error:
            decode_cursor(owner, cursor)
        assert error.value.status_code == 422


def test_queue_outage_leaves_revision_unacknowledged_with_retry() -> None:
    row = SimpleNamespace(
        user_id=uuid4(),
        revision=1,
        event_type="workout.created",
        payload={"type": "workout.created", "data": {}},
        attempts=0,
        delivered_at=None,
        next_attempt_at=datetime.now(timezone.utc),
    )
    db = MagicMock()
    db.scalars.return_value = [row]
    with (
        patch("app.integrations.celery.tasks.workout_change_relay_task.SessionLocal") as sessions,
        patch("app.services.outgoing_webhooks.workout_change_events._dispatch", return_value=None) as dispatch,
    ):
        sessions.return_value.__enter__.return_value = db
        relay_workout_changes.run()
        dispatch.assert_called_once()
    assert row.delivered_at is None
    assert row.attempts == 1
    assert row.next_attempt_at > datetime.now(timezone.utc)
    db.commit.assert_called_once()


def test_acknowledgement_requires_exact_payload() -> None:
    owner = uuid4()
    payload = {"type": "workout.deleted", "data": {"user_id": str(owner)}}
    row = SimpleNamespace(payload=payload, delivered_at=None)
    db = MagicMock()
    db.get.return_value = row
    with patch("app.services.outgoing_webhooks.workout_change_events.SessionLocal") as sessions:
        sessions.return_value.__enter__.return_value = db
        ack_workout_change(f"workout.change.{owner}.1", {"type": "workout.created"})
        assert row.delivered_at is None
        db.commit.assert_not_called()
        ack_workout_change(f"workout.change.{owner}.1", payload)
        assert row.delivered_at is not None
        db.commit.assert_called_once()


def test_relay_dispatches_on_the_owner_channel_with_the_revision_key() -> None:
    owner = uuid4()
    payload = {"type": "workout.updated", "data": {"user_id": str(owner)}}
    row = SimpleNamespace(
        user_id=owner,
        revision=7,
        event_type="workout.updated",
        payload=payload,
        attempts=0,
        delivered_at=None,
        next_attempt_at=datetime.now(timezone.utc),
    )
    db = MagicMock()
    db.scalars.return_value = [row]
    with (
        patch("app.integrations.celery.tasks.workout_change_relay_task.SessionLocal") as sessions,
        patch("app.services.outgoing_webhooks.workout_change_events._dispatch") as dispatch,
    ):
        sessions.return_value.__enter__.return_value = db
        assert relay_workout_changes.run() == {"attempted": 1}
    dispatch.assert_called_once_with(
        "workout.updated",
        payload,
        channels=[f"user.{owner}"],
        idempotency_key=f"workout.change.{owner}.7",
    )


@pytest.mark.parametrize(
    "key", [None, "", "workout.detail.updated.x", "workout.change.not-a-uuid.1", "workout.change.x"]
)
def test_acknowledgement_ignores_foreign_or_malformed_keys(key: str | None) -> None:
    with patch("app.services.outgoing_webhooks.workout_change_events.SessionLocal") as sessions:
        ack_workout_change(key, {"type": "workout.created"})
    sessions.assert_not_called()


def test_emit_task_acknowledges_a_change_only_after_a_send() -> None:
    owner = uuid4()
    payload = {"type": "workout.created", "data": {"user_id": str(owner)}}
    key = f"workout.change.{owner}.3"
    with (
        patch("app.integrations.celery.tasks.emit_webhook_event_task.svix_service") as svix,
        patch("app.integrations.celery.tasks.emit_webhook_event_task.developer_service") as developers,
        patch("app.integrations.celery.tasks.emit_webhook_event_task.SessionLocal"),
        patch("app.integrations.celery.tasks.emit_webhook_event_task.ack_workout_change") as ack,
    ):
        developers.crud.get_all.return_value = []
        assert emit_webhook_event("workout.created", payload, idempotency_key=key)["sent"] == 0
        ack.assert_not_called()

        developers.crud.get_all.return_value = [MagicMock(id=uuid4(), email="one@example.com")]
        svix.send.return_value = MagicMock()
        assert emit_webhook_event("workout.created", payload, idempotency_key=key)["sent"] == 1
    ack.assert_called_once_with(key, payload)
