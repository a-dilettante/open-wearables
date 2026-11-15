"""Circle fork: ``workout.updated``, ``workout.deleted`` and the owned-detail retraction payloads."""

from __future__ import annotations

from collections.abc import Generator
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from app.services.outgoing_webhooks.events import on_workout_created
from app.services.outgoing_webhooks.workout_detail_events import on_workout_detail_updated
from app.services.outgoing_webhooks.workout_lifecycle_events import (
    WorkoutRestoration,
    on_workout_deleted,
    on_workout_updated,
)

# The fork module dispatches through upstream's ``events._dispatch``, so that is what to patch.
CELERY = "app.services.outgoing_webhooks.events.celery_app"


@pytest.fixture(autouse=True)
def _webhooks_enabled() -> Generator[None, None, None]:
    # Dispatch only fires when webhooks are enabled; these tests assert it does.
    with patch("app.services.outgoing_webhooks.svix.is_enabled", return_value=True):
        yield


def _workout(**overrides: Any) -> dict[str, Any]:
    return {
        "record_id": uuid4(),
        "user_id": uuid4(),
        "provider": "apple",
        "device": "Watch7,5",
        "workout_type": "RUNNING",
        "start_time": "2026-01-01T00:00:00",
        "end_time": "2026-01-01T01:00:00",
        "zone_offset": "+01:00",
        "duration_seconds": 3600,
        **overrides,
    }


class TestWorkoutUpdated:
    @patch(CELERY)
    def test_on_workout_updated_mirrors_created_with_its_own_key(self, mock_task: MagicMock) -> None:
        common = _workout(distance_meters=10000.0)
        rid = common["record_id"]
        on_workout_created(**common)
        created_call = mock_task.send_task.call_args
        mock_task.send_task.reset_mock()

        on_workout_updated(**common)
        updated_call = mock_task.send_task.call_args

        assert updated_call.kwargs["args"][0] == "workout.updated"
        created_data = created_call.kwargs["args"][1]["data"]
        assert updated_call.kwargs["args"][1]["data"] == created_data, "the payload mirrors workout.created"

        created_key = created_call.kwargs["kwargs"]["idempotency_key"]
        updated_key = updated_call.kwargs["kwargs"]["idempotency_key"]
        assert created_key == f"workout.created.{rid}"
        assert updated_key.startswith(f"workout.updated.{rid}.")
        assert updated_key != created_key

    @patch(CELERY)
    def test_workout_updated_key_tracks_the_revision(self, mock_task: MagicMock) -> None:
        common = _workout()
        on_workout_updated(**common, distance_meters=10000.0)
        first = mock_task.send_task.call_args.kwargs["kwargs"]["idempotency_key"]
        on_workout_updated(**common, distance_meters=10000.0)
        replay = mock_task.send_task.call_args.kwargs["kwargs"]["idempotency_key"]
        on_workout_updated(**common, distance_meters=10500.0)
        corrected = mock_task.send_task.call_args.kwargs["kwargs"]["idempotency_key"]

        assert replay == first, "an identical re-emission stays deduplicated"
        assert corrected != first, "a real correction must be delivered"

    @patch(CELERY)
    def test_a_restored_workout_carries_its_ordering_stamps(self, mock_task: MagicMock) -> None:
        common = _workout(device=None, zone_offset=None)
        deleted_at = datetime(2026, 1, 2, tzinfo=timezone.utc)

        on_workout_updated(**common)
        plain = mock_task.send_task.call_args
        on_workout_updated(**common, restoration=WorkoutRestoration.after(deleted_at, deleted_at + timedelta(hours=1)))
        restored = mock_task.send_task.call_args
        on_workout_updated(**common, restoration=WorkoutRestoration.after(deleted_at, deleted_at + timedelta(hours=2)))
        restored_again = mock_task.send_task.call_args

        assert "restored_at" not in plain.kwargs["args"][1]["data"]
        data = restored.kwargs["args"][1]["data"]
        assert data["prior_deleted_at"] == deleted_at.isoformat()
        assert data["restored_at"] == (deleted_at + timedelta(hours=1)).isoformat()
        keys = {call.kwargs["kwargs"]["idempotency_key"] for call in (plain, restored, restored_again)}
        assert len(keys) == 3, "each revival is its own delivery"

    def test_a_restoration_never_sorts_before_the_tombstone_it_clears(self) -> None:
        deleted_at = datetime(2026, 1, 2, tzinfo=timezone.utc)

        skewed = WorkoutRestoration.after(deleted_at, deleted_at - timedelta(minutes=5))
        naive_prior = WorkoutRestoration.after(datetime(2026, 1, 2), deleted_at + timedelta(seconds=1))  # noqa: DTZ001

        assert skewed.restored_at > deleted_at
        assert naive_prior.prior_deleted_at == deleted_at


class TestWorkoutDeleted:
    @patch(CELERY)
    def test_on_workout_deleted_dispatches(self, mock_task: MagicMock) -> None:
        uid = uuid4()
        rid = uuid4()
        dsid = uuid4()
        on_workout_deleted(
            record_id=rid,
            user_id=uid,
            provider="apple",
            data_source_id=dsid,
            external_id="801B68D7-F4AA-4A23-BD26-A3BA1BA6B08D",
            deleted_at="2026-01-02T00:00:00+00:00",
        )
        mock_task.send_task.assert_called_once()
        args = mock_task.send_task.call_args
        assert args.kwargs["args"][0] == "workout.deleted"
        data = args.kwargs["args"][1]["data"]
        assert data["id"] == str(rid)
        assert data["user_id"] == str(uid)
        assert data["data_source_id"] == str(dsid)
        assert data["external_id"] == "801B68D7-F4AA-4A23-BD26-A3BA1BA6B08D"
        assert data["deleted_at"] == "2026-01-02T00:00:00+00:00"
        assert args.kwargs["kwargs"]["idempotency_key"].startswith(f"workout.deleted.{rid}.")

    @patch(CELERY)
    def test_a_detail_retraction_carries_the_tombstone_time(self, mock_task: MagicMock) -> None:
        on_workout_detail_updated(
            outbox_id=uuid4(),
            payload={
                "user_id": str(uuid4()),
                "event_record_id": str(uuid4()),
                "deleted": True,
                "deleted_at": "2026-01-02T00:00:00+00:00",
            },
        )

        data = mock_task.send_task.call_args.kwargs["args"][1]["data"]
        assert data["deleted"] is True
        assert data["deleted_at"] == "2026-01-02T00:00:00+00:00"
