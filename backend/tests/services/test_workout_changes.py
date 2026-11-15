"""Replay cursors and delivery acknowledgement are independent of queue success."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException

from app.integrations.celery.tasks.workout_change_relay_task import acknowledge_workout_change, relay_workout_changes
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
        patch("app.integrations.celery.tasks.workout_change_relay_task._dispatch", return_value=False) as dispatch,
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
    with patch("app.integrations.celery.tasks.workout_change_relay_task.SessionLocal") as sessions:
        sessions.return_value.__enter__.return_value = db
        acknowledge_workout_change(f"workout.change.{owner}.1", {"type": "workout.created"})
        assert row.delivered_at is None
        db.commit.assert_not_called()
        acknowledge_workout_change(f"workout.change.{owner}.1", payload)
        assert row.delivered_at is not None
        db.commit.assert_called_once()
