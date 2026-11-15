"""Circle fork: webhook transport for the workout change feed and its acknowledgement.

The feed rows themselves are written by database triggers (migration ``workout_change_feed``) in
the transaction that changed the workout. This module only relays a committed row and marks it
delivered once the emit task reports a successful send; the emit task carries the hook.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from app.database import SessionLocal
from app.models.workout_change import WorkoutChange
from app.services.outgoing_webhooks.events import _dispatch

IDEMPOTENCY_PREFIX = "workout.change."


def change_idempotency_key(user_id: UUID, revision: int) -> str:
    return f"{IDEMPOTENCY_PREFIX}{user_id}.{revision}"


def _parse_idempotency_key(key: str) -> tuple[UUID, int] | None:
    owner, separator, revision = key[len(IDEMPOTENCY_PREFIX) :].rpartition(".")
    if not separator:
        return None
    try:
        return UUID(owner), int(revision)
    except ValueError:
        return None


def dispatch_workout_change(*, user_id: UUID, revision: int, event_type: str, payload: dict[str, Any]) -> None:
    """Enqueue one committed change on its owner's channel. Enqueueing is not delivery."""
    _dispatch(
        event_type,
        payload,
        channels=[f"user.{user_id}"],
        idempotency_key=change_idempotency_key(user_id, revision),
    )


def ack_workout_change(idempotency_key: str | None, payload: dict[str, Any]) -> None:
    """Mark the exact committed change delivered after a successful send."""
    if not idempotency_key or not idempotency_key.startswith(IDEMPOTENCY_PREFIX):
        return
    identity = _parse_idempotency_key(idempotency_key)
    if identity is None:
        return
    with SessionLocal() as db:
        row = db.get(WorkoutChange, identity, with_for_update=True)
        if row is None or row.delivered_at is not None or row.payload != payload:
            return
        row.delivered_at = datetime.now(timezone.utc)
        db.commit()
