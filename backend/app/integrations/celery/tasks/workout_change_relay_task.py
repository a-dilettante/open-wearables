"""Relay committed workout changes without a terminal retry latch."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from celery import shared_task
from sqlalchemy import select

from app.database import SessionLocal
from app.models.workout_change import WorkoutChange
from app.services.outgoing_webhooks.events import _dispatch

TASK_NAME = "app.integrations.celery.tasks.workout_change_relay_task.relay_workout_changes"


@dataclass(frozen=True)
class PendingDelivery:
    event_type: str
    payload: dict[str, Any]
    owner: UUID
    revision: int


@shared_task(name=TASK_NAME, max_retries=0)
def relay_workout_changes(limit: int = 50) -> dict[str, int]:
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        rows = list(
            db.scalars(
                select(WorkoutChange)
                .where(
                    WorkoutChange.delivered_at.is_(None),
                    WorkoutChange.next_attempt_at <= now,
                )
                .order_by(WorkoutChange.next_attempt_at, WorkoutChange.created_at)
                .limit(max(1, min(limit, 200)))
                .with_for_update(skip_locked=True)
            )
        )
        pending = [PendingDelivery(row.event_type, row.payload, row.user_id, row.revision) for row in rows]
        for row in rows:
            row.attempts += 1
            row.next_attempt_at = now + timedelta(seconds=min(300, 5 * 2 ** min(row.attempts, 6)))
        db.commit()
    for delivery in pending:
        _dispatch(
            delivery.event_type,
            delivery.payload,
            channels=[f"user.{delivery.owner}"],
            idempotency_key=f"workout.change.{delivery.owner}.{delivery.revision}",
        )
    return {"attempted": len(rows)}


def acknowledge_workout_change(key: str, payload: dict[str, Any]) -> None:
    prefix = "workout.change."
    if not key.startswith(prefix):
        return
    try:
        owner, revision = key[len(prefix) :].rsplit(".", 1)
        identity = (UUID(owner), int(revision))
    except (ValueError, TypeError):
        return
    with SessionLocal() as db:
        row = db.get(WorkoutChange, identity, with_for_update=True)
        if row is not None and row.delivered_at is None and row.payload == payload:
            row.delivered_at = datetime.now(timezone.utc)
            db.commit()
