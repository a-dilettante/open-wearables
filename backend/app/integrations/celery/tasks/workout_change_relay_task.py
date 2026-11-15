"""Relay committed workout changes without a terminal retry latch."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from celery import shared_task
from sqlalchemy import select

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.models.workout_change import WorkoutChange
from app.services.outgoing_webhooks.workout_change_events import dispatch_workout_change

MAX_BATCH = 200
BASE_RETRY_SECONDS = 5
MAX_BACKOFF_EXPONENT = 6
MAX_RETRY_SECONDS = 300


@dataclass(frozen=True)
class PendingDelivery:
    event_type: str
    payload: dict[str, Any]
    owner: UUID
    revision: int


def _next_attempt_delay(attempts: int) -> timedelta:
    return timedelta(seconds=min(MAX_RETRY_SECONDS, BASE_RETRY_SECONDS * 2 ** min(attempts, MAX_BACKOFF_EXPONENT)))


@shared_task(name=CeleryTask.RELAY_WORKOUT_CHANGES, max_retries=0)
def relay_workout_changes(limit: int = 50) -> dict[str, int]:
    """Claim a bounded batch, schedule its retry, then enqueue; the emit task acknowledges delivery."""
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
                .limit(max(1, min(limit, MAX_BATCH)))
                .with_for_update(skip_locked=True)
            )
        )
        pending = [PendingDelivery(row.event_type, row.payload, row.user_id, row.revision) for row in rows]
        for row in rows:
            row.attempts += 1
            row.next_attempt_at = now + _next_attempt_delay(row.attempts)
        db.commit()
    for delivery in pending:
        dispatch_workout_change(
            user_id=delivery.owner,
            revision=delivery.revision,
            event_type=delivery.event_type,
            payload=delivery.payload,
        )
    return {"attempted": len(pending)}
