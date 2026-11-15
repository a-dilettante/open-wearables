"""Relay committed workout-detail revisions to the OW webhook transport."""

from datetime import datetime, timedelta, timezone
from logging import getLogger
from typing import Any

from celery import shared_task
from sqlalchemy import select

from app.config import settings
from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.models import WorkoutDetailRevisionOutbox
from app.services.outgoing_webhooks.workout_detail_events import on_workout_detail_updated

MAX_RELAY_ATTEMPTS = 8
logger = getLogger(__name__)


@shared_task(
    name=CeleryTask.RELAY_WORKOUT_DETAIL_REVISIONS,
    bind=True,
    max_retries=0,
)
def relay_workout_detail_revisions(self: Any, limit: int = 50) -> dict[str, int]:
    """Relay a bounded batch; delivery is acknowledged by the emit task."""
    del self
    # Preserve pending records until acknowledgement-bound delivery is enabled.
    # Enqueue success alone is not proof that Svix accepted a notification.
    if not settings.workout_owned_detail_relay_enabled:
        return {"attempted": 0, "delivered": 0}
    delivered = 0
    attempted = 0
    now = datetime.now(timezone.utc)
    with SessionLocal() as db:
        rows = list(
            db.execute(
                select(WorkoutDetailRevisionOutbox)
                .where(
                    WorkoutDetailRevisionOutbox.delivered_at.is_(None),
                    WorkoutDetailRevisionOutbox.next_attempt_at <= now,
                    WorkoutDetailRevisionOutbox.attempts < MAX_RELAY_ATTEMPTS,
                )
                .order_by(WorkoutDetailRevisionOutbox.created_at, WorkoutDetailRevisionOutbox.id)
                .limit(max(1, min(limit, 200)))
                .with_for_update(skip_locked=True)
            ).scalars()
        )
        for row in rows:
            attempted += 1
            row.attempts += 1
            event_payload = {**row.payload, "deleted": row.event_type == "deleted"}
            try:
                on_workout_detail_updated(outbox_id=row.id, payload=event_payload)
            except Exception:
                logger.warning("Workout detail revision enqueue failed", exc_info=True)
            # Enqueueing is not delivery. The existing emit task acknowledges
            # only after all configured applications accept or deduplicate it.
            delay_seconds = min(3600, 5 * (2 ** min(row.attempts - 1, 10)))
            row.next_attempt_at = now + timedelta(seconds=delay_seconds)
        db.commit()
    return {"attempted": attempted, "delivered": delivered}
