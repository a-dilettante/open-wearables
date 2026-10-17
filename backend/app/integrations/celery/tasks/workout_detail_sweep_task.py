"""Hourly TTL sweep for abandoned iOS workout-detail staging.

A chunked upload stages compressed route and sample payloads against a staging
row and only publishes once every declared chunk has arrived. Completion deletes
those payloads. Nothing else did: an upload the phone abandoned mid-transfer, or
one that failed validation, kept a second copy of precise location and
physiological points on disk indefinitely. ``expires_at`` was written by the
manifest handler and never read by anything.

This task reads it. Hourly rather than daily because the payloads are sensitive
and the sweep is cheap - a bounded id lookup, one delete, one update.

The schedule is registered in ``app/integrations/celery/core.py``.
"""

from logging import getLogger

from celery import shared_task

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.services.workout_owned_detail import workout_owned_detail_service

logger = getLogger(__name__)


@shared_task(
    name=CeleryTask.SWEEP_EXPIRED_WORKOUT_DETAIL_UPLOADS,
    soft_time_limit=120,
    time_limit=180,
    acks_late=True,  # Re-queue if the worker dies mid-sweep; the sweep is idempotent.
    max_retries=3,
    default_retry_delay=60,
)
def sweep_expired_workout_detail_uploads() -> dict[str, int | bool]:
    """Retire staging rows past their TTL and delete their staged chunks.

    The service logs the counts. The returned summary is what Celery records as
    the task result, so it carries the same aggregates and nothing identifying.
    """
    with SessionLocal() as db:
        try:
            summary = workout_owned_detail_service.sweep_expired_uploads(db)
        except Exception:
            # No identifiers in the message: the traceback is the useful part
            # and the counts are already gone at this point.
            logger.exception("Workout detail staging sweep failed")
            raise

    return {
        "uploads_expired": summary.uploads_expired,
        "chunks_deleted": summary.chunks_deleted,
        "compressed_bytes_deleted": summary.compressed_bytes_deleted,
        "batch_full": summary.batch_full,
    }
