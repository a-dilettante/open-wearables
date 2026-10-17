"""Delayed re-fetch of Strava per-sample streams.

Strava processes uploads asynchronously, so the ``activity create`` webhook can
arrive before ``/activities/{id}/streams`` has a ``time`` axis. When workout
arrival finds the streams "not ready", ``StravaWorkouts`` enqueues this task
with a countdown; it re-fetches once and, if still not ready, schedules the
next attempt from ``settings.strava_stream_retry_delays_seconds``.
"""

from dataclasses import asdict
from logging import getLogger
from typing import Any
from uuid import UUID

from celery import shared_task

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.services.providers.factory import ProviderFactory
from app.services.providers.strava.workouts import StravaWorkouts
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)


@shared_task(name=CeleryTask.RETRY_STRAVA_WORKOUT_STREAMS, acks_late=True, reject_on_worker_lost=True)
def retry_strava_workout_streams(user_id: str, strava_activity_id: str, retry_attempt: int) -> dict[str, Any]:
    """Re-fetch streams for one stored Strava workout and persist them if ready."""
    try:
        user_uuid = UUID(user_id)
    except ValueError:
        log_structured(
            logger,
            "error",
            f"Invalid user_id format: {user_id}",
            provider="strava",
            task="retry_strava_workout_streams",
            user_id=user_id,
        )
        return {"status": "invalid_user_id", "sample_count": 0}

    workouts = ProviderFactory().get_provider("strava").workouts
    if not isinstance(workouts, StravaWorkouts):
        raise ValueError("Strava provider has no StravaWorkouts component")

    with SessionLocal() as db:
        outcome = workouts.ingest_streams_for_activity(
            db,
            user_uuid,
            strava_activity_id,
            retry_attempt=retry_attempt,
        )

    log_structured(
        logger,
        "info",
        f"Strava stream retry {retry_attempt} finished: {outcome.status}",
        provider="strava",
        task="retry_strava_workout_streams",
        user_id=user_id,
        activity_id=strava_activity_id,
        retry_attempt=retry_attempt,
        status=outcome.status,
        sample_count=outcome.sample_count,
    )
    return asdict(outcome)
