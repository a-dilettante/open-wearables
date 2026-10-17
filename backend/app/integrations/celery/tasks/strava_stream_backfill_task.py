"""Operator-triggered back-fill of Strava route streams for stored workouts.

Workouts ingested before OW started requesting ``altitude`` and ``latlng`` from
``/activities/{id}/streams`` carry heart rate and speed but no elevation or GPS.
This task walks one user's Strava workouts since a cut-off and re-runs stream
ingest for the ones missing those series. It is idempotent (the sample write
upserts) and throttled to Strava's read rate limit, so it can be re-run safely.
"""

from dataclasses import asdict
from datetime import datetime, timedelta, timezone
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


@shared_task(name=CeleryTask.BACKFILL_STRAVA_STREAMS, acks_late=True, reject_on_worker_lost=True)
def backfill_strava_streams(user_id: str, since: str | int = 30, dry_run: bool = False) -> dict[str, Any]:
    """Re-ingest route streams for one user's recent Strava workouts.

    Args:
        user_id: Open Wearables user id.
        since: ISO-8601 timestamp, or a number of days back from now (default 30).
        dry_run: Only count the candidates; make no provider call and no write.

    Returns:
        The :class:`StreamBackfillReport` fields as a dict.
    """
    user_uuid = UUID(user_id)
    since_dt = resolve_since(since)

    workouts = ProviderFactory().get_provider("strava").workouts
    if not isinstance(workouts, StravaWorkouts):
        raise ValueError("Strava provider has no StravaWorkouts component")

    with SessionLocal() as db:
        report = workouts.backfill_route_streams(db, user_uuid, since=since_dt, dry_run=dry_run)

    log_structured(
        logger,
        "info",
        "Strava stream back-fill finished",
        provider="strava",
        task="backfill_strava_streams",
        user_id=user_id,
        since=since_dt.isoformat(),
        dry_run=dry_run,
        **asdict(report),
    )
    return asdict(report)


def resolve_since(since: str | int) -> datetime:
    """Interpret the ``since`` argument as an ISO timestamp or a number of days back."""
    if isinstance(since, int):
        return datetime.now(timezone.utc) - timedelta(days=since)
    text = since.strip()
    if text.lstrip("-").isdigit():
        return datetime.now(timezone.utc) - timedelta(days=int(text))
    parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
