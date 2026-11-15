"""Circle fork: minute-level Strava expiry cleanup.

Always on, independent of ``DATA_LIFECYCLE_ENABLED`` and of upstream's daily archival: expired refresh
receipts and Strava-owned generations must not outlive their deadline. The schedule is registered in
``app/integrations/celery/core.py``.
"""

from celery import shared_task

from app.constants.celery_tasks import CeleryTask
from app.database import SessionLocal
from app.repositories.strava_expiry_repository import StravaExpiryCleanupCounts
from app.services.strava_expiry_service import strava_expiry_service


@shared_task(
    name=CeleryTask.CLEANUP_EXPIRED_STRAVA_MATERIAL,
    soft_time_limit=150,
    time_limit=180,
    acks_late=True,
)
def cleanup_expired_strava_material() -> StravaExpiryCleanupCounts:
    """Run the bounded cleanup.

    Frequent scheduling improves availability; worker outages or a backlog can still delay physical
    scrubbing. Read eligibility expires independently.
    """
    with SessionLocal() as db:
        return strava_expiry_service.run_cleanup(db)
