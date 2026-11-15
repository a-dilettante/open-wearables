"""Circle fork: the Strava expiry cleanup, run on its own schedule (see ``strava_expiry_repository``)."""

from datetime import datetime, timezone
from logging import Logger, getLogger

from app.database import DbSession
from app.repositories.strava_expiry_repository import StravaExpiryCleanupCounts, strava_expiry_repository
from app.utils.structured_logging import log_structured


class StravaExpiryService:
    """Runs the bounded Strava purge, independently of the admin archival settings."""

    def __init__(self, log: Logger) -> None:
        self.logger = log
        self.repository = strava_expiry_repository

    def run_cleanup(self, db: DbSession, *, now: datetime | None = None) -> StravaExpiryCleanupCounts:
        """One bounded pass.

        Safety budgets apply between batches; this does not promise a physical deletion deadline or a
        maximum duration for an individual SQL statement.
        """
        summary = self.repository.cleanup_expired_strava_material(db, now or datetime.now(timezone.utc))
        log_structured(
            self.logger,
            "info",
            "Strava expiry cleanup processed bounded old material",
            action="strava_expiry_cleanup",
            **summary,
        )
        return summary


strava_expiry_service = StravaExpiryService(log=getLogger(__name__))
