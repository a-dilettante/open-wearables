"""Maintenance for durable pull-provider historical requests."""

from logging import getLogger

from celery import shared_task

from app.database import SessionLocal
from app.services.historical_cloud_sync_service import historical_cloud_sync_service
from app.services.providers.historical_pull_orchestration import _enqueue
from app.utils.sentry_helpers import log_and_capture_error

logger = getLogger(__name__)


@shared_task(ignore_result=True)
def expire_stale_historical_pull_requests(limit: int = 100) -> dict[str, int]:
    """Recover broker publish gaps and expire work before Circle's poll ceiling."""
    with SessionLocal() as db:
        expired = historical_cloud_sync_service.expire_past_deadline_requests(db, limit=limit)
        pending = historical_cloud_sync_service.claim_stale_pending_for_republish(db, limit=limit)
        republished = 0
        for request in pending:
            try:
                _enqueue(request)
                republished += 1
            except Exception as exc:
                log_and_capture_error(
                    exc,
                    logger,
                    "Failed to republish a pending historical pull",
                    extra={"historical_request_id": str(request.id)},
                )
    return {"expired": expired, "republished": republished}
