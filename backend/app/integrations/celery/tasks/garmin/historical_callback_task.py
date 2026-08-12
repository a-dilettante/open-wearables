"""Bounded worker for durable Garmin historical callback receipts."""

from datetime import datetime, timezone
from logging import getLogger
from typing import Any, Sequence, cast
from uuid import UUID

from celery import shared_task

from app.database import DbSession, SessionLocal
from app.integrations.celery.tasks.historical_sync_task import drain_historical_sync_outbox
from app.services.historical_cloud_materialization_service import (
    historical_cloud_materialization_service,
)
from app.services.historical_cloud_sync_service import (
    HistoricalCloudSyncConflictError,
    HistoricalCloudSyncNotFoundError,
    historical_cloud_sync_service,
)
from app.services.providers.garmin.data_247 import Garmin247Data
from app.services.providers.garmin.strategy import GarminStrategy
from app.services.providers.garmin.workouts import GarminWorkouts
from app.services.providers.materialization import BatchMaterializationResult, IndexedProviderItem
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)


def _garmin_importer(
    db: DbSession,
    user_id: UUID,
    request_type: str,
    items: Sequence[IndexedProviderItem],
) -> BatchMaterializationResult:
    """Adapt the typed Garmin importers without giving them transaction ownership."""
    strategy = GarminStrategy()
    if request_type in {"activities", "activityDetails"}:
        if strategy.workouts is None:
            raise RuntimeError("Garmin workout importer is unavailable")
        return cast(GarminWorkouts, strategy.workouts).process_push_activities(db, user_id, list(items))
    if strategy.data_247 is None:
        raise RuntimeError("Garmin wellness importer is unavailable")
    return cast(Garmin247Data, strategy.data_247).process_historical_items(db, user_id, request_type, items)


@shared_task(queue="garmin_sync", acks_late=True, reject_on_worker_lost=True)
def process_historical_callback_receipt(receipt_id: str) -> dict[str, Any]:
    """Lease and atomically materialize exactly one PostgreSQL callback receipt."""
    try:
        parsed_id = UUID(receipt_id)
    except ValueError:
        return {"status": "invalid_receipt_id", "receipt_id": receipt_id}

    with SessionLocal() as db:
        claimed = historical_cloud_sync_service.claim_callback(db, parsed_id)
        if claimed is None:
            return {"status": "busy", "receipt_id": receipt_id}
        if claimed.state == "materialized":
            return {"status": "replayed", "receipt_id": receipt_id}

    try:
        with SessionLocal() as db:
            batch = historical_cloud_materialization_service.materialize_claimed_receipt(
                db, parsed_id, _garmin_importer
            )
            db.commit()
            batch_id = str(batch.id)
    except HistoricalCloudSyncNotFoundError as exc:
        with SessionLocal() as db:
            try:
                historical_cloud_sync_service.fail_callback(
                    db,
                    parsed_id,
                    error_code="invalid_historical_receipt",
                    retryable=False,
                )
            except HistoricalCloudSyncNotFoundError:
                log_structured(
                    logger,
                    "info",
                    "Historical Garmin callback disappeared after claim",
                    provider="garmin",
                    receipt_id=receipt_id,
                    error_type=type(exc).__name__,
                )
                return {"status": "account_deleted", "receipt_id": receipt_id}
        return {"status": "dead_letter", "receipt_id": receipt_id}
    except HistoricalCloudSyncConflictError as exc:
        with SessionLocal() as db:
            historical_cloud_sync_service.fail_callback(
                db,
                parsed_id,
                error_code="invalid_historical_receipt",
                retryable=False,
            )
        log_structured(
            logger,
            "error",
            "Historical Garmin callback was rejected",
            provider="garmin",
            receipt_id=receipt_id,
            error_type=type(exc).__name__,
        )
        return {"status": "dead_letter", "receipt_id": receipt_id}
    except Exception as exc:
        with SessionLocal() as db:
            failed = historical_cloud_sync_service.fail_callback(
                db,
                parsed_id,
                error_code="historical_import_failed",
                retryable=True,
            )
        log_structured(
            logger,
            "error",
            "Historical Garmin callback materialization failed",
            provider="garmin",
            receipt_id=receipt_id,
            error_type=type(exc).__name__,
        )
        return {"status": failed.state, "receipt_id": receipt_id}

    drain_historical_sync_outbox.delay()
    return {
        "status": "materialized",
        "receipt_id": receipt_id,
        "batch_id": batch_id,
        "coverage_proven": False,
    }


@shared_task(queue="garmin_sync")
def drain_historical_callback_receipts(limit: int = 10) -> dict[str, int]:
    """Re-publish bounded durable receipts after lost wakeups or expired leases."""
    bounded_limit = max(1, min(limit, 100))
    with SessionLocal() as db:
        receipts = historical_cloud_sync_service.receipts.list_available(
            db,
            now=datetime.now(timezone.utc),
            limit=bounded_limit,
        )
        receipt_ids = [str(receipt.id) for receipt in receipts]
    for receipt_id in receipt_ids:
        process_historical_callback_receipt.delay(receipt_id)
    return {"scheduled": len(receipt_ids)}
