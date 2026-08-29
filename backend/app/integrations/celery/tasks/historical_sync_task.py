"""Database-backed historical-sync drainer.

Celery is only a wake-up mechanism. Accepted payloads and leases live in PostgreSQL,
so the periodic sweep can recover work after Redis or worker loss.
"""

from contextlib import suppress
from datetime import datetime, timezone
from logging import getLogger
from typing import Any
from uuid import UUID

import httpx
from celery import shared_task
from pydantic import ValidationError

from app.config import settings
from app.database import DbSession, SessionLocal
from app.models.historical_sync_batch import HistoricalSyncBatch
from app.models.historical_sync_session import HistoricalSyncSession
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.historical_sync import (
    HistoricalSyncCanonicalBatch,
    HistoricalSyncDroppedItem,
    HistoricalSyncMaterializationCommit,
    HistoricalSyncMaterializationEnvelope,
    HistoricalSyncOriginalBatchData,
    HistoricalSyncSessionOutcomeAcknowledgement,
    historical_materialization_delivery_checksum,
)
from app.services.apple.healthkit.import_service import import_service as sdk_import_service
from app.services.historical_sync_events import emit_historical_session_revision
from app.services.historical_sync_service import historical_sync_service
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)

_BATCH_PATH = "/api/v1/internal/ow/historical-materializations"
_OUTCOME_PATH = "/api/v1/internal/ow/historical-session-outcomes"


def _circle_delivery_configuration() -> tuple[str, str] | None:
    """Return a safe delivery target, refusing plaintext outside local/test."""
    if settings.circle_api_base_url is None or settings.circle_internal_api_key is None:
        return None
    base_url = settings.circle_api_base_url.rstrip("/")
    if settings.environment.value not in {"local", "test"} and not base_url.startswith("https://"):
        raise RuntimeError("Circle historical delivery requires HTTPS outside local/test")
    return base_url, settings.circle_internal_api_key.get_secret_value()


def _deliver_claimed_outbox(delivery_id: UUID, *, client: httpx.Client | None = None) -> str:
    """Post one leased immutable envelope and atomically persist its committed receipt."""
    configuration = _circle_delivery_configuration()
    if configuration is None:
        return "disabled"
    base_url, internal_secret = configuration
    with SessionLocal() as db:
        delivery = historical_sync_service.outbox.get_by_id(db, delivery_id)
        if delivery is None or delivery.state != "delivering":
            return "stale"
        path = _BATCH_PATH if delivery.delivery_kind == "batch_materialization" else _OUTCOME_PATH
        payload = delivery.payload
    owns_client = client is None
    http_client = client or httpx.Client(
        timeout=settings.circle_historical_delivery_timeout_seconds,
        follow_redirects=False,
    )
    try:
        response = http_client.post(
            f"{base_url}{path}",
            json=payload,
            headers={"X-Internal-Secret": internal_secret},
        )
        if 200 <= response.status_code < 300:
            try:
                if path == _BATCH_PATH:
                    receipt = HistoricalSyncMaterializationCommit.model_validate(response.json())
                    with SessionLocal() as db:
                        historical_sync_service.complete_materialization_delivery(
                            db,
                            delivery_id,
                            sync_session_id=receipt.sync_session_id,
                            batch_id=receipt.batch_id,
                            materialized_items=receipt.materialized_items,
                            covered_from=receipt.covered_from,
                            covered_through=receipt.covered_through,
                        )
                        session = historical_sync_service.sessions.get(db, receipt.sync_session_id)
                        if session is not None:
                            emit_historical_session_revision(session)
                    with suppress(Exception):
                        drain_historical_sync_outbox.delay()
                else:
                    receipt = HistoricalSyncSessionOutcomeAcknowledgement.model_validate(response.json())
                    with SessionLocal() as db:
                        historical_sync_service.complete_session_outcome_delivery(
                            db,
                            delivery_id,
                            sync_session_id=receipt.sync_session_id,
                            session_revision=receipt.session_revision,
                            materialized_items=receipt.materialized_items,
                            covered_from=receipt.covered_from,
                            covered_through=receipt.covered_through,
                            replayed=receipt.replayed,
                        )
                        session = historical_sync_service.sessions.get(db, receipt.sync_session_id)
                        if session is not None:
                            emit_historical_session_revision(session)
                return "delivered"
            except (ValueError, ValidationError):
                retryable = False
                error_code = "invalid_circle_receipt"
        else:
            retryable = response.status_code in {408, 425, 429} or response.status_code >= 500
            error_code = f"circle_http_{response.status_code}"
    except httpx.RequestError:
        retryable = True
        error_code = "circle_unreachable"
    finally:
        if owns_client:
            http_client.close()
    with SessionLocal() as db:
        historical_sync_service.fail_materialization_delivery(
            db,
            delivery_id,
            error_code=error_code,
            retryable=retryable,
        )
    return "retry_scheduled" if retryable else "dead_letter"


def _persist_claimed_batch(db: DbSession, batch_id: UUID) -> int:
    """Flush canonical writes and their ledger outcome into one open transaction."""
    batch = (
        db.query(HistoricalSyncBatch)
        .filter(HistoricalSyncBatch.id == batch_id)
        .with_for_update()
        .one()
    )
    session = db.query(HistoricalSyncSession).filter(HistoricalSyncSession.id == batch.session_id).one()
    accepted_items = batch.accepted_items
    if batch.state == "persisted":
        return accepted_items
    connection_repository = UserConnectionRepository()
    connection = connection_repository.ensure_sdk_connection(
        db, session.user_id, session.provider, commit=False
    )
    result = sdk_import_service.load_data(
        db,
        {
            "provider": session.provider,
            "sdkVersion": "durable-history-v1",
            "syncTimestamp": batch.accepted_at.isoformat(),
            "data": batch.payload,
        },
        str(session.user_id),
        batch_id=str(batch_id),
        commit=False,
    )
    connection_repository.update_last_synced_at_and_flush(db, connection)
    dropped = result.get("dropped") or []
    rejected_items = len(dropped)
    persisted_items = accepted_items - rejected_items
    persisted_at = datetime.now(timezone.utc)
    dropped_items = [HistoricalSyncDroppedItem.model_validate(item) for item in dropped]
    envelope_payload: dict[str, Any] = {
        "ow_user_id": session.user_id,
        "sync_session_id": session.id,
        "batch_id": batch.id,
        "correlation_id": session.request_id,
        "idempotency_key": batch.idempotency_key,
        "payload_checksum": batch.payload_checksum,
        "provider": session.provider,
        "scope_id": session.scope_id,
        "requested_type_manifest": session.requested_type_manifest,
        "sdk_version": session.sdk_version,
        "platform_version": session.platform_version,
        "type_outcomes": session.type_outcomes,
        "ordinal": batch.ordinal,
        "session_revision": session.revision + 1,
        "accepted_items": accepted_items,
        "persisted_items": persisted_items,
        "coverage_proven": False,
        "requested_from": session.requested_from,
        "requested_to": session.requested_to,
        "provider_available_from": session.provider_available_from,
        "source_from": batch.source_from,
        "source_to": batch.source_to,
        "persisted_at": persisted_at,
        "data": HistoricalSyncOriginalBatchData.model_validate(batch.payload).model_dump(mode="json"),
        "canonical": HistoricalSyncCanonicalBatch(
            workouts=result["canonical_workouts"],
            metrics=result["canonical_metrics"],
            sleep_sessions=result["canonical_sleep_sessions"],
        ).model_dump(mode="json"),
        "dropped_items": [item.model_dump(mode="json") for item in dropped_items],
    }
    checksum_payload = HistoricalSyncMaterializationEnvelope.model_construct(
        **envelope_payload,
        delivery_checksum="",
    ).model_dump(mode="json", exclude={"delivery_checksum"})
    envelope = HistoricalSyncMaterializationEnvelope.model_validate(
        {
            **envelope_payload,
            "delivery_checksum": historical_materialization_delivery_checksum(checksum_payload),
        }
    )
    historical_sync_service.mark_batch_persisted(
        db,
        batch_id,
        persisted_items=persisted_items,
        rejected_items=rejected_items,
        commit=False,
        materialization_envelope=envelope,
    )
    return accepted_items


def _process_claimed_batch(batch_id: UUID) -> dict[str, int | str]:
    try:
        with SessionLocal() as db:
            accepted_items = _persist_claimed_batch(db, batch_id)
            db.commit()
            batch = historical_sync_service.batches.get(db, batch_id)
            if batch is not None:
                session = historical_sync_service.sessions.get(db, batch.session_id)
                if session is not None:
                    emit_historical_session_revision(session)
        drain_historical_sync_outbox.delay()
        return {"batch_id": str(batch_id), "status": "persisted", "accepted_items": accepted_items}
    except Exception as exc:
        with SessionLocal() as db:
            historical_sync_service.fail_batch(db, batch_id, error_code="import_failed")
        log_structured(
            logger,
            "error",
            "Durable historical batch processing failed",
            action="historical_sync_batch_failed",
            batch_id=str(batch_id),
            error_type=type(exc).__name__,
        )
        return {"batch_id": str(batch_id), "status": "retry_scheduled"}


@shared_task(queue="sdk_sync", acks_late=True, reject_on_worker_lost=True)
def drain_historical_sync_batches(limit: int = 10) -> dict[str, int]:
    """Claim a bounded set of durable rows and process them; expired leases are reclaimable."""
    with SessionLocal() as db:
        claimed = historical_sync_service.claim_available(db, limit=limit)
        batch_ids = [batch.id for batch in claimed]
    for batch_id in batch_ids:
        _process_claimed_batch(batch_id)
    return {"claimed": len(batch_ids)}


@shared_task(queue="sdk_sync", acks_late=True, reject_on_worker_lost=True)
def drain_historical_sync_outbox(limit: int = 10) -> dict[str, int]:
    """Lease and deliver a bounded set of OW-to-Circle authority records."""
    if _circle_delivery_configuration() is None:
        return {"claimed": 0}
    with SessionLocal() as db:
        claimed = historical_sync_service.claim_materialization_outbox(db, limit=limit)
        delivery_ids = [delivery.id for delivery in claimed]
    for delivery_id in delivery_ids:
        _deliver_claimed_outbox(delivery_id)
    return {"claimed": len(delivery_ids)}
