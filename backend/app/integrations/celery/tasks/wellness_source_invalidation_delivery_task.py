"""Durable relay for wellness-source invalidation receipt revisions."""

from logging import getLogger

from celery import shared_task
from sqlalchemy.orm import Session

from app.config import settings
from app.database import SessionLocal
from app.services.outgoing_webhooks import svix as svix_service
from app.services.wellness_source_invalidation_delivery_service import (
    WellnessSourceInvalidationDeliveryClaim,
    wellness_source_invalidation_delivery_service,
)
from app.utils.sentry_helpers import log_and_capture_error
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)

_TASK_NAME = (
    "app.integrations.celery.tasks.wellness_source_invalidation_delivery_task.drain_wellness_source_invalidation_outbox"
)


def wake_wellness_source_invalidation_delivery() -> bool:
    """Best-effort post-commit wake; the periodic sweep recovers broker loss."""
    try:
        drain_wellness_source_invalidation_outbox.delay()
    except Exception as exc:
        log_structured(
            logger,
            "warning",
            "Could not wake durable wellness invalidation delivery",
            action="wellness_source_invalidation_delivery_wake_failed",
            error_type=type(exc).__name__,
        )
        return False
    return True


def _retry_claim(
    db_session: Session,
    claim: WellnessSourceInvalidationDeliveryClaim,
    *,
    error_code: str,
) -> str:
    return wellness_source_invalidation_delivery_service.retry(
        db_session,
        delivery_id=claim.delivery_id,
        lease_token=claim.lease_token,
        error_code=error_code,
    )


def _deliver_claimed_invalidation(
    claim: WellnessSourceInvalidationDeliveryClaim,
    *,
    db_session: Session | None = None,
) -> str:
    """Send one leased immutable event to the explicitly configured Circle app."""
    if db_session is None:
        with SessionLocal() as owned_session:
            return _deliver_claimed_invalidation(claim, db_session=owned_session)

    envelope = wellness_source_invalidation_delivery_service.get_claimed(
        db_session,
        delivery_id=claim.delivery_id,
        lease_token=claim.lease_token,
        claimed_attempt_count=claim.attempt_count,
    )
    if envelope is None:
        return "stale"

    if settings.wellness_source_invalidation_svix_application_id is None or not svix_service.is_enabled():
        return _retry_claim(db_session, claim, error_code="destination_unavailable")

    payload_data = envelope.payload.get("data")
    if not isinstance(payload_data, dict) or not isinstance(payload_data.get("user_id"), str):
        return _retry_claim(db_session, claim, error_code="invalid_payload")
    channels = [f"user.{payload_data['user_id']}"]

    try:
        delivered = svix_service.send_durable(
            envelope.event_type,
            envelope.destination_application_id,
            envelope.payload,
            channels=channels,
            idempotency_key=envelope.delivery_idempotency_key,
        )
    except Exception as exc:
        log_and_capture_error(
            exc,
            logger,
            "Durable wellness invalidation delivery failed",
            extra={
                "action": "wellness_source_invalidation_delivery_failed",
                "delivery_id": str(claim.delivery_id),
            },
        )
        return _retry_claim(db_session, claim, error_code="svix_delivery_exception")
    if not delivered:
        return _retry_claim(db_session, claim, error_code="svix_delivery_failed")

    return wellness_source_invalidation_delivery_service.complete(
        db_session,
        delivery_id=claim.delivery_id,
        lease_token=claim.lease_token,
        claimed_attempt_count=claim.attempt_count,
    )


@shared_task(
    name=_TASK_NAME,
    queue="outgoing_webhooks",
    acks_late=True,
    reject_on_worker_lost=True,
    ignore_result=True,
)
def drain_wellness_source_invalidation_outbox(limit: int = 10) -> dict[str, int]:
    """Lease and deliver a bounded batch; expired leases are reclaimable."""
    if not svix_service.is_enabled() or settings.wellness_source_invalidation_svix_application_id is None:
        return {"claimed": 0, "delivered": 0, "retry_scheduled": 0}

    with SessionLocal() as db_session:
        claims = wellness_source_invalidation_delivery_service.claim_available(
            db_session,
            limit=limit,
            destination_application_id=settings.wellness_source_invalidation_svix_application_id,
        )

    outcomes = [_deliver_claimed_invalidation(claim) for claim in claims]
    return {
        "claimed": len(claims),
        "delivered": outcomes.count("delivered"),
        "retry_scheduled": outcomes.count("retry_scheduled"),
    }


__all__ = [
    "_deliver_claimed_invalidation",
    "drain_wellness_source_invalidation_outbox",
    "wake_wellness_source_invalidation_delivery",
]
