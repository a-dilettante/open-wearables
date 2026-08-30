"""Lease-based state machine for durable invalidation webhook delivery."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

from app.database import DbSession
from app.repositories.wellness_source_invalidation_outbox_repository import (
    WellnessSourceInvalidationOutboxRepository,
)


@dataclass(frozen=True, slots=True)
class WellnessSourceInvalidationDeliveryClaim:
    delivery_id: UUID
    lease_token: UUID
    attempt_count: int


@dataclass(frozen=True, slots=True)
class WellnessSourceInvalidationDeliveryEnvelope:
    delivery_id: UUID
    receipt_id: UUID
    revision: int
    lease_token: UUID
    event_type: str
    target_discriminator: str
    delivery_idempotency_key: str
    destination_application_id: str
    payload: dict[str, Any]


class WellnessSourceInvalidationDeliveryService:
    """Own durable delivery claims and ignore stale worker completions."""

    def __init__(self) -> None:
        self.repository = WellnessSourceInvalidationOutboxRepository()

    def claim_available(
        self,
        db_session: DbSession,
        *,
        limit: int = 10,
        lease_seconds: int = 300,
        destination_application_id: str,
        now: datetime | None = None,
    ) -> list[WellnessSourceInvalidationDeliveryClaim]:
        current = now or datetime.now(timezone.utc)
        rows = self.repository.claim_available(db_session, now=current, limit=limit)
        claims: list[WellnessSourceInvalidationDeliveryClaim] = []
        for row in rows:
            lease_token = uuid4()
            if row.destination_application_id is None:
                row.destination_application_id = destination_application_id
            row.state = "delivering"
            row.attempt_count += 1
            row.lease_token = lease_token
            row.lease_expires_at = current + timedelta(seconds=lease_seconds)
            row.error_code = None
            claims.append(
                WellnessSourceInvalidationDeliveryClaim(
                    delivery_id=row.id,
                    lease_token=lease_token,
                    attempt_count=row.attempt_count,
                )
            )
        db_session.commit()
        return claims

    def get_claimed(
        self,
        db_session: DbSession,
        *,
        delivery_id: UUID,
        lease_token: UUID,
        claimed_attempt_count: int,
    ) -> WellnessSourceInvalidationDeliveryEnvelope | None:
        row = self.repository.get(db_session, delivery_id)
        if (
            row is None
            or row.state != "delivering"
            or row.lease_token != lease_token
            or row.attempt_count != claimed_attempt_count
            or row.destination_application_id is None
            or row.event_type is None
        ):
            return None
        return WellnessSourceInvalidationDeliveryEnvelope(
            delivery_id=row.id,
            receipt_id=row.receipt_id,
            revision=row.revision,
            lease_token=lease_token,
            event_type=row.event_type,
            target_discriminator=row.target_discriminator,
            delivery_idempotency_key=row.delivery_idempotency_key,
            destination_application_id=row.destination_application_id,
            payload=row.payload,
        )

    def complete(
        self,
        db_session: DbSession,
        *,
        delivery_id: UUID,
        lease_token: UUID,
        claimed_attempt_count: int,
        delivered_at: datetime | None = None,
    ) -> str:
        row = self.repository.get(db_session, delivery_id, for_update=True)
        if row is None:
            return "missing"
        if row.state == "delivered":
            return "delivered"
        if row.attempt_count < claimed_attempt_count:
            return "stale"
        # A successful Svix acceptance wins even if this lease expired and a
        # newer worker reclaimed it. The immutable event key makes the retry a
        # duplicate of the same logical receipt revision. Failures remain
        # strictly fenced by lease token in ``retry``.
        _ = lease_token
        row.state = "delivered"
        row.delivered_at = delivered_at or datetime.now(timezone.utc)
        row.lease_expires_at = None
        row.lease_token = None
        row.error_code = None
        db_session.commit()
        return "delivered"

    def retry(
        self,
        db_session: DbSession,
        *,
        delivery_id: UUID,
        lease_token: UUID,
        error_code: str,
        now: datetime | None = None,
        base_delay_seconds: int = 30,
        max_delay_seconds: int = 3600,
    ) -> str:
        row = self.repository.get(db_session, delivery_id, for_update=True)
        if row is None:
            return "missing"
        if row.state == "delivered":
            return "delivered"
        if row.state != "delivering" or row.lease_token != lease_token:
            return "stale"
        current = now or datetime.now(timezone.utc)
        exponent = min(max(row.attempt_count - 1, 0), 16)
        delay_seconds = min(base_delay_seconds * (2**exponent), max_delay_seconds)
        row.state = "pending"
        row.available_at = current + timedelta(seconds=delay_seconds)
        row.lease_expires_at = None
        row.lease_token = None
        row.error_code = error_code[:64]
        db_session.commit()
        return "retry_scheduled"


wellness_source_invalidation_delivery_service = WellnessSourceInvalidationDeliveryService()

__all__ = [
    "WellnessSourceInvalidationDeliveryClaim",
    "WellnessSourceInvalidationDeliveryEnvelope",
    "WellnessSourceInvalidationDeliveryService",
    "wellness_source_invalidation_delivery_service",
]
