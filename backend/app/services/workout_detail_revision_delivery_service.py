"""Lease, serialize, and settle durable workout-detail revision deliveries."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import MappingProxyType
from typing import Any, Mapping
from uuid import UUID

from app.database import DbSession
from app.models import WorkoutDetailRevisionOutbox
from app.repositories.workout_detail_revision_outbox_repository import (
    WorkoutDetailRevisionOutboxRepository,
)
from app.schemas.workout_detail_revision import (
    WORKOUT_DETAIL_REVISION_SCHEMA_VERSION,
    WorkoutDetailDeletedRevision,
    WorkoutDetailPublishedRevision,
    WorkoutDetailRevisionEnvelope,
)


class WorkoutDetailRevisionDeliveryNotFoundError(RuntimeError):
    pass


class WorkoutDetailRevisionDeliveryTransitionError(RuntimeError):
    pass


class WorkoutDetailRevisionDeliveryStaleClaimError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class WorkoutDetailRevisionDeliveryClaim:
    """Immutable snapshot and fencing token for one leased delivery attempt."""

    id: UUID
    event_type: str
    payload: Mapping[str, Any]
    occurred_at: datetime
    expected_attempt: int
    lease_expires_at: datetime


class WorkoutDetailRevisionDeliveryService:
    def __init__(self) -> None:
        self.outbox = WorkoutDetailRevisionOutboxRepository()

    def claim(
        self,
        db_session: DbSession,
        *,
        limit: int = 10,
        lease_seconds: int = 300,
        now: datetime | None = None,
    ) -> list[WorkoutDetailRevisionDeliveryClaim]:
        """Claim a bounded batch, committing leases before network I/O."""
        current = now or datetime.now(timezone.utc)
        deliveries = self.outbox.claim_available(db_session, now=current, limit=limit)
        lease_expires_at = current + timedelta(seconds=lease_seconds)
        for delivery in deliveries:
            delivery.state = "delivering"
            delivery.attempts += 1
            delivery.lease_expires_at = lease_expires_at
        db_session.flush()
        claims = [
            WorkoutDetailRevisionDeliveryClaim(
                id=delivery.id,
                event_type=delivery.event_type,
                payload=MappingProxyType(dict(delivery.payload)),
                occurred_at=delivery.created_at,
                expected_attempt=delivery.attempts,
                lease_expires_at=lease_expires_at,
            )
            for delivery in deliveries
        ]
        db_session.commit()
        return claims

    def build_envelope(self, delivery: WorkoutDetailRevisionDeliveryClaim) -> WorkoutDetailRevisionEnvelope:
        """Project the immutable row into the strict, PII-free public v1 contract."""
        common = {
            "schema_version": WORKOUT_DETAIL_REVISION_SCHEMA_VERSION,
            "event_id": delivery.id,
            "occurred_at": delivery.occurred_at,
            "event_record_id": delivery.payload["event_record_id"],
            "generation_number": delivery.payload.get("generation_number"),
            "detail_schema_version": delivery.payload["schema_version"],
        }
        if delivery.event_type == "published":
            data = WorkoutDetailPublishedRevision.model_validate(
                {
                    **common,
                    "event_type": "published",
                    "generation_id": delivery.payload["generation_id"],
                    "root_content_hash": delivery.payload["root_content_hash"],
                }
            )
        elif delivery.event_type == "deleted":
            data = WorkoutDetailDeletedRevision.model_validate(
                {
                    **common,
                    "event_type": "deleted",
                    "generation_id": None,
                    "root_content_hash": None,
                }
            )
        else:
            raise ValueError(f"Unsupported workout-detail revision event type: {delivery.event_type}")
        return WorkoutDetailRevisionEnvelope(data=data)

    def complete(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        expected_attempt: int,
        now: datetime | None = None,
    ) -> WorkoutDetailRevisionOutbox:
        """Mark delivered after custody acknowledgement from the current claim."""
        if expected_attempt < 1:
            raise WorkoutDetailRevisionDeliveryTransitionError(
                "Workout-detail revision delivery claims use positive attempt numbers"
            )
        settled = self.outbox.complete_claim(
            db_session,
            delivery_id,
            expected_attempt=expected_attempt,
            delivered_at=now or datetime.now(timezone.utc),
        )
        if not settled:
            return self._current_or_raise(db_session, delivery_id, expected_attempt, action="complete")
        db_session.commit()
        return self._get_current(db_session, delivery_id)

    def fail(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        error_code: str,
        retryable: bool,
        expected_attempt: int,
        max_attempts: int = 8,
        retry_delay_seconds: int = 30,
        now: datetime | None = None,
    ) -> WorkoutDetailRevisionOutbox:
        """Settle failure only for the current fenced claim attempt."""
        current = now or datetime.now(timezone.utc)
        dead_letter = not retryable or expected_attempt >= max_attempts
        settled = self.outbox.fail_claim(
            db_session,
            delivery_id,
            expected_attempt=expected_attempt,
            state="dead_letter" if dead_letter else "pending",
            error_code=error_code,
            available_at=None if dead_letter else current + timedelta(seconds=retry_delay_seconds),
        )
        if not settled:
            return self._current_or_raise(db_session, delivery_id, expected_attempt, action="fail")
        db_session.commit()
        return self._get_current(db_session, delivery_id)

    def _get_current(self, db_session: DbSession, delivery_id: UUID) -> WorkoutDetailRevisionOutbox:
        """Load forced-fresh state after an atomic settlement."""
        delivery = self.outbox.get_by_id(db_session, delivery_id)
        if delivery is None:
            raise WorkoutDetailRevisionDeliveryNotFoundError("Workout-detail revision delivery not found")
        return delivery

    def _current_or_raise(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        expected_attempt: int,
        *,
        action: str,
    ) -> WorkoutDetailRevisionOutbox:
        """Classify a failed compare-and-set without ever mutating its winner."""
        delivery = self._get_current(db_session, delivery_id)
        if delivery.state == "delivered":
            return delivery
        if delivery.attempts != expected_attempt:
            raise WorkoutDetailRevisionDeliveryStaleClaimError(
                f"Workout-detail revision claim {expected_attempt} was superseded by {delivery.attempts}"
            )
        raise WorkoutDetailRevisionDeliveryTransitionError(
            f"Cannot {action} a workout-detail revision delivery in {delivery.state} state"
        )


workout_detail_revision_delivery_service = WorkoutDetailRevisionDeliveryService()

__all__ = [
    "WorkoutDetailRevisionDeliveryNotFoundError",
    "WorkoutDetailRevisionDeliveryClaim",
    "WorkoutDetailRevisionDeliveryService",
    "WorkoutDetailRevisionDeliveryStaleClaimError",
    "WorkoutDetailRevisionDeliveryTransitionError",
    "workout_detail_revision_delivery_service",
]
