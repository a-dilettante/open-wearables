"""Database operations for durable invalidation webhook delivery."""

from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import or_

from app.database import DbSession
from app.models.wellness_source_invalidation_outbox import WellnessSourceInvalidationOutbox


class WellnessSourceInvalidationOutboxConflictError(RuntimeError):
    """A receipt revision was already staged with different immutable evidence."""


class WellnessSourceInvalidationOutboxRepository:
    def get(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        for_update: bool = False,
    ) -> WellnessSourceInvalidationOutbox | None:
        query = db_session.query(WellnessSourceInvalidationOutbox).filter(
            WellnessSourceInvalidationOutbox.id == delivery_id
        )
        if for_update:
            query = query.with_for_update()
        return query.populate_existing().one_or_none()

    def get_by_target(
        self,
        db_session: DbSession,
        *,
        receipt_id: UUID,
        revision: int,
        target_discriminator: str,
        for_update: bool = False,
    ) -> WellnessSourceInvalidationOutbox | None:
        query = db_session.query(WellnessSourceInvalidationOutbox).filter(
            WellnessSourceInvalidationOutbox.receipt_id == receipt_id,
            WellnessSourceInvalidationOutbox.revision == revision,
            WellnessSourceInvalidationOutbox.target_discriminator == target_discriminator,
        )
        if for_update:
            query = query.with_for_update()
        return query.populate_existing().one_or_none()

    def enqueue(
        self,
        db_session: DbSession,
        *,
        receipt_id: UUID,
        revision: int,
        event_type: str | None,
        target_discriminator: str,
        delivery_idempotency_key: str,
        payload: dict[str, object],
        available_at: datetime,
        resolution_error: str | None = None,
    ) -> WellnessSourceInvalidationOutbox:
        """Stage one immutable target without committing the caller transaction."""
        if (event_type is None) == (resolution_error is None):
            raise ValueError("Exactly one of event_type or resolution_error must be provided")
        existing = self.get_by_target(
            db_session,
            receipt_id=receipt_id,
            revision=revision,
            target_discriminator=target_discriminator,
            for_update=True,
        )
        if existing is not None:
            if (
                existing.event_type != event_type
                or existing.target_discriminator != target_discriminator
                or existing.delivery_idempotency_key != delivery_idempotency_key
                or existing.payload != payload
                or existing.resolution_error != resolution_error
            ):
                raise WellnessSourceInvalidationOutboxConflictError(
                    "Invalidation receipt revision conflicts with its durable delivery"
                )
            return existing

        delivery = WellnessSourceInvalidationOutbox(
            id=uuid4(),
            receipt_id=receipt_id,
            revision=revision,
            event_type=event_type,
            target_discriminator=target_discriminator,
            delivery_idempotency_key=delivery_idempotency_key,
            destination_application_id=None,
            payload=payload,
            state="pending",
            attempt_count=0,
            available_at=available_at,
            lease_expires_at=None,
            lease_token=None,
            delivered_at=None,
            error_code=None,
            resolution_error=resolution_error,
        )
        db_session.add(delivery)
        db_session.flush()
        return delivery

    def claim_available(
        self,
        db_session: DbSession,
        *,
        now: datetime,
        limit: int,
    ) -> list[WellnessSourceInvalidationOutbox]:
        """Lock pending or expired deliveries without blocking other workers."""
        return (
            db_session.query(WellnessSourceInvalidationOutbox)
            .filter(
                WellnessSourceInvalidationOutbox.available_at <= now,
                WellnessSourceInvalidationOutbox.event_type.is_not(None),
                or_(
                    WellnessSourceInvalidationOutbox.state == "pending",
                    (
                        (WellnessSourceInvalidationOutbox.state == "delivering")
                        & (WellnessSourceInvalidationOutbox.lease_expires_at.is_not(None))
                        & (WellnessSourceInvalidationOutbox.lease_expires_at <= now)
                    ),
                ),
            )
            .order_by(
                WellnessSourceInvalidationOutbox.available_at.asc(),
                WellnessSourceInvalidationOutbox.created_at.asc(),
                WellnessSourceInvalidationOutbox.id.asc(),
            )
            .populate_existing()
            .with_for_update(skip_locked=True)
            .limit(limit)
            .all()
        )


__all__ = [
    "WellnessSourceInvalidationOutboxConflictError",
    "WellnessSourceInvalidationOutboxRepository",
]
