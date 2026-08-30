"""Transactional provider-resource deletion and invalidation receipts."""

from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

from app.database import DbSession
from app.integrations.celery.tasks.wellness_source_invalidation_delivery_task import (
    wake_wellness_source_invalidation_delivery,
)
from app.repositories.wellness_source_invalidation_outbox_repository import (
    WellnessSourceInvalidationOutboxRepository,
)
from app.repositories.wellness_source_invalidation_repository import (
    WellnessSourceInvalidationRepository,
)
from app.schemas.enums import ProviderName
from app.schemas.wellness_source_invalidation import (
    WellnessSourceDeletedCounts,
    WellnessSourceInvalidationData,
)
from app.services.wellness_source_invalidation_targets import (
    build_wellness_source_invalidation_delivery_targets,
)


@dataclass(frozen=True, slots=True)
class WellnessSourceInvalidationResult:
    receipt: WellnessSourceInvalidationData
    changed: bool
    deleted_event_records: int
    deleted_data_points: int
    deleted_health_scores: int

    @property
    def deleted_total(self) -> int:
        return self.deleted_event_records + self.deleted_data_points + self.deleted_health_scores


class WellnessSourceInvalidationService:
    def __init__(self) -> None:
        self.repository = WellnessSourceInvalidationRepository()
        self.delivery_repository = WellnessSourceInvalidationOutboxRepository()

    def is_tombstoned(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: str | ProviderName,
        resource_type: str,
        provider_resource_id: str,
    ) -> bool:
        return self.repository.is_tombstoned(
            db_session,
            user_id=user_id,
            provider=ProviderName(provider),
            resource_type=resource_type,
            provider_resource_id=provider_resource_id,
        )

    def invalidate(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: str | ProviderName,
        resource_type: str,
        provider_resource_id: str,
        invalidated_at: datetime | None = None,
    ) -> WellnessSourceInvalidationResult:
        """Atomically delete facts and persist their tombstone, then notify consumers."""
        provider_name = ProviderName(provider)
        occurred_at = invalidated_at or datetime.now(timezone.utc)
        if occurred_at.tzinfo is None:
            occurred_at = occurred_at.replace(tzinfo=timezone.utc)

        mutation = self.repository.invalidate_resource(
            db_session,
            user_id=user_id,
            provider=provider_name,
            resource_type=resource_type,
            provider_resource_id=provider_resource_id,
            invalidated_at=occurred_at,
        )
        persisted = mutation.receipt
        receipt = WellnessSourceInvalidationData(
            receipt_id=persisted.id,
            revision=persisted.revision,
            resource_type=persisted.resource_type,
            provider_resource_id=persisted.provider_resource_id,
            invalidated_at=persisted.invalidated_at,
            affected_start=persisted.affected_start,
            affected_end=persisted.affected_end,
            deleted=WellnessSourceDeletedCounts(
                event_records=persisted.deleted_event_records,
                data_points=persisted.deleted_data_points,
                health_scores=persisted.deleted_health_scores,
            ),
        )

        if mutation.changed:
            available_at = datetime.now(timezone.utc)
            for target in build_wellness_source_invalidation_delivery_targets(
                user_id=user_id,
                provider=provider_name,
                resource_type=resource_type,
                receipt=receipt,
                mutation=mutation,
            ):
                self.delivery_repository.enqueue(
                    db_session,
                    receipt_id=receipt.receipt_id,
                    revision=receipt.revision,
                    event_type=target.event_type,
                    target_discriminator=target.discriminator,
                    delivery_idempotency_key=target.delivery_idempotency_key,
                    payload=target.payload,
                    available_at=available_at,
                    resolution_error=target.resolution_error,
                )

        db_session.commit()
        if mutation.changed:
            wake_wellness_source_invalidation_delivery()

        return WellnessSourceInvalidationResult(
            receipt=receipt,
            changed=mutation.changed,
            deleted_event_records=mutation.deleted_event_records,
            deleted_data_points=mutation.deleted_data_points,
            deleted_health_scores=mutation.deleted_health_scores,
        )


wellness_source_invalidation_service = WellnessSourceInvalidationService()

__all__ = [
    "WellnessSourceInvalidationResult",
    "WellnessSourceInvalidationService",
    "wellness_source_invalidation_service",
]
