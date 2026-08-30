"""Transactional provider-resource deletion and invalidation receipts."""

from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

from app.database import DbSession
from app.repositories.wellness_source_invalidation_repository import (
    WellnessSourceInvalidationRepository,
)
from app.schemas.enums import ProviderName
from app.schemas.webhooks import WellnessSourceDeletedCounts, WellnessSourceInvalidationWebhookData
from app.services.outgoing_webhooks.events import on_wellness_source_invalidated


@dataclass(frozen=True, slots=True)
class WellnessSourceInvalidationResult:
    receipt: WellnessSourceInvalidationWebhookData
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
        receipt = WellnessSourceInvalidationWebhookData(
            receipt_id=persisted.id,
            revision=persisted.revision,
            user_id=persisted.user_id,
            provider=ProviderName(persisted.provider).value,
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

        db_session.commit()
        if mutation.changed:
            on_wellness_source_invalidated(receipt)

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
