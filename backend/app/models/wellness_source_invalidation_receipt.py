"""Durable tombstones for provider-resource invalidations."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import Index, UniqueConstraint
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import FKUser, PrimaryKey, str_64, str_255
from app.schemas.enums import ProviderName


class WellnessSourceInvalidationReceipt(BaseDbModel):
    """One durable tombstone for a provider resource.

    The provider object can have produced an event, physiological samples, and
    contextual scores. This receipt survives their deletion and prevents a late
    poll or webhook replay from restoring facts the provider revoked.
    """

    __tablename__ = "wellness_source_invalidation_receipt"
    __table_args__ = (
        UniqueConstraint(
            "user_id",
            "provider",
            "resource_type",
            "provider_resource_id",
            name="uq_wellness_source_invalidation_resource",
        ),
        Index(
            "ix_wellness_source_invalidation_user_provider_time",
            "user_id",
            "provider",
            "invalidated_at",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    user_id: Mapped[FKUser]
    provider: Mapped[ProviderName]
    resource_type: Mapped[str_64]
    provider_resource_id: Mapped[str_255]

    invalidated_at: Mapped[datetime]
    # Half-open range [affected_start, affected_end). Null means the object was
    # already absent locally and OW cannot safely invent its historical range.
    affected_start: Mapped[datetime | None]
    affected_end: Mapped[datetime | None]

    deleted_event_records: Mapped[int]
    deleted_data_points: Mapped[int]
    deleted_health_scores: Mapped[int]
    revision: Mapped[int]


__all__ = ["WellnessSourceInvalidationReceipt"]
