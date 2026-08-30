"""Durable delivery state for wellness-source invalidation revisions."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Index, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import PrimaryKey, str_32, str_64, str_100, str_255


class WellnessSourceInvalidationOutbox(BaseDbModel):
    """One immutable existing-event delivery target for a tombstone revision."""

    __tablename__ = "wellness_source_invalidation_outbox"
    __table_args__ = (
        CheckConstraint(
            "state IN ('pending', 'delivering', 'delivered')",
            name="ck_wellness_source_invalidation_outbox_state",
        ),
        CheckConstraint("revision >= 1", name="ck_wellness_source_invalidation_outbox_revision"),
        CheckConstraint("attempt_count >= 0", name="ck_wellness_source_invalidation_outbox_attempt_count"),
        CheckConstraint(
            "(state = 'pending' AND lease_token IS NULL AND lease_expires_at IS NULL AND delivered_at IS NULL) OR "
            "(state = 'delivering' AND destination_application_id IS NOT NULL "
            "AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL "
            "AND delivered_at IS NULL) OR "
            "(state = 'delivered' AND destination_application_id IS NOT NULL "
            "AND lease_token IS NULL AND lease_expires_at IS NULL "
            "AND delivered_at IS NOT NULL)",
            name="ck_wellness_source_invalidation_outbox_state_fields",
        ),
        CheckConstraint(
            "jsonb_typeof(payload) = 'object'",
            name="ck_wellness_source_invalidation_outbox_payload_object",
        ),
        CheckConstraint(
            "available_at >= created_at AND "
            "(lease_expires_at IS NULL OR lease_expires_at > available_at) AND "
            "(delivered_at IS NULL OR delivered_at >= created_at)",
            name="ck_wellness_source_invalidation_outbox_time_order",
        ),
        CheckConstraint(
            "(event_type IS NOT NULL AND resolution_error IS NULL) OR "
            "(event_type IS NULL AND resolution_error IS NOT NULL "
            "AND state = 'pending' AND destination_application_id IS NULL)",
            name="ck_wellness_source_invalidation_outbox_target_resolution",
        ),
        UniqueConstraint(
            "receipt_id",
            "revision",
            "target_discriminator",
            name="uq_wellness_source_invalidation_outbox_target",
        ),
        UniqueConstraint(
            "delivery_idempotency_key",
            name="uq_wellness_source_invalidation_outbox_idempotency",
        ),
        Index(
            "ix_wellness_source_invalidation_outbox_delivery",
            "state",
            "available_at",
            postgresql_where=text("event_type IS NOT NULL AND state IN ('pending', 'delivering')"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    receipt_id: Mapped[UUID] = mapped_column(ForeignKey("wellness_source_invalidation_receipt.id", ondelete="CASCADE"))
    revision: Mapped[int]
    event_type: Mapped[str_100 | None]
    target_discriminator: Mapped[str_255]
    delivery_idempotency_key: Mapped[str_255]
    destination_application_id: Mapped[str_255 | None]
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    state: Mapped[str_32]
    attempt_count: Mapped[int]
    available_at: Mapped[datetime]
    lease_expires_at: Mapped[datetime | None]
    lease_token: Mapped[UUID | None]
    delivered_at: Mapped[datetime | None]
    error_code: Mapped[str_64 | None]
    resolution_error: Mapped[str_64 | None]


__all__ = ["WellnessSourceInvalidationOutbox"]
