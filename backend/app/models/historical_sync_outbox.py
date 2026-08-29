"""Durable delivery state for canonical historical materializations."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, String, UniqueConstraint, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import PrimaryKey


class HistoricalSyncOutbox(BaseDbModel):
    __tablename__ = "historical_sync_outbox"
    __table_args__ = (
        CheckConstraint(
            "state IN ('pending', 'delivering', 'delivered', 'dead_letter')",
            name="ck_historical_sync_outbox_state",
        ),
        CheckConstraint(
            "delivery_kind IN ('batch_materialization', 'session_outcome')",
            name="ck_historical_sync_outbox_kind",
        ),
        CheckConstraint(
            "(delivery_kind = 'batch_materialization' AND batch_id IS NOT NULL) OR "
            "(delivery_kind = 'session_outcome' AND batch_id IS NULL)",
            name="ck_historical_sync_outbox_target",
        ),
        UniqueConstraint("batch_id", name="uq_historical_sync_outbox_batch"),
        UniqueConstraint("delivery_idempotency_key", name="uq_historical_sync_outbox_idempotency"),
        Index(
            "ix_historical_sync_outbox_delivery",
            "state",
            "available_at",
            postgresql_where=text("state IN ('pending', 'delivering')"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("historical_sync_session.id", ondelete="CASCADE"), index=True
    )
    batch_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("historical_sync_batch.id", ondelete="CASCADE")
    )
    delivery_kind: Mapped[str] = mapped_column(String(32))
    delivery_idempotency_key: Mapped[str] = mapped_column(String(160))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    state: Mapped[str] = mapped_column(String(32))
    attempt_count: Mapped[int] = mapped_column(Integer)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_code: Mapped[str | None] = mapped_column(String(64))
