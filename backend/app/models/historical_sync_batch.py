"""Durable accepted work and receipt for one historical sync batch."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import PrimaryKey


class HistoricalSyncBatch(BaseDbModel):
    __tablename__ = "historical_sync_batch"
    __table_args__ = (
        CheckConstraint("source_to > source_from", name="ck_historical_sync_batch_range"),
        CheckConstraint(
            "accepted_items >= 0 AND persisted_items >= 0 AND materialized_items >= 0 AND rejected_items >= 0",
            name="ck_historical_sync_batch_counts",
        ),
        CheckConstraint(
            "materialized_items <= persisted_items AND persisted_items <= accepted_items "
            "AND rejected_items <= accepted_items",
            name="ck_historical_sync_batch_count_order",
        ),
        CheckConstraint(
            "state IN ('accepted', 'processing', 'persisted', 'failed', 'dead_letter')",
            name="ck_historical_sync_batch_state",
        ),
        UniqueConstraint("session_id", "ordinal", name="uq_historical_sync_batch_ordinal"),
        UniqueConstraint("session_id", "idempotency_key", name="uq_historical_sync_batch_idempotency"),
        Index(
            "ix_historical_sync_batch_worker",
            "state",
            "priority",
            "available_at",
            postgresql_where=text("state IN ('accepted', 'processing')"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    session_id: Mapped[UUID] = mapped_column(
        ForeignKey("historical_sync_session.id", ondelete="CASCADE"), index=True
    )
    idempotency_key: Mapped[str] = mapped_column(String(100))
    ordinal: Mapped[int] = mapped_column(Integer)
    priority: Mapped[int] = mapped_column(Integer)
    source_from: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    source_to: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    payload_checksum: Mapped[str] = mapped_column(String(64))
    task_id: Mapped[str] = mapped_column(String(100), unique=True)
    receipt_session_revision: Mapped[int] = mapped_column(Integer)
    state: Mapped[str] = mapped_column(String(32))
    accepted_items: Mapped[int] = mapped_column(Integer)
    persisted_items: Mapped[int] = mapped_column(Integer)
    materialized_items: Mapped[int] = mapped_column(Integer)
    rejected_items: Mapped[int] = mapped_column(Integer)
    coverage_proven: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    attempt_count: Mapped[int] = mapped_column(Integer)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    accepted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    persisted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    circle_acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    circle_covered_from: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    circle_covered_through: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_code: Mapped[str | None] = mapped_column(String(64))
