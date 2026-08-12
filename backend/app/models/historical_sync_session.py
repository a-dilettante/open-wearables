"""Database source of truth for one requested historical synchronization range."""

from datetime import datetime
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
from app.mappings import FKUser, PrimaryKey


class HistoricalSyncSession(BaseDbModel):
    __tablename__ = "historical_sync_session"
    __table_args__ = (
        CheckConstraint("requested_to > requested_from", name="ck_historical_sync_session_range"),
        CheckConstraint("revision > 0", name="ck_historical_sync_session_revision"),
        CheckConstraint(
            "accepted_items >= 0 AND persisted_items >= 0 AND materialized_items >= 0 AND rejected_items >= 0",
            name="ck_historical_sync_session_counts",
        ),
        CheckConstraint(
            "materialized_items <= persisted_items AND persisted_items <= accepted_items "
            "AND rejected_items <= accepted_items",
            name="ck_historical_sync_session_count_order",
        ),
        CheckConstraint(
            "state IN ('accepted', 'processing', 'persisted', 'failed', 'complete', 'empty', 'capped', "
            "'cancelled', 'paused', 'expired')",
            name="ck_historical_sync_session_state",
        ),
        CheckConstraint(
            "reported_terminal_state IS NULL OR reported_terminal_state IN ('empty', 'capped')",
            name="ck_historical_sync_session_reported_terminal_state",
        ),
        UniqueConstraint(
            "user_id",
            "provider",
            "source_installation_id",
            "idempotency_key",
            name="uq_historical_sync_session_idempotency",
        ),
        Index(
            "uq_historical_sync_session_active_range",
            "user_id",
            "provider",
            "source_installation_id",
            "requested_from",
            "requested_to",
            unique=True,
            postgresql_where=text("state IN ('accepted', 'processing', 'persisted', 'paused')"),
        ),
        Index("ix_historical_sync_session_user_provider_updated", "user_id", "provider", "updated_at"),
    )

    id: Mapped[PrimaryKey[UUID]]
    user_id: Mapped[FKUser]
    provider: Mapped[str] = mapped_column(String(32))
    source_installation_id: Mapped[str] = mapped_column(String(100))
    request_id: Mapped[str] = mapped_column(String(100))
    scope_id: Mapped[str | None] = mapped_column(String(64))
    requested_type_manifest: Mapped[list[str]] = mapped_column(JSONB, default=list, server_default=text("'[]'::jsonb"))
    sdk_version: Mapped[str | None] = mapped_column(String(64))
    platform_version: Mapped[str | None] = mapped_column(String(64))
    type_outcomes: Mapped[list[dict[str, object]]] = mapped_column(
        JSONB, default=list, server_default=text("'[]'::jsonb")
    )
    checkpoints: Mapped[list[dict[str, object]]] = mapped_column(
        JSONB, default=list, server_default=text("'[]'::jsonb")
    )
    coverage_proven: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    pass_kind: Mapped[str] = mapped_column(String(32))
    overlap_mode: Mapped[str] = mapped_column(String(32))
    predecessor_session_id: Mapped[UUID | None] = mapped_column(
        ForeignKey("historical_sync_session.id", ondelete="SET NULL")
    )
    priority: Mapped[int] = mapped_column(Integer)
    idempotency_key: Mapped[str] = mapped_column(String(100))
    requested_from: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    requested_to: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    provider_available_from: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    state: Mapped[str] = mapped_column(String(32))
    reported_terminal_state: Mapped[str | None] = mapped_column(String(32))
    discovered_items: Mapped[int | None] = mapped_column(Integer)
    discovery_complete: Mapped[bool] = mapped_column(Boolean)
    final_batch_ordinal: Mapped[int | None] = mapped_column(Integer)
    accepted_items: Mapped[int] = mapped_column(Integer)
    persisted_items: Mapped[int] = mapped_column(Integer)
    materialized_items: Mapped[int] = mapped_column(Integer)
    rejected_items: Mapped[int] = mapped_column(Integer)
    covered_from: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    covered_through: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_batch_ordinal: Mapped[int | None] = mapped_column(Integer)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now()
    )
    terminal_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_code: Mapped[str | None] = mapped_column(String(64))
    revision: Mapped[int] = mapped_column(Integer)
