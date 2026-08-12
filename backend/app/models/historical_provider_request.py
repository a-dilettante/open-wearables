"""Durable provider-side request authority for cloud historical synchronization."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, String, UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import FKUser, PrimaryKey


class HistoricalProviderRequest(BaseDbModel):
    __tablename__ = "historical_provider_request"
    __table_args__ = (
        CheckConstraint("requested_to > requested_from", name="ck_historical_provider_request_range"),
        CheckConstraint("attempt_count >= 0", name="ck_historical_provider_request_attempt_count"),
        CheckConstraint(
            "correlation_mode IN ('provider_request_id', 'active_request')",
            name="ck_historical_provider_request_correlation_mode",
        ),
        CheckConstraint(
            "state IN ('pending', 'provider_accepted', 'receiving', 'paused', 'completed', "
            "'partial', 'failed', 'cancelled', 'expired')",
            name="ck_historical_provider_request_state",
        ),
        UniqueConstraint(
            "user_id",
            "provider",
            "idempotency_key",
            name="uq_historical_provider_request_idempotency",
        ),
        UniqueConstraint(
            "provider",
            "provider_request_id",
            name="uq_historical_provider_request_provider_id",
        ),
        Index(
            "uq_historical_provider_request_active_type",
            "user_id",
            "provider",
            "provider_user_id",
            "request_type",
            unique=True,
            postgresql_where=text("state IN ('pending', 'provider_accepted', 'receiving', 'paused')"),
        ),
        Index("ix_historical_provider_request_session", "session_id", "created_at"),
        Index("ix_historical_provider_request_deadline", "state", "deadline_at"),
    )

    id: Mapped[PrimaryKey[UUID]]
    session_id: Mapped[UUID] = mapped_column(ForeignKey("historical_sync_session.id", ondelete="CASCADE"), index=True)
    user_id: Mapped[FKUser]
    provider: Mapped[str] = mapped_column(String(32))
    provider_user_id: Mapped[str] = mapped_column(String(255))
    request_type: Mapped[str] = mapped_column(String(64))
    idempotency_key: Mapped[str] = mapped_column(String(160))
    correlation_mode: Mapped[str] = mapped_column(String(32))
    provider_request_id: Mapped[str | None] = mapped_column(String(160))
    requested_from: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    requested_to: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    state: Mapped[str] = mapped_column(String(32))
    attempt_count: Mapped[int] = mapped_column(Integer)
    deadline_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    provider_accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    terminal_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_code: Mapped[str | None] = mapped_column(String(64))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
