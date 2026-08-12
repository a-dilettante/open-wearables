"""Immutable callback receipt used to replay cloud historical materialization."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, ForeignKey, Index, Integer, String, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import FKUser, PrimaryKey


class HistoricalCallbackReceipt(BaseDbModel):
    __tablename__ = "historical_callback_receipt"
    __table_args__ = (
        CheckConstraint("attempt_count >= 0", name="ck_historical_callback_receipt_attempt_count"),
        CheckConstraint(
            "state IN ('received', 'processing', 'materialized', 'failed', 'dead_letter', 'ignored')",
            name="ck_historical_callback_receipt_state",
        ),
        UniqueConstraint(
            "provider_request_id",
            "callback_identity",
            name="uq_historical_callback_receipt_identity",
        ),
        Index(
            "ix_historical_callback_receipt_worker",
            "state",
            "available_at",
            postgresql_where=text("state IN ('received', 'processing')"),
        ),
        Index("ix_historical_callback_receipt_request", "provider_request_id", "received_at"),
    )

    id: Mapped[PrimaryKey[UUID]]
    provider_request_id: Mapped[UUID] = mapped_column(
        ForeignKey("historical_provider_request.id", ondelete="CASCADE"), index=True
    )
    user_id: Mapped[FKUser]
    provider: Mapped[str] = mapped_column(String(32))
    provider_user_id: Mapped[str] = mapped_column(String(255))
    request_type: Mapped[str] = mapped_column(String(64))
    callback_identity: Mapped[str] = mapped_column(String(200))
    payload_checksum: Mapped[str] = mapped_column(String(64))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    state: Mapped[str] = mapped_column(String(32))
    attempt_count: Mapped[int] = mapped_column(Integer)
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_code: Mapped[str | None] = mapped_column(String(64))
