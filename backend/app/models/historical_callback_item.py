"""Per-input canonical-or-dropped evidence for a historical provider callback."""

from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Integer, String, UniqueConstraint
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import PrimaryKey


class HistoricalCallbackItem(BaseDbModel):
    __tablename__ = "historical_callback_item"
    __table_args__ = (
        CheckConstraint("original_index >= 0", name="ck_historical_callback_item_index"),
        CheckConstraint(
            "disposition IN ('pending', 'canonicalized', 'dropped')",
            name="ck_historical_callback_item_disposition",
        ),
        CheckConstraint(
            "drop_reason IS NULL OR drop_reason IN ('validation_error', 'unsupported_type', "
            "'missing_identity', 'not_materialized', 'duplicate', 'outside_window', "
            "'provider_limited', 'account_deleted')",
            name="ck_historical_callback_item_drop_reason",
        ),
        CheckConstraint(
            "(disposition = 'dropped' AND drop_reason IS NOT NULL) OR "
            "(disposition <> 'dropped' AND drop_reason IS NULL)",
            name="ck_historical_callback_item_drop_reason_required",
        ),
        UniqueConstraint("callback_receipt_id", "item_key", name="uq_historical_callback_item_key"),
        UniqueConstraint(
            "callback_receipt_id",
            "request_type",
            "original_index",
            name="uq_historical_callback_item_index",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    callback_receipt_id: Mapped[UUID] = mapped_column(
        ForeignKey("historical_callback_receipt.id", ondelete="CASCADE"), index=True
    )
    request_type: Mapped[str] = mapped_column(String(64))
    original_index: Mapped[int] = mapped_column(Integer)
    item_key: Mapped[str] = mapped_column(String(160))
    provider_item_id: Mapped[str | None] = mapped_column(String(200))
    original_payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    disposition: Mapped[str] = mapped_column(String(32))
    drop_reason: Mapped[str | None] = mapped_column(String(64))
    drop_detail: Mapped[str | None] = mapped_column(String(500))
    canonical_workout_ids: Mapped[list[str]] = mapped_column(JSONB)
    canonical_metric_ids: Mapped[list[str]] = mapped_column(JSONB)
    canonical_sleep_ids: Mapped[list[str]] = mapped_column(JSONB)
    normalized_values: Mapped[dict[str, Any]] = mapped_column(JSONB)
