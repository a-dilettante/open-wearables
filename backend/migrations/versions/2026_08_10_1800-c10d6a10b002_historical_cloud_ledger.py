"""durable cloud historical request and callback ledger

Revision ID: c10d6a10b002
Revises: a60d6a10b001
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "c10d6a10b002"
down_revision: Union[str, None] = "a60d6a10b001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "historical_provider_request",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("session_id", sa.UUID(), nullable=False),
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("provider_user_id", sa.String(length=255), nullable=False),
        sa.Column("request_type", sa.String(length=64), nullable=False),
        sa.Column("idempotency_key", sa.String(length=160), nullable=False),
        sa.Column("correlation_mode", sa.String(length=32), nullable=False),
        sa.Column("provider_request_id", sa.String(length=160), nullable=True),
        sa.Column("requested_from", sa.DateTime(timezone=True), nullable=False),
        sa.Column("requested_to", sa.DateTime(timezone=True), nullable=False),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("deadline_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("provider_accepted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("terminal_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("requested_to > requested_from", name="ck_historical_provider_request_range"),
        sa.CheckConstraint("attempt_count >= 0", name="ck_historical_provider_request_attempt_count"),
        sa.CheckConstraint(
            "correlation_mode IN ('provider_request_id', 'active_request')",
            name="ck_historical_provider_request_correlation_mode",
        ),
        sa.CheckConstraint(
            "state IN ('pending', 'provider_accepted', 'receiving', 'paused', 'completed', "
            "'partial', 'failed', 'cancelled', 'expired')",
            name="ck_historical_provider_request_state",
        ),
        sa.ForeignKeyConstraint(["session_id"], ["historical_sync_session.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["user_id"], ["user.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "user_id", "provider", "idempotency_key", name="uq_historical_provider_request_idempotency"
        ),
        sa.UniqueConstraint("provider", "provider_request_id", name="uq_historical_provider_request_provider_id"),
    )
    op.create_index("ix_historical_provider_request_session_id", "historical_provider_request", ["session_id"])
    op.create_index(
        "ix_historical_provider_request_session",
        "historical_provider_request",
        ["session_id", "created_at"],
    )
    op.create_index(
        "ix_historical_provider_request_deadline",
        "historical_provider_request",
        ["state", "deadline_at"],
    )
    op.create_index(
        "uq_historical_provider_request_active_type",
        "historical_provider_request",
        ["user_id", "provider", "provider_user_id", "request_type"],
        unique=True,
        postgresql_where=sa.text("state IN ('pending', 'provider_accepted', 'receiving', 'paused')"),
    )

    op.create_table(
        "historical_callback_receipt",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("provider_request_id", sa.UUID(), nullable=False),
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("provider_user_id", sa.String(length=255), nullable=False),
        sa.Column("request_type", sa.String(length=64), nullable=False),
        sa.Column("callback_identity", sa.String(length=200), nullable=False),
        sa.Column("payload_checksum", sa.String(length=64), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("processed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("attempt_count >= 0", name="ck_historical_callback_receipt_attempt_count"),
        sa.CheckConstraint(
            "state IN ('received', 'processing', 'materialized', 'failed', 'dead_letter', 'ignored')",
            name="ck_historical_callback_receipt_state",
        ),
        sa.ForeignKeyConstraint(["provider_request_id"], ["historical_provider_request.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["user_id"], ["user.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "provider_request_id",
            "callback_identity",
            name="uq_historical_callback_receipt_identity",
        ),
    )
    op.create_index(
        "ix_historical_callback_receipt_provider_request_id",
        "historical_callback_receipt",
        ["provider_request_id"],
    )
    op.create_index(
        "ix_historical_callback_receipt_request",
        "historical_callback_receipt",
        ["provider_request_id", "received_at"],
    )
    op.create_index(
        "ix_historical_callback_receipt_worker",
        "historical_callback_receipt",
        ["state", "available_at"],
        postgresql_where=sa.text("state IN ('received', 'processing')"),
    )

    op.create_table(
        "historical_callback_item",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("callback_receipt_id", sa.UUID(), nullable=False),
        sa.Column("request_type", sa.String(length=64), nullable=False),
        sa.Column("original_index", sa.Integer(), nullable=False),
        sa.Column("item_key", sa.String(length=160), nullable=False),
        sa.Column("provider_item_id", sa.String(length=200), nullable=True),
        sa.Column("original_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("disposition", sa.String(length=32), nullable=False),
        sa.Column("drop_reason", sa.String(length=64), nullable=True),
        sa.Column("drop_detail", sa.String(length=500), nullable=True),
        sa.Column("canonical_workout_ids", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("canonical_metric_ids", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("canonical_sleep_ids", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("normalized_values", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("original_index >= 0", name="ck_historical_callback_item_index"),
        sa.CheckConstraint(
            "disposition IN ('pending', 'canonicalized', 'dropped')",
            name="ck_historical_callback_item_disposition",
        ),
        sa.CheckConstraint(
            "drop_reason IS NULL OR drop_reason IN ('validation_error', 'unsupported_type', "
            "'missing_identity', 'not_materialized', 'duplicate', 'outside_window', "
            "'provider_limited', 'account_deleted')",
            name="ck_historical_callback_item_drop_reason",
        ),
        sa.CheckConstraint(
            "(disposition = 'dropped' AND drop_reason IS NOT NULL) OR "
            "(disposition <> 'dropped' AND drop_reason IS NULL)",
            name="ck_historical_callback_item_drop_reason_required",
        ),
        sa.ForeignKeyConstraint(["callback_receipt_id"], ["historical_callback_receipt.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("callback_receipt_id", "item_key", name="uq_historical_callback_item_key"),
        sa.UniqueConstraint(
            "callback_receipt_id",
            "request_type",
            "original_index",
            name="uq_historical_callback_item_index",
        ),
    )
    op.create_index(
        "ix_historical_callback_item_callback_receipt_id",
        "historical_callback_item",
        ["callback_receipt_id"],
    )


def downgrade() -> None:
    op.drop_index("ix_historical_callback_item_callback_receipt_id", table_name="historical_callback_item")
    op.drop_table("historical_callback_item")
    op.drop_index("ix_historical_callback_receipt_worker", table_name="historical_callback_receipt")
    op.drop_index("ix_historical_callback_receipt_request", table_name="historical_callback_receipt")
    op.drop_index("ix_historical_callback_receipt_provider_request_id", table_name="historical_callback_receipt")
    op.drop_table("historical_callback_receipt")
    op.drop_index("uq_historical_provider_request_active_type", table_name="historical_provider_request")
    op.drop_index("ix_historical_provider_request_deadline", table_name="historical_provider_request")
    op.drop_index("ix_historical_provider_request_session", table_name="historical_provider_request")
    op.drop_index("ix_historical_provider_request_session_id", table_name="historical_provider_request")
    op.drop_table("historical_provider_request")
