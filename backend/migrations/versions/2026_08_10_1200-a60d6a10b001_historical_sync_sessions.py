"""durable historical sync sessions and batches

Revision ID: a60d6a10b001
Revises: b2c3d4e5f6a1
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "a60d6a10b001"
down_revision: Union[str, None] = "b2c3d4e5f6a1"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "historical_sync_session",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("source_installation_id", sa.String(length=100), nullable=False),
        sa.Column("request_id", sa.String(length=100), nullable=False),
        sa.Column("scope_id", sa.String(length=64), nullable=True),
        sa.Column(
            "requested_type_manifest",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("sdk_version", sa.String(length=64), nullable=True),
        sa.Column("platform_version", sa.String(length=64), nullable=True),
        sa.Column(
            "type_outcomes",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "checkpoints",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column("coverage_proven", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("pass_kind", sa.String(length=32), nullable=False),
        sa.Column("overlap_mode", sa.String(length=32), nullable=False),
        sa.Column("predecessor_session_id", sa.UUID(), nullable=True),
        sa.Column("priority", sa.Integer(), nullable=False),
        sa.Column("idempotency_key", sa.String(length=100), nullable=False),
        sa.Column("requested_from", sa.DateTime(timezone=True), nullable=False),
        sa.Column("requested_to", sa.DateTime(timezone=True), nullable=False),
        sa.Column("provider_available_from", sa.DateTime(timezone=True), nullable=True),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("reported_terminal_state", sa.String(length=32), nullable=True),
        sa.Column("discovered_items", sa.Integer(), nullable=True),
        sa.Column("discovery_complete", sa.Boolean(), nullable=False),
        sa.Column("final_batch_ordinal", sa.Integer(), nullable=True),
        sa.Column("accepted_items", sa.Integer(), nullable=False),
        sa.Column("persisted_items", sa.Integer(), nullable=False),
        sa.Column("materialized_items", sa.Integer(), nullable=False),
        sa.Column("rejected_items", sa.Integer(), nullable=False),
        sa.Column("covered_from", sa.DateTime(timezone=True), nullable=True),
        sa.Column("covered_through", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_batch_ordinal", sa.Integer(), nullable=True),
        sa.Column("started_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("terminal_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("requested_to > requested_from", name="ck_historical_sync_session_range"),
        sa.CheckConstraint("revision > 0", name="ck_historical_sync_session_revision"),
        sa.CheckConstraint(
            "accepted_items >= 0 AND persisted_items >= 0 AND materialized_items >= 0 AND rejected_items >= 0",
            name="ck_historical_sync_session_counts",
        ),
        sa.CheckConstraint(
            "materialized_items <= persisted_items AND persisted_items <= accepted_items "
            "AND rejected_items <= accepted_items",
            name="ck_historical_sync_session_count_order",
        ),
        sa.CheckConstraint(
            "state IN ('accepted', 'processing', 'persisted', 'failed', 'complete', 'empty', 'capped', "
            "'cancelled', 'paused', 'expired')",
            name="ck_historical_sync_session_state",
        ),
        sa.CheckConstraint(
            "reported_terminal_state IS NULL OR reported_terminal_state IN ('empty', 'capped')",
            name="ck_historical_sync_session_reported_terminal_state",
        ),
        sa.ForeignKeyConstraint(["user_id"], ["user.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["predecessor_session_id"], ["historical_sync_session.id"], ondelete="SET NULL"
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "user_id",
            "provider",
            "source_installation_id",
            "idempotency_key",
            name="uq_historical_sync_session_idempotency",
        ),
    )
    op.create_index(
        "ix_historical_sync_session_user_provider_updated",
        "historical_sync_session",
        ["user_id", "provider", "updated_at"],
    )
    op.create_index(
        "uq_historical_sync_session_active_range",
        "historical_sync_session",
        ["user_id", "provider", "source_installation_id", "requested_from", "requested_to"],
        unique=True,
        postgresql_where=sa.text("state IN ('accepted', 'processing', 'persisted', 'paused')"),
    )

    op.create_table(
        "historical_sync_batch",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("session_id", sa.UUID(), nullable=False),
        sa.Column("idempotency_key", sa.String(length=100), nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.Column("priority", sa.Integer(), nullable=False),
        sa.Column("source_from", sa.DateTime(timezone=True), nullable=False),
        sa.Column("source_to", sa.DateTime(timezone=True), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("payload_checksum", sa.String(length=64), nullable=False),
        sa.Column("task_id", sa.String(length=100), nullable=False),
        sa.Column("receipt_session_revision", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("accepted_items", sa.Integer(), nullable=False),
        sa.Column("persisted_items", sa.Integer(), nullable=False),
        sa.Column("materialized_items", sa.Integer(), nullable=False),
        sa.Column("rejected_items", sa.Integer(), nullable=False),
        sa.Column("coverage_proven", sa.Boolean(), server_default=sa.text("false"), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("accepted_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("persisted_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("circle_acknowledged_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("circle_covered_from", sa.DateTime(timezone=True), nullable=True),
        sa.Column("circle_covered_through", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("source_to > source_from", name="ck_historical_sync_batch_range"),
        sa.CheckConstraint(
            "accepted_items >= 0 AND persisted_items >= 0 AND materialized_items >= 0 AND rejected_items >= 0",
            name="ck_historical_sync_batch_counts",
        ),
        sa.CheckConstraint(
            "materialized_items <= persisted_items AND persisted_items <= accepted_items "
            "AND rejected_items <= accepted_items",
            name="ck_historical_sync_batch_count_order",
        ),
        sa.CheckConstraint(
            "state IN ('accepted', 'processing', 'persisted', 'failed', 'dead_letter')",
            name="ck_historical_sync_batch_state",
        ),
        sa.ForeignKeyConstraint(["session_id"], ["historical_sync_session.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("task_id"),
        sa.UniqueConstraint("session_id", "idempotency_key", name="uq_historical_sync_batch_idempotency"),
        sa.UniqueConstraint("session_id", "ordinal", name="uq_historical_sync_batch_ordinal"),
    )
    op.create_index("ix_historical_sync_batch_session_id", "historical_sync_batch", ["session_id"])
    op.create_index(
        "ix_historical_sync_batch_worker",
        "historical_sync_batch",
        ["state", "priority", "available_at"],
        postgresql_where=sa.text("state IN ('accepted', 'processing')"),
    )

    op.create_table(
        "historical_sync_outbox",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("session_id", sa.UUID(), nullable=False),
        sa.Column("batch_id", sa.UUID(), nullable=True),
        sa.Column("delivery_kind", sa.String(length=32), nullable=False),
        sa.Column("delivery_idempotency_key", sa.String(length=160), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint(
            "state IN ('pending', 'delivering', 'delivered', 'dead_letter')",
            name="ck_historical_sync_outbox_state",
        ),
        sa.CheckConstraint(
            "delivery_kind IN ('batch_materialization', 'session_outcome')",
            name="ck_historical_sync_outbox_kind",
        ),
        sa.CheckConstraint(
            "(delivery_kind = 'batch_materialization' AND batch_id IS NOT NULL) OR "
            "(delivery_kind = 'session_outcome' AND batch_id IS NULL)",
            name="ck_historical_sync_outbox_target",
        ),
        sa.ForeignKeyConstraint(["session_id"], ["historical_sync_session.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["batch_id"], ["historical_sync_batch.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("batch_id", name="uq_historical_sync_outbox_batch"),
        sa.UniqueConstraint(
            "delivery_idempotency_key", name="uq_historical_sync_outbox_idempotency"
        ),
    )
    op.create_index("ix_historical_sync_outbox_session_id", "historical_sync_outbox", ["session_id"])
    op.create_index(
        "ix_historical_sync_outbox_delivery",
        "historical_sync_outbox",
        ["state", "available_at"],
        postgresql_where=sa.text("state IN ('pending', 'delivering')"),
    )


def downgrade() -> None:
    op.drop_index("ix_historical_sync_outbox_delivery", table_name="historical_sync_outbox")
    op.drop_index("ix_historical_sync_outbox_session_id", table_name="historical_sync_outbox")
    op.drop_table("historical_sync_outbox")
    op.drop_index("ix_historical_sync_batch_worker", table_name="historical_sync_batch")
    op.drop_index("ix_historical_sync_batch_session_id", table_name="historical_sync_batch")
    op.drop_table("historical_sync_batch")
    op.drop_index("ix_historical_sync_session_user_provider_updated", table_name="historical_sync_session")
    op.drop_index("uq_historical_sync_session_active_range", table_name="historical_sync_session")
    op.drop_table("historical_sync_session")
