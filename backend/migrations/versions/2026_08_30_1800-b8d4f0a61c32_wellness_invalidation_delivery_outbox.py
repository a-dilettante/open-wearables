"""add durable wellness invalidation delivery state

Revision ID: b8d4f0a61c32
Revises: c7a9e1f24b60
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "b8d4f0a61c32"
down_revision: Union[str, None] = "c7a9e1f24b60"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLE = "wellness_source_invalidation_outbox"


def upgrade() -> None:
    op.create_table(
        "whoop_recovery_resource_alias",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("recovery_webhook_resource_id", sa.String(length=255), nullable=False),
        sa.Column("cycle_id", sa.String(length=255), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["user_id"], ["user.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "user_id",
            "recovery_webhook_resource_id",
            name="uq_whoop_recovery_resource_alias_webhook",
        ),
    )
    op.create_index(
        "ix_whoop_recovery_resource_alias_cycle",
        "whoop_recovery_resource_alias",
        ["user_id", "cycle_id"],
    )

    op.create_table(
        _TABLE,
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("receipt_id", sa.UUID(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("event_type", sa.String(length=100), nullable=True),
        sa.Column("target_discriminator", sa.String(length=255), nullable=False),
        sa.Column("delivery_idempotency_key", sa.String(length=255), nullable=False),
        sa.Column("destination_application_id", sa.String(length=255), nullable=True),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_token", sa.UUID(), nullable=True),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("resolution_error", sa.String(length=64), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint(
            "state IN ('pending', 'delivering', 'delivered')",
            name="ck_wellness_source_invalidation_outbox_state",
        ),
        sa.CheckConstraint(
            "revision >= 1",
            name="ck_wellness_source_invalidation_outbox_revision",
        ),
        sa.CheckConstraint(
            "attempt_count >= 0",
            name="ck_wellness_source_invalidation_outbox_attempt_count",
        ),
        sa.CheckConstraint(
            "(state = 'pending' AND lease_token IS NULL AND lease_expires_at IS NULL AND delivered_at IS NULL) OR "
            "(state = 'delivering' AND destination_application_id IS NOT NULL "
            "AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL AND delivered_at IS NULL) OR "
            "(state = 'delivered' AND destination_application_id IS NOT NULL "
            "AND lease_token IS NULL AND lease_expires_at IS NULL AND delivered_at IS NOT NULL)",
            name="ck_wellness_source_invalidation_outbox_state_fields",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(payload) = 'object'",
            name="ck_wellness_source_invalidation_outbox_payload_object",
        ),
        sa.CheckConstraint(
            "available_at >= created_at AND "
            "(lease_expires_at IS NULL OR lease_expires_at > available_at) AND "
            "(delivered_at IS NULL OR delivered_at >= created_at)",
            name="ck_wellness_source_invalidation_outbox_time_order",
        ),
        sa.CheckConstraint(
            "(event_type IS NOT NULL AND resolution_error IS NULL) OR "
            "(event_type IS NULL AND resolution_error IS NOT NULL "
            "AND state = 'pending' AND destination_application_id IS NULL)",
            name="ck_wellness_source_invalidation_outbox_target_resolution",
        ),
        sa.ForeignKeyConstraint(
            ["receipt_id"],
            ["wellness_source_invalidation_receipt.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "receipt_id",
            "revision",
            "target_discriminator",
            name="uq_wellness_source_invalidation_outbox_target",
        ),
        sa.UniqueConstraint(
            "delivery_idempotency_key",
            name="uq_wellness_source_invalidation_outbox_idempotency",
        ),
    )
    op.create_index(
        "ix_wellness_source_invalidation_outbox_delivery",
        _TABLE,
        ["state", "available_at"],
        postgresql_where=sa.text("event_type IS NOT NULL AND state IN ('pending', 'delivering')"),
    )


def downgrade() -> None:
    op.drop_index("ix_wellness_source_invalidation_outbox_delivery", table_name=_TABLE)
    op.drop_table(_TABLE)
    op.drop_index(
        "ix_whoop_recovery_resource_alias_cycle",
        table_name="whoop_recovery_resource_alias",
    )
    op.drop_table("whoop_recovery_resource_alias")
