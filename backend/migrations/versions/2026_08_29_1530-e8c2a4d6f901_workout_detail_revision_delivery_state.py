"""add leased delivery state to workout-detail revision outbox

Revision ID: e8c2a4d6f901
Revises: f4b6d8e0a2c4
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "e8c2a4d6f901"
down_revision: Union[str, None] = "f4b6d8e0a2c4"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLE = "workout_detail_revision_outbox"


def upgrade() -> None:
    op.drop_index("ix_workout_detail_revision_outbox_undelivered", table_name=_TABLE)
    op.add_column(
        _TABLE,
        sa.Column("state", sa.String(length=32), server_default="pending", nullable=False),
    )
    op.add_column(
        _TABLE,
        sa.Column(
            "available_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
    )
    op.add_column(
        _TABLE,
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        _TABLE,
        sa.Column("error_code", sa.String(length=64), nullable=True),
    )
    # No relay writes state before this migration. Preserve any manually
    # acknowledged rows instead of scheduling an unnecessary duplicate.
    op.execute(sa.text("UPDATE workout_detail_revision_outbox SET state = 'delivered' WHERE delivered_at IS NOT NULL"))
    op.create_check_constraint(
        "ck_workout_detail_revision_outbox_state",
        _TABLE,
        "state IN ('pending', 'delivering', 'delivered', 'dead_letter')",
    )
    op.create_check_constraint(
        "ck_workout_detail_revision_outbox_event_type",
        _TABLE,
        "event_type IN ('published', 'deleted')",
    )
    op.create_index(
        "ix_workout_detail_revision_outbox_delivery",
        _TABLE,
        ["state", "available_at"],
        postgresql_where=sa.text("state IN ('pending', 'delivering')"),
    )
    op.create_index(
        "ix_workout_detail_revision_outbox_event_record_id",
        _TABLE,
        ["event_record_id"],
        postgresql_where=sa.text("event_record_id IS NOT NULL"),
    )
    op.create_index(
        "ix_workout_detail_revision_outbox_generation_id",
        _TABLE,
        ["generation_id"],
        postgresql_where=sa.text("generation_id IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_workout_detail_revision_outbox_generation_id", table_name=_TABLE)
    op.drop_index("ix_workout_detail_revision_outbox_event_record_id", table_name=_TABLE)
    op.drop_index("ix_workout_detail_revision_outbox_delivery", table_name=_TABLE)
    op.drop_constraint(
        "ck_workout_detail_revision_outbox_event_type",
        _TABLE,
        type_="check",
    )
    op.drop_constraint(
        "ck_workout_detail_revision_outbox_state",
        _TABLE,
        type_="check",
    )
    op.drop_column(_TABLE, "error_code")
    op.drop_column(_TABLE, "lease_expires_at")
    op.drop_column(_TABLE, "available_at")
    op.drop_column(_TABLE, "state")
    op.create_index(
        "ix_workout_detail_revision_outbox_undelivered",
        _TABLE,
        ["created_at"],
        postgresql_where=sa.text("delivered_at IS NULL"),
    )
