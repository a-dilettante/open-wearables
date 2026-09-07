"""Add retry scheduling to the workout-detail revision relay."""

import sqlalchemy as sa
from alembic import op

revision = "workout_detail_revision_relay"
down_revision = "a7c4e91b2f68"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "workout_detail_revision_outbox",
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )


def downgrade() -> None:
    op.drop_column("workout_detail_revision_outbox", "next_attempt_at")
