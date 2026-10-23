"""Add immutable Garmin recorder snapshots and paged structures.

Revision ID: garmin_recorder_generation
Revises: garmin_personal
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "garmin_recorder_generation"
down_revision = "garmin_personal"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "workout_recorder_snapshot",
        sa.Column("id", sa.UUID(), primary_key=True),
        sa.Column(
            "generation_id",
            sa.UUID(),
            sa.ForeignKey("workout_detail_generation.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("provider", sa.String(32), nullable=False),
        sa.Column("schema_version", sa.Integer(), nullable=False),
        sa.Column("source_revision", sa.String(255), nullable=False),
        sa.Column("source_connection_revision", sa.String(255), nullable=False),
        sa.Column("source_content_hash", sa.String(64), nullable=False),
        sa.Column("provider_resource_id", sa.String(255), nullable=False),
        sa.Column("source_activity_id", sa.String(255), nullable=False),
        sa.Column("aggregates", postgresql.JSONB(), nullable=False),
        sa.Column("manifest", postgresql.JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("generation_id", name="uq_workout_recorder_snapshot_generation"),
    )
    op.create_index(
        "ix_workout_recorder_snapshot_source", "workout_recorder_snapshot", ["provider", "source_activity_id"]
    )
    op.create_table(
        "workout_recorder_entry",
        sa.Column("id", sa.UUID(), primary_key=True),
        sa.Column(
            "generation_id",
            sa.UUID(),
            sa.ForeignKey("workout_detail_generation.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("section", sa.String(32), nullable=False),
        sa.Column("entry_index", sa.Integer(), nullable=False),
        sa.Column("data", postgresql.JSONB(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("generation_id", "position", name="uq_workout_recorder_entry_position"),
    )
    op.create_index(
        "ix_workout_recorder_entry_section", "workout_recorder_entry", ["generation_id", "section", "position"]
    )


def downgrade() -> None:
    op.drop_table("workout_recorder_entry")
    op.drop_table("workout_recorder_snapshot")
