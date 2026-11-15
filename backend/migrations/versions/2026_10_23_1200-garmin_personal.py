"""Owner-only Garmin Personal ingestion. Revision garmin_personal."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "garmin_personal"
down_revision = "ow_0_10_0_fork_merge"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("user_connection", sa.Column("auth_mode", sa.Text(), nullable=False, server_default="oauth"))
    op.create_table(
        "garmin_personal_record",
        sa.Column("id", sa.UUID(), primary_key=True),
        sa.Column("user_id", sa.UUID(), sa.ForeignKey("user.id", ondelete="CASCADE"), nullable=False),
        sa.Column("endpoint", sa.String(64), nullable=False),
        sa.Column("request_key", sa.String(255), nullable=False),
        sa.Column("resource_key", sa.String(255), nullable=False),
        sa.Column("activity_id", sa.BigInteger()),
        sa.Column("item_index", sa.Integer(), nullable=False),
        sa.Column("observed_date", sa.Date(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column("binary_payload", sa.LargeBinary()),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("user_id", "endpoint", "resource_key", name="uq_garmin_personal_response"),
    )
    op.create_index(
        "ix_garmin_personal_record_owner_date", "garmin_personal_record", ["user_id", "endpoint", "observed_date"]
    )
    op.create_index(
        "ix_garmin_personal_activity_cursor", "garmin_personal_record", ["user_id", "endpoint", "activity_id"]
    )
    op.create_table(
        "garmin_personal_checkpoint",
        sa.Column("user_id", sa.UUID(), sa.ForeignKey("user.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("endpoint", sa.String(64), primary_key=True),
        sa.Column("lane", sa.String(32), primary_key=True),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("next_date", sa.Date()),
        sa.Column("end_date", sa.Date(), nullable=False),
        sa.Column("cursor", sa.String(255)),
        sa.Column("error_code", sa.String(64)),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("lane IN ('historical', 'live')", name="ck_garmin_personal_lane"),
        sa.CheckConstraint(
            "status IN ('pending', 'running', 'complete', 'failed', 'unavailable')", name="ck_garmin_personal_status"
        ),
    )

    op.create_table(
        "garmin_personal_outcome",
        sa.Column("user_id", sa.UUID(), sa.ForeignKey("user.id", ondelete="CASCADE"), primary_key=True),
        sa.Column("endpoint", sa.String(64), primary_key=True),
        sa.Column("lane", sa.String(32), primary_key=True),
        sa.Column("request_key", sa.String(255), primary_key=True),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("start_date", sa.Date()),
        sa.Column("end_date", sa.Date()),
        sa.Column("error_code", sa.String(64)),
        sa.Column("record_count", sa.Integer(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("garmin_personal_outcome")
    op.drop_table("garmin_personal_checkpoint")
    op.drop_table("garmin_personal_record")
    op.drop_column("user_connection", "auth_mode")
