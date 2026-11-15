"""Store durable Strava fetch receipts and per-component generation expiry.

Receipt payload bytes expire independently. Workout-owned stream and route
manifests carry the same provider fetch epoch so reads and cleanup can enforce
their original deadline after a later component is refreshed.

Revision ID: strava_demand_refresh
Revises: ow_0_8_0_fork_merge
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "strava_demand_refresh"
down_revision: Union[str, None] = "ow_0_8_0_fork_merge"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "user_connection",
        sa.Column("authorization_version", sa.Integer(), server_default=sa.text("1"), nullable=False),
    )
    op.add_column("workout_stream_manifest", sa.Column("source_provider", sa.String(length=50), nullable=True))
    op.add_column("workout_stream_manifest", sa.Column("source_fetched_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("workout_stream_manifest", sa.Column("source_expires_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("workout_stream_manifest", sa.Column("source_refresh_id", sa.String(length=255), nullable=True))
    op.add_column(
        "workout_stream_manifest", sa.Column("source_connection_revision", sa.String(length=255), nullable=True)
    )
    op.create_check_constraint(
        "ck_workout_stream_manifest_expiry_evidence",
        "workout_stream_manifest",
        "source_expires_at IS NULL OR source_fetched_at IS NOT NULL",
    )
    op.create_check_constraint(
        "ck_workout_stream_manifest_retention",
        "workout_stream_manifest",
        "source_expires_at IS NULL OR (source_expires_at > source_fetched_at "
        "AND source_expires_at <= source_fetched_at + interval '7 days')",
    )
    op.create_check_constraint(
        "ck_workout_stream_manifest_strava_expiry_required",
        "workout_stream_manifest",
        "source_provider IS DISTINCT FROM 'strava' OR "
        "(source_fetched_at IS NOT NULL AND source_expires_at IS NOT NULL "
        "AND source_refresh_id IS NOT NULL AND source_connection_revision IS NOT NULL)",
    )
    op.create_index(
        "ix_workout_stream_manifest_source_expiry",
        "workout_stream_manifest",
        ["source_expires_at"],
        postgresql_where=sa.text("source_expires_at IS NOT NULL"),
    )

    op.add_column("workout_route_manifest", sa.Column("source_provider", sa.String(length=50), nullable=True))
    op.add_column("workout_route_manifest", sa.Column("source_fetched_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("workout_route_manifest", sa.Column("source_expires_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("workout_route_manifest", sa.Column("source_refresh_id", sa.String(length=255), nullable=True))
    op.add_column(
        "workout_route_manifest", sa.Column("source_connection_revision", sa.String(length=255), nullable=True)
    )
    op.create_check_constraint(
        "ck_workout_route_manifest_expiry_evidence",
        "workout_route_manifest",
        "source_expires_at IS NULL OR source_fetched_at IS NOT NULL",
    )
    op.create_check_constraint(
        "ck_workout_route_manifest_retention",
        "workout_route_manifest",
        "source_expires_at IS NULL OR (source_expires_at > source_fetched_at "
        "AND source_expires_at <= source_fetched_at + interval '7 days')",
    )
    op.create_check_constraint(
        "ck_workout_route_manifest_strava_expiry_required",
        "workout_route_manifest",
        "source_provider IS DISTINCT FROM 'strava' OR "
        "(source_fetched_at IS NOT NULL AND source_expires_at IS NOT NULL "
        "AND source_refresh_id IS NOT NULL AND source_connection_revision IS NOT NULL)",
    )
    op.create_index(
        "ix_workout_route_manifest_source_expiry",
        "workout_route_manifest",
        ["source_expires_at"],
        postgresql_where=sa.text("source_expires_at IS NOT NULL"),
    )

    op.create_table(
        "strava_activity_refresh",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("event_record_id", sa.UUID(), nullable=True),
        sa.Column("user_connection_id", sa.UUID(), nullable=True),
        sa.Column("provider_activity_id", sa.String(length=100), nullable=False),
        sa.Column("idempotency_key", sa.String(length=255), nullable=False),
        sa.Column("connection_revision", sa.String(length=255), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("requested_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_token", sa.UUID(), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("attempt_count", sa.Integer(), server_default=sa.text("1"), nullable=False),
        sa.Column("retry_after_s", sa.Integer(), nullable=True),
        sa.Column("reason_code", sa.String(length=100), nullable=True),
        sa.Column("detail_status", sa.String(length=32), nullable=False),
        sa.Column("detail_fetched_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("detail_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("detail_generation_id", sa.UUID(), nullable=True),
        sa.Column("detail_content_hash", sa.String(length=64), nullable=True),
        sa.Column("detail_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("streams_status", sa.String(length=32), nullable=False),
        sa.Column("streams_fetched_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("streams_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("streams_generation_id", sa.UUID(), nullable=True),
        sa.Column("streams_content_hash", sa.String(length=64), nullable=True),
        sa.Column("streams_payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'partial', 'failed', 'unavailable')",
            name="ck_strava_activity_refresh_status",
        ),
        sa.CheckConstraint("attempt_count > 0", name="ck_strava_activity_refresh_attempt_count"),
        sa.CheckConstraint(
            "detail_expires_at IS NULL OR detail_fetched_at IS NOT NULL",
            name="ck_strava_activity_refresh_detail_expiry_evidence",
        ),
        sa.CheckConstraint(
            "detail_status IN ('ready', 'empty', 'failed', 'unavailable')",
            name="ck_strava_activity_refresh_detail_status",
        ),
        sa.CheckConstraint(
            "detail_status NOT IN ('ready', 'empty') OR "
            "(detail_fetched_at IS NOT NULL AND detail_expires_at IS NOT NULL "
            "AND detail_expires_at > detail_fetched_at "
            "AND detail_expires_at <= detail_fetched_at + interval '7 days')",
            name="ck_strava_activity_refresh_detail_retention",
        ),
        sa.CheckConstraint(
            "detail_status IN ('ready', 'empty') OR detail_payload IS NULL",
            name="ck_strava_activity_refresh_detail_payload_status",
        ),
        sa.CheckConstraint(
            "detail_status <> 'ready' OR detail_payload IS NULL OR "
            "(detail_generation_id IS NOT NULL AND detail_content_hash IS NOT NULL)",
            name="ck_strava_activity_refresh_detail_payload_identity",
        ),
        sa.CheckConstraint(
            "streams_expires_at IS NULL OR streams_fetched_at IS NOT NULL",
            name="ck_strava_activity_refresh_streams_expiry_evidence",
        ),
        sa.CheckConstraint(
            "streams_status IN ('ready', 'empty', 'failed', 'unavailable')",
            name="ck_strava_activity_refresh_streams_status",
        ),
        sa.CheckConstraint(
            "streams_status NOT IN ('ready', 'empty') OR "
            "(streams_fetched_at IS NOT NULL AND streams_expires_at IS NOT NULL "
            "AND streams_expires_at > streams_fetched_at "
            "AND streams_expires_at <= streams_fetched_at + interval '7 days')",
            name="ck_strava_activity_refresh_streams_retention",
        ),
        sa.CheckConstraint(
            "streams_status IN ('ready', 'empty') OR streams_payload IS NULL",
            name="ck_strava_activity_refresh_streams_payload_status",
        ),
        sa.CheckConstraint(
            "streams_status <> 'ready' OR streams_payload IS NULL OR "
            "(streams_generation_id IS NOT NULL AND streams_content_hash IS NOT NULL)",
            name="ck_strava_activity_refresh_streams_payload_identity",
        ),
        sa.CheckConstraint(
            "(status = 'running' AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL "
            "AND completed_at IS NULL) OR "
            "(status <> 'running' AND lease_token IS NULL AND lease_expires_at IS NULL "
            "AND completed_at IS NOT NULL)",
            name="ck_strava_activity_refresh_lease_state",
        ),
        sa.CheckConstraint(
            "status NOT IN ('succeeded', 'partial') OR connection_revision IS NOT NULL",
            name="ck_strava_activity_refresh_success_connection_revision",
        ),
        sa.ForeignKeyConstraint(["user_id"], ["user.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["event_record_id"], ["event_record.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["user_connection_id"], ["user_connection.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["detail_generation_id"], ["workout_detail_generation.id"], ondelete="SET NULL"),
        sa.ForeignKeyConstraint(["streams_generation_id"], ["workout_detail_generation.id"], ondelete="SET NULL"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "user_id",
            "provider_activity_id",
            "idempotency_key",
            name="uq_strava_activity_refresh_idempotency",
        ),
    )
    op.create_index(
        "ix_strava_activity_refresh_owner_activity_requested",
        "strava_activity_refresh",
        ["user_id", "provider_activity_id", "requested_at"],
    )
    op.create_index(
        "ix_strava_activity_refresh_expired_lease",
        "strava_activity_refresh",
        ["lease_expires_at"],
        postgresql_where=sa.text("status = 'running'"),
    )
    op.create_index(
        "uq_strava_activity_refresh_active_source",
        "strava_activity_refresh",
        ["user_id", "provider_activity_id"],
        unique=True,
        postgresql_where=sa.text("status = 'running'"),
    )
    op.create_index(
        "ix_strava_activity_refresh_detail_expiry",
        "strava_activity_refresh",
        ["detail_expires_at"],
        postgresql_where=sa.text("detail_payload IS NOT NULL"),
    )
    op.create_index(
        "ix_strava_activity_refresh_streams_expiry",
        "strava_activity_refresh",
        ["streams_expires_at"],
        postgresql_where=sa.text("streams_payload IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_strava_activity_refresh_streams_expiry", table_name="strava_activity_refresh")
    op.drop_index("ix_strava_activity_refresh_detail_expiry", table_name="strava_activity_refresh")
    op.drop_index("uq_strava_activity_refresh_active_source", table_name="strava_activity_refresh")
    op.drop_index("ix_strava_activity_refresh_expired_lease", table_name="strava_activity_refresh")
    op.drop_index("ix_strava_activity_refresh_owner_activity_requested", table_name="strava_activity_refresh")
    op.drop_table("strava_activity_refresh")

    op.drop_column("user_connection", "authorization_version")

    op.drop_index("ix_workout_route_manifest_source_expiry", table_name="workout_route_manifest")
    op.drop_constraint("ck_workout_route_manifest_strava_expiry_required", "workout_route_manifest", type_="check")
    op.drop_constraint("ck_workout_route_manifest_retention", "workout_route_manifest", type_="check")
    op.drop_constraint("ck_workout_route_manifest_expiry_evidence", "workout_route_manifest", type_="check")
    op.drop_column("workout_route_manifest", "source_expires_at")
    op.drop_column("workout_route_manifest", "source_connection_revision")
    op.drop_column("workout_route_manifest", "source_refresh_id")
    op.drop_column("workout_route_manifest", "source_fetched_at")
    op.drop_column("workout_route_manifest", "source_provider")

    op.drop_index("ix_workout_stream_manifest_source_expiry", table_name="workout_stream_manifest")
    op.drop_constraint("ck_workout_stream_manifest_strava_expiry_required", "workout_stream_manifest", type_="check")
    op.drop_constraint("ck_workout_stream_manifest_retention", "workout_stream_manifest", type_="check")
    op.drop_constraint("ck_workout_stream_manifest_expiry_evidence", "workout_stream_manifest", type_="check")
    op.drop_column("workout_stream_manifest", "source_expires_at")
    op.drop_column("workout_stream_manifest", "source_connection_revision")
    op.drop_column("workout_stream_manifest", "source_refresh_id")
    op.drop_column("workout_stream_manifest", "source_fetched_at")
    op.drop_column("workout_stream_manifest", "source_provider")
