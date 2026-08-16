"""workout owned detail

Additive storage for iOS workout-owned detail: HealthKit source identity,
immutable published generations, the route / stream / event / activity families,
their immutable point chunks, the chunked-upload staging tables, and a
transactional revision outbox.

Everything hangs off event_record with ON DELETE CASCADE, so deleting a workout,
data source, provider connection or user removes every owned child.

Revision ID: d3f7a1c95b40
Revises: b2c3d4e5f6a1

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "d3f7a1c95b40"
down_revision: Union[str, None] = "b2c3d4e5f6a1"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "workout_source_identity",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("event_record_id", sa.UUID(), nullable=False),
        sa.Column("data_source_id", sa.UUID(), nullable=False),
        sa.Column("provider", sa.String(length=50), nullable=False),
        sa.Column("healthkit_workout_uuid", sa.String(length=100), nullable=True),
        sa.Column("source_bundle_id", sa.String(length=100), nullable=True),
        sa.Column("healthkit_sync_identifier", sa.String(length=255), nullable=True),
        sa.Column("healthkit_sync_version", sa.Integer(), nullable=True),
        sa.Column("external_uuid", sa.String(length=100), nullable=True),
        sa.Column("source_name", sa.String(length=100), nullable=True),
        sa.Column("source_version", sa.String(length=50), nullable=True),
        sa.Column("device_manufacturer", sa.String(length=100), nullable=True),
        sa.Column("device_model", sa.String(length=100), nullable=True),
        sa.Column("device_product_type", sa.String(length=100), nullable=True),
        sa.Column("original_timezone_offset", sa.String(length=10), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["event_record_id"], ["event_record.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["data_source_id"], ["data_source.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("event_record_id", name="uq_workout_source_identity_event_record"),
    )
    # Logical identity: prefer (source bundle + HealthKit sync identifier), fall
    # back to the workout UUID. source_bundle_id goes through COALESCE because
    # PostgreSQL treats NULLs as distinct in unique indexes, which would let two
    # rows share a sync identifier whenever the bundle id is absent.
    op.create_index(
        "uq_workout_source_identity_sync",
        "workout_source_identity",
        [
            "data_source_id",
            sa.literal_column("COALESCE(source_bundle_id, '')"),
            "healthkit_sync_identifier",
        ],
        unique=True,
        postgresql_where=sa.text("healthkit_sync_identifier IS NOT NULL"),
    )
    op.create_index(
        "uq_workout_source_identity_workout_uuid",
        "workout_source_identity",
        ["data_source_id", "healthkit_workout_uuid"],
        unique=True,
        postgresql_where=sa.text("healthkit_workout_uuid IS NOT NULL"),
    )

    op.create_table(
        "workout_detail_generation",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("event_record_id", sa.UUID(), nullable=False),
        sa.Column("generation_number", sa.Integer(), nullable=False),
        sa.Column("root_content_hash", sa.String(length=64), nullable=False),
        sa.Column("schema_version", sa.Integer(), nullable=False),
        sa.Column("source_sync_version", sa.Integer(), nullable=True),
        sa.Column("is_published", sa.Boolean(), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["event_record_id"], ["event_record.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("event_record_id", "generation_number", name="uq_workout_detail_generation_number"),
    )
    # At most one published generation per workout, so publication is an atomic
    # flip the database itself refuses to let two writers interleave.
    op.create_index(
        "uq_workout_detail_generation_published",
        "workout_detail_generation",
        ["event_record_id"],
        unique=True,
        postgresql_where=sa.text("is_published"),
    )

    op.create_table(
        "workout_stream_manifest",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("generation_id", sa.UUID(), nullable=False),
        sa.Column("metric", sa.String(length=50), nullable=False),
        sa.Column("source_key", sa.String(length=255), nullable=False),
        sa.Column("canonical_unit", sa.String(length=50), nullable=False),
        sa.Column("source_type_identifier", sa.String(length=100), nullable=False),
        sa.Column("axis", sa.String(length=10), nullable=False),
        sa.Column("availability", sa.String(length=50), nullable=False),
        sa.Column("sample_count", sa.Integer(), nullable=False),
        sa.Column("min_timestamp", sa.DateTime(timezone=True), nullable=True),
        sa.Column("max_timestamp", sa.DateTime(timezone=True), nullable=True),
        sa.Column("min_elapsed_us", sa.BigInteger(), nullable=True),
        sa.Column("max_elapsed_us", sa.BigInteger(), nullable=True),
        sa.Column("coverage", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("gaps", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("provenance", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("schema_version", sa.Integer(), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["generation_id"], ["workout_detail_generation.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "generation_id",
            "metric",
            "source_key",
            name="uq_workout_stream_manifest_generation_metric_source",
        ),
    )

    op.create_table(
        "workout_stream_chunk",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("stream_manifest_id", sa.UUID(), nullable=False),
        sa.Column("chunk_index", sa.Integer(), nullable=False),
        sa.Column("point_count", sa.Integer(), nullable=False),
        sa.Column("start_elapsed_us", sa.BigInteger(), nullable=False),
        sa.Column("end_elapsed_us", sa.BigInteger(), nullable=False),
        sa.Column("payload", sa.LargeBinary(), nullable=False),
        sa.Column("uncompressed_bytes", sa.Integer(), nullable=False),
        sa.Column("checksum", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["stream_manifest_id"], ["workout_stream_manifest.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("stream_manifest_id", "chunk_index", name="uq_workout_stream_chunk_manifest_index"),
    )

    op.create_table(
        "workout_route_manifest",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("generation_id", sa.UUID(), nullable=False),
        sa.Column("availability", sa.String(length=50), nullable=False),
        sa.Column("part_count", sa.Integer(), nullable=False),
        sa.Column("point_count", sa.Integer(), nullable=False),
        sa.Column("bounds", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("gap_count", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("schema_version", sa.Integer(), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["generation_id"], ["workout_detail_generation.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("generation_id", name="uq_workout_route_manifest_generation"),
    )

    op.create_table(
        "workout_route_part",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("route_manifest_id", sa.UUID(), nullable=False),
        sa.Column("part_index", sa.Integer(), nullable=False),
        sa.Column("source_route_uuid", sa.String(length=100), nullable=True),
        sa.Column("point_count", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["route_manifest_id"], ["workout_route_manifest.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("route_manifest_id", "part_index", name="uq_workout_route_part_manifest_index"),
    )

    op.create_table(
        "workout_route_chunk",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("route_part_id", sa.UUID(), nullable=False),
        sa.Column("chunk_index", sa.Integer(), nullable=False),
        sa.Column("point_count", sa.Integer(), nullable=False),
        sa.Column("start_elapsed_us", sa.BigInteger(), nullable=False),
        sa.Column("end_elapsed_us", sa.BigInteger(), nullable=False),
        sa.Column("payload", sa.LargeBinary(), nullable=False),
        sa.Column("uncompressed_bytes", sa.Integer(), nullable=False),
        sa.Column("checksum", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["route_part_id"], ["workout_route_part.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("route_part_id", "chunk_index", name="uq_workout_route_chunk_part_index"),
    )

    op.create_table(
        "workout_event_entry",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("generation_id", sa.UUID(), nullable=False),
        sa.Column("event_index", sa.Integer(), nullable=False),
        sa.Column("event_type", sa.String(length=32), nullable=False),
        sa.Column("start_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("end_timestamp", sa.DateTime(timezone=True), nullable=True),
        sa.Column("start_elapsed_us", sa.BigInteger(), nullable=False),
        sa.Column("end_elapsed_us", sa.BigInteger(), nullable=True),
        sa.Column("source_metadata", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("content_id", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["generation_id"], ["workout_detail_generation.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("generation_id", "event_index", name="uq_workout_event_entry_generation_index"),
    )

    op.create_table(
        "workout_activity_entry",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("generation_id", sa.UUID(), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.Column("activity_uuid", sa.String(length=100), nullable=True),
        sa.Column("activity_type", sa.String(length=50), nullable=False),
        sa.Column("start_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column("end_timestamp", sa.DateTime(timezone=True), nullable=True),
        sa.Column("start_elapsed_us", sa.BigInteger(), nullable=False),
        sa.Column("end_elapsed_us", sa.BigInteger(), nullable=True),
        sa.Column("statistics", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("configuration", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["generation_id"], ["workout_detail_generation.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("generation_id", "position", name="uq_workout_activity_entry_generation_position"),
    )

    op.create_table(
        "workout_detail_upload",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("upload_id", sa.String(length=64), nullable=False),
        sa.Column("data_source_id", sa.UUID(), nullable=False),
        sa.Column("identity_envelope", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("expected_families", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("schema_version", sa.Integer(), nullable=False),
        sa.Column("state", sa.String(length=32), nullable=False),
        sa.Column("failure_reason", sa.String(length=255), nullable=True),
        sa.Column("published_generation_id", sa.UUID(), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["data_source_id"], ["data_source.id"], ondelete="CASCADE"),
        # SET NULL, not CASCADE: the staging trail outlives the generation it published.
        sa.ForeignKeyConstraint(
            ["published_generation_id"],
            ["workout_detail_generation.id"],
            ondelete="SET NULL",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("data_source_id", "upload_id", name="uq_workout_detail_upload_source_upload_id"),
    )

    op.create_table(
        "workout_detail_staged_chunk",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("upload_pk", sa.UUID(), nullable=False),
        sa.Column("family", sa.String(length=32), nullable=False),
        # NOT NULL with neutral defaults: nullable columns would make the unique
        # constraint below vacuous, because PostgreSQL treats NULLs as distinct.
        # "" = family has no metric axis, 0 = family has no part axis.
        sa.Column("metric", sa.String(length=50), server_default="", nullable=False),
        sa.Column("part_index", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("chunk_index", sa.Integer(), nullable=False),
        sa.Column("checksum", sa.String(length=64), nullable=False),
        sa.Column("payload", sa.LargeBinary(), nullable=False),
        sa.Column("uncompressed_bytes", sa.Integer(), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["upload_pk"], ["workout_detail_upload.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "upload_pk",
            "family",
            "metric",
            "part_index",
            "chunk_index",
            name="uq_workout_detail_staged_chunk_identity",
        ),
    )

    op.create_table(
        "workout_detail_revision_outbox",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("event_record_id", sa.UUID(), nullable=False),
        sa.Column("generation_id", sa.UUID(), nullable=False),
        sa.Column("event_type", sa.String(length=32), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("attempts", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["event_record_id"], ["event_record.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["generation_id"], ["workout_detail_generation.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_workout_detail_revision_outbox_undelivered",
        "workout_detail_revision_outbox",
        ["created_at"],
        postgresql_where=sa.text("delivered_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index(
        "ix_workout_detail_revision_outbox_undelivered",
        table_name="workout_detail_revision_outbox",
        postgresql_where=sa.text("delivered_at IS NULL"),
    )
    op.drop_table("workout_detail_revision_outbox")
    op.drop_table("workout_detail_staged_chunk")
    op.drop_table("workout_detail_upload")
    op.drop_table("workout_activity_entry")
    op.drop_table("workout_event_entry")
    op.drop_table("workout_route_chunk")
    op.drop_table("workout_route_part")
    op.drop_table("workout_route_manifest")
    op.drop_table("workout_stream_chunk")
    op.drop_table("workout_stream_manifest")
    op.drop_index(
        "uq_workout_detail_generation_published",
        table_name="workout_detail_generation",
        postgresql_where=sa.text("is_published"),
    )
    op.drop_table("workout_detail_generation")
    op.drop_index(
        "uq_workout_source_identity_workout_uuid",
        table_name="workout_source_identity",
        postgresql_where=sa.text("healthkit_workout_uuid IS NOT NULL"),
    )
    op.drop_index(
        "uq_workout_source_identity_sync",
        table_name="workout_source_identity",
        postgresql_where=sa.text("healthkit_sync_identifier IS NOT NULL"),
    )
    op.drop_table("workout_source_identity")
