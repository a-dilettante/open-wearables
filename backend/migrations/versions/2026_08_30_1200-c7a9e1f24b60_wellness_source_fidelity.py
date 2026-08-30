"""add stable wellness source identity and invalidation receipts

Revision ID: c7a9e1f24b60
Revises: f4b6d8e0a2c4
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "c7a9e1f24b60"
down_revision: Union[str, None] = "f4b6d8e0a2c4"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.drop_index("uq_data_source_identity", table_name="data_source")
    op.add_column("data_source", sa.Column("source_key", sa.String(length=100), nullable=True))
    op.add_column("data_source", sa.Column("writer_id", sa.String(length=255), nullable=True))
    op.add_column("data_source", sa.Column("device_id", sa.String(length=255), nullable=True))
    op.add_column("data_source", sa.Column("recording_method", sa.String(length=32), nullable=True))
    op.alter_column("data_source", "device_model", type_=sa.String(length=255), existing_type=sa.String(length=100))
    op.alter_column("data_source", "source", type_=sa.String(length=255), existing_type=sa.String(length=100))
    op.alter_column(
        "data_source",
        "original_source_name",
        type_=sa.String(length=255),
        existing_type=sa.String(length=100),
    )
    # Legacy rows deliberately remain unkeyed: their stable writer/device
    # identity cannot be reconstructed without inventing provenance.
    op.create_index(
        "uq_data_source_identity",
        "data_source",
        ["user_id", "provider", "source_key"],
        unique=True,
        postgresql_where=sa.text("source_key IS NOT NULL"),
    )

    op.drop_constraint("uq_data_point_series_source_type_time", "data_point_series", type_="unique")
    op.add_column("data_point_series", sa.Column("measurement_definition", sa.String(length=100), nullable=True))
    op.add_column(
        "data_point_series",
        sa.Column("measurement_context", sa.String(length=32), server_default="unknown", nullable=False),
    )
    op.add_column("data_point_series", sa.Column("provider_resource_id", sa.String(length=255), nullable=True))
    op.execute(
        sa.text(
            """
            UPDATE data_point_series AS point
            SET measurement_definition = definition.code
            FROM series_type_definition AS definition
            WHERE definition.id = point.series_type_definition_id
            """
        )
    )
    op.alter_column("data_point_series", "measurement_definition", nullable=False)
    op.alter_column("data_point_series", "measurement_context", server_default=None)
    op.create_unique_constraint(
        "uq_data_point_series_wellness_fact",
        "data_point_series",
        [
            "data_source_id",
            "series_type_definition_id",
            "recorded_at",
            "measurement_definition",
            "measurement_context",
            "provider_resource_id",
        ],
        postgresql_nulls_not_distinct=True,
    )
    op.create_index(
        "ix_data_point_series_provider_resource",
        "data_point_series",
        ["data_source_id", "provider_resource_id"],
        postgresql_where=sa.text("provider_resource_id IS NOT NULL"),
    )

    op.add_column("health_score", sa.Column("provider_resource_id", sa.String(length=255), nullable=True))
    op.create_index(
        "ix_health_score_provider_resource",
        "health_score",
        ["user_id", "provider", "provider_resource_id"],
        postgresql_where=sa.text("provider_resource_id IS NOT NULL"),
    )

    op.create_table(
        "wellness_source_invalidation_receipt",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("user_id", sa.UUID(), nullable=False),
        sa.Column("provider", sa.String(length=50), nullable=False),
        sa.Column("resource_type", sa.String(length=64), nullable=False),
        sa.Column("provider_resource_id", sa.String(length=255), nullable=False),
        sa.Column("invalidated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("affected_start", sa.DateTime(timezone=True), nullable=True),
        sa.Column("affected_end", sa.DateTime(timezone=True), nullable=True),
        sa.Column("deleted_event_records", sa.Integer(), nullable=False),
        sa.Column("deleted_data_points", sa.Integer(), nullable=False),
        sa.Column("deleted_health_scores", sa.Integer(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.ForeignKeyConstraint(["user_id"], ["user.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "user_id",
            "provider",
            "resource_type",
            "provider_resource_id",
            name="uq_wellness_source_invalidation_resource",
        ),
    )
    op.create_index(
        "ix_wellness_source_invalidation_user_provider_time",
        "wellness_source_invalidation_receipt",
        ["user_id", "provider", "invalidated_at"],
    )


def downgrade() -> None:
    raise RuntimeError("wellness source fidelity migration is intentionally irreversible")
