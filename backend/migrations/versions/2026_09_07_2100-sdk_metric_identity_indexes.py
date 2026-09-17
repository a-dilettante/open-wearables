"""Index exact SDK metric replacement lookups without blocking backfill writes.

Revision ID: sdk_metric_identity_indexes
Revises: workout_detail_chain_merge
"""

from alembic import op

revision = "sdk_metric_identity_indexes"
down_revision = "workout_detail_chain_merge"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Each side of the parent/external-ID OR needs its own index. The existing
    # source/type/time index scans a source's history for every incoming parent.
    with op.get_context().autocommit_block():
        op.create_index(
            "ix_data_point_series_parent_identity",
            "data_point_series",
            ["parent_external_id", "data_source_id", "series_type_definition_id"],
            postgresql_concurrently=True,
        )
        op.create_index(
            "ix_data_point_series_external_identity",
            "data_point_series",
            ["external_id", "data_source_id", "series_type_definition_id"],
            postgresql_concurrently=True,
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index("ix_data_point_series_external_identity", postgresql_concurrently=True)
        op.drop_index("ix_data_point_series_parent_identity", postgresql_concurrently=True)
