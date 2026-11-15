"""Index exact SDK metric replacement lookups without blocking backfill writes.

Revision ID: sdk_metric_identity_indexes
Revises: workout_detail_chain_merge
"""

import sqlalchemy as sa
from alembic import op

revision = "sdk_metric_identity_indexes"
down_revision = "workout_detail_chain_merge"
branch_labels = None
depends_on = None

# Upstream 0.11 renamed data_point_series to series_sample. On a fresh database alembic may
# run that rename before this fork revision, so the table name is resolved at run time. The
# index names stay the 0.10 ones either way; ow_0_11_0_fork_reconcile renames them to
# ix_series_sample_* on every database.
_SAMPLE_TABLES = ("series_sample", "data_point_series")


def _sample_table() -> str:
    existing = set(sa.inspect(op.get_bind()).get_table_names())
    for name in _SAMPLE_TABLES:
        if name in existing:
            return name
    raise RuntimeError(f"none of {_SAMPLE_TABLES} exists")


def upgrade() -> None:
    # Each side of the parent/external-ID OR needs its own index. The existing
    # source/type/time index scans a source's history for every incoming parent.
    table = _sample_table()
    with op.get_context().autocommit_block():
        op.create_index(
            "ix_data_point_series_parent_identity",
            table,
            ["parent_external_id", "data_source_id", "series_type_definition_id"],
            postgresql_concurrently=True,
        )
        op.create_index(
            "ix_data_point_series_external_identity",
            table,
            ["external_id", "data_source_id", "series_type_definition_id"],
            postgresql_concurrently=True,
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index("ix_data_point_series_external_identity", postgresql_concurrently=True)
        op.drop_index("ix_data_point_series_parent_identity", postgresql_concurrently=True)
