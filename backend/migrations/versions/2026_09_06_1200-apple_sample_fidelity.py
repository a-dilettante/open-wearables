"""Preserve Apple sample intervals, parent identity, and summary semantics.

Revision ID: apple_sample_fidelity
Revises: a7c4e91b2f68
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "apple_sample_fidelity"
down_revision: Union[str, None] = "a7c4e91b2f68"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# Upstream 0.11 renamed data_point_series to series_sample. On a fresh database alembic may
# run that rename before this fork revision, so the table name is resolved at run time.
_SAMPLE_TABLES = ("series_sample", "data_point_series")


def _sample_table() -> str:
    existing = set(sa.inspect(op.get_bind()).get_table_names())
    for name in _SAMPLE_TABLES:
        if name in existing:
            return name
    raise RuntimeError(f"none of {_SAMPLE_TABLES} exists")


def upgrade() -> None:
    table = _sample_table()
    op.add_column(table, sa.Column("recorded_end_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column(table, sa.Column("parent_external_id", sa.String(length=100), nullable=True))
    op.add_column(
        table,
        sa.Column("sample_kind", sa.String(length=10), nullable=False, server_default="continuous"),
    )
    op.add_column(
        table,
        sa.Column("unit_normalized", sa.Boolean(), nullable=False, server_default=sa.false()),
    )


def downgrade() -> None:
    table = _sample_table()
    op.drop_column(table, "sample_kind")
    op.drop_column(table, "unit_normalized")
    op.drop_column(table, "parent_external_id")
    op.drop_column(table, "recorded_end_at")
