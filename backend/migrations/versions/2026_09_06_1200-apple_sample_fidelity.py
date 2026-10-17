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


def upgrade() -> None:
    op.add_column("data_point_series", sa.Column("recorded_end_at", sa.DateTime(timezone=True), nullable=True))
    op.add_column("data_point_series", sa.Column("parent_external_id", sa.String(length=100), nullable=True))
    op.add_column(
        "data_point_series",
        sa.Column("sample_kind", sa.String(length=10), nullable=False, server_default="continuous"),
    )
    op.add_column(
        "data_point_series",
        sa.Column("unit_normalized", sa.Boolean(), nullable=False, server_default=sa.false()),
    )


def downgrade() -> None:
    op.drop_column("data_point_series", "sample_kind")
    op.drop_column("data_point_series", "unit_normalized")
    op.drop_column("data_point_series", "parent_external_id")
    op.drop_column("data_point_series", "recorded_end_at")
