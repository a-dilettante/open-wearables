"""sleep_physiology_aggregates

Revision ID: 7c3d9e5a1b20
Revises: 5aaff4551af6

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "7c3d9e5a1b20"
down_revision: str | None = "5aaff4551af6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("sleep_details", sa.Column("heart_rate_min", sa.Integer(), nullable=True))
    op.add_column("sleep_details", sa.Column("heart_rate_max", sa.Integer(), nullable=True))
    op.add_column("sleep_details", sa.Column("heart_rate_avg", sa.Numeric(precision=5, scale=2), nullable=True))
    op.add_column("sleep_details", sa.Column("avg_hrv_sdnn_ms", sa.Numeric(precision=10, scale=3), nullable=True))
    op.add_column("sleep_details", sa.Column("avg_hrv_rmssd_ms", sa.Numeric(precision=10, scale=3), nullable=True))
    op.add_column("sleep_details", sa.Column("avg_respiratory_rate", sa.Numeric(precision=5, scale=2), nullable=True))
    op.add_column("sleep_details", sa.Column("avg_spo2_percent", sa.Numeric(precision=5, scale=2), nullable=True))


def downgrade() -> None:
    op.drop_column("sleep_details", "avg_spo2_percent")
    op.drop_column("sleep_details", "avg_respiratory_rate")
    op.drop_column("sleep_details", "avg_hrv_rmssd_ms")
    op.drop_column("sleep_details", "avg_hrv_sdnn_ms")
    op.drop_column("sleep_details", "heart_rate_avg")
    op.drop_column("sleep_details", "heart_rate_max")
    op.drop_column("sleep_details", "heart_rate_min")
