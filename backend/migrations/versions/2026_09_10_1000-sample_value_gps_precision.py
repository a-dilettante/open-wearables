"""Widen data_point_series.value to NUMERIC(13,6) so GPS samples keep their precision.

Revision ID: sample_value_gps_precision
Revises: event_record_identity_tombstone

``value`` was NUMERIC(10, 3). Latitude and longitude are stored in degrees, so
three decimals quantize a coordinate to ~100 m: every ingested route collapses
onto a coarse grid and GPS-derived pace reads as zero. Six decimals (~0.1 m) fix
that; the seven integer digits are unchanged, so no existing value is at risk.

Operational notes:
- Postgres cannot widen a numeric's scale in place. This ALTER rewrites the
  whole table and holds an ACCESS EXCLUSIVE lock for the duration -- minutes on
  a multi-GB table (~5.8 M rows / 3.5 GB locally). Schedule accordingly.
- Coordinates already stored keep their 3-decimal values; the precision only
  comes back when those workouts are re-ingested (see
  ``scripts/data_migrations/backfill_strava_route_streams.py --force``).
"""

import sqlalchemy as sa
from alembic import op

revision = "sample_value_gps_precision"
down_revision = "event_record_identity_tombstone"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.alter_column(
        "data_point_series",
        "value",
        existing_type=sa.Numeric(10, 3),
        type_=sa.Numeric(13, 6),
        existing_nullable=False,
    )


def downgrade() -> None:
    # Narrowing loses the sub-metre digits; round rather than let Postgres error
    # on values that no longer fit the old scale.
    op.alter_column(
        "data_point_series",
        "value",
        existing_type=sa.Numeric(13, 6),
        type_=sa.Numeric(10, 3),
        existing_nullable=False,
        postgresql_using="ROUND(value, 3)",
    )
