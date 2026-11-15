"""Widen the sample value column to NUMERIC(13,6) so GPS samples keep their precision.

Revision ID: sample_value_gps_precision
Revises: event_record_identity_tombstone

``value`` was NUMERIC(10, 3). Latitude and longitude are stored in degrees, so
three decimals quantize a coordinate to ~100 m: every ingested route collapses
onto a coarse grid and GPS-derived pace reads as zero. Six decimals (~0.1 m) fix
that; the seven integer digits are unchanged, so no existing value is at risk.

Upstream 0.11 renamed ``data_point_series`` to ``series_sample`` and made ``value``
unbounded NUMERIC, which already keeps every digit. On a fresh database alembic may
run that upstream revision before this fork one, so the table name is resolved at
run time and both directions leave an unbounded column alone.

Operational notes:
- Postgres cannot widen a numeric's scale in place. On a bounded column this ALTER
  rewrites the whole table and holds an ACCESS EXCLUSIVE lock for the duration --
  minutes on a multi-GB table (~5.8 M rows / 3.5 GB locally). Schedule accordingly.
- Coordinates already stored keep their 3-decimal values; the precision only
  comes back when those workouts are re-ingested.
"""

import sqlalchemy as sa
from alembic import op

revision = "sample_value_gps_precision"
down_revision = "event_record_identity_tombstone"
branch_labels = None
depends_on = None

_SAMPLE_TABLES = ("series_sample", "data_point_series")
_VALUE_COLUMN = "value"
_WIDE_TYPE = sa.Numeric(13, 6)
_NARROW_TYPE = sa.Numeric(10, 3)


def _sample_table() -> str:
    existing = set(sa.inspect(op.get_bind()).get_table_names())
    for name in _SAMPLE_TABLES:
        if name in existing:
            return name
    raise RuntimeError(f"none of {_SAMPLE_TABLES} exists")


def _value_type(table: str) -> sa.Numeric:
    for column in sa.inspect(op.get_bind()).get_columns(table):
        if column["name"] == _VALUE_COLUMN:
            return column["type"]
    raise RuntimeError(f"{table}.{_VALUE_COLUMN} does not exist")


def _is_unbounded(column_type: sa.Numeric) -> bool:
    return column_type.precision is None and column_type.scale is None


def upgrade() -> None:
    table = _sample_table()
    current = _value_type(table)
    if _is_unbounded(current):
        return
    op.alter_column(
        table,
        _VALUE_COLUMN,
        existing_type=current,
        type_=_WIDE_TYPE,
        existing_nullable=False,
    )


def downgrade() -> None:
    table = _sample_table()
    current = _value_type(table)
    # An unbounded column is upstream 0.11's type, not this revision's: narrowing it would lose
    # digits upstream relies on, so leave it.
    if _is_unbounded(current):
        return
    # Narrowing loses the sub-metre digits; round rather than let Postgres error
    # on values that no longer fit the old scale.
    op.alter_column(
        table,
        _VALUE_COLUMN,
        existing_type=current,
        type_=_NARROW_TYPE,
        existing_nullable=False,
        postgresql_using=f"ROUND({_VALUE_COLUMN}, 3)",
    )
