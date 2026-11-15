"""Reconcile the Circle fork's series ids and index names with OW 0.11.0

Revision ID: ow_0_11_0_fork_reconcile
Revises: ow_0_11_0_fork_merge

The 0.10 fork stored two series of its own under ids upstream 0.11 now uses or whose code it
now owns: ``105 distance`` (the cumulative distance stream of a Garmin FIT recording) and
``185 grade``. Upstream 0.11 seeds ``185 distance`` (a whole-workout total, summed) and
``186 elevation_gain`` at startup, after migrations, upserting by id; ``code`` is unique. This
revision moves the fork series to the reserved fork range first:

- ``185 grade`` -> ``9001 grade`` (inserted as ``grade__new`` while 185 still holds ``grade``)
- ``105 distance`` -> ``9002 distance_cumulative`` (renamed, so OW's rollups never sum a
  cumulative stream as a ``distance`` total)

Every row referencing an old id is repointed, in every table with a foreign key to
``series_type_definition`` (resolved from ``pg_constraint`` at run time). ``data_type_coverage``
keys series by code, so its ``distance`` rows follow the rename. It inserts neither 185 nor
186: upstream's seed does. It also renames the fork's two identity indexes to the
``ix_series_sample_*`` names the model declares.

A 185 row in a table only 0.11 writes (series_aggregate, event_record_aggregate,
series_sample_backup) means 0.11 code stored distance under 185 before this ran, for example a
worker started mid-upgrade; the migration then stops rather than relabel it as grade.

Each step checks its precondition, so a second run, or a fresh database that never held the
old ids, changes nothing.
"""

from dataclasses import dataclass
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "ow_0_11_0_fork_reconcile"
down_revision: Union[str, None] = "ow_0_11_0_fork_merge"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

# Upstream's 6c49f0f8fba2 sets this too, but an autocommit block in a later revision ends the
# transaction that held it. Behind a long transaction the migration fails fast and the next
# start retries, instead of queueing every query behind the series_sample update.
_LOCK_TIMEOUT = "5s"
_SERIES_KIND = "series"
_UPSTREAM_IDS = (185, 186)


@dataclass(frozen=True)
class _SeriesMove:
    """One series type definition moving to another id, taking every row that references it."""

    old_id: int
    old_code: str
    new_id: int
    new_code: str
    unit: str
    # The code the new row holds while the old row still holds new_code (code is unique).
    interim_code: str
    # When set, rows on old_id in any other referencing table abort the move instead of moving.
    rows_only_in: tuple[str, ...] | None = None


@dataclass(frozen=True)
class _Reference:
    """A single-column foreign key onto series_type_definition."""

    relation: str  # bare table name
    table: str  # quoted "schema"."table"
    column: str  # quoted column


# The tables that referenced series types before 0.11. Fork grade samples (185) can only be in
# these; a 185 row in a table 0.11 added (series_aggregate, event_record_aggregate,
# series_sample_backup) was written by 0.11 code, where 185 means distance.
_PRE_0_11_TABLES = ("series_sample", "data_point_series_archive")


_GRADE = _SeriesMove(
    old_id=185,
    old_code="grade",
    new_id=9001,
    new_code="grade",
    unit="percent",
    interim_code="grade__new",
    rows_only_in=_PRE_0_11_TABLES,
)
_DISTANCE = _SeriesMove(
    old_id=105,
    old_code="distance",
    new_id=9002,
    new_code="distance_cumulative",
    unit="meters",
    interim_code="distance_cumulative",
)

_INDEX_RENAMES = (
    ("ix_data_point_series_parent_identity", "ix_series_sample_parent_identity"),
    ("ix_data_point_series_external_identity", "ix_series_sample_external_identity"),
)

# Single-column foreign keys onto series_type_definition, as quoted "schema"."table" and column.
_REFERENCING_COLUMNS = sa.text("""
    SELECT r.relname AS relation, format('%I.%I', n.nspname, r.relname) AS table_name,
           quote_ident(a.attname) AS column_name
    FROM pg_constraint c
    JOIN pg_class r ON r.oid = c.conrelid
    JOIN pg_namespace n ON n.oid = r.relnamespace
    JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
    WHERE c.contype = 'f' AND c.confrelid = to_regclass('series_type_definition')
    ORDER BY 2, 3
""")


def _references() -> list[_Reference]:
    rows = op.get_bind().execute(_REFERENCING_COLUMNS)
    return [_Reference(relation=row.relation, table=row.table_name, column=row.column_name) for row in rows]


def _definition_exists(type_id: int, code: str | None = None) -> bool:
    query = "SELECT EXISTS (SELECT 1 FROM series_type_definition WHERE id = :id"
    params: dict[str, int | str] = {"id": type_id}
    if code is not None:
        query += " AND code = :code"
        params["code"] = code
    return bool(op.get_bind().execute(sa.text(query + ")"), params).scalar())


def _has_rows(reference: _Reference, type_id: int) -> bool:
    query = sa.text(f"SELECT EXISTS (SELECT 1 FROM {reference.table} WHERE {reference.column} = :id)")
    return bool(op.get_bind().execute(query, {"id": type_id}).scalar())


def _refuse_foreign_rows(move: _SeriesMove, references: list[_Reference]) -> None:
    """Abort before any write when old_id has rows in a table the old series could not have written."""
    if move.rows_only_in is None:
        return
    for reference in references:
        if reference.relation not in move.rows_only_in and _has_rows(reference, move.old_id):
            raise RuntimeError(
                f"Rows on series {move.old_id} in {reference.table} look like upstream 0.11 'distance' written"
                f" before the reconcile, while {move.old_id} is still the fork's '{move.old_code}'. Stop the"
                " workers, delete or move those rows, and re-run the migration."
            )


def _repoint(reference: _Reference, move: _SeriesMove) -> None:
    """Move one table's rows from old_id to new_id; refuse when new_id already has rows there."""
    table, column = reference.table, reference.column
    bind = op.get_bind()
    if _has_rows(reference, move.new_id):
        raise RuntimeError(
            f"{table}.{column} already has rows on series type {move.new_id} while {move.old_id} "
            f"({move.old_code}) still exists; moving them could collide on a unique key. Resolve by hand."
        )
    # One statement per table: about 1.29M series_sample rows move from 105 on the live database.
    bind.execute(
        sa.text(f"UPDATE {table} SET {column} = :new_id WHERE {column} = :old_id"),
        {"new_id": move.new_id, "old_id": move.old_id},
    )


def _relabel_coverage(old_code: str, new_code: str) -> None:
    if old_code == new_code or not sa.inspect(op.get_bind()).has_table("data_type_coverage"):
        return
    op.get_bind().execute(
        sa.text("UPDATE data_type_coverage SET data_type = :new WHERE kind = :kind AND data_type = :old"),
        {"new": new_code, "old": old_code, "kind": _SERIES_KIND},
    )


def _move_series(move: _SeriesMove) -> None:
    """Run one move, unless old_id is gone or holds another code (already moved, or a fresh database)."""
    if not _definition_exists(move.old_id, move.old_code):
        return
    references = _references()
    _refuse_foreign_rows(move, references)
    bind = op.get_bind()
    bind.execute(
        sa.text(
            "INSERT INTO series_type_definition (id, code, unit) VALUES (:id, :code, :unit) ON CONFLICT (id) DO NOTHING"
        ),
        {"id": move.new_id, "code": move.interim_code, "unit": move.unit},
    )
    for reference in references:
        _repoint(reference, move)
    bind.execute(sa.text("DELETE FROM series_type_definition WHERE id = :id"), {"id": move.old_id})
    bind.execute(
        sa.text("UPDATE series_type_definition SET code = :code, unit = :unit WHERE id = :id"),
        {"id": move.new_id, "code": move.new_code, "unit": move.unit},
    )
    _relabel_coverage(move.old_code, move.new_code)


def _rename_index(old: str, new: str) -> None:
    """Rename where the old name exists and the new one does not; a database built from the models has the new one."""
    names = op.get_bind().execute(
        sa.text("SELECT to_regclass(:old) IS NOT NULL AS has_old, to_regclass(:new) IS NOT NULL AS has_new"),
        {"old": old, "new": new},
    )
    row = names.one()
    if row.has_old and not row.has_new:
        op.execute(f"ALTER INDEX {old} RENAME TO {new}")


def _reverse(move: _SeriesMove) -> _SeriesMove:
    return _SeriesMove(
        old_id=move.new_id,
        old_code=move.new_code,
        new_id=move.old_id,
        new_code=move.old_code,
        unit=move.unit,
        interim_code=f"{move.old_code}__old" if move.old_code == move.new_code else move.old_code,
    )


def upgrade() -> None:
    op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
    # Grade first: it frees id 185 for upstream's distance. Distance second: it frees the code.
    _move_series(_GRADE)
    _move_series(_DISTANCE)
    for old, new in _INDEX_RENAMES:
        _rename_index(old, new)


def downgrade() -> None:
    # One-way upgrade (plan H10): once upstream's seed has run, 185 means distance and the
    # fork's ids cannot go back without losing it. Rollback is restoring a dump.
    present = [type_id for type_id in _UPSTREAM_IDS if _definition_exists(type_id)]
    if present:
        raise RuntimeError(
            f"series_type_definition already holds upstream 0.11 ids {present}; the fork's old ids 185 and 105"
            " cannot be restored over them. Restore a backup taken before the upgrade instead."
        )
    op.execute(f"SET LOCAL lock_timeout = '{_LOCK_TIMEOUT}'")
    _move_series(_reverse(_DISTANCE))
    _move_series(_reverse(_GRADE))
    for old, new in _INDEX_RENAMES:
        _rename_index(new, old)
