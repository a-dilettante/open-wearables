#!/usr/bin/env python3
"""One-off: merge data sources split by unstable identity values, and drop duplicate events.

Phase 1 - identity values the extraction no longer writes. Rows whose device model is a
placeholder ("", "unknown" - Garmin edits), whose Google Health model is a platform name
(HEALTH_KIT, FITBIT, ...), or Polar rows without a source (sleep, before it set one) are
renamed to the identity live sync now resolves. When a row with that identity already exists,
everything is moved into it instead: events, samples, archive and health scores; records the
target already holds at the same key are dropped from the source first.

Phase 2 - the same event stored under two data sources of one user and provider (legacy
"apple" source vs the writer name, Garmin activities before and after the device was known).
The copy in the most specific source is kept (device id > app id > model > a real source name),
a score or sleep/workout/cycle details on a dropped copy move to the kept one when it lacks them,
and the rest are deleted (phase 1 does the same for the copies it drops). Samples are not
touched here: overlapping samples across sources are different writers, not duplicates.

Workout-owned detail (fork): a dropped copy never takes owned detail with it. Its detail
generations (routes, streams, structure) move to the kept copy - appended unpublished when the kept
copy already has a published one - and its source identity moves when the kept copy has none; the
revision outbox and Strava refresh receipts are repointed rather than nulled. A copy that holds the
published detail, and a live copy over a tombstone, is the one kept. Tombstoned events are never
treated as phase 2 duplicates, so tombstones stay tombstones. Phase 1 also pairs events by external
id and by workout source identity, not only by interval, so two copies of one HealthKit workout
cannot collide on uq_event_record_source_external_id when their sources merge, and moves the
source-scoped identity and upload rows along with the source instead of letting the cascade drop them.

Idempotent: renamed rows no longer match phase 1 and duplicates are gone, so re-runs are no-ops.
Phase 2 scans every event, so startup runs the script once: a clean run is recorded in data_migration
and skipped afterwards, while a run with failures is retried on the next startup.
Samples, archive rows and duplicate events are processed in committed batches, so a run that is
interrupted keeps its progress and the next one continues where it stopped.

Usage (inside Docker):
    docker compose exec app uv run python scripts/data_migrations/merge_duplicate_data_sources.py --dry-run
    docker compose exec app uv run python scripts/data_migrations/merge_duplicate_data_sources.py
"""

import argparse
from dataclasses import dataclass, replace
from logging import getLogger
from typing import NamedTuple
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session
from sqlalchemy.sql.elements import TextClause

from app.constants.devices_map.device_types import DEVICE_MODEL_PLACEHOLDERS
from app.database import engine
from app.services.data_migration_service import data_migration_service
from app.utils.sentry_helpers import log_and_capture_error

logger = getLogger(__name__)

# Rows per committed batch when moving samples/archive and deleting duplicate events
_BATCH_SIZE = 50_000
# A live sync holding a lock fails the step instead of stalling startup; the next run retries it
_LOCK_TIMEOUT = text("SET lock_timeout = '10s'")

# Google Health dataSource.platform values the old extraction stored as the device model
GOOGLE_PLATFORMS = (
    "FITBIT",
    "HEALTH_CONNECT",
    "HEALTH_KIT",
    "FIT",
    "FITBIT_WEB_API",
    "NEST",
    "GOOGLE_WEB_API",
    "GOOGLE_PARTNER_INTEGRATION",
    "PLATFORM_UNSPECIFIED",
)

_RENAME_CANDIDATES = text("""
    SELECT id, user_id, provider,
           CASE WHEN lower(btrim(device_model)) = ANY(:placeholders)
                  OR (provider = 'google_health' AND device_model = ANY(:platforms))
                THEN NULL ELSE device_model END AS new_model,
           CASE WHEN provider = 'polar' AND source IS NULL THEN 'polar' ELSE source END AS new_source
    FROM data_source
    WHERE device_id IS NULL AND source_app_id IS NULL
      AND (lower(btrim(device_model)) = ANY(:placeholders)
           OR (provider = 'google_health' AND device_model = ANY(:platforms))
           OR (provider = 'polar' AND source IS NULL))
""")

_TARGET = text("""
    SELECT id FROM data_source
    WHERE user_id = :user_id AND provider = :provider AND id <> :src
      AND device_id IS NULL AND source_app_id IS NULL
      AND COALESCE(device_model, '') = COALESCE(:model, '') AND COALESCE(source, '') = COALESCE(:source, '')
""")

_RENAME = text("UPDATE data_source SET device_model = :model, source = :source WHERE id = :src")

# Per-event detail tables, keyed by record_id and cascade-deleted with their event
_DETAIL_TABLES = ("sleep_details", "workout_details", "menstrual_cycle_details")

# Per-source tables batched along their unique index (data_source_id, *key), so every batch is an index range
_BATCHED_TABLES = {
    "data_point_series": ("series_type_definition_id", "recorded_at"),
    "data_point_series_archive": ("series_type_definition_id", "bucket_start_at", "aggregation_type"),
}


class _BatchStatements(NamedTuple):
    nth_key: TextClause
    last_key: TextClause
    drop_copies: TextClause
    move: TextClause


def _batch_statements(table: str, key: tuple[str, ...]) -> _BatchStatements:
    """Key of the batch's last row, then within src up to it: drop copies the target holds, move the rest."""
    columns = ", ".join(key)
    up_to_bound = (
        f"s.data_source_id = :src AND ({', '.join(f's.{c}' for c in key)}) <= ({', '.join(f':{c}' for c in key)})"
    )
    same_key = " AND ".join(f"t.{c} = s.{c}" for c in key)
    return _BatchStatements(
        text(f"SELECT {columns} FROM {table} WHERE data_source_id = :src ORDER BY {columns} OFFSET :offset LIMIT 1"),
        text(f"SELECT {columns} FROM {table} WHERE data_source_id = :src ORDER BY {columns} DESC LIMIT 1"),
        text(f"""
            DELETE FROM {table} s
            WHERE {up_to_bound}
              AND EXISTS (SELECT 1 FROM {table} t WHERE t.data_source_id = :tgt AND {same_key})
        """),
        text(f"UPDATE {table} s SET data_source_id = :tgt WHERE {up_to_bound}"),
    )


_BATCHES = [_batch_statements(table, key) for table, key in _BATCHED_TABLES.items()]

# Phase 1 conflicts: an event of the merged source that the target already holds. The target's
# unique keys are the interval (non-meal), the external id (for Apple the HealthKit workout UUID)
# and the workout source identity, so a pair is any of those matching. Each round takes at most one
# pair per event; the copy kept is the live one over a tombstone, then the one holding published
# owned detail, then the target's (upstream). Rounds repeat until no pair is left, since one event
# can collide with two target events at once (one by UUID, another by interval).
_COLLECT_SOURCE_CONFLICTS = text("""
    CREATE TEMP TABLE merge_duplicate_events AS
    WITH pairs AS (
        SELECT s.id AS s_id, t.id AS t_id, 1 AS how
        FROM event_record s
        JOIN event_record t ON t.data_source_id = :tgt AND t.external_id = s.external_id
        WHERE s.data_source_id = :src AND s.external_id IS NOT NULL
        UNION ALL
        SELECT s.id, t.id, 2
        FROM event_record s
        JOIN workout_source_identity si ON si.event_record_id = s.id
        JOIN workout_source_identity ti ON ti.healthkit_workout_uuid = si.healthkit_workout_uuid
        JOIN event_record t ON t.id = ti.event_record_id AND t.data_source_id = :tgt
        WHERE s.data_source_id = :src
        UNION ALL
        SELECT s.id, t.id, 3
        FROM event_record s
        JOIN workout_source_identity si ON si.event_record_id = s.id
        JOIN workout_source_identity ti ON ti.healthkit_sync_identifier = si.healthkit_sync_identifier
            AND COALESCE(ti.source_bundle_id, '') = COALESCE(si.source_bundle_id, '')
        JOIN event_record t ON t.id = ti.event_record_id AND t.data_source_id = :tgt
        WHERE s.data_source_id = :src
        UNION ALL
        SELECT s.id, t.id, 4
        FROM event_record s
        JOIN event_record t ON t.data_source_id = :tgt
            AND t.start_datetime = s.start_datetime AND t.end_datetime = s.end_datetime AND t.category <> 'meal'
        WHERE s.data_source_id = :src AND s.category <> 'meal'
    ),
    one_per_source_event AS (
        SELECT DISTINCT ON (s_id) s_id, t_id FROM pairs ORDER BY s_id, how, t_id
    ),
    one_per_target_event AS (
        SELECT DISTINCT ON (t_id) s_id, t_id FROM one_per_source_event ORDER BY t_id, s_id
    ),
    decided AS (
        SELECT p.s_id, p.t_id,
               (s.deleted_at IS NULL AND t.deleted_at IS NOT NULL)
               OR ((s.deleted_at IS NULL) = (t.deleted_at IS NULL) AND sp.id IS NOT NULL AND tp.id IS NULL)
                   AS keep_source_copy
        FROM one_per_target_event p
        JOIN event_record s ON s.id = p.s_id
        JOIN event_record t ON t.id = p.t_id
        LEFT JOIN workout_detail_generation sp ON sp.event_record_id = s.id AND sp.is_published
        LEFT JOIN workout_detail_generation tp ON tp.event_record_id = t.id AND tp.is_published
    )
    SELECT CASE WHEN keep_source_copy THEN t_id ELSE s_id END AS id,
           CASE WHEN keep_source_copy THEN s_id ELSE t_id END AS keep_id,
           2::bigint AS rn
    FROM decided
""")
_CONFLICT_IDS = text("SELECT id FROM merge_duplicate_events")

# Move a data source's events, scores and itself into another, after its samples and archive moved
# and its conflicting events were folded into their kept copies (_fold_source_conflicts).
_MERGE_STEPS = [
    text("UPDATE event_record SET data_source_id = :tgt WHERE data_source_id = :src"),
    text("UPDATE health_score SET data_source_id = :tgt WHERE data_source_id = :src"),
    # Fork rows keyed by data source cascade with it, so they move with the events. An identity that
    # could collide in the target belonged to a conflict folded above.
    text("UPDATE workout_source_identity SET data_source_id = :tgt WHERE data_source_id = :src"),
    # upload_id is unique per source: on a clash both staging trails are kept, told apart by row id
    text("""
        UPDATE workout_detail_upload u SET upload_id = left(u.upload_id, 55) || '#' || left(u.id::text, 8)
        WHERE u.data_source_id = :src
          AND EXISTS (SELECT 1 FROM workout_detail_upload t WHERE t.data_source_id = :tgt AND t.upload_id = u.upload_id)
    """),
    text("UPDATE workout_detail_upload SET data_source_id = :tgt WHERE data_source_id = :src"),
    text("""
        UPDATE data_source t SET
            device_type = COALESCE(t.device_type, s.device_type),
            software_version = COALESCE(t.software_version, s.software_version),
            user_connection_id = COALESCE(t.user_connection_id, s.user_connection_id)
        FROM data_source s WHERE t.id = :tgt AND s.id = :src
    """),
    text("DELETE FROM data_source WHERE id = :src"),
]

# Duplicate events across a user's sources of one provider, ranked most specific source first.
# Only users with several sources of a provider can have them. Groups spanning several device ids
# are different devices' records, not copies, so they are left alone. Tombstoned events are neither
# kept nor dropped: they hold a deleted workout's identity and stay as they are. A copy holding the
# published owned detail outranks the source ranking, so the event a consumer reads detail by survives.
_RANKED_DUPLICATES = """
    WITH multi_source AS (
        SELECT user_id, provider FROM data_source GROUP BY user_id, provider HAVING count(*) > 1
    ),
    multi_device AS (
        SELECT ds.user_id, ds.provider, e.category, e.start_datetime, e.end_datetime
        FROM event_record e
        JOIN data_source ds ON ds.id = e.data_source_id
        WHERE ds.device_id IS NOT NULL AND e.deleted_at IS NULL
        GROUP BY ds.user_id, ds.provider, e.category, e.start_datetime, e.end_datetime
        HAVING count(DISTINCT ds.device_id) > 1
    ),
    ranked AS (
        SELECT e.id,
               first_value(e.id) OVER w AS keep_id,
               row_number() OVER w AS rn
        FROM event_record e
        JOIN data_source ds ON ds.id = e.data_source_id
        JOIN multi_source ms ON ms.user_id = ds.user_id AND ms.provider = ds.provider
        -- At most one published generation per event (uq_workout_detail_generation_published)
        LEFT JOIN workout_detail_generation pg ON pg.event_record_id = e.id AND pg.is_published
        -- Meals are unique by external_id, so several can share one interval
        WHERE e.category <> 'meal' AND e.deleted_at IS NULL AND NOT EXISTS (
            SELECT 1 FROM multi_device m
            WHERE m.user_id = ds.user_id AND m.provider = ds.provider AND m.category = e.category
              AND m.start_datetime = e.start_datetime AND m.end_datetime = e.end_datetime
        )
        WINDOW w AS (
            PARTITION BY ds.user_id, ds.provider, e.category, e.start_datetime, e.end_datetime
            ORDER BY (pg.id IS NOT NULL) DESC,
                     (ds.device_id IS NOT NULL) DESC, (ds.source_app_id IS NOT NULL) DESC,
                     (ds.device_model IS NOT NULL) DESC,
                     (ds.source IS NOT NULL AND ds.source <> ds.provider::text) DESC,
                     ds.id, e.id
        )
    )
"""
_DUPLICATE_COUNT = text(_RANKED_DUPLICATES + "SELECT count(*) FROM ranked WHERE rn > 1")

# The ranking scans every event, so it runs once into a session temp table that the steps below read
_DROP_DUPLICATES = text("DROP TABLE IF EXISTS merge_duplicate_events")
_COLLECT_DUPLICATES = [
    _DROP_DUPLICATES,
    text(
        "CREATE TEMP TABLE merge_duplicate_events AS "
        + _RANKED_DUPLICATES
        + "SELECT id, keep_id, rn FROM ranked WHERE rn > 1"
    ),
    text("CREATE INDEX ON merge_duplicate_events (keep_id, rn)"),
    text("CREATE INDEX ON merge_duplicate_events (id)"),
    text("ANALYZE merge_duplicate_events"),
]
# Batches take a kept event's copies in rank order, so its best-ranked copy is seen first
_NEXT_DUPLICATES = text("SELECT id FROM merge_duplicate_events ORDER BY keep_id, rn LIMIT :batch_size")
# A score or details of the best-ranked dropped copy move to a kept event that lacks them
_DUPLICATE_SCORES = text("""
    UPDATE health_score h SET event_record_id = c.keep_id
    FROM (
        SELECT DISTINCT ON (r.keep_id, x.provider, x.category) x.id, r.keep_id
        FROM merge_duplicate_events r JOIN health_score x ON x.event_record_id = r.id
        WHERE r.id = ANY(:ids) AND NOT EXISTS (
            SELECT 1 FROM health_score k
            WHERE k.event_record_id = r.keep_id AND k.provider = x.provider AND k.category = x.category
        )
        ORDER BY r.keep_id, x.provider, x.category, r.rn
    ) c
    WHERE h.id = c.id
""")
_DUPLICATE_DETAILS = [
    text(f"""
        UPDATE {table} d SET record_id = c.keep_id
        FROM (
            SELECT DISTINCT ON (r.keep_id) r.id, r.keep_id
            FROM merge_duplicate_events r JOIN {table} x ON x.record_id = r.id
            WHERE r.id = ANY(:ids) AND NOT EXISTS (SELECT 1 FROM {table} k WHERE k.record_id = r.keep_id)
            ORDER BY r.keep_id, r.rn
        ) c
        WHERE d.record_id = c.id
    """)
    for table in _DETAIL_TABLES
]
# Owned detail of dropped copies (fork). Every generation moves: appended after the kept event's own
# numbers, and published only when the kept event has no published generation (then the best-ranked
# copy's). The family rows (routes, streams, structure) hang off the generation and move with it.
_FOLD_GENERATIONS = text("""
    UPDATE workout_detail_generation g
    SET event_record_id = m.keep_id, generation_number = m.new_number, is_published = m.stays_published
    FROM (
        SELECT x.id, r.keep_id,
               COALESCE((SELECT max(k.generation_number) FROM workout_detail_generation k
                         WHERE k.event_record_id = r.keep_id), 0)
               + row_number() OVER (PARTITION BY r.keep_id ORDER BY r.rn, x.generation_number) AS new_number,
               COALESCE(
                   x.is_published
                   AND NOT EXISTS (SELECT 1 FROM workout_detail_generation k
                                   WHERE k.event_record_id = r.keep_id AND k.is_published)
                   AND r.rn = min(r.rn) FILTER (WHERE x.is_published) OVER (PARTITION BY r.keep_id),
                   false
               ) AS stays_published
        FROM merge_duplicate_events r JOIN workout_detail_generation x ON x.event_record_id = r.id
        WHERE r.id = ANY(:ids)
    ) m
    WHERE g.id = m.id
""")
# The best-ranked copy's source identity moves to a kept event that has none, unless the kept event's
# source already holds that UUID or sync identifier for another workout. The outer DISTINCT ONs keep
# two kept events of one source from receiving the same identity key in one batch.
_FOLD_IDENTITIES = text("""
    UPDATE workout_source_identity w SET event_record_id = c.keep_id, data_source_id = c.keep_source_id
    FROM (
        SELECT DISTINCT ON (keep_source_id, sync_key) id, keep_id, keep_source_id
        FROM (
            SELECT DISTINCT ON (keep_source_id, uuid_key) id, keep_id, keep_source_id, sync_key
            FROM (
                SELECT DISTINCT ON (r.keep_id) x.id, r.keep_id, k.data_source_id AS keep_source_id,
                       COALESCE(x.healthkit_workout_uuid, x.id::text) AS uuid_key,
                       COALESCE(COALESCE(x.source_bundle_id, '') || '/' || x.healthkit_sync_identifier, x.id::text)
                           AS sync_key
                FROM merge_duplicate_events r
                JOIN workout_source_identity x ON x.event_record_id = r.id
                JOIN event_record k ON k.id = r.keep_id
                WHERE r.id = ANY(:ids)
                  AND NOT EXISTS (SELECT 1 FROM workout_source_identity o WHERE o.event_record_id = r.keep_id)
                  AND NOT EXISTS (
                      SELECT 1 FROM workout_source_identity o
                      WHERE o.data_source_id = k.data_source_id AND o.id <> x.id
                        AND (o.healthkit_workout_uuid = x.healthkit_workout_uuid
                             OR (o.healthkit_sync_identifier = x.healthkit_sync_identifier
                                 AND COALESCE(o.source_bundle_id, '') = COALESCE(x.source_bundle_id, '')))
                  )
                ORDER BY r.keep_id, r.rn
            ) per_kept_event
            ORDER BY keep_source_id, uuid_key, keep_id
        ) per_uuid
        ORDER BY keep_source_id, sync_key, keep_id
    ) c
    WHERE w.id = c.id
""")
# Rows that would be nulled by the delete (ON DELETE SET NULL) follow the workout instead
_FOLD_REFERENCES = [
    text(f"""
        UPDATE {table} o SET event_record_id = r.keep_id
        FROM merge_duplicate_events r
        WHERE r.id = ANY(:ids) AND o.event_record_id = r.id
    """)
    for table in ("workout_detail_revision_outbox", "strava_activity_refresh")
]
# Identities still on a dropped copy go with it: the kept event's own identity stands
_DISCARDED_IDENTITIES = text("SELECT count(*) FROM workout_source_identity WHERE event_record_id = ANY(:ids)")
# Dropped copies are deleted by primary key; a join against the temp table would scan event_record
_DELETE_EVENTS = text("DELETE FROM event_record WHERE id = ANY(:ids)")
_FORGET_DUPLICATES = text("DELETE FROM merge_duplicate_events WHERE id = ANY(:ids)")


def _rowcount(db: Session, query: TextClause, params: dict) -> int:
    return db.execute(query, params).rowcount  # ty: ignore[unresolved-attribute]


def _move_in_batches(db: Session, statements: _BatchStatements, src: UUID, tgt: UUID) -> None:
    while True:
        bound = db.execute(statements.nth_key, {"src": src, "offset": _BATCH_SIZE - 1}).mappings().first()
        last = bound is None
        if last:
            bound = db.execute(statements.last_key, {"src": src}).mappings().first()
        if bound is None:
            return
        params = {"src": src, "tgt": tgt, **bound}
        db.execute(statements.drop_copies, params)
        db.execute(statements.move, params)
        db.commit()
        if last:
            return


@dataclass(frozen=True)
class _FoldStats:
    removed: int = 0
    generations_moved: int = 0
    identities_discarded: int = 0

    def __add__(self, other: "_FoldStats") -> "_FoldStats":
        return _FoldStats(
            self.removed + other.removed,
            self.generations_moved + other.generations_moved,
            self.identities_discarded + other.identities_discarded,
        )


def _fold_events(db: Session, ids: list[UUID]) -> _FoldStats:
    """Fold the dropped copies ``ids`` (rows of merge_duplicate_events) into their kept events, then delete them.

    Does not commit. Upstream's scores and details move first, then the fork's owned detail, so the
    delete's cascade only takes what the kept event already holds a copy of.
    """
    params = {"ids": ids}
    for query in (_DUPLICATE_SCORES, *_DUPLICATE_DETAILS):
        db.execute(query, params)
    generations_moved = _rowcount(db, _FOLD_GENERATIONS, params)
    db.execute(_FOLD_IDENTITIES, params)
    for query in _FOLD_REFERENCES:
        db.execute(query, params)
    identities_discarded = db.execute(_DISCARDED_IDENTITIES, params).scalar() or 0
    removed = _rowcount(db, _DELETE_EVENTS, params)
    db.execute(_FORGET_DUPLICATES, params)
    return _FoldStats(removed, generations_moved, identities_discarded)


def _fold_source_conflicts(db: Session, src: UUID, tgt: UUID) -> _FoldStats:
    """Fold every event of ``src`` that collides with one of ``tgt`` into its kept copy. Does not commit."""
    stats = _FoldStats()
    while True:
        db.execute(_DROP_DUPLICATES)
        db.execute(_COLLECT_SOURCE_CONFLICTS, {"src": src, "tgt": tgt})
        ids = list(db.execute(_CONFLICT_IDS).scalars())
        if not ids:
            db.execute(_DROP_DUPLICATES)
            return stats
        # Each round removes at least one event, so the loop ends
        stats += _fold_events(db, ids)


def _remove_duplicate_events(db: Session) -> _FoldStats:
    for query in _COLLECT_DUPLICATES:
        db.execute(query)
    db.commit()
    stats = _FoldStats()
    while ids := list(db.execute(_NEXT_DUPLICATES, {"batch_size": _BATCH_SIZE}).scalars()):
        stats += _fold_events(db, ids)
        db.commit()
    db.execute(_DROP_DUPLICATES)
    db.commit()
    return stats


def merge_duplicate_data_sources(db: Session, *, dry_run: bool) -> dict[str, int]:
    """Run both phases, committing as it goes.

    The session must stay on one connection (see main): the lock timeout and the duplicates temp table
    are connection state.
    """
    db.execute(_LOCK_TIMEOUT)
    params = {"placeholders": sorted(DEVICE_MODEL_PLACEHOLDERS), "platforms": list(GOOGLE_PLATFORMS)}
    renamed = merged = failed = 0
    folded = _FoldStats()
    for row in db.execute(_RENAME_CANDIDATES, params).mappings().all():
        src: UUID = row["id"]
        target = db.execute(
            _TARGET,
            {
                "user_id": row["user_id"],
                "provider": row["provider"],
                "src": src,
                "model": row["new_model"],
                "source": row["new_source"],
            },
        ).scalar()
        if target is None:
            steps = [(_RENAME, {"src": src, "model": row["new_model"], "source": row["new_source"]})]
        else:
            steps = [(step, {"src": src, "tgt": target}) for step in _MERGE_STEPS]
        if not dry_run:
            # One bad source (e.g. a row a concurrent sync just wrote) must not stop the others;
            # its committed batches stay and the next run finishes it
            try:
                source_folds = _FoldStats()
                if target is not None:
                    for statements in _BATCHES:
                        _move_in_batches(db, statements, src, target)
                    # Same transaction as the steps: the conflicts it folds are what makes the move safe
                    source_folds = _fold_source_conflicts(db, src, target)
                for query, query_params in steps:
                    db.execute(query, query_params)
                db.commit()
                folded += source_folds
            except SQLAlchemyError as e:
                db.rollback()
                failed += 1
                log_and_capture_error(
                    e, logger, f"Skipped merging data source {src}: {e}", extra={"data_source_id": str(src)}
                )
                continue
        if target is None:
            renamed += 1
        else:
            merged += 1

    duplicates = 0
    if dry_run:
        duplicates = db.execute(_DUPLICATE_COUNT).scalar() or 0
    else:
        try:
            removed = _remove_duplicate_events(db)
            duplicates = removed.removed
            folded += replace(removed, removed=0)
        except SQLAlchemyError as e:
            db.rollback()
            failed += 1
            log_and_capture_error(e, logger, f"Skipped removing duplicate events: {e}")

    result = {
        "renamed_sources": renamed,
        "merged_sources": merged,
        "duplicate_events_removed": duplicates,
        "failed": failed,
    }
    verb = "Would" if dry_run else "Did"
    print(
        f"{verb}: rename {renamed} data source(s), merge {merged} into an existing one, "
        f"remove {duplicates} duplicate event(s)" + (f"; skipped {failed} that failed" if failed else "")
    )
    if folded.removed or folded.generations_moved or folded.identities_discarded:
        print(
            f"Folded {folded.removed} colliding event(s) of merged sources; moved {folded.generations_moved} "
            f"owned-detail generation(s) to kept events; {folded.identities_discarded} superseded source "
            "identity row(s) went with their dropped event"
        )
    if dry_run:
        print("\nDry run — no changes made.")
    return result


def _migrate(db: Session, dry_run: bool) -> bool:
    result = merge_duplicate_data_sources(db, dry_run=dry_run)
    if dry_run:
        return False
    if not any(result.values()):
        print("Nothing to do — no split data sources or duplicate events found.")
    elif not result["failed"]:
        print("Done.")
    return not result["failed"]


def main(dry_run: bool) -> None:
    with engine.connect() as connection, Session(bind=connection) as db:
        data_migration_service.run(db, "merge_duplicate_data_sources", lambda: _migrate(db, dry_run), dry_run=dry_run)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="Preview affected rows without modifying data")
    args = parser.parse_args()
    main(dry_run=args.dry_run)
