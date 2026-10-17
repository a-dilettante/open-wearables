"""Repository for archival settings and archive table operations."""

import time
import uuid
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from typing import Literal, NamedTuple, TypedDict
from uuid import UUID

from sqlalchemy import ColumnElement, Date, Select, Subquery, case, cast, func, or_, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import InstrumentedAttribute

from app.database import INCLUDE_DELETED, DbSession
from app.models import (
    DataPointSeries,
    DataPointSeriesArchive,
    DataSource,
    EventRecord,
    StravaActivityRefresh,
    WorkoutDetails,
    WorkoutRouteManifest,
    WorkoutStreamManifest,
)
from app.models.archival_setting import ArchivalSetting
from app.models.series_type_definition import SeriesTypeDefinition
from app.repositories.repositories import exclude_unreceipted_strava_source, timeline_key_column, utc_bucket_start
from app.schemas.enums import (
    AGGREGATION_METHOD_BY_TYPE,
    AggregationMethod,
    ProviderName,
    SeriesType,
    TimelineBucket,
    TimelineGroupBy,
    get_series_type_from_id,
    get_series_type_id,
)

# ---------------------------------------------------------------------------
# Archival Settings repository
# ---------------------------------------------------------------------------


class ArchivalSettingRepository:
    """Manages the singleton archival_settings row (id=1 enforced by check constraint)."""

    def get(self, db: DbSession) -> ArchivalSetting:
        """Return the current archival settings (singleton row with id=1)."""
        return db.query(ArchivalSetting).filter(ArchivalSetting.id == 1).one()

    def update(self, db: DbSession, archive_after_days: int | None, delete_after_days: int | None) -> ArchivalSetting:
        """Update archival settings."""
        setting = self.get(db)
        setting.archive_after_days = archive_after_days
        setting.delete_after_days = delete_after_days
        db.commit()
        db.refresh(setting)
        return setting


# ---------------------------------------------------------------------------
# Data-point archive repository
# ---------------------------------------------------------------------------

ARCHIVE_BATCH_SIZE = 5_000
# Safety limits to prevent overloading the DB on initial runs
MAX_ROWS_PER_RUN = 500_000  # Stop after archiving this many rows per invocation
MAX_SECONDS_PER_RUN = 120  # Stop after this many seconds per invocation

StravaExpiryCountKey = Literal[
    "detail_payloads_cleared",
    "streams_payloads_cleared",
    "stream_manifests_deleted",
    "route_manifests_deleted",
    "legacy_samples_deleted",
    "legacy_archive_rows_deleted",
]


class BatchedRun(NamedTuple):
    """Rows a capped batch loop handled, and whether it got through all of them."""

    rows: int
    complete: bool


class StravaExpiryCleanupCounts(TypedDict):
    """Rows scrubbed by one bounded pass of the Strava material cleanup."""

    detail_payloads_cleared: int
    streams_payloads_cleared: int
    stream_manifests_deleted: int
    route_manifests_deleted: int
    legacy_workout_details_deleted: int
    legacy_event_scalars_cleared: int
    legacy_samples_deleted: int
    legacy_archive_rows_deleted: int
    processed_rows: int
    cap_reached: bool
    backlog_remaining: bool


class DataPointSeriesArchiveRepository:
    """Handles aggregation, insertion, and deletion for the archive table."""

    def get_storage_estimate(self, db: DbSession) -> dict:
        """Get storage sizes for ALL user tables from pg_catalog.

        Returns live / archive / other breakdowns so the frontend can visualise
        growth projections accurately.  Also queries the actual date span of
        live data so the frontend doesn't have to guess.
        """
        result = db.execute(
            text("""
                SELECT
                    relname,
                    pg_relation_size(relid) AS data_bytes,
                    pg_indexes_size(relid) AS index_bytes,
                    pg_total_relation_size(relid) AS total_bytes,
                    n_live_tup AS row_count
                FROM pg_catalog.pg_stat_user_tables
            """)
        ).fetchall()

        live_data_bytes = 0
        live_index_bytes = 0
        live_rows = 0
        archive_data_bytes = 0
        archive_index_bytes = 0
        archive_rows = 0
        other_bytes = 0

        for row in result:
            if row.relname == "data_point_series":
                live_data_bytes = row.data_bytes
                live_index_bytes = row.index_bytes
                live_rows = row.row_count
            elif row.relname == "data_point_series_archive":
                archive_data_bytes = row.data_bytes
                archive_index_bytes = row.index_bytes
                archive_rows = row.row_count
            else:
                other_bytes += row.total_bytes

        # Query the actual date span of live data for accurate estimation.
        live_span_days = 0
        if live_rows > 0:
            span = db.execute(
                text("""
                    SELECT EXTRACT(DAY FROM MAX(recorded_at) - MIN(recorded_at))::int AS span
                    FROM data_point_series
                """)
            ).scalar()
            live_span_days = max(span or 0, 1)

        live_total = live_data_bytes + live_index_bytes
        archive_total = archive_data_bytes + archive_index_bytes
        total = live_total + archive_total + other_bytes

        avg_live = (live_total / live_rows) if live_rows else 0.0
        avg_archive = (archive_total / archive_rows) if archive_rows else 0.0

        return {
            "live_data_bytes": live_data_bytes,
            "live_index_bytes": live_index_bytes,
            "archive_data_bytes": archive_data_bytes,
            "archive_index_bytes": archive_index_bytes,
            "other_tables_bytes": other_bytes,
            "total_bytes": total,
            "live_row_count": live_rows,
            "archive_row_count": archive_rows,
            "avg_bytes_per_live_row": round(avg_live, 1),
            "avg_bytes_per_archive_row": round(avg_archive, 1),
            "live_data_span_days": live_span_days,
            "live_total_pretty": _pretty_bytes(live_total),
            "live_data_pretty": _pretty_bytes(live_data_bytes),
            "live_index_pretty": _pretty_bytes(live_index_bytes),
            "archive_total_pretty": _pretty_bytes(archive_total),
            "archive_data_pretty": _pretty_bytes(archive_data_bytes),
            "archive_index_pretty": _pretty_bytes(archive_index_bytes),
            "other_tables_pretty": _pretty_bytes(other_bytes),
            "total_pretty": _pretty_bytes(total),
        }

    def archive_data_before(self, db: DbSession, cutoff_date: date) -> BatchedRun:
        """Aggregate live rows older than *cutoff_date* into the archive table.

        For each (data_source_id, series_type_definition_id, date):
        1. Compute the aggregate value using the type's AggregationMethod (sum/avg/max).
        2. UPSERT into archive table (on conflict → update with re-calculated value).
        3. DELETE original live rows.

        Safety: stops after MAX_ROWS_PER_RUN rows or MAX_SECONDS_PER_RUN seconds
        to avoid overwhelming the server on the first run. The next Celery
        invocation will continue where this one left off.

        Returns the number of live rows removed, and whether none older are left.
        """
        total_deleted = 0
        start_time = time.monotonic()

        # Process in batches to avoid excessive memory usage
        while True:
            # Safety check: stop if we've processed enough or taken too long
            elapsed = time.monotonic() - start_time
            if total_deleted >= MAX_ROWS_PER_RUN:
                break
            if elapsed >= MAX_SECONDS_PER_RUN:
                break

            # Step 1: Find data_source_ids with archivable data (batch by source)
            source_ids = (
                db.query(DataPointSeries.data_source_id)
                .join(DataSource, DataPointSeries.data_source_id == DataSource.id)
                .filter(cast(DataPointSeries.recorded_at, Date) < cutoff_date)
                .filter(DataSource.provider != ProviderName.STRAVA)
                .distinct()
                .limit(10)
                .all()
            )

            if not source_ids:
                return BatchedRun(total_deleted, complete=True)

            source_id_list = [s[0] for s in source_ids]

            # Step 2: Group by (source, type, date) and compute all aggregates
            # We'll post-process to select the correct one per type
            raw_aggregates = (
                db.query(
                    DataPointSeries.data_source_id,
                    DataPointSeries.series_type_definition_id,
                    cast(DataPointSeries.recorded_at, Date).label("date"),
                    func.avg(DataPointSeries.value).label("avg_value"),
                    func.min(DataPointSeries.value).label("min_value"),
                    func.max(DataPointSeries.value).label("max_value"),
                    func.sum(DataPointSeries.value).label("sum_value"),
                    # Prefer-daily split for SUM series: a daily total must not be added to
                    # its own intraday samples. NULL is_daily_total counts as a sample.
                    func.sum(case((DataPointSeries.is_daily_total.is_(True), DataPointSeries.value))).label(
                        "daily_sum_value"
                    ),
                    func.sum(case((DataPointSeries.is_daily_total.isnot(True), DataPointSeries.value))).label(
                        "sample_sum_value"
                    ),
                    func.count(DataPointSeries.id).label("sample_count"),
                )
                .filter(
                    DataPointSeries.data_source_id.in_(source_id_list),
                    cast(DataPointSeries.recorded_at, Date) < cutoff_date,
                )
                .group_by(
                    DataPointSeries.data_source_id,
                    DataPointSeries.series_type_definition_id,
                    cast(DataPointSeries.recorded_at, Date),
                )
                .all()
            )

            if not raw_aggregates:
                return BatchedRun(total_deleted, complete=True)

            # Step 3: For each group, pick the correct aggregate column based on series type
            values_list = []
            for row in raw_aggregates:
                try:
                    series_type = get_series_type_from_id(row.series_type_definition_id)
                    method = AGGREGATION_METHOD_BY_TYPE.get(series_type, AggregationMethod.AVG)

                    if method == AggregationMethod.SUM:
                        # Prefer the daily total when present, else sum the samples
                        # (mirrors get_daily_activity_aggregates — no daily+intraday double-count).
                        value = row.daily_sum_value if row.daily_sum_value is not None else row.sample_sum_value
                    elif method == AggregationMethod.MAX:
                        value = row.max_value
                    else:  # AVG
                        value = row.avg_value

                    values_list.append(
                        {
                            "id": _deterministic_uuid(row.data_source_id, row.series_type_definition_id, row.date),
                            "data_source_id": row.data_source_id,
                            "series_type_definition_id": row.series_type_definition_id,
                            "bucket_start_at": datetime.combine(row.date, datetime.min.time(), tzinfo=timezone.utc),
                            "aggregation_type": method.value,
                            "value": value,
                            "sample_count": row.sample_count,
                        }
                    )
                except KeyError:
                    # Unknown series type ID — skip this aggregate but don't
                    # delete the corresponding live rows either.
                    continue

            if not values_list:
                # All series types in this batch were unknown — skip without
                # deleting to avoid data loss.
                continue

            # Step 4: Upsert into archive
            for i in range(0, len(values_list), ARCHIVE_BATCH_SIZE):
                chunk = values_list[i : i + ARCHIVE_BATCH_SIZE]
                stmt = insert(DataPointSeriesArchive).values(chunk)
                stmt = stmt.on_conflict_do_update(
                    constraint="uq_archive_source_type_start_agg",
                    set_={
                        "value": stmt.excluded.value,
                        "sample_count": stmt.excluded.sample_count,
                    },
                )
                db.execute(stmt)

            # Step 5: Delete the live rows we just archived
            deleted_count = (
                db.query(DataPointSeries)
                .filter(
                    DataPointSeries.data_source_id.in_(source_id_list),
                    cast(DataPointSeries.recorded_at, Date) < cutoff_date,
                )
                .delete(synchronize_session=False)
            )
            total_deleted += deleted_count

            db.commit()

        return BatchedRun(total_deleted, complete=False)

    def cleanup_expired_strava_material(self, db: DbSession, now: datetime) -> StravaExpiryCleanupCounts:
        """Scrub expired Strava receipts and old raw copies without touching identities.

        The component deadline, not a workout-time window, expires generation
        families and receipt JSON. Legacy rows have no refresh identity and
        therefore fail closed at every read; their seven-day ingest-age cutoff
        is only a safe physical-purge bound. ``DataPointSeries.parent_external_id``
        may be absent, so this query is scoped to exact Strava data sources and
        row creation age, never to a workout's time interval. Missing or invalid
        component deadlines fail closed. One bounded batch per family per round
        prevents a large receipt backlog from starving manifests or legacy rows.
        The row budget counts explicit mutations, including both mutations for
        a legacy event; chunk cascades are not counted. The time budget is checked
        between batches, not a statement timeout or physical-retention deadline.
        """
        old_material_cutoff = now - timedelta(days=7)
        started_at = time.monotonic()
        processed_rows = 0
        families: list[tuple[StravaExpiryCountKey | None, Select[tuple[UUID]], Callable[[list[UUID]], int], int]] = []
        counts = StravaExpiryCleanupCounts(
            detail_payloads_cleared=0,
            streams_payloads_cleared=0,
            stream_manifests_deleted=0,
            route_manifests_deleted=0,
            legacy_workout_details_deleted=0,
            legacy_event_scalars_cleared=0,
            legacy_samples_deleted=0,
            legacy_archive_rows_deleted=0,
            processed_rows=0,
            cap_reached=False,
            backlog_remaining=False,
        )

        def invalid_or_due(
            fetched_at: InstrumentedAttribute[datetime | None], expires_at: InstrumentedAttribute[datetime | None]
        ) -> ColumnElement[bool]:
            return or_(
                expires_at.is_(None),
                fetched_at.is_(None),
                expires_at <= now,
                expires_at <= fetched_at,
                expires_at > fetched_at + timedelta(days=7),
            )

        def add_family(
            count_key: StravaExpiryCountKey | None,
            id_query: Select[tuple[UUID]],
            apply_batch: Callable[[list[UUID]], int],
            rows_per_id: int = 1,
        ) -> None:
            families.append((count_key, id_query, apply_batch, rows_per_id))

        add_family(
            "detail_payloads_cleared",
            select(StravaActivityRefresh.id)
            .where(
                StravaActivityRefresh.detail_payload.is_not(None),
                invalid_or_due(StravaActivityRefresh.detail_fetched_at, StravaActivityRefresh.detail_expires_at),
            )
            .order_by(StravaActivityRefresh.detail_expires_at.asc().nulls_first(), StravaActivityRefresh.id),
            lambda ids: (
                db.query(StravaActivityRefresh)
                .filter(StravaActivityRefresh.id.in_(ids))
                .update({StravaActivityRefresh.detail_payload: None}, synchronize_session=False)
            ),
        )
        add_family(
            "streams_payloads_cleared",
            select(StravaActivityRefresh.id)
            .where(
                StravaActivityRefresh.streams_payload.is_not(None),
                invalid_or_due(StravaActivityRefresh.streams_fetched_at, StravaActivityRefresh.streams_expires_at),
            )
            .order_by(StravaActivityRefresh.streams_expires_at.asc().nulls_first(), StravaActivityRefresh.id),
            lambda ids: (
                db.query(StravaActivityRefresh)
                .filter(StravaActivityRefresh.id.in_(ids))
                .update({StravaActivityRefresh.streams_payload: None}, synchronize_session=False)
            ),
        )
        add_family(
            "stream_manifests_deleted",
            select(WorkoutStreamManifest.id)
            .where(
                WorkoutStreamManifest.source_provider == ProviderName.STRAVA.value,
                invalid_or_due(WorkoutStreamManifest.source_fetched_at, WorkoutStreamManifest.source_expires_at),
            )
            .order_by(WorkoutStreamManifest.source_expires_at.asc().nulls_first(), WorkoutStreamManifest.id),
            lambda ids: (
                db.query(WorkoutStreamManifest)
                .filter(WorkoutStreamManifest.id.in_(ids))
                .delete(synchronize_session=False)
            ),
        )
        add_family(
            "route_manifests_deleted",
            select(WorkoutRouteManifest.id)
            .where(
                WorkoutRouteManifest.source_provider == ProviderName.STRAVA.value,
                invalid_or_due(WorkoutRouteManifest.source_fetched_at, WorkoutRouteManifest.source_expires_at),
            )
            .order_by(WorkoutRouteManifest.source_expires_at.asc().nulls_first(), WorkoutRouteManifest.id),
            lambda ids: (
                db.query(WorkoutRouteManifest)
                .filter(WorkoutRouteManifest.id.in_(ids))
                .delete(synchronize_session=False)
            ),
        )

        legacy_details_exist = (
            select(WorkoutDetails.record_id).where(WorkoutDetails.record_id == EventRecord.id).exists()
        )

        def scrub_legacy_event_batch(ids: list[UUID]) -> int:
            details_deleted = (
                db.query(WorkoutDetails).filter(WorkoutDetails.record_id.in_(ids)).delete(synchronize_session=False)
            )
            scalars_cleared = (
                db.query(EventRecord)
                .filter(
                    EventRecord.id.in_(ids),
                    or_(
                        EventRecord.type.is_not(None),
                        EventRecord.duration_seconds.is_not(None),
                        EventRecord.zone_offset.is_not(None),
                    ),
                )
                .execution_options(**{INCLUDE_DELETED: True})
                .update(
                    {
                        EventRecord.type: None,
                        EventRecord.duration_seconds: None,
                        EventRecord.zone_offset: None,
                    },
                    synchronize_session=False,
                )
            )
            counts["legacy_workout_details_deleted"] += details_deleted
            counts["legacy_event_scalars_cleared"] += scalars_cleared
            return details_deleted + scalars_cleared

        legacy_event_material_ids = (
            select(EventRecord.id)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .where(
                DataSource.provider == ProviderName.STRAVA,
                EventRecord.created_at <= old_material_cutoff,
                or_(
                    EventRecord.type.is_not(None),
                    EventRecord.duration_seconds.is_not(None),
                    EventRecord.zone_offset.is_not(None),
                    legacy_details_exist,
                ),
            )
            .order_by(EventRecord.created_at, EventRecord.id)
            .execution_options(**{INCLUDE_DELETED: True})
        )
        add_family(None, legacy_event_material_ids, scrub_legacy_event_batch, rows_per_id=2)

        strava_source_ids = select(DataSource.id).where(DataSource.provider == ProviderName.STRAVA)
        add_family(
            "legacy_samples_deleted",
            select(DataPointSeries.id)
            .where(
                DataPointSeries.data_source_id.in_(strava_source_ids),
                DataPointSeries.created_at <= old_material_cutoff,
            )
            .order_by(DataPointSeries.created_at, DataPointSeries.id),
            lambda ids: db.query(DataPointSeries).filter(DataPointSeries.id.in_(ids)).delete(synchronize_session=False),
        )
        add_family(
            "legacy_archive_rows_deleted",
            select(DataPointSeriesArchive.id)
            .where(DataPointSeriesArchive.data_source_id.in_(strava_source_ids))
            .order_by(DataPointSeriesArchive.bucket_start_at, DataPointSeriesArchive.id),
            lambda ids: (
                db.query(DataPointSeriesArchive)
                .filter(DataPointSeriesArchive.id.in_(ids))
                .delete(synchronize_session=False)
            ),
        )

        # Minute rotation also spreads progress across scheduled invocations
        # whose row/time budgets cannot complete a whole round. No new cursor
        # store is needed; the database retains each family's remaining work.
        first = int(now.timestamp() // 60) % len(families)
        families = families[first:] + families[:first]
        quota = min(ARCHIVE_BATCH_SIZE, max(1, MAX_ROWS_PER_RUN // sum(row[3] for row in families)))
        while processed_rows < MAX_ROWS_PER_RUN:
            progress = False
            for count_key, id_query, apply_batch, rows_per_id in families:
                if time.monotonic() - started_at >= MAX_SECONDS_PER_RUN:
                    counts["cap_reached"] = True
                    break
                batch_size = min(quota, (MAX_ROWS_PER_RUN - processed_rows) // rows_per_id)
                if batch_size == 0:
                    counts["cap_reached"] = True
                    continue
                ids = list(db.scalars(id_query.limit(batch_size)).all())
                if not ids:
                    continue
                affected = apply_batch(ids)
                if affected:
                    if count_key is not None:
                        counts[count_key] += affected
                    processed_rows += affected
                    progress = True
                    db.commit()
            if not progress or time.monotonic() - started_at >= MAX_SECONDS_PER_RUN:
                break
        counts["processed_rows"] = processed_rows
        counts["cap_reached"] = (
            counts["cap_reached"]
            or processed_rows >= MAX_ROWS_PER_RUN
            or time.monotonic() - started_at >= MAX_SECONDS_PER_RUN
        )
        # Bounded ID-only existence projections; no payloads or unbounded count.
        # LIMIT bounds returned rows, not database scan time. This is a snapshot
        # of backlog after the pass and can change with concurrent writes.
        counts["backlog_remaining"] = any(
            db.scalar(query.order_by(None).limit(1)) is not None for _, query, _, _ in families
        )
        return counts

    def delete_archive_before(self, db: DbSession, cutoff_date: date) -> int:
        """Permanently delete archive rows older than *cutoff_date*.

        Returns the number of rows deleted.
        """
        deleted = (
            db.query(DataPointSeriesArchive)
            .filter(
                DataPointSeriesArchive.bucket_start_at
                < datetime.combine(cutoff_date, datetime.min.time(), tzinfo=timezone.utc)
            )
            .delete(synchronize_session=False)
        )
        db.commit()
        return deleted

    def delete_live_before(self, db: DbSession, cutoff_date: date) -> BatchedRun:
        """Permanently delete live rows older than *cutoff_date*.

        Used when retention policy is active without archival — data is
        simply discarded instead of being aggregated first.

        Uses a subquery + DELETE pattern because PostgreSQL does not support
        ``DELETE ... LIMIT`` and SQLAlchemy's ``Query.delete()`` rejects
        queries with ``.limit()``.

        Respects the same safety limits as archive_data_before.

        Returns the number of live rows deleted, and whether none older are left.
        """
        total_deleted = 0
        start_time = time.monotonic()

        while True:
            elapsed = time.monotonic() - start_time
            if total_deleted >= MAX_ROWS_PER_RUN or elapsed >= MAX_SECONDS_PER_RUN:
                break

            ids_to_delete = (
                db.query(DataPointSeries.id)
                .filter(cast(DataPointSeries.recorded_at, Date) < cutoff_date)
                .limit(ARCHIVE_BATCH_SIZE)
                .subquery()
            )
            deleted = (
                db.query(DataPointSeries)
                .filter(DataPointSeries.id.in_(ids_to_delete))  # ty:ignore[invalid-argument-type]
                .delete(synchronize_session=False)
            )

            if deleted == 0:
                return BatchedRun(total_deleted, complete=True)

            total_deleted += deleted
            db.commit()

        return BatchedRun(total_deleted, complete=False)

    def get_user_counts_by_provider_and_type_from_archive(
        self,
        db: DbSession,
        user_id: UUID,
        start_datetime: datetime | None = None,
        end_datetime: datetime | None = None,
    ) -> list[tuple[str, str, int]]:
        """Archived data point counts for a user, grouped by provider and series type.

        The counterpart of ``get_user_counts_by_provider_and_type`` on the live table, which
        once archival is enabled no longer holds anything older than the cutoff.

        Returns (provider, series_type_code, count) tuples.
        """
        days = self._deduped_archive_days(db, user_id, _archive_range_filters(start_datetime, end_datetime))
        rows = (
            db.query(DataSource.provider, SeriesTypeDefinition.code, func.sum(days.c.sample_count).label("total"))
            .select_from(days)
            .join(DataSource, days.c.data_source_id == DataSource.id)
            .join(SeriesTypeDefinition, days.c.series_type_definition_id == SeriesTypeDefinition.id)
            .group_by(DataSource.provider, SeriesTypeDefinition.code)
            .all()
        )
        return [(provider, code, int(total)) for provider, code, total in rows]

    def get_user_timeline_counts_from_archive(
        self,
        db: DbSession,
        user_id: UUID,
        bucket: TimelineBucket,
        group_by: TimelineGroupBy,
        start_datetime: datetime | None = None,
        end_datetime: datetime | None = None,
        provider: ProviderName | None = None,
    ) -> list[tuple[str, date, int]]:
        """Archived data point counts for a user, bucketed by time like the live timeline.

        Without this an archived stretch of history renders as an empty gap, which is exactly
        what the timeline exists to make visible.

        Returns (key, bucket_start, count) for non-empty buckets only.
        """
        days = self._deduped_archive_days(db, user_id, _archive_range_filters(start_datetime, end_datetime))
        bucket_start = utc_bucket_start(bucket, days.c.bucket_start_at)
        key_column = timeline_key_column(group_by)

        query = (
            db.query(key_column, bucket_start, func.sum(days.c.sample_count).label("total"))
            .select_from(days)
            .join(DataSource, days.c.data_source_id == DataSource.id)
        )
        if group_by is TimelineGroupBy.SERIES_TYPE:
            query = query.join(SeriesTypeDefinition, days.c.series_type_definition_id == SeriesTypeDefinition.id)
        if provider is not None:
            query = query.filter(DataSource.provider == provider)

        rows = query.group_by(key_column, bucket_start).order_by(key_column, bucket_start).all()
        return [(key, bucket_start_value, int(total)) for key, bucket_start_value, total in rows]

    def _deduped_archive_days(
        self,
        db: DbSession,
        user_id: UUID,
        range_filters: list[ColumnElement[bool]],
    ) -> Subquery:
        """One row per archived day of one user, so each day's samples are counted once.

        ``aggregation_type`` is part of the archive's unique key, so a day whose series type
        changed aggregation method has more than one row for the same samples.
        """
        return (
            db.query(
                DataPointSeriesArchive.data_source_id.label("data_source_id"),
                DataPointSeriesArchive.series_type_definition_id.label("series_type_definition_id"),
                DataPointSeriesArchive.bucket_start_at.label("bucket_start_at"),
                func.max(DataPointSeriesArchive.sample_count).label("sample_count"),
            )
            .join(DataSource, DataPointSeriesArchive.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                exclude_unreceipted_strava_source(),
                *range_filters,
            )
            .group_by(
                DataPointSeriesArchive.data_source_id,
                DataPointSeriesArchive.series_type_definition_id,
                DataPointSeriesArchive.bucket_start_at,
            )
            .subquery()
        )

    def get_daily_activity_aggregates_from_archive(
        self,
        db: DbSession,
        user_id: UUID,
        start_date: datetime,
        end_date: datetime,
        series_type_ids: list[int],
    ) -> list[dict]:
        """Query the archive table for daily activity aggregates.

        Returns dicts compatible with the live-table activity aggregate format
        so the summaries service can merge both result sets.
        """
        steps_id = get_series_type_id(SeriesType.steps)
        energy_id = get_series_type_id(SeriesType.active_energy)
        basal_energy_id = get_series_type_id(SeriesType.basal_energy)
        total_energy_id = get_series_type_id(SeriesType.total_energy)
        hr_id = get_series_type_id(SeriesType.heart_rate)
        distance_id = get_series_type_id(SeriesType.distance_walking_running)
        flights_id = get_series_type_id(SeriesType.flights_climbed)
        active_time_id = get_series_type_id(SeriesType.active_time)

        # Ensure we filter using UTC datetime range
        start_ts = start_date
        if isinstance(start_ts, date) and not isinstance(start_ts, datetime):
            start_ts = datetime.combine(start_ts, datetime.min.time(), tzinfo=timezone.utc)
        elif isinstance(start_ts, datetime) and start_ts.tzinfo is None:
            start_ts = start_ts.replace(tzinfo=timezone.utc)

        end_ts = end_date
        if isinstance(end_ts, date) and not isinstance(end_ts, datetime):
            end_ts = datetime.combine(end_ts, datetime.min.time(), tzinfo=timezone.utc)
        if isinstance(end_ts, datetime) and end_ts.tzinfo is None:
            end_ts = end_ts.replace(tzinfo=timezone.utc)

        results = (
            db.query(
                cast(DataPointSeriesArchive.bucket_start_at, Date).label("activity_date"),
                DataSource.provider.label("provider"),
                DataSource.source.label("source"),
                DataSource.device_model.label("device_model"),
                DataSource.device_type.label("device_type"),
                func.sum(
                    case(
                        (DataPointSeriesArchive.series_type_definition_id == steps_id, DataPointSeriesArchive.value),
                    )
                ).label("steps_sum"),
                func.sum(
                    case(
                        (DataPointSeriesArchive.series_type_definition_id == energy_id, DataPointSeriesArchive.value),
                    )
                ).label("active_energy_sum"),
                func.sum(
                    case(
                        (
                            DataPointSeriesArchive.series_type_definition_id == basal_energy_id,
                            DataPointSeriesArchive.value,
                        ),
                    )
                ).label("basal_energy_sum"),
                func.sum(
                    case(
                        (
                            DataPointSeriesArchive.series_type_definition_id == total_energy_id,
                            DataPointSeriesArchive.value,
                        ),
                    )
                ).label("total_energy_sum"),
                func.avg(
                    case(
                        (DataPointSeriesArchive.series_type_definition_id == hr_id, DataPointSeriesArchive.value),
                        else_=None,
                    )
                ).label("hr_avg"),
                func.sum(
                    case(
                        (
                            DataPointSeriesArchive.series_type_definition_id == distance_id,
                            DataPointSeriesArchive.value,
                        ),
                    )
                ).label("distance_sum"),
                func.sum(
                    case(
                        (
                            DataPointSeriesArchive.series_type_definition_id == flights_id,
                            DataPointSeriesArchive.value,
                        ),
                    )
                ).label("flights_climbed_sum"),
                func.sum(
                    case(
                        (
                            DataPointSeriesArchive.series_type_definition_id == active_time_id,
                            DataPointSeriesArchive.value,
                        ),
                    )
                ).label("active_time_sum"),
            )
            .join(DataSource, DataPointSeriesArchive.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                exclude_unreceipted_strava_source(),
                DataPointSeriesArchive.bucket_start_at >= start_ts,
                DataPointSeriesArchive.bucket_start_at < end_ts,
                DataPointSeriesArchive.series_type_definition_id.in_(series_type_ids),
            )
            .group_by(
                cast(DataPointSeriesArchive.bucket_start_at, Date),
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                DataSource.device_type,
            )
            .all()
        )

        aggregates = []
        for row in results:
            aggregates.append(
                {
                    "activity_date": row.activity_date,
                    "provider": row.provider,
                    "source": row.source,
                    "device_model": row.device_model,
                    "device_type": row.device_type,
                    "steps_sum": int(row.steps_sum) if row.steps_sum is not None else None,
                    "active_energy_sum": float(row.active_energy_sum) if row.active_energy_sum is not None else None,
                    "basal_energy_sum": float(row.basal_energy_sum) if row.basal_energy_sum is not None else None,
                    "total_energy_sum": float(row.total_energy_sum) if row.total_energy_sum is not None else None,
                    "hr_avg": int(round(float(row.hr_avg))) if row.hr_avg is not None else None,
                    "hr_max": None,  # Not available in simplified archive
                    "hr_min": None,  # Not available in simplified archive
                    "distance_sum": float(row.distance_sum) if row.distance_sum is not None else None,
                    "flights_climbed_sum": int(row.flights_climbed_sum)
                    if row.flights_climbed_sum is not None
                    else None,
                    "active_time_minutes": int(row.active_time_sum) if row.active_time_sum is not None else None,
                }
            )
        return aggregates


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _archive_range_filters(
    start_datetime: datetime | None,
    end_datetime: datetime | None,
) -> list[ColumnElement[bool]]:
    """Range filters for archive rows, whose bucket_start_at is always a UTC midnight.

    The start is rounded down to its UTC day: an archived day is a single aggregated row
    that cannot be split, so a window opening mid-day counts that whole day rather than
    dropping it entirely.
    """
    filters: list[ColumnElement[bool]] = []
    if start_datetime is not None:
        filters.append(
            DataPointSeriesArchive.bucket_start_at
            >= _as_utc(start_datetime).replace(hour=0, minute=0, second=0, microsecond=0)
        )
    if end_datetime is not None:
        filters.append(DataPointSeriesArchive.bucket_start_at < _as_utc(end_datetime))
    return filters


def _as_utc(value: datetime) -> datetime:
    """Read a naive datetime as UTC rather than as the server's local time."""
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _pretty_bytes(n: int) -> str:
    """Return a human-readable byte string (e.g. '1.23 GB')."""
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if abs(n) < 1024:
            return f"{n:.2f} {unit}" if unit != "B" else f"{n} B"
        n /= 1024  # ty:ignore[invalid-assignment]
    return f"{n:.2f} PB"


def _deterministic_uuid(data_source_id: UUID, series_type_id: int, d: date) -> UUID:
    """Generate a deterministic UUID v5 for an archive row so upserts are idempotent."""
    namespace = uuid.UUID("a1b2c3d4-e5f6-7890-abcd-ef1234567890")
    name = f"{data_source_id}:{series_type_id}:{d.isoformat()}"
    return uuid.uuid5(namespace, name)
