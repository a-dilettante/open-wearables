"""Circle fork: bounded physical cleanup of expired Strava material.

Strava's API terms bound how long fetched activity data may be kept. Read eligibility already expires on
its own (receipts and owned generations carry their deadline), so this pass only scrubs what is past it:
receipt detail/streams JSON and Strava-published stream and route manifests (their chunks and parts go
with them by cascade). It also scrubs the raw copies upstream's Strava ingest keeps of every activity once
they are a week old: the workout's ``workout_details`` row, its ``event_record_aggregate`` session rows
and its ``type`` / ``duration_seconds`` / ``zone_offset``. Reads mask those from the start; this bounds how
long they are stored. The event record itself (id, external id, source, window, category) and source
identities are never deleted: they are the workout's identity, which a later refresh resolves onto.

Kept out of upstream's ``archival_repository``: it runs on its own minute schedule, independently of the
admin archival settings.
"""

import time
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Literal, NamedTuple, TypedDict
from uuid import UUID

from sqlalchemy import ColumnElement, Select, delete, or_, select
from sqlalchemy.orm import InstrumentedAttribute

from app.database import DbSession
from app.models import (
    DataSource,
    EventRecord,
    EventRecordAggregate,
    StravaActivityRefresh,
    WorkoutDetails,
    WorkoutRouteManifest,
    WorkoutStreamManifest,
)
from app.schemas.enums import ProviderName
from app.soft_delete import INCLUDE_DELETED

BATCH_SIZE = 5_000  # Ids per family per round
MAX_ROWS_PER_RUN = 500_000  # Stop after this many explicit mutations per invocation
MAX_SECONDS_PER_RUN = 120  # Checked between batches, not a statement timeout
# A component clock whose deadline lies further than this past its fetch is incoherent and fails closed.
MAX_COMPONENT_LIFETIME = timedelta(days=7)
# Raw Strava workout material is kept at most this long after ingest.
RAW_EVENT_MATERIAL_LIFETIME = timedelta(days=7)
# Budget units one event record can take: its details delete, its aggregates delete, its scalar update.
EVENT_MUTATIONS_PER_RECORD = 3

StravaExpiryCountKey = Literal[
    "detail_payloads_cleared",
    "streams_payloads_cleared",
    "stream_manifests_deleted",
    "route_manifests_deleted",
]


class StravaExpiryCleanupCounts(TypedDict):
    """Rows scrubbed by one bounded pass of the Strava material cleanup."""

    detail_payloads_cleared: int
    streams_payloads_cleared: int
    stream_manifests_deleted: int
    route_manifests_deleted: int
    workout_details_deleted: int
    event_scalars_cleared: int
    event_aggregates_deleted: int
    processed_rows: int
    cap_reached: bool
    backlog_remaining: bool


class _Family(NamedTuple):
    """One kind of material. ``apply_batch`` returns the budget units it spent; a family without a
    ``count_key`` records its own counts."""

    count_key: StravaExpiryCountKey | None
    id_query: Select[tuple[UUID]]
    apply_batch: Callable[[list[UUID]], int]
    units_per_id: int = 1


def _invalid_or_due(
    now: datetime,
    fetched_at: InstrumentedAttribute[datetime | None],
    expires_at: InstrumentedAttribute[datetime | None],
) -> ColumnElement[bool]:
    """Due, or a missing or incoherent clock (which fails closed)."""
    return or_(
        expires_at.is_(None),
        fetched_at.is_(None),
        expires_at <= now,
        expires_at <= fetched_at,
        expires_at > fetched_at + MAX_COMPONENT_LIFETIME,
    )


class StravaExpiryRepository:
    """Scrubs expired Strava receipt payloads and Strava-published owned-detail manifests."""

    @staticmethod
    def _event_material_family(db: DbSession, now: datetime, counts: StravaExpiryCleanupCounts) -> _Family:
        """``event_material_scrubbed``: week-old Strava workouts' details, session rows and scalars.

        Every ``computed_by`` is deleted: a provider row mirrors Strava's own figures, and OW's rollup
        computes a workout's session rows from its own source's samples only, which for a Strava workout
        are Strava data too. Tombstoned workouts are included.
        """
        has_details = select(WorkoutDetails.record_id).where(WorkoutDetails.record_id == EventRecord.id).exists()
        has_aggregates = (
            select(EventRecordAggregate.record_id).where(EventRecordAggregate.record_id == EventRecord.id).exists()
        )
        has_scalars = or_(
            EventRecord.type.is_not(None),
            EventRecord.duration_seconds.is_not(None),
            EventRecord.zone_offset.is_not(None),
        )
        id_query = (
            select(EventRecord.id)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .where(
                DataSource.provider == ProviderName.STRAVA,
                EventRecord.created_at <= now - RAW_EVENT_MATERIAL_LIFETIME,
                or_(has_scalars, has_details, has_aggregates),
            )
            .order_by(EventRecord.created_at, EventRecord.id)
            .execution_options(**{INCLUDE_DELETED: True})
        )

        def scrub(ids: list[UUID]) -> int:
            details = (
                db.query(WorkoutDetails).filter(WorkoutDetails.record_id.in_(ids)).delete(synchronize_session=False)
            )
            aggregate_records = list(
                db.scalars(
                    delete(EventRecordAggregate)
                    .where(EventRecordAggregate.record_id.in_(ids))
                    .returning(EventRecordAggregate.record_id)
                )
            )
            scalars = (
                db.query(EventRecord)
                .filter(EventRecord.id.in_(ids), has_scalars)
                .execution_options(**{INCLUDE_DELETED: True})
                .update(
                    {EventRecord.type: None, EventRecord.duration_seconds: None, EventRecord.zone_offset: None},
                    synchronize_session=False,
                )
            )
            counts["workout_details_deleted"] += details
            counts["event_aggregates_deleted"] += len(aggregate_records)
            counts["event_scalars_cleared"] += scalars
            # One unit per record per mutation, however many series rows its aggregates delete removed.
            return details + len(set(aggregate_records)) + scalars

        return _Family(None, id_query, scrub, EVENT_MUTATIONS_PER_RECORD)

    def _families(self, db: DbSession, now: datetime) -> list[_Family]:
        def clear_receipt_column(column: InstrumentedAttribute) -> Callable[[list[UUID]], int]:
            return lambda ids: (
                db.query(StravaActivityRefresh)
                .filter(StravaActivityRefresh.id.in_(ids))
                .update({column: None}, synchronize_session=False)
            )

        def delete_rows(model: type[WorkoutStreamManifest] | type[WorkoutRouteManifest]) -> Callable[[list[UUID]], int]:
            return lambda ids: db.query(model).filter(model.id.in_(ids)).delete(synchronize_session=False)

        return [
            _Family(
                "detail_payloads_cleared",
                select(StravaActivityRefresh.id)
                .where(
                    StravaActivityRefresh.detail_payload.is_not(None),
                    _invalid_or_due(
                        now, StravaActivityRefresh.detail_fetched_at, StravaActivityRefresh.detail_expires_at
                    ),
                )
                .order_by(StravaActivityRefresh.detail_expires_at.asc().nulls_first(), StravaActivityRefresh.id),
                clear_receipt_column(StravaActivityRefresh.detail_payload),
            ),
            _Family(
                "streams_payloads_cleared",
                select(StravaActivityRefresh.id)
                .where(
                    StravaActivityRefresh.streams_payload.is_not(None),
                    _invalid_or_due(
                        now, StravaActivityRefresh.streams_fetched_at, StravaActivityRefresh.streams_expires_at
                    ),
                )
                .order_by(StravaActivityRefresh.streams_expires_at.asc().nulls_first(), StravaActivityRefresh.id),
                clear_receipt_column(StravaActivityRefresh.streams_payload),
            ),
            _Family(
                "stream_manifests_deleted",
                select(WorkoutStreamManifest.id)
                .where(
                    WorkoutStreamManifest.source_provider == ProviderName.STRAVA.value,
                    _invalid_or_due(
                        now, WorkoutStreamManifest.source_fetched_at, WorkoutStreamManifest.source_expires_at
                    ),
                )
                .order_by(WorkoutStreamManifest.source_expires_at.asc().nulls_first(), WorkoutStreamManifest.id),
                delete_rows(WorkoutStreamManifest),
            ),
            _Family(
                "route_manifests_deleted",
                select(WorkoutRouteManifest.id)
                .where(
                    WorkoutRouteManifest.source_provider == ProviderName.STRAVA.value,
                    _invalid_or_due(
                        now, WorkoutRouteManifest.source_fetched_at, WorkoutRouteManifest.source_expires_at
                    ),
                )
                .order_by(WorkoutRouteManifest.source_expires_at.asc().nulls_first(), WorkoutRouteManifest.id),
                delete_rows(WorkoutRouteManifest),
            ),
        ]

    def cleanup_expired_strava_material(self, db: DbSession, now: datetime) -> StravaExpiryCleanupCounts:
        """Scrub expired Strava receipts, published Strava generations and week-old raw workout material
        without touching identities.

        The component deadline, not a workout-time window, expires generation families and receipt JSON.
        Missing or invalid component deadlines fail closed. One bounded batch per family per round keeps a
        large backlog of one family from starving the others. The row budget counts explicit mutations (an
        event record can take three, reserved up front); chunk cascades are not counted. The time budget is
        checked between batches.
        """
        started_at = time.monotonic()
        processed_rows = 0
        counts = StravaExpiryCleanupCounts(
            detail_payloads_cleared=0,
            streams_payloads_cleared=0,
            stream_manifests_deleted=0,
            route_manifests_deleted=0,
            workout_details_deleted=0,
            event_scalars_cleared=0,
            event_aggregates_deleted=0,
            processed_rows=0,
            cap_reached=False,
            backlog_remaining=False,
        )

        def out_of_time() -> bool:
            return time.monotonic() - started_at >= MAX_SECONDS_PER_RUN

        families = [*self._families(db, now), self._event_material_family(db, now, counts)]
        # Minute rotation spreads progress across scheduled invocations whose budgets cannot complete a
        # whole round. No cursor store is needed; the database retains each family's remaining work.
        first = int(now.timestamp() // 60) % len(families)
        families = families[first:] + families[:first]
        quota = min(BATCH_SIZE, max(1, MAX_ROWS_PER_RUN // sum(family.units_per_id for family in families)))
        while processed_rows < MAX_ROWS_PER_RUN:
            progress = False
            for family in families:
                if out_of_time():
                    counts["cap_reached"] = True
                    break
                batch_size = min(quota, (MAX_ROWS_PER_RUN - processed_rows) // family.units_per_id)
                if batch_size <= 0:
                    counts["cap_reached"] = True
                    continue
                ids = list(db.scalars(family.id_query.limit(batch_size)).all())
                if not ids:
                    continue
                affected = family.apply_batch(ids)
                if affected:
                    if family.count_key is not None:
                        counts[family.count_key] += affected
                    processed_rows += affected
                    progress = True
                    db.commit()
            if not progress or out_of_time():
                break
        counts["processed_rows"] = processed_rows
        counts["cap_reached"] = counts["cap_reached"] or processed_rows >= MAX_ROWS_PER_RUN or out_of_time()
        # Bounded id-only existence probes; no payloads or unbounded count. A snapshot of the backlog after
        # the pass, which concurrent writes can change.
        counts["backlog_remaining"] = any(
            db.scalar(family.id_query.order_by(None).limit(1)) is not None for family in families
        )
        return counts


strava_expiry_repository = StravaExpiryRepository()
