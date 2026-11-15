"""Circle fork: the ``event_material_scrubbed`` family of the Strava expiry cleanup.

Week-old Strava workouts lose their raw copies (``workout_details``, ``event_record_aggregate`` and the
type/duration/zone scalars) and keep their identity. These tests pin its scope, batching, idempotence, and
that nothing in 0.11 writes the scrubbed statistics back except a fresh Strava import of the activity,
which the next pass scrubs again.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from uuid import UUID

import pytest
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, EventRecordAggregate, WorkoutDetails
from app.repositories import strava_expiry_repository
from app.repositories.aggregate_backfill_repository import AggregateBackfillRepository
from app.repositories.series_rollup_repository import SeriesRollupRepository
from app.repositories.strava_expiry_repository import StravaExpiryCleanupCounts, StravaExpiryRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName, SeriesType
from app.schemas.providers.strava import ActivityJSON as StravaActivityJSON
from app.services.strava_activity_refresh_service import strava_activity_refresh_service
from tests.factories import (
    DataSourceFactory,
    EventRecordFactory,
    UserConnectionFactory,
    UserFactory,
    WorkoutDetailsFactory,
)

NOW = datetime(2026, 10, 13, 12, tzinfo=timezone.utc)
OLD = NOW - timedelta(days=8)
EVENT_KEYS = ("workout_details_deleted", "event_scalars_cleared", "event_aggregates_deleted")


def _workout(source: DataSource, created_at: datetime, start: datetime = NOW - timedelta(days=30)) -> EventRecord:
    """A workout with details; the factory mirrors them into provider session rows, as upstream's ingest does."""
    event = EventRecordFactory(
        data_source=source, created_at=created_at, start_datetime=start, duration_seconds=1800, zone_offset="+00:00"
    )
    WorkoutDetailsFactory(event_record=event)
    return event


@dataclass(frozen=True)
class Material:
    details: int
    aggregates: int
    scalars: tuple[str | None, int | None, str | None]


def _material(db: Session, record_id: UUID) -> Material:
    db.expire_all()
    event = db.get(EventRecord, record_id)
    assert event is not None
    return Material(
        details=db.query(WorkoutDetails).filter_by(record_id=record_id).count(),
        aggregates=db.query(EventRecordAggregate).filter_by(record_id=record_id).count(),
        scalars=(event.type, event.duration_seconds, event.zone_offset),
    )


def _pass(db: Session, at: datetime = NOW) -> StravaExpiryCleanupCounts:
    return StravaExpiryRepository().cleanup_expired_strava_material(db, at)


def test_scope_is_week_old_strava_records_only(db: Session) -> None:
    user = UserFactory()
    garmin = _workout(DataSourceFactory(user=user, provider=ProviderName.GARMIN), OLD)
    apple = _workout(DataSourceFactory(user=user, provider=ProviderName.APPLE), OLD)
    strava_source = DataSourceFactory(user=user, provider=ProviderName.STRAVA)
    recent_strava = _workout(strava_source, NOW - timedelta(days=6))
    old_strava = _workout(strava_source, OLD, NOW - timedelta(days=31))
    other_user_strava = _workout(DataSourceFactory(user=UserFactory(), provider=ProviderName.STRAVA), OLD)
    db.flush()
    kept = {record.id: _material(db, record.id) for record in (garmin, apple, recent_strava)}
    assert all(material.details == 1 and material.aggregates == 2 for material in kept.values())

    summary = _pass(db)

    assert {record_id: _material(db, record_id) for record_id in kept} == kept
    for record_id in (old_strava.id, other_user_strava.id):
        assert _material(db, record_id) == Material(details=0, aggregates=0, scalars=(None, None, None))
    assert (summary["workout_details_deleted"], summary["event_scalars_cleared"]) == (2, 2)
    assert summary["event_aggregates_deleted"] == 4


def test_backlog_larger_than_a_batch_drains_in_committed_batches(db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    source = DataSourceFactory(provider=ProviderName.STRAVA)
    records = [
        _workout(source, OLD + timedelta(minutes=index), NOW - timedelta(days=30, hours=index)) for index in range(5)
    ]
    db.flush()
    monkeypatch.setattr(strava_expiry_repository, "BATCH_SIZE", 2)
    batches: list[int] = []
    original_family = StravaExpiryRepository._event_material_family

    def recording_family(*args: object) -> object:
        family = original_family(*args)  # ty: ignore[invalid-argument-type]

        def apply(ids: list[UUID]) -> int:
            batches.append(len(ids))
            return family.apply_batch(ids)

        return family._replace(apply_batch=apply)

    monkeypatch.setattr(StravaExpiryRepository, "_event_material_family", staticmethod(recording_family))
    commits: list[None] = []
    commit = db.commit

    def counting_commit() -> None:
        commits.append(None)
        commit()

    monkeypatch.setattr(db, "commit", counting_commit)

    summary = _pass(db)

    # Oldest first, two ids per statement set, each batch committed on its own.
    assert batches == [2, 2, 1]
    assert len(commits) == 3
    assert summary["workout_details_deleted"] == 5
    assert summary["backlog_remaining"] is False
    assert all(_material(db, record.id).details == 0 for record in records)


def test_each_pass_is_bounded_and_the_backlog_drains_over_passes(db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    source = DataSourceFactory(provider=ProviderName.STRAVA)
    records = [
        _workout(source, OLD + timedelta(minutes=index), NOW - timedelta(days=30, hours=index)) for index in range(5)
    ]
    db.flush()
    # Two records' three mutations each per pass.
    monkeypatch.setattr(strava_expiry_repository, "MAX_ROWS_PER_RUN", 6)

    first = _pass(db)
    # Oldest ingest first: the two oldest are done, the rest untouched.
    assert [_material(db, record.id).details for record in records] == [0, 0, 1, 1, 1]
    later = [_pass(db, NOW + timedelta(minutes=minute)) for minute in (1, 2)]

    passes = [first, *later]
    assert [summary["workout_details_deleted"] for summary in passes] == [2, 2, 1]
    assert all(summary["processed_rows"] <= 6 for summary in passes)
    assert [summary["backlog_remaining"] for summary in passes] == [True, True, False]
    assert [_material(db, record.id).details for record in records] == [0] * 5


def test_second_pass_after_a_complete_scrub_changes_nothing(db: Session) -> None:
    source = DataSourceFactory(provider=ProviderName.STRAVA)
    record = _workout(source, OLD)
    db.flush()
    first = _pass(db)
    assert first["workout_details_deleted"] == 1

    second = _pass(db, NOW + timedelta(minutes=1))

    assert all(second[key] == 0 for key in EVENT_KEYS)
    assert second["processed_rows"] == 0
    assert second["backlog_remaining"] is False
    assert _material(db, record.id) == Material(details=0, aggregates=0, scalars=(None, None, None))


def test_backfill_workout_details_step_and_rollup_do_not_rewrite_scrubbed_statistics(db: Session) -> None:
    source = DataSourceFactory(provider=ProviderName.STRAVA)
    start = NOW - timedelta(days=30)
    record = _workout(source, OLD, start)
    # Control: a recent workout in the same window whose session rows are missing but details are kept.
    control = _workout(source, NOW - timedelta(days=1), start + timedelta(hours=2))
    db.flush()
    _pass(db)
    db.query(EventRecordAggregate).filter_by(record_id=control.id).delete()

    # The 0.11 backfill's workout_details step for this source and window, with and without an energy series...
    backfill = AggregateBackfillRepository()
    for energy in (None, SeriesType.active_energy, SeriesType.total_energy):
        backfill.mirror_workout_details(db, source.id, energy, start - timedelta(days=1), start + timedelta(days=1))
    # ...and the rollup of the workout's days (sessions included), live and frozen.
    days = [start.date() - timedelta(days=1), start.date(), start.date() + timedelta(days=1)]
    rollup = SeriesRollupRepository()
    rollup.roll_up(db, source.id, days)
    rollup.roll_up(db, source.id, days, frozen_before=date(2100, 1, 1))
    db.flush()

    assert _material(db, record.id) == Material(details=0, aggregates=0, scalars=(None, None, None))
    # The step does write where workout_details remain: it is the deleted details that keep it off.
    assert _material(db, control.id).aggregates == 2


STRAVA_ACTIVITY = {
    "id": 11223344556,
    "name": "Re-synced Strava run",
    "type": "Run",
    "sport_type": "Run",
    "start_date": "2026-09-13T07:00:00Z",
    "elapsed_time": 3600,
    "distance": 10000.0,
    "max_heartrate": 180.0,
    "calories": 700.0,
    "athlete": {"id": 5150},
}


def test_strava_resync_of_an_old_activity_is_scrubbed_again_on_the_next_pass(db: Session) -> None:
    """Upstream's Strava import re-creates details and session rows for an existing record (it keeps the
    record, so ``created_at`` stays old); the next pass removes them again."""
    user = UserFactory()
    UserConnectionFactory(
        user=user,
        provider=ProviderName.STRAVA.value,
        provider_user_id="5150",
        access_token="synthetic-token-not-sent",
        refresh_token=None,
        token_expires_at=None,
        scope="activity:read_all",
        status=ConnectionStatus.ACTIVE,
    )
    workouts = strava_activity_refresh_service.workouts.workouts

    def push() -> list[UUID]:
        return workouts.process_push_activity(db, StravaActivityJSON.model_validate(STRAVA_ACTIVITY), user.id)

    (record_id,) = push()
    db.get(EventRecord, record_id).created_at = OLD
    db.flush()
    assert _pass(db)["workout_details_deleted"] == 1

    (again,) = push()
    resynced = _material(db, record_id)

    assert again == record_id
    assert resynced.details == 1
    assert resynced.aggregates >= 1
    assert db.get(EventRecord, record_id).created_at == OLD
    summary = _pass(db, NOW + timedelta(minutes=1))
    assert summary["workout_details_deleted"] == 1
    assert _material(db, record_id) == Material(details=0, aggregates=0, scalars=(None, None, None))
