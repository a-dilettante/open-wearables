"""Strava rows stay masked or excluded on the readers upstream added after the fork.

Strava material is served only through the expiring demand-refresh receipts. The workout list
returns a Strava workout with its type, duration and details masked, and series reads exclude
Strava samples; every aggregate, filter and grouping over the same rows must agree.
"""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from logging import getLogger

from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, SeriesSample, User
from app.repositories.data_point_series_repository import DataPointSeriesRepository, WorkoutWindow
from app.repositories.event_record_repository import EventRecordRepository
from app.schemas.enums import ProviderName, Resolution, SeriesType, TimelineBucket, WorkoutType
from app.schemas.model_crud.activities import EventRecordQueryParams
from app.schemas.model_crud.activities.data_point_series import TimeSeriesQueryParams
from app.services.event_record_service import event_record_service
from app.services.summaries_service import SummariesService
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    UserFactory,
    WorkoutDetailsFactory,
)

_START = datetime(2026, 10, 1, 7, 0, tzinfo=timezone.utc)


def _sources(user: User) -> tuple[DataSource, DataSource]:
    apple = DataSourceFactory(user=user, provider=ProviderName.APPLE)
    strava = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=None)
    return apple, strava


def _workouts(db: Session) -> tuple[User, DataSource, DataSource]:
    user = UserFactory()
    apple, strava = _sources(user)
    apple_run = EventRecordFactory(data_source=apple, type="running", duration_seconds=3600, start_datetime=_START)
    WorkoutDetailsFactory(event_record=apple_run, distance=Decimal("10000"), energy_burned=Decimal("600"))
    strava_ride = EventRecordFactory(
        data_source=strava,
        type="cycling",
        duration_seconds=1800,
        start_datetime=_START + timedelta(hours=3),
    )
    WorkoutDetailsFactory(event_record=strava_ride, distance=Decimal("20000"), energy_burned=Decimal("400"))
    db.flush()
    return user, apple, strava


def test_workout_totals_count_strava_but_leave_masked_values_out_of_sums(db: Session) -> None:
    user, _, _ = _workouts(db)

    totals = event_record_service.get_workout_totals(db, user.id, EventRecordQueryParams(category="workout"))

    assert totals.count == 2
    assert totals.duration_seconds == 3600
    assert totals.distance_meters == 10000.0
    assert totals.calories_kcal == 600.0


def test_workout_types_skip_masked_strava_types(db: Session) -> None:
    user, _, _ = _workouts(db)

    assert event_record_service.get_workout_types(db, user.id) == ["running"]


def test_type_and_duration_filters_never_match_masked_strava_values(db: Session) -> None:
    user, _, _ = _workouts(db)

    for params in (
        EventRecordQueryParams(workout_type=WorkoutType.CYCLING),
        EventRecordQueryParams(record_type="cycl"),
        EventRecordQueryParams(min_duration=1000, max_duration=2000),
    ):
        page = event_record_service.get_workouts(db, user.id, params)
        assert page.data == []
        assert page.pagination.total_count == 0

    unfiltered = event_record_service.get_workouts(db, user.id, EventRecordQueryParams())
    assert sorted(workout.type for workout in unfiltered.data) == ["running", "unknown"]


def test_duration_sort_orders_strava_as_its_masked_value(db: Session) -> None:
    user, _, _ = _workouts(db)

    page = event_record_service.get_workouts(
        db, user.id, EventRecordQueryParams(sort_by="duration_seconds", sort_order="asc")
    )

    # NULLS sort last ascending, so the 1800 s Strava ride cannot sort ahead of the 3600 s run.
    assert [workout.source.provider for workout in page.data] == [ProviderName.APPLE, ProviderName.STRAVA]
    assert page.data[1].duration_seconds is None


def test_data_summary_and_timeline_group_strava_workouts_as_unknown(db: Session) -> None:
    user, _, _ = _workouts(db)
    repo = EventRecordRepository(EventRecord)

    counts = {
        (provider, event_type): count
        for provider, _, event_type, count in repo.get_user_event_counts_by_provider(db, user.id)
    }
    timeline = repo.get_user_workout_timeline_counts(db, user.id, TimelineBucket.DAY)

    assert counts == {(ProviderName.APPLE, "running"): 1, (ProviderName.STRAVA, None): 1}
    assert sorted(key for key, _, _ in timeline) == ["running", "unknown"]


def test_daily_workout_aggregates_and_workout_only_days_exclude_strava(db: Session) -> None:
    user, _, _ = _workouts(db)
    repo = EventRecordRepository(EventRecord)

    aggregates = repo.get_daily_workout_aggregates(db, user.id, _START - timedelta(days=1), _START + timedelta(days=2))

    assert [row["provider"] for row in aggregates] == [ProviderName.APPLE]
    assert aggregates[0]["distance_meters"] == 10000.0


def test_bucketed_and_priority_series_reads_exclude_strava(db: Session) -> None:
    user = UserFactory()
    apple, strava = _sources(user)
    for minute in range(3):
        DataPointSeriesFactory(data_source=strava, recorded_at=_START + timedelta(minutes=minute), value=150)
    DataPointSeriesFactory(data_source=apple, recorded_at=_START + timedelta(minutes=10), value=60)
    db.flush()
    repo = DataPointSeriesRepository(SeriesSample)
    params = TimeSeriesQueryParams(
        start_datetime=_START - timedelta(hours=1),
        end_datetime=_START + timedelta(hours=1),
        resolution=Resolution.FIVE_MIN,
    )

    buckets, _ = repo.get_aggregated_samples(db, params, [SeriesType.heart_rate], user.id)
    # Strava ranks first by priority but is never a candidate.
    winners = repo.winning_source_by_series_type(
        db, params, [SeriesType.heart_rate], user.id, {ProviderName.STRAVA: 1, ProviderName.APPLE: 2}, {}
    )
    strava_only = repo.get_aggregated_samples(
        db, params.model_copy(update={"provider": ProviderName.STRAVA}), [SeriesType.heart_rate], user.id
    )

    assert {sample.data_source.id for sample in buckets} == {apple.id}
    assert set(winners.values()) == {apple.id}
    assert strava_only == ([], False)


def test_workout_window_heart_rate_average_never_uses_strava_samples(db: Session) -> None:
    """Defence in depth: ingest never writes Strava heart-rate samples, but if any exist they stay out,
    whether they are the workout's own samples or a fallback source's."""
    user = UserFactory()
    apple, strava = _sources(user)
    watch = DataSourceFactory(user=user, provider=ProviderName.APPLE)
    for minute in range(3):
        DataPointSeriesFactory(data_source=strava, recorded_at=_START + timedelta(minutes=minute), value=150)
    DataPointSeriesFactory(data_source=apple, recorded_at=_START + timedelta(minutes=30), value=120)
    apple_run, strava_ride, watch_run = (
        EventRecordFactory(data_source=source, start_datetime=_START) for source in (apple, strava, watch)
    )
    db.flush()
    hour, ten_minutes = _START + timedelta(hours=1), _START + timedelta(minutes=10)
    windows = [
        WorkoutWindow(apple_run.id, apple.id, _START, hour),
        WorkoutWindow(strava_ride.id, strava.id, _START, hour),
        WorkoutWindow(watch_run.id, watch.id, _START, ten_minutes, fallback_source_ids=(strava.id,)),
    ]

    averages = DataPointSeriesRepository(SeriesSample).get_avg_hr_for_workout_batch(db, windows)

    assert averages == {apple_run.id: 120}


def test_activity_summaries_add_workout_only_days_for_served_workouts_not_strava(db: Session) -> None:
    """Upstream's ``test_includes_days_with_only_a_workout`` with a Polar workout beside the Strava one."""
    user = UserFactory()
    polar = DataSourceFactory(user=user, provider=ProviderName.POLAR, source="polar")
    strava = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava")
    day_start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for source in (polar, strava):
        EventRecordFactory(
            data_source=source,
            category="workout",
            type="running",
            start_datetime=day_start + timedelta(hours=10),
            end_datetime=day_start + timedelta(hours=11),
            zone_offset="+00:00",
        )

    result = SummariesService(log=getLogger(__name__)).get_activity_summaries(
        db, user.id, day_start, day_start + timedelta(days=1), cursor=None, limit=10
    )

    assert [(d.date, d.source.provider, d.steps) for d in result.data] == [(date(2026, 1, 1), "polar", None)]
