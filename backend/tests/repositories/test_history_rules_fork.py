"""Circle fork: the aggregate backfill moves the fork's SDK workout statistics onto their workout.

The fork stored them as `sample_kind='summary'` rows with the workout's HealthKit id as parent and
`"<id>:<statistic>"` as external id, which upstream's SDK rule (`external_id IS NULL`) never matches.
"""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy.orm import Session

from app.constants.series_types.history_rules import HISTORY_RULES
from app.constants.series_types.history_rules_fork import fork_history_rules
from app.models import EventRecordAggregate, SeriesSample, SeriesSampleBackup, SeriesTypeDefinition
from app.models.archival_setting import ArchivalSetting
from app.schemas.enums import ComputedBy, ProviderName, SeriesType, get_series_type_id
from app.services.aggregate_backfill_service import aggregate_backfill_service
from app.services.sdk.expanded_metrics import workout_statistic_external_id, workout_statistic_sample_fields
from tests.factories import DataPointSeriesFactory, DataSourceFactory, EventRecordFactory

AT = datetime(2025, 6, 1, 8, tzinfo=timezone.utc)
WORKOUT_UUID = "6F1C2B8E-0000-4000-8000-000000000001"


@pytest.fixture(autouse=True)
def _archival_settings(db: Session) -> None:
    """The row the startup seeds; the rollup steps read where retention stopped from it."""
    db.merge(ArchivalSetting(id=1, rollup_enabled=True, delete_after_days=None))
    db.flush()


def _sample(db: Session, source: object, series_type: SeriesType, at: datetime, value: str, **fields: object) -> None:
    definition = db.get(SeriesTypeDefinition, get_series_type_id(series_type))
    DataPointSeriesFactory(mapping=source, series_type=definition, recorded_at=at, value=Decimal(value), **fields)


def _fork_statistic(
    db: Session, source: object, series_type: SeriesType, statistic: str, at: datetime, value: str
) -> None:
    """A workout statistic as the fork's SDK import wrote it."""
    _sample(
        db,
        source,
        series_type,
        at,
        value,
        external_id=workout_statistic_external_id(WORKOUT_UUID, statistic),
        **workout_statistic_sample_fields(WORKOUT_UUID, series_type, ProviderName.APPLE.value),
    )


def test_the_fork_rule_reaches_the_backfill() -> None:
    assert set(fork_history_rules()) <= set(HISTORY_RULES)


def test_fork_workout_statistics_land_on_the_workout_they_closed(db: Session) -> None:
    source = DataSourceFactory(provider=ProviderName.APPLE)
    workout = EventRecordFactory(data_source=source, start_datetime=AT, duration_seconds=1800)
    _fork_statistic(
        db, source, SeriesType.running_stride_length, "averageRunningStrideLength", workout.end_datetime, "118"
    )
    _fork_statistic(db, source, SeriesType.swimming_stroke_count, "swimmingStrokeCount", workout.end_datetime, "640")
    # A genuine reading at the same instant: not a summary, so it stays a sample.
    _sample(db, source, SeriesType.running_stride_length, workout.end_datetime + timedelta(seconds=1), "120")
    _sample(
        db,
        DataSourceFactory(provider=ProviderName.APPLE),
        SeriesType.running_stride_length,
        workout.end_datetime,
        "121",
        external_id="hk-sample:1",
        parent_external_id="hk-sample",
    )

    aggregate_backfill_service.run(db, budget_seconds=60)

    rows = {
        row.series_type_definition_id: row
        for row in db.query(EventRecordAggregate).filter(
            EventRecordAggregate.record_id == workout.id, EventRecordAggregate.computed_by == ComputedBy.PROVIDER
        )
    }
    # Each statistic in its series' own column: stride length is an average, a stroke count a sum.
    assert rows[get_series_type_id(SeriesType.running_stride_length)].avg == Decimal("118")
    assert rows[get_series_type_id(SeriesType.swimming_stroke_count)].sum == Decimal("640")
    assert sorted(row.value for row in db.query(SeriesSampleBackup)) == [Decimal("118"), Decimal("640")]
    assert sorted(row.value for row in db.query(SeriesSample)) == [Decimal("120"), Decimal("121")]


def test_a_genuine_reading_at_the_workouts_end_is_not_moved(db: Session) -> None:
    source = DataSourceFactory(provider=ProviderName.APPLE)
    workout = EventRecordFactory(data_source=source, start_datetime=AT, duration_seconds=1800)
    _sample(
        db,
        source,
        SeriesType.running_stride_length,
        workout.end_datetime,
        "119",
        external_id="hk-quantity:child-1",
        parent_external_id="hk-quantity",
    )

    aggregate_backfill_service.run(db, budget_seconds=60)

    assert not db.query(SeriesSampleBackup).all()
    assert [row.value for row in db.query(SeriesSample)] == [Decimal("119")]
    assert not db.query(EventRecordAggregate).filter(EventRecordAggregate.computed_by == ComputedBy.PROVIDER).all()


def test_an_xml_import_summary_is_left_alone(db: Session) -> None:
    source = DataSourceFactory(provider=ProviderName.APPLE, source="apple_health_xml")
    workout = EventRecordFactory(data_source=source, start_datetime=AT, duration_seconds=1800)
    _fork_statistic(db, source, SeriesType.weather_temperature, "weatherTemperature", workout.end_datetime, "21")

    aggregate_backfill_service.run(db, budget_seconds=60)

    assert [row.value for row in db.query(SeriesSample)] == [Decimal("21")]
