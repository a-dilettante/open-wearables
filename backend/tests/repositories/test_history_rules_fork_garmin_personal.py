"""Circle fork: the aggregate backfill moves the Garmin Personal path's day values onto their day (plan §4.5 H3).

Seeds rows in the shape the live database holds (15 Nov): ``sample_kind='summary'``, ``zone_offset`` NULL,
``external_id 'personal:<series>:<instant>'``, at noon UTC of Garmin's ``calendarDate`` (fitness age at 00:00 UTC),
``is_daily_total`` true for the six daily totals; plus the per-reading HRV and SpO2 rows, which must stay samples.
Upstream's Garmin rules move some of these, the fork's Personal rule the rest; each must land once, on its date.
"""

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal

import pytest
from sqlalchemy.orm import Session

from app.constants.series_types.history_rules import HISTORY_RULES
from app.models import DataSource, SeriesAggregate, SeriesSample, SeriesSampleBackup, SeriesTypeDefinition
from app.models.archival_setting import ArchivalSetting
from app.schemas.enums import ComputedBy, ProviderName, SeriesType, get_series_type_id
from app.schemas.enums.aggregation_method import get_aggregation_method
from app.services.aggregate_backfill_service import aggregate_backfill_service
from tests.factories import DataPointSeriesFactory, DataSourceFactory

DAYS = (date(2025, 6, 1), date(2025, 6, 2))
NOON = time(12)
MIDNIGHT = time(0)
DAILY_TOTALS = (
    SeriesType.active_energy,
    SeriesType.basal_energy,
    SeriesType.distance_walking_running,
    SeriesType.flights_climbed,
    SeriesType.steps,
    SeriesType.hydration,
)
NIGHTLY_AVERAGES = (
    SeriesType.resting_heart_rate,
    SeriesType.heart_rate_variability_rmssd,
    SeriesType.oxygen_saturation,
    SeriesType.respiratory_rate,
)
# The eleven live series, each with the UTC time of day its rows are stamped at.
LIVE_SERIES = {
    **{series: NOON for series in (*DAILY_TOTALS, *NIGHTLY_AVERAGES)},
    SeriesType.garmin_fitness_age: MIDNIGHT,
}
READINGS = (SeriesType.heart_rate_variability_rmssd, SeriesType.oxygen_saturation)


@pytest.fixture(autouse=True)
def _archival_settings(db: Session) -> None:
    """The row the startup seeds; the rollup steps read where retention stopped from it."""
    db.merge(ArchivalSetting(id=1, rollup_enabled=True, delete_after_days=None))
    db.flush()


def _value(series: SeriesType, day: date) -> Decimal:
    return Decimal(10 * get_series_type_id(series) + day.day)


def _row(db: Session, source: DataSource, series: SeriesType, at: datetime, value: Decimal, **fields: object) -> None:
    definition = db.get(SeriesTypeDefinition, get_series_type_id(series))
    DataPointSeriesFactory(
        mapping=source,
        series_type=definition,
        recorded_at=at,
        value=value,
        zone_offset=None,
        external_id=f"personal:{series.value}:{at.isoformat()}",
        **fields,
    )


def _seed_live_shape(db: Session, source: DataSource) -> None:
    for day in DAYS:
        for series, stamp in LIVE_SERIES.items():
            _row(
                db,
                source,
                series,
                datetime.combine(day, stamp, timezone.utc),
                _value(series, day),
                sample_kind="summary",
                is_daily_total=True if series in DAILY_TOTALS else None,
            )
        for series in READINGS:
            # Readings of the night before the noon summary: the same external-id pattern, continuous.
            _row(
                db,
                source,
                series,
                datetime.combine(day, time(3, 15), timezone.utc),
                Decimal("41"),
                sample_kind="continuous",
            )


def test_every_live_personal_series_is_matched_by_exactly_one_rule() -> None:
    """No series is left as samples, and no row is copied by two rules."""
    for series in LIVE_SERIES:
        matching = [
            rule
            for rule in HISTORY_RULES
            if ProviderName.GARMIN in rule.providers and any(series is own for own, _ in rule.series)
        ]
        assert matching, series
        personal = [rule for rule in matching if "personal:" in rule.where]
        upstream = [rule for rule in matching if rule not in personal]
        # Upstream's HRV rule wants an id without ':', so it cannot see a Personal row; otherwise one rule only.
        if series is SeriesType.heart_rate_variability_rmssd:
            assert len(personal) == 1
            assert "position(':' in s.external_id) = 0" in upstream[0].where
        else:
            assert len(personal) + len(upstream) == 1, series


def test_personal_day_values_land_once_on_their_calendar_day(db: Session) -> None:
    source = DataSourceFactory(provider=ProviderName.GARMIN, source="garmin")
    _seed_live_shape(db, source)

    aggregate_backfill_service.run(db, budget_seconds=60)

    for series in LIVE_SERIES:
        rows = (
            db.query(SeriesAggregate)
            .filter(
                SeriesAggregate.data_source_id == source.id,
                SeriesAggregate.series_type_definition_id == get_series_type_id(series),
                SeriesAggregate.computed_by == ComputedBy.PROVIDER,
            )
            .order_by(SeriesAggregate.period_start)
            .all()
        )
        column = get_aggregation_method(series).value
        assert [
            (row.period_start, row.period_end - row.period_start, row.zone_offset, getattr(row, column)) for row in rows
        ] == [
            (datetime.combine(day, MIDNIGHT, timezone.utc), timedelta(days=1), "+00:00", _value(series, day))
            for day in DAYS
        ], series

    backed_up = {(row.series_type_definition_id, row.value) for row in db.query(SeriesSampleBackup)}
    assert backed_up == {(get_series_type_id(series), _value(series, day)) for series in LIVE_SERIES for day in DAYS}
    remaining = db.query(SeriesSample).filter(SeriesSample.data_source_id == source.id).all()
    assert sorted((row.series_type_definition_id, row.sample_kind) for row in remaining) == sorted(
        (get_series_type_id(series), "continuous") for series in READINGS for _ in DAYS
    )


def test_a_garmin_reading_outside_the_personal_path_is_not_moved(db: Session) -> None:
    """A summary-kind row without the Personal id (another writer's) is not the Personal rule's."""
    source = DataSourceFactory(provider=ProviderName.GARMIN, source="garmin")
    definition = db.get(SeriesTypeDefinition, get_series_type_id(SeriesType.respiratory_rate))
    DataPointSeriesFactory(
        mapping=source,
        series_type=definition,
        recorded_at=datetime.combine(DAYS[0], NOON, timezone.utc),
        value=Decimal("14"),
        external_id="garmin-epoch-1",
        sample_kind="summary",
    )

    aggregate_backfill_service.run(db, budget_seconds=60)

    assert [row.value for row in db.query(SeriesSample)] == [Decimal("14")]
    assert not db.query(SeriesSampleBackup).all()
