"""Circle fork: the Garmin Personal path writes day values the 0.11 way (plan §4.3 R2).

A Garmin day value (a daily total, a nightly average, fitness age, hydration, VO2 max) is the provider's value for
one calendar day, so it is written as upstream's Garmin dailies are: ``period=CalendarPeriod.of_date(date)`` at
``+00:00`` (Garmin sends no offset with the date), stored in ``series_aggregate`` and not as a sample. Per-reading
values stay samples.
"""

from datetime import date, datetime, time, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, HealthScore, SeriesAggregate, SeriesSample, SleepDetails
from app.schemas.enums import ComputedBy, SeriesType, get_series_type_id
from app.schemas.model_crud.activities import CalendarPeriod, TimeSeriesSampleCreate
from app.services.providers.garmin.personal_normalizer import build_personal_projection, normalize_personal_page
from tests.factories import ApiKeyFactory, UserFactory
from tests.utils import api_key_headers

DAY = date(2025, 1, 2)
DAILY = {
    "data": [
        {
            "calendarDate": DAY.isoformat(),
            "movement": {"steps": {"value": 10000, "distanceInMeters": 8000}, "floorsAscended": {"value": 7}},
            "heartRate": {"restingValue": 44},
            "calories": {"burnedActive": 500, "burnedResting": 1650},
            "respiration": {"avgValue": 13.5},
            "pulseOx": {"avgValue": 96},
            "stress": {"avgLevel": 30},
            "bodyBattery": {"maxValue": 80},
        }
    ]
}
HRV = {
    "hrvSummary": {"calendarDate": DAY.isoformat(), "lastNightAvg": 61},
    "hrvReadings": [{"hrvValue": 58, "readingTimeGMT": "2025-01-02T03:15:00.0"}],
}


def _by_series(samples: list[TimeSeriesSampleCreate]) -> dict[SeriesType, TimeSeriesSampleCreate]:
    return {sample.series_type: sample for sample in samples}


def _day_of(day: date) -> CalendarPeriod:
    return CalendarPeriod.of_date(day)


def test_daily_summary_values_name_their_calendar_day() -> None:
    samples = _by_series(build_personal_projection(UserFactory.build().id, "daily_summaries", [DAILY]).samples)

    assert set(samples) == {
        SeriesType.steps,
        SeriesType.distance_walking_running,
        SeriesType.flights_climbed,
        SeriesType.active_energy,
        SeriesType.basal_energy,
        SeriesType.resting_heart_rate,
        SeriesType.respiratory_rate,
        SeriesType.oxygen_saturation,
    }
    for sample in samples.values():
        assert sample.period == _day_of(DAY)
        assert (sample.period.start, sample.period.zone_offset) == (datetime(2025, 1, 2, tzinfo=timezone.utc), "+00:00")
        # Noon UTC of the date, as upstream's Garmin dailies stamp a calendarDate.
        assert sample.recorded_at == datetime.combine(DAY, time(12), timezone.utc)


def test_nightly_hrv_is_a_day_value_and_its_readings_stay_samples() -> None:
    projection = build_personal_projection(UserFactory.build().id, "hrv", [HRV])

    (nightly,) = [sample for sample in projection.samples if sample.period is not None]
    (reading,) = [sample for sample in projection.samples if sample.period is None]
    assert (nightly.value, nightly.period) == (Decimal(61), _day_of(DAY))
    assert (reading.value, reading.sample_kind) == (Decimal(58), "continuous")


def test_hydration_fitness_age_and_vo2_max_are_day_values() -> None:
    user_id = UserFactory.build().id
    (hydration,) = build_personal_projection(
        user_id, "hydration", [{"calendarDate": "2025-01-02", "valueInML": 2250}]
    ).samples
    (age,) = build_personal_projection(
        user_id, "fitness_age", [{"fitnessAge": 28.5, "lastUpdated": "2025-01-02T00:00:00Z"}]
    ).samples
    activity = {
        "activityId": 9,
        "activityType": {"typeKey": "running"},
        "startTimeGMT": "2025-01-02T23:30:00",
        "startTimeLocal": "2025-01-03T00:30:00",
        "duration": 1800,
        "vO2MaxValue": 55,
    }
    (vo2,) = build_personal_projection(user_id, "activities", [activity]).samples

    assert hydration.period == _day_of(DAY)
    assert age.period == _day_of(DAY)
    # An activity's VO2 max is on the UTC date of its start, where the history rule puts the older rows.
    assert vo2.period == _day_of(DAY)


MAXMET = {
    "generic": {"calendarDate": DAY.isoformat(), "vo2MaxPreciseValue": 54.6, "vo2MaxValue": 55},
    "cycling": {"calendarDate": DAY.isoformat(), "vo2MaxPreciseValue": 51.2, "vo2MaxValue": 51},
}


def test_maxmet_writes_the_running_vo2_max_as_a_day_value_and_keeps_cycling_out_of_the_sportless_series() -> None:
    # Arrange
    user_id = UserFactory.build().id

    # Act
    samples = build_personal_projection(user_id, "maxmet", [MAXMET]).samples

    # Assert
    (vo2,) = samples
    assert vo2.series_type == SeriesType.vo2_max
    assert vo2.value == Decimal("54.6")
    assert vo2.period == _day_of(DAY)


def test_maxmet_falls_back_to_the_rounded_value_and_skips_a_day_without_generic() -> None:
    user_id = UserFactory.build().id

    (rounded,) = build_personal_projection(
        user_id, "maxmet", [{"generic": {"calendarDate": DAY.isoformat(), "vo2MaxValue": 55}}]
    ).samples
    cycling_only = build_personal_projection(user_id, "maxmet", [{"cycling": MAXMET["cycling"]}]).samples

    assert rounded.value == Decimal("55")
    assert cycling_only == []


def _garmin_source(db: Session, user_id: UUID) -> DataSource:
    return db.query(DataSource).filter(DataSource.user_id == user_id, DataSource.provider == "garmin").one()


def _get(client: TestClient, path: str, **params: Any) -> Any:
    response = client.get(path, headers=api_key_headers(ApiKeyFactory().plain_key), params=params)
    assert response.status_code == 200, response.text
    return response.json()


def test_day_values_are_stored_as_provider_aggregates_and_read_at_day_resolution(
    db: Session, client: TestClient
) -> None:
    user = UserFactory()

    normalize_personal_page(db, user.id, "daily_summaries", [DAILY])
    normalize_personal_page(db, user.id, "hrv", [HRV])
    db.commit()

    source = _garmin_source(db, user.id)
    aggregates = {
        row.series_type_definition_id: row
        for row in db.query(SeriesAggregate).filter(SeriesAggregate.data_source_id == source.id)
    }
    resting = aggregates[get_series_type_id(SeriesType.resting_heart_rate)]
    assert (resting.computed_by, resting.period_start, resting.zone_offset, resting.avg) == (
        ComputedBy.PROVIDER,
        datetime(2025, 1, 2, tzinfo=timezone.utc),
        "+00:00",
        Decimal(44),
    )
    assert aggregates[get_series_type_id(SeriesType.steps)].sum == Decimal(10000)
    assert aggregates[get_series_type_id(SeriesType.heart_rate_variability_rmssd)].avg == Decimal(61)
    # Stress and Body Battery stay health scores.
    scores = db.query(HealthScore).filter(HealthScore.user_id == user.id).all()
    assert sorted(float(score.value) for score in scores) == [30.0, 80.0]
    # Only the HRV reading is a sample.
    samples = db.query(SeriesSample).filter(SeriesSample.data_source_id == source.id).all()
    assert [(row.series_type_definition_id, row.value) for row in samples] == [
        (get_series_type_id(SeriesType.heart_rate_variability_rmssd), Decimal(58))
    ]

    body = _get(
        client,
        f"/api/v1/users/{user.id}/timeseries",
        start_time="2025-01-01T00:00:00Z",
        end_time="2025-01-04T00:00:00Z",
        types=SeriesType.resting_heart_rate.value,
        resolution="1day",
    )
    (day,) = body["data"]
    assert (day["value"], day["computed_by"]) == (44, ComputedBy.PROVIDER.value)
    assert datetime.fromisoformat(day["timestamp"]) == datetime(2025, 1, 2, tzinfo=timezone.utc)


def test_a_sleep_and_its_repoll_store_one_session_with_its_detail(db: Session) -> None:
    """Sleep detail goes through upstream's detail upsert; a re-poll corrects it in place."""
    user = UserFactory()
    night = {
        "calendarDate": DAY.isoformat(),
        "id": 777,
        "sleepStartTimestampGMT": "2025-01-01T22:30:00.0",
        "sleepEndTimestampGMT": "2025-01-02T06:30:00.0",
        "sleepTimeSeconds": 27000,
        "deepSleepSeconds": 5400,
        "sleepScores": {"overall": {"value": 81}},
    }

    normalize_personal_page(db, user.id, "sleep", [night])
    normalize_personal_page(db, user.id, "sleep", [{**night, "deepSleepSeconds": 6000}])
    db.commit()

    source = _garmin_source(db, user.id)
    (record,) = db.query(EventRecord).filter(EventRecord.data_source_id == source.id).all()
    assert record.category == "sleep"
    detail = db.query(SleepDetails).filter(SleepDetails.record_id == record.id).one()
    assert (detail.sleep_total_duration_minutes, detail.sleep_deep_minutes) == (450, 100)
