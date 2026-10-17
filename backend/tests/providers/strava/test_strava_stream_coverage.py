"""Strava streams beyond the original four: altitude, GPS, distance and grade.

Covers the request contract (which keys OW asks Strava for), the per-key adapter
table that turns a stream set into samples, and the ``latlng`` fan-out into two
series that share the ``time`` clock.
"""

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.models import EventRecord
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import SeriesType
from app.schemas.enums.aggregation_method import AggregationMethod, get_aggregation_method
from app.services.providers.strava.coverage import (
    STREAM_KEY_SERIES_TYPE,
    STREAM_KEY_SERIES_TYPE_PAIR,
    STREAM_KEYS_PARAM,
    TIMESERIES,
)
from app.services.providers.strava.oauth import StravaOAuth
from app.services.providers.strava.workouts import StravaWorkouts

_START_DT = datetime(2024, 1, 15, 8, 0, 0, tzinfo=timezone.utc)
_ZONE_OFFSET = "+01:00"
_DEVICE_MODEL = "Forerunner 965"
_ACTIVITY_ID = 20050372779

# One activity, every key Strava can serve for a run, three samples each.
_FULL_STREAMS: dict[str, Any] = {
    "time": {"data": [0, 1, 2]},
    "heartrate": {"data": [120, 121, 122]},
    "velocity_smooth": {"data": [3.0, 3.1, 3.2]},
    "cadence": {"data": [86, 87, 88]},
    "watts": {"data": [210, 215, 220]},
    "altitude": {"data": [-4.2, -3.8, 12.5]},
    "distance": {"data": [0.0, 3.0, 6.1]},
    "grade_smooth": {"data": [-2.5, 0.0, 4.1]},
    "latlng": {"data": [[51.5, -0.12], [51.5001, -0.1201], [51.5002, -0.1202]]},
}

_SCALAR_EXPECTATIONS: list[tuple[SeriesType, list[Decimal]]] = [
    (SeriesType.heart_rate, [Decimal("120"), Decimal("121"), Decimal("122")]),
    (SeriesType.speed, [Decimal("3.0"), Decimal("3.1"), Decimal("3.2")]),
    (SeriesType.cadence, [Decimal("86"), Decimal("87"), Decimal("88")]),
    (SeriesType.power, [Decimal("210"), Decimal("215"), Decimal("220")]),
    (SeriesType.elevation, [Decimal("-4.2"), Decimal("-3.8"), Decimal("12.5")]),
    (SeriesType.distance, [Decimal("0.0"), Decimal("3.0"), Decimal("6.1")]),
    (SeriesType.grade, [Decimal("-2.5"), Decimal("0.0"), Decimal("4.1")]),
]


@pytest.fixture
def strava_workouts() -> StravaWorkouts:
    connection_repo = UserConnectionRepository()
    oauth = StravaOAuth(
        user_repo=MagicMock(),
        connection_repo=connection_repo,
        provider_name="strava",
        api_base_url="https://www.strava.com",
    )
    return StravaWorkouts(
        workout_repo=EventRecordRepository(EventRecord),
        connection_repo=connection_repo,
        provider_name="strava",
        api_base_url="https://www.strava.com",
        oauth=oauth,
    )


class TestStreamRequestContract:
    """What OW asks Strava for, and what it declares as covered."""

    def test_keys_param_requests_every_modelled_stream(self) -> None:
        # Arrange / Act
        requested = STREAM_KEYS_PARAM.split(",")

        # Assert — time leads (it is the clock), then every scalar and pair key.
        assert requested[0] == "time"
        assert set(requested[1:]) == set(STREAM_KEY_SERIES_TYPE) | set(STREAM_KEY_SERIES_TYPE_PAIR)
        assert set(requested) == {
            "time",
            "heartrate",
            "velocity_smooth",
            "cadence",
            "watts",
            "altitude",
            "latlng",
            "distance",
            "grade_smooth",
        }

    def test_timeseries_coverage_includes_route_series(self) -> None:
        # Assert — the fanned-out pair series count as covered too.
        assert {
            SeriesType.elevation,
            SeriesType.latitude,
            SeriesType.longitude,
            SeriesType.distance,
            SeriesType.grade,
        } <= TIMESERIES

    @pytest.mark.parametrize(
        "series_type",
        [SeriesType.elevation, SeriesType.latitude, SeriesType.longitude, SeriesType.distance, SeriesType.grade],
    )
    def test_route_series_are_never_summed_into_buckets(self, series_type: SeriesType) -> None:
        """Resolution buckets and the daily archive aggregate per type; summing would corrupt them.

        Coordinates, altitude and grade are levels, and Strava's ``distance`` is a cumulative
        odometer, so adding samples together inside a bucket is meaningless for all of them.
        """
        assert get_aggregation_method(series_type) is not AggregationMethod.SUM

    def test_build_samples_requests_the_full_key_set(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Act
        with patch.object(strava_workouts, "_make_api_request", return_value=_FULL_STREAMS) as mock_api:
            strava_workouts._build_workout_samples(db, uuid4(), _ACTIVITY_ID, _START_DT, _ZONE_OFFSET, _DEVICE_MODEL)

        # Assert
        assert mock_api.call_args.kwargs["params"]["keys"] == STREAM_KEYS_PARAM


class TestFullStreamSet:
    """A response with all nine keys produces one series per metric."""

    @pytest.fixture
    def samples(self, strava_workouts: StravaWorkouts, db: Session) -> list[Any]:
        with patch.object(strava_workouts, "_make_api_request", return_value=_FULL_STREAMS):
            return strava_workouts._build_workout_samples(
                db, uuid4(), _ACTIVITY_ID, _START_DT, _ZONE_OFFSET, _DEVICE_MODEL
            )

    def test_every_series_is_present_with_its_values(self, samples: list[Any]) -> None:
        # Assert — 7 scalar series + latitude + longitude, 3 samples each.
        assert len(samples) == 9 * 3
        for series_type, expected in _SCALAR_EXPECTATIONS:
            values = [s.value for s in samples if s.series_type == series_type]
            assert values == expected, series_type

    def test_latlng_fans_out_into_two_series(self, samples: list[Any]) -> None:
        # Assert — components split in Strava's [lat, lng] order.
        latitudes = [s for s in samples if s.series_type == SeriesType.latitude]
        longitudes = [s for s in samples if s.series_type == SeriesType.longitude]
        assert [s.value for s in latitudes] == [Decimal("51.5"), Decimal("51.5001"), Decimal("51.5002")]
        assert [s.value for s in longitudes] == [Decimal("-0.12"), Decimal("-0.1201"), Decimal("-0.1202")]
        # Both series ride the same clock.
        assert [s.recorded_at for s in latitudes] == [s.recorded_at for s in longitudes]

    def test_sample_count_and_timestamps_agree_across_series(self, samples: list[Any]) -> None:
        # Assert — parity: every series has the same timestamps in the same order.
        by_series: dict[SeriesType, list[datetime]] = {}
        for sample in samples:
            by_series.setdefault(sample.series_type, []).append(sample.recorded_at)
        assert len(by_series) == 9
        reference = by_series[SeriesType.heart_rate]
        for series_type, timestamps in by_series.items():
            assert timestamps == reference, series_type
        # Strictly monotonic, anchored on the workout start.
        assert reference == sorted(set(reference))
        assert reference[0] == _START_DT

    def test_negative_altitude_and_grade_survive(self, samples: list[Any]) -> None:
        # Assert — below sea level and downhill are legal values, not clamped or dropped.
        assert Decimal("-4.2") in [s.value for s in samples if s.series_type == SeriesType.elevation]
        assert Decimal("-2.5") in [s.value for s in samples if s.series_type == SeriesType.grade]


class TestPartialStreamSets:
    """Strava serves only the keys an activity has; missing ones are not errors."""

    def test_missing_altitude_produces_no_elevation_rows(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        without_altitude = {k: v for k, v in _FULL_STREAMS.items() if k != "altitude"}

        # Act
        with patch.object(strava_workouts, "_make_api_request", return_value=without_altitude):
            samples = strava_workouts._build_workout_samples(
                db, uuid4(), _ACTIVITY_ID, _START_DT, _ZONE_OFFSET, _DEVICE_MODEL
            )

        # Assert
        assert not [s for s in samples if s.series_type == SeriesType.elevation]
        assert len(samples) == 8 * 3

    def test_missing_latlng_produces_no_gps_rows(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange — an indoor treadmill run has no GPS.
        indoor = {k: v for k, v in _FULL_STREAMS.items() if k != "latlng"}

        # Act
        with patch.object(strava_workouts, "_make_api_request", return_value=indoor):
            samples = strava_workouts._build_workout_samples(
                db, uuid4(), _ACTIVITY_ID, _START_DT, _ZONE_OFFSET, _DEVICE_MODEL
            )

        # Assert
        assert not [s for s in samples if s.series_type in (SeriesType.latitude, SeriesType.longitude)]
        assert len(samples) == 7 * 3

    def test_malformed_latlng_entry_is_skipped_not_fatal(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange — Strava occasionally serves a null inside a pair stream.
        malformed = {
            "time": {"data": [0, 1, 2]},
            "latlng": {"data": [[51.5, -0.12], None, [51.5002]]},
        }

        # Act
        with patch.object(strava_workouts, "_make_api_request", return_value=malformed):
            samples = strava_workouts._build_workout_samples(
                db, uuid4(), _ACTIVITY_ID, _START_DT, _ZONE_OFFSET, _DEVICE_MODEL
            )

        # Assert — the one complete pair survives; the short pair yields latitude only.
        assert [s.series_type for s in samples].count(SeriesType.latitude) == 2
        assert [s.series_type for s in samples].count(SeriesType.longitude) == 1


class TestLargeStreams:
    """A long ride is tens of thousands of samples per series; nothing is truncated."""

    def test_twelve_thousand_samples_per_series_survive(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        size = 12_000
        streams = {
            "time": {"data": list(range(size))},
            "heartrate": {"data": [120 + (i % 40) for i in range(size)]},
            "altitude": {"data": [-10.0 + i * 0.01 for i in range(size)]},
            "latlng": {"data": [[51.5 + i * 1e-5, -0.12 - i * 1e-5] for i in range(size)]},
        }

        # Act
        with patch.object(strava_workouts, "_make_api_request", return_value=streams):
            samples = strava_workouts._build_workout_samples(
                db, uuid4(), _ACTIVITY_ID, _START_DT, _ZONE_OFFSET, _DEVICE_MODEL
            )

        # Assert — 4 series (hr, elevation, latitude, longitude) × 12 000 rows.
        assert len(samples) == 4 * size
        for series_type in (SeriesType.heart_rate, SeriesType.elevation, SeriesType.latitude, SeriesType.longitude):
            assert sum(1 for s in samples if s.series_type == series_type) == size
        elevations = [s.value for s in samples if s.series_type == SeriesType.elevation]
        assert elevations[0] == Decimal("-10.0")
