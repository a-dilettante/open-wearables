"""Strava streams beyond the original four: altitude, GPS, distance and grade.

Covers the request contract (which keys OW asks Strava for when a demand refresh
fetches an activity's streams), what OW declares as covered, and how the route
series aggregate.
"""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from app.models import EventRecord
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import SeriesType
from app.schemas.enums.aggregation_method import AggregationMethod, get_aggregation_method
from app.services.providers.api_client import AuthenticatedJsonResponse
from app.services.providers.strava.coverage import (
    STREAM_KEY_SERIES_TYPE,
    STREAM_KEY_SERIES_TYPE_PAIR,
    STREAM_KEYS_PARAM,
    TIMESERIES,
)
from app.services.providers.strava.oauth import StravaOAuth
from app.services.providers.strava.workouts import StravaWorkouts

_ACTIVITY_ID = "20050372779"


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

    def test_refresh_streams_requests_the_full_key_set(self, strava_workouts: StravaWorkouts) -> None:
        # Arrange
        response = AuthenticatedJsonResponse(payload={}, received_at=datetime.now(timezone.utc))

        # Act
        with patch(
            "app.services.providers.strava.workouts.make_authenticated_request", return_value=response
        ) as mock_request:
            result = strava_workouts.fetch_refresh_streams(MagicMock(), uuid4(), _ACTIVITY_ID)

        # Assert
        assert result is response
        kwargs = mock_request.call_args.kwargs
        assert kwargs["endpoint"] == f"/api/v3/activities/{_ACTIVITY_ID}/streams"
        assert kwargs["params"] == {"keys": STREAM_KEYS_PARAM, "key_by_type": "true"}
