"""Tests for the Strava native workout-stream proxy."""

from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException

from app.services.providers.strava.workouts import StravaWorkouts


@pytest.fixture
def strava_workouts() -> StravaWorkouts:
    return StravaWorkouts(
        workout_repo=MagicMock(),
        connection_repo=MagicMock(),
        provider_name="strava",
        api_base_url="https://www.strava.com",
        oauth=MagicMock(),
    )


def test_get_workout_streams_requests_strava_array_contract(strava_workouts: StravaWorkouts) -> None:
    db = MagicMock()
    user_id = uuid4()
    raw = [
        {
            "type": "heartrate",
            "data": [140, 141],
            "series_type": "distance",
            "original_size": 2,
            "resolution": "high",
        }
    ]

    with patch.object(strava_workouts, "_make_api_request", return_value=raw) as request:
        result = strava_workouts.get_workout_streams_from_api(
            db,
            user_id,
            "98765",
            keys="heartrate,time",
        )

    assert result == raw
    request.assert_called_once_with(
        db,
        user_id,
        "/api/v3/activities/98765/streams",
        params={"keys": "heartrate,time", "key_by_type": "false"},
    )


def test_get_workout_streams_normalizes_keyed_response(strava_workouts: StravaWorkouts) -> None:
    db = MagicMock()
    user_id = uuid4()
    raw = {
        "time": {"data": [0, 1], "series_type": "time"},
        "heartrate": {"data": [140, 141], "series_type": "distance"},
    }

    with patch.object(strava_workouts, "_make_api_request", return_value=raw):
        result = strava_workouts.get_workout_streams_from_api(db, user_id, "98765")

    assert result == [
        {"type": "time", "data": [0, 1], "series_type": "time"},
        {"type": "heartrate", "data": [140, 141], "series_type": "distance"},
    ]


def test_get_workout_streams_propagates_upstream_error(strava_workouts: StravaWorkouts) -> None:
    error = HTTPException(status_code=503, detail="Strava unavailable")

    with (
        patch.object(strava_workouts, "_make_api_request", side_effect=error),
        pytest.raises(HTTPException) as exc_info,
    ):
        strava_workouts.get_workout_streams_from_api(MagicMock(), uuid4(), "98765")

    assert exc_info.value is error
