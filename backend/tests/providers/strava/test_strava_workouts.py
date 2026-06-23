"""Tests for Strava workouts implementation."""

from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.services.providers.strava.workouts import StravaWorkouts


class TestStravaWorkouts:
    """Tests for StravaWorkouts class."""

    @pytest.fixture
    def strava_workouts(self) -> StravaWorkouts:
        """Create StravaWorkouts instance for testing."""
        return StravaWorkouts(
            workout_repo=MagicMock(),
            connection_repo=MagicMock(),
            provider_name="strava",
            api_base_url="https://www.strava.com",
            oauth=MagicMock(),
        )

    def test_get_workout_detail_includes_all_segment_efforts(
        self,
        strava_workouts: StravaWorkouts,
        db: Session,
    ) -> None:
        """Test Strava detail requests opt into all segment efforts."""
        user_id = uuid4()

        with patch.object(strava_workouts, "_make_api_request", return_value={"id": 123}) as mock_request:
            result = strava_workouts.get_workout_detail_from_api(db, user_id, "123")

        assert result == {"id": 123}
        mock_request.assert_called_once_with(
            db,
            user_id,
            "/api/v3/activities/123",
            params={"include_all_efforts": "true"},
        )

    def test_get_workout_streams_uses_strava_v3_streams_endpoint(
        self,
        strava_workouts: StravaWorkouts,
        db: Session,
    ) -> None:
        """Test Strava stream requests use the v3 activity streams endpoint."""
        user_id = uuid4()

        with patch.object(strava_workouts, "_make_api_request", return_value=[]) as mock_request:
            result = strava_workouts.get_workout_streams_from_api(
                db,
                user_id,
                "123",
                keys=["time", "heartrate"],
            )

        assert result == []
        mock_request.assert_called_once_with(
            db,
            user_id,
            "/api/v3/activities/123/streams",
            params={"keys": "time,heartrate", "key_type": "time"},
        )
