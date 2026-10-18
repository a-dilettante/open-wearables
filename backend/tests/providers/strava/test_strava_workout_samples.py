"""Strava workout ingest never writes per-sample streams (fork guard).

Every ``data_point_series`` read masks Strava sources and the Strava expiry cleanup
deletes what remains, so Strava streams are served through demand refresh and
owned generations instead. Ingest must stay a pure workout + detail write even when
``ingest_workout_samples`` is enabled for the other providers.
"""

from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.orm import Session

from app.models import DataPointSeries, DataSource, EventRecord
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.providers.strava import ActivityJSON as StravaActivityJSON
from app.services.providers.strava.oauth import StravaOAuth
from app.services.providers.strava.workouts import StravaWorkouts
from tests.factories import UserFactory

_ACTIVITY_ID = 98765
_ACTIVITY_PAYLOAD = {
    "id": _ACTIVITY_ID,
    "name": "Morning Run",
    "type": "Run",
    "sport_type": "Run",
    "start_date": "2024-01-15T08:00:00Z",
    "elapsed_time": 3600,
    "utc_offset": 3600.0,
    "device_name": "Forerunner 965",
    "average_heartrate": 150.0,
}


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


def _strava_sample_count(db: Session, user_id: object) -> int:
    return (
        db.query(DataPointSeries)
        .join(DataSource, DataPointSeries.data_source_id == DataSource.id)
        .filter(DataSource.user_id == user_id, DataSource.source == "strava")
        .count()
    )


class TestIngestWritesNoSamples:
    def test_webhook_push_stores_the_workout_but_no_samples(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        activity = StravaActivityJSON(**_ACTIVITY_PAYLOAD)

        # Act
        with (
            patch("app.config.settings.ingest_workout_samples", True),
            patch.object(strava_workouts, "_make_api_request") as mock_api,
        ):
            created_ids = strava_workouts.process_push_activity(db, activity, user.id)

        # Assert — the workout lands, the streams endpoint is never called, no samples exist.
        assert len(created_ids) == 1
        assert db.get(EventRecord, created_ids[0]) is not None
        mock_api.assert_not_called()
        assert _strava_sample_count(db, user.id) == 0

    def test_historical_load_stores_workouts_but_no_samples(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()

        # Act
        with (
            patch("app.config.settings.ingest_workout_samples", True),
            patch.object(strava_workouts, "get_workouts", return_value=[_ACTIVITY_PAYLOAD]),
            patch.object(strava_workouts, "_make_api_request") as mock_api,
        ):
            count = strava_workouts.load_data(db, user.id)

        # Assert
        assert count == 1
        mock_api.assert_not_called()
        assert _strava_sample_count(db, user.id) == 0
