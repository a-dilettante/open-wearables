"""Strava stream ingest races Strava's asynchronous upload processing.

The ``activity create`` webhook can fire before ``/activities/{id}/streams``
returns a ``time`` axis. These tests cover the two repair paths: a delayed
Celery retry scheduled on arrival, and the live-sync back-fill of workouts
whose source wrote zero samples.
"""

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest
from sqlalchemy.orm import Session

from app.constants.celery_tasks import CeleryTask
from app.integrations.celery.tasks.strava_stream_retry_task import retry_strava_workout_streams
from app.models import DataPointSeries, DataSource, EventRecord
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName
from app.schemas.providers.strava import ActivityJSON as StravaActivityJSON
from app.services.providers.strava.oauth import StravaOAuth
from app.services.providers.strava.workouts import StravaWorkouts
from tests.factories import DataSourceFactory, EventRecordFactory, UserConnectionFactory, UserFactory

_START_DT = datetime(2024, 1, 15, 8, 0, 0, tzinfo=timezone.utc)
_DEVICE_MODEL = "fenix 8"
_STRAVA_ID = 20050372779

_READY_STREAMS: dict[str, Any] = {
    "time": {"data": [0, 1, 2]},
    "heartrate": {"data": [120, 121, 122]},
    "velocity_smooth": {"data": [3.0, 3.1, 3.2]},
}
_NOT_READY_STREAMS: dict[str, Any] = {}

_ACTIVITY = StravaActivityJSON(
    id=_STRAVA_ID,
    name="Evening Run",
    type="Run",
    sport_type="Run",
    start_date=_START_DT.isoformat().replace("+00:00", "Z"),
    elapsed_time=3600,
    utc_offset=0.0,
    device_name=_DEVICE_MODEL,
)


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


def _settings_on() -> Any:
    return patch(
        "app.services.providers.strava.workouts.settings",
        ingest_workout_samples=True,
        strava_stream_retry_delays_seconds=(60, 300, 1800),
    )


def _strava_sample_count(db: Session, user_id: UUID) -> int:
    return (
        db.query(DataPointSeries)
        .join(DataSource, DataPointSeries.data_source_id == DataSource.id)
        .filter(DataSource.user_id == user_id, DataSource.source == "strava")
        .count()
    )


class TestArrivalSchedulesRetry:
    """Webhook arrival with an empty stream set schedules a delayed retry."""

    def test_empty_stream_set_schedules_first_retry(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        UserConnectionFactory(user=user, provider="strava", status=ConnectionStatus.ACTIVE)

        # Act
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_NOT_READY_STREAMS),
            patch("app.services.providers.strava.workouts.celery_app") as mock_celery,
        ):
            created = strava_workouts.process_push_activity(db=db, activity=_ACTIVITY, user_id=user.id)

        # Assert — workout saved, zero samples, one retry queued with the first delay.
        assert len(created) == 1
        assert _strava_sample_count(db, user.id) == 0
        mock_celery.send_task.assert_called_once()
        args, kwargs = mock_celery.send_task.call_args
        assert args[0] == CeleryTask.RETRY_STRAVA_WORKOUT_STREAMS
        assert kwargs["countdown"] == 60
        assert kwargs["queue"] == "webhook_sync"
        assert kwargs["kwargs"] == {
            "user_id": str(user.id),
            "strava_activity_id": str(_STRAVA_ID),
            "retry_attempt": 1,
        }

    def test_ready_stream_set_persists_without_retry(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        UserConnectionFactory(user=user, provider="strava", status=ConnectionStatus.ACTIVE)

        # Act
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_READY_STREAMS),
            patch("app.services.providers.strava.workouts.celery_app") as mock_celery,
        ):
            strava_workouts.process_push_activity(db=db, activity=_ACTIVITY, user_id=user.id)

        # Assert
        assert _strava_sample_count(db, user.id) == 6
        mock_celery.send_task.assert_not_called()

    def test_scheduling_failure_is_swallowed(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange — broker down: the webhook must still succeed.
        user = UserFactory()
        UserConnectionFactory(user=user, provider="strava", status=ConnectionStatus.ACTIVE)

        # Act
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_NOT_READY_STREAMS),
            patch("app.services.providers.strava.workouts.celery_app") as mock_celery,
        ):
            mock_celery.send_task.side_effect = ConnectionError("redis down")
            created = strava_workouts.process_push_activity(db=db, activity=_ACTIVITY, user_id=user.id)

        # Assert
        assert len(created) == 1


class TestRetryTask:
    """The delayed task re-fetches, persists when ready, and re-schedules otherwise."""

    def test_webhook_then_retry_persists_samples(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        """Acceptance: first stream fetch returns {} → samples exist after the retry."""
        # Arrange — arrival sees an empty stream set; capture the scheduled task kwargs.
        user = UserFactory()
        UserConnectionFactory(user=user, provider="strava", status=ConnectionStatus.ACTIVE)
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_NOT_READY_STREAMS),
            patch("app.services.providers.strava.workouts.celery_app") as mock_celery,
        ):
            strava_workouts.process_push_activity(db=db, activity=_ACTIVITY, user_id=user.id)
        scheduled = mock_celery.send_task.call_args.kwargs["kwargs"]
        assert _strava_sample_count(db, user.id) == 0

        # Act — Strava finished processing; run the scheduled task body.
        mock_strategy = MagicMock()
        mock_strategy.workouts = strava_workouts
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_READY_STREAMS),
            patch("app.integrations.celery.tasks.strava_stream_retry_task.SessionLocal") as mock_session_local,
            patch("app.services.providers.factory.ProviderFactory.get_provider", return_value=mock_strategy),
        ):
            mock_session_local.return_value.__enter__.return_value = db
            mock_session_local.return_value.__exit__.return_value = None
            result = retry_strava_workout_streams(**scheduled)

        # Assert
        assert result == {"status": "persisted", "sample_count": 6}
        assert _strava_sample_count(db, user.id) == 6

    def test_still_not_ready_schedules_next_delay(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        EventRecordFactory(
            data_source=source,
            external_id=str(_STRAVA_ID),
            start_datetime=_START_DT,
            duration_seconds=3600,
        )

        # Act — retry 1 finds streams still empty.
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_NOT_READY_STREAMS),
            patch("app.services.providers.strava.workouts.celery_app") as mock_celery,
        ):
            outcome = strava_workouts.ingest_streams_for_activity(db, user.id, _STRAVA_ID, retry_attempt=1)

        # Assert — retry 2 queued with the second delay.
        assert outcome.status == "retry_scheduled"
        kwargs = mock_celery.send_task.call_args.kwargs
        assert kwargs["countdown"] == 300
        assert kwargs["kwargs"]["retry_attempt"] == 2

    def test_final_retry_gives_up(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        EventRecordFactory(data_source=source, external_id=str(_STRAVA_ID), start_datetime=_START_DT)

        # Act — third (last) retry still not ready.
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_NOT_READY_STREAMS),
            patch("app.services.providers.strava.workouts.celery_app") as mock_celery,
        ):
            outcome = strava_workouts.ingest_streams_for_activity(db, user.id, _STRAVA_ID, retry_attempt=3)

        # Assert
        assert outcome.status == "not_ready"
        mock_celery.send_task.assert_not_called()

    def test_deleted_workout_is_skipped(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange — no EventRecord for this id (activity delete webhook won the race).
        user = UserFactory()

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request") as mock_api:
            outcome = strava_workouts.ingest_streams_for_activity(db, user.id, _STRAVA_ID, retry_attempt=1)

        # Assert
        assert outcome.status == "record_missing"
        mock_api.assert_not_called()

    def test_existing_samples_short_circuit(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange — an operator (or a concurrent retry) already persisted samples.
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        EventRecordFactory(data_source=source, external_id=str(_STRAVA_ID), start_datetime=_START_DT)
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_READY_STREAMS):
            first = strava_workouts.ingest_streams_for_activity(db, user.id, _STRAVA_ID, retry_attempt=1)
        assert first.status == "persisted"

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request") as mock_api:
            second = strava_workouts.ingest_streams_for_activity(db, user.id, _STRAVA_ID, retry_attempt=2)

        # Assert — idempotent, no second provider call.
        assert second.status == "already_present"
        assert second.sample_count == 6
        mock_api.assert_not_called()
        assert _strava_sample_count(db, user.id) == 6


class TestLiveSyncBackfill:
    """Live pulls repair recent Strava workouts whose window has no Strava samples."""

    def test_backfill_ingests_only_workouts_without_samples(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange — two recent workouts: one already has samples, one has none.
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        EventRecordFactory(data_source=source, external_id="1", start_datetime=now - timedelta(hours=3))
        EventRecordFactory(data_source=source, external_id="2", start_datetime=now - timedelta(hours=1))
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_READY_STREAMS):
            assert strava_workouts.ingest_streams_for_activity(db, user.id, "1").status == "persisted"

        # Act
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_READY_STREAMS) as mock_api,
            patch("app.services.providers.strava.workouts.celery_app") as mock_celery,
        ):
            repaired = strava_workouts.backfill_missing_streams(db, user.id, since=now - timedelta(hours=48))

        # Assert — only workout "2" was fetched; the back-fill never schedules retries.
        assert repaired == 1
        assert mock_api.call_count == 1
        assert "/activities/2/streams" in mock_api.call_args.args[2]
        mock_celery.send_task.assert_not_called()
        assert _strava_sample_count(db, user.id) == 12

    def test_backfill_ignores_workouts_older_than_since(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        now = datetime.now(timezone.utc)
        EventRecordFactory(data_source=source, external_id="old", start_datetime=now - timedelta(days=5))

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request") as mock_api:
            repaired = strava_workouts.backfill_missing_streams(db, user.id, since=now - timedelta(hours=48))

        # Assert
        assert repaired == 0
        mock_api.assert_not_called()

    def test_backfill_disabled_when_flag_off(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava")
        EventRecordFactory(data_source=source, external_id="3", start_datetime=datetime.now(timezone.utc))

        # Act
        with (
            patch("app.services.providers.strava.workouts.settings", ingest_workout_samples=False),
            patch.object(strava_workouts, "_make_api_request") as mock_api,
        ):
            repaired = strava_workouts.backfill_missing_streams(
                db, user.id, since=datetime.now(timezone.utc) - timedelta(days=1)
            )

        # Assert
        assert repaired == 0
        mock_api.assert_not_called()
