"""Tests for StravaWorkouts normalization."""

from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest

from app.schemas.enums import EntrySource
from app.schemas.model_crud.activities import EventRecordCreate
from app.schemas.providers.strava import ActivityJSON as StravaActivityJSON
from app.services.providers.strava import workouts as workouts_module
from app.services.providers.strava.oauth import StravaOAuth
from app.services.providers.strava.workouts import StravaWorkouts


class TestStravaWorkoutsNormalization:
    """Test workout normalization."""

    @pytest.fixture
    def workouts(self) -> StravaWorkouts:
        oauth = StravaOAuth(
            user_repo=MagicMock(),
            connection_repo=MagicMock(),
            provider_name="strava",
            api_base_url="https://www.strava.com/api/v3",
        )
        return StravaWorkouts(
            workout_repo=MagicMock(),
            connection_repo=MagicMock(),
            provider_name="strava",
            api_base_url="https://www.strava.com/api/v3",
            oauth=oauth,
        )

    def _activity(self, manual: bool | None = None) -> StravaActivityJSON:
        return StravaActivityJSON(
            id=12345,
            name="Evening Ride",
            type="Ride",
            sport_type="Ride",
            start_date="2024-01-15T18:00:00Z",
            elapsed_time=3600,
            manual=manual,
        )

    def test_normalize_workout_manual_entry(self, workouts: StravaWorkouts) -> None:
        record, detail = workouts._normalize_workout(self._activity(manual=True), uuid4())

        assert record.source == "strava"
        assert detail.entry_source == EntrySource.MANUAL
        assert detail.label == "Evening Ride"

    def test_normalize_workout_auto_entry(self, workouts: StravaWorkouts) -> None:
        _, detail = workouts._normalize_workout(self._activity(manual=False), uuid4())

        assert detail.entry_source == EntrySource.AUTOMATIC

    def test_normalize_workout_unknown_entry_source(self, workouts: StravaWorkouts) -> None:
        _, detail = workouts._normalize_workout(self._activity(), uuid4())

        assert detail.entry_source is None

    def test_oversized_name_does_not_abort_the_batch(self, workouts: StravaWorkouts) -> None:
        """An overlong name is truncated so the surrounding activities still import."""
        activities = [
            self._activity(manual=False),
            StravaActivityJSON(
                id=999,
                name="x" * 400,
                type="Ride",
                sport_type="Ride",
                start_date="2024-01-15T18:00:00Z",
                elapsed_time=3600,
                manual=False,
            ),
            self._activity(manual=True),
        ]

        details = [workouts._normalize_workout(a, uuid4())[1] for a in activities]

        assert len(details) == 3
        assert details[1].label == "x" * 255
        assert details[2].entry_source == EntrySource.MANUAL


class TestStravaWorkoutsConnectionProvenance:
    """Every imported workout must name the Strava connection it came from.

    The demand refresh refuses a workout whose data source has no
    ``user_connection_id`` (``source_or_connection_changed``), so a workout
    imported without one can never be refreshed after Strava's 7-day window.
    """

    @pytest.fixture
    def connection_id(self) -> UUID:
        return uuid4()

    @pytest.fixture
    def workouts(self, connection_id: UUID) -> StravaWorkouts:
        connection_repo = MagicMock()
        connection_repo.get_active_connection.return_value = MagicMock(id=connection_id)
        return StravaWorkouts(
            workout_repo=MagicMock(),
            connection_repo=connection_repo,
            provider_name="strava",
            api_base_url="https://www.strava.com/api/v3",
            oauth=MagicMock(),
        )

    @pytest.fixture
    def created(self, monkeypatch: pytest.MonkeyPatch, workouts: StravaWorkouts) -> list[EventRecordCreate]:
        records: list[EventRecordCreate] = []

        def _create(_db: object, record: EventRecordCreate) -> MagicMock:
            records.append(record)
            return MagicMock(id=record.id)

        monkeypatch.setattr(workouts_module.event_record_service, "create", _create)
        monkeypatch.setattr(workouts_module.event_record_service, "create_detail", MagicMock())
        monkeypatch.setattr(workouts, "_ingest_workout_streams", MagicMock())
        return records

    def _activity(self) -> StravaActivityJSON:
        return StravaActivityJSON(
            id=20256370576,
            name="Afternoon Ride",
            type="Ride",
            sport_type="Ride",
            start_date="2026-09-20T13:21:58Z",
            elapsed_time=3600,
        )

    def test_webhook_push_records_the_active_strava_connection(
        self, workouts: StravaWorkouts, created: list[EventRecordCreate], connection_id: UUID
    ) -> None:
        workouts.process_push_activity(MagicMock(), self._activity(), uuid4())

        assert [record.user_connection_id for record in created] == [connection_id]

    def test_historical_load_records_the_active_strava_connection(
        self,
        monkeypatch: pytest.MonkeyPatch,
        workouts: StravaWorkouts,
        created: list[EventRecordCreate],
        connection_id: UUID,
    ) -> None:
        monkeypatch.setattr(workouts, "get_workouts", MagicMock(return_value=[self._activity()]))

        workouts.load_data(MagicMock(), uuid4())

        assert [record.user_connection_id for record in created] == [connection_id]
