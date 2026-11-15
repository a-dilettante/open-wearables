"""Circle fork: every Strava workout records the connection that imported it (demand refresh needs it),
and the demand-refresh receipt summary takes energy as upstream's import does."""

from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest

from app.schemas.model_crud.activities import EventRecordCreate
from app.schemas.providers.strava import ActivityJSON as StravaActivityJSON
from app.services.providers.strava import workouts as workouts_module
from app.services.providers.strava.workouts import StravaWorkouts
from app.services.workout_owned_detail.reads import strava_receipt_calories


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


class TestStravaReceiptCalories:
    """The receipt summary's energy fallback matches upstream's Strava import."""

    @pytest.mark.parametrize(
        ("calories", "kilojoules", "expected"),
        [
            (612.5, 700.0, 612.5),  # positive calories win
            (None, 750.0, 750.0),  # no calories: kilojoules 1:1 as kcal
            (0.0, 750.0, 750.0),  # Strava's 0 calories means "not computed"
            (0.0, None, None),
            (None, None, None),
        ],
    )
    def test_calories_fall_back_to_kilojoules_one_to_one(
        self, calories: float | None, kilojoules: float | None, expected: float | None
    ) -> None:
        assert strava_receipt_calories(calories, kilojoules) == expected
