"""Circle fork: a rewritten HealthKit workout's statistics (R3) and tombstoned workouts on 0.11's readers (R4).

R3: 0.11 reads workout summaries from ``event_record_aggregate``. A re-upload of the same HealthKit
UUID keeps the record's id, so its new statistics - mirrored detail columns and SDK session values
alike - must replace the old rows on that id, not accumulate beside them or land nowhere.

R4: the soft-delete filter is an ORM listener. These pin the 0.11 readers a tombstoned workout could
leak through: the workout list and its statistics, the workout totals and the activity summaries.
"""

from collections.abc import Iterator
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import EventRecord, EventRecordAggregate, SeriesSample, User, WorkoutDetails
from app.schemas.enums import ComputedBy, SeriesType, get_series_type_id
from app.services.sdk.import_service import ImportService
from tests.factories import UserFactory
from tests.integrations.fork_sdk_workouts import (
    SOURCE,
    captured_workout_webhooks,
    get_json,
    listed_workouts,
    new_import_service,
    patched_sleep_redis,
    sdk_payload,
    sdk_workout,
    workout_by_external_id,
)

WORKOUT_UUID = "6F1C2E0A-7B11-4C55-9E0F-2B7A3D9C1E01"
OTHER_UUID = "0B9D4C3E-2A11-4F77-8C21-5E6A7B8C9D02"


@pytest.fixture(autouse=True)
def _sleep_redis() -> Iterator[MagicMock]:
    with patched_sleep_redis() as mock_redis:
        yield mock_redis


@pytest.fixture
def import_service() -> ImportService:
    return new_import_service()


def _provider_stats(db: Session, record_id: UUID) -> dict[tuple[int, str], Decimal]:
    rows = (
        db.query(EventRecordAggregate)
        .filter(EventRecordAggregate.record_id == record_id, EventRecordAggregate.computed_by == ComputedBy.PROVIDER)
        .all()
    )
    return {
        (row.series_type_definition_id, stat): value
        for row in rows
        for stat in ("sum", "avg", "min", "max", "last")
        if (value := getattr(row, stat)) is not None
    }


class TestRewrittenWorkoutAggregates:
    """R3: same UUID, rewritten statistics -> the original record's aggregate rows are updated in place."""

    def test_a_rewrite_updates_the_aggregates_of_the_original_record(
        self, db: Session, import_service: ImportService
    ) -> None:
        user: User = UserFactory()
        first = sdk_workout(
            WORKOUT_UUID,
            distance_m=5000.0,
            max_hr=181.0,
            elevation_m=40.0,
            active_kcal=400.0,
            extra=[
                {"type": "averageMETs", "unit": "kcal/hr·kg", "value": 8.0},
                {"type": "maxCadence", "unit": "count/min", "value": 172.0},
            ],
        )
        import_service.load_data(db, sdk_payload(first), user_id=str(user.id))
        original_id = workout_by_external_id(db, WORKOUT_UUID).id

        # The device rewrote the workout: every statistic moves, the extremes downwards.
        rewritten = sdk_workout(
            WORKOUT_UUID,
            distance_m=5230.0,
            max_hr=170.0,
            elevation_m=38.0,
            active_kcal=410.0,
            extra=[
                {"type": "averageMETs", "unit": "kcal/hr·kg", "value": 9.5},
                {"type": "maxCadence", "unit": "count/min", "value": 160.0},
            ],
        )
        result = import_service.load_data(db, sdk_payload(rewritten), user_id=str(user.id))
        db.expire_all()

        assert result["workouts_saved"] == 0, "a rewrite is not a new workout"
        records = db.query(EventRecord).filter(EventRecord.external_id == WORKOUT_UUID).all()
        assert [record.id for record in records] == [original_id]

        stats = _provider_stats(db, original_id)
        assert stats[(get_series_type_id(SeriesType.distance), "sum")] == Decimal("5230")
        assert stats[(get_series_type_id(SeriesType.heart_rate), "max")] == Decimal("170")
        assert stats[(get_series_type_id(SeriesType.elevation_gain), "sum")] == Decimal("38")
        assert stats[(get_series_type_id(SeriesType.active_energy), "sum")] == Decimal("410")
        # SDK session values, attached to the RESOLVED id, not dropped and not merged with the old ones.
        assert stats[(get_series_type_id(SeriesType.physical_effort), "avg")] == Decimal("9.5")
        assert stats[(get_series_type_id(SeriesType.cadence), "max")] == Decimal("160")

        # One row per series and origin: nothing duplicated, nothing orphaned on another record.
        keys = (
            db.query(EventRecordAggregate.series_type_definition_id)
            .filter(
                EventRecordAggregate.record_id == original_id,
                EventRecordAggregate.computed_by == ComputedBy.PROVIDER,
            )
            .all()
        )
        assert len(keys) == len(set(keys))

    def test_an_identical_replay_leaves_the_aggregates_as_they_were(
        self, db: Session, import_service: ImportService
    ) -> None:
        user: User = UserFactory()
        workout = sdk_workout(WORKOUT_UUID, extra=[{"type": "averageMETs", "unit": "kcal/hr·kg", "value": 8.0}])
        import_service.load_data(db, sdk_payload(workout), user_id=str(user.id))
        record_id = workout_by_external_id(db, WORKOUT_UUID).id
        before = _provider_stats(db, record_id)

        import_service.load_data(db, sdk_payload(workout), user_id=str(user.id))
        db.expire_all()

        assert _provider_stats(db, record_id) == before

    def test_the_list_serves_the_rewritten_statistics(
        self, db: Session, client: TestClient, import_service: ImportService
    ) -> None:
        user: User = UserFactory()
        import_service.load_data(db, sdk_payload(sdk_workout(WORKOUT_UUID, max_hr=181.0)), user_id=str(user.id))
        import_service.load_data(
            db, sdk_payload(sdk_workout(WORKOUT_UUID, max_hr=168.0, distance_m=5100.0)), user_id=str(user.id)
        )

        (row,) = listed_workouts(client, user.id).values()

        assert row["max_heart_rate_bpm"] == 168
        assert row["distance_meters"] == 5100.0


class TestRewriteThatDropsStatistics:
    """A HealthKit rewrite is the whole workout: a statistic it no longer reports is gone, not kept."""

    def test_dropped_statistics_are_null_in_the_api_and_the_stored_detail(
        self, db: Session, client: TestClient, import_service: ImportService
    ) -> None:
        user: User = UserFactory()
        import_service.load_data(
            db, sdk_payload(sdk_workout(WORKOUT_UUID, max_hr=181.0, active_kcal=400.0)), user_id=str(user.id)
        )
        record_id = workout_by_external_id(db, WORKOUT_UUID).id

        rewrite = sdk_workout(WORKOUT_UUID, omit=frozenset({"maxHeartRate", "activeEnergyBurned"}))
        with captured_workout_webhooks() as (created, updated):
            import_service.load_data(db, sdk_payload(rewrite), user_id=str(user.id))
        db.expire_all()

        (row,) = listed_workouts(client, user.id).values()
        assert row["max_heart_rate_bpm"] is None
        assert row["calories_kcal"] is None
        detail = db.get(WorkoutDetails, record_id)
        assert detail is not None
        assert (detail.heart_rate_max, detail.energy_burned) == (None, None)
        assert row["distance_meters"] == 5000.0, "what the rewrite still reports stays"
        # The rewrite changed what consumers hold, so it is announced, with the dropped values gone.
        created.assert_not_called()
        assert updated.call_args.kwargs["record_id"] == record_id
        assert updated.call_args.kwargs["max_heart_rate_bpm"] is None
        assert updated.call_args.kwargs["calories_kcal"] is None


class TestRolledBackWorkoutsAreNotAnnounced:
    """Workout webhooks are registered only once the workout savepoint is released."""

    def test_a_failure_after_the_details_announces_nothing_and_keeps_the_batch(
        self, db: Session, import_service: ImportService
    ) -> None:
        user: User = UserFactory()
        payload = sdk_payload(
            sdk_workout(WORKOUT_UUID, extra=[{"type": "averageMETs", "unit": "kcal/hr·kg", "value": 8.0}])
        )
        payload["data"]["records"] = [
            {
                "id": "ED008640-6873-4647-92B2-24F7680014A0",
                "type": "HKQuantityTypeIdentifierRestingHeartRate",
                "unit": "count/min",
                "value": 43,
                "startDate": "2025-03-25T23:00:00Z",
                "endDate": "2025-03-25T23:00:00Z",
                "source": SOURCE,
            }
        ]
        payload["data"]["sleep"] = [
            {
                "id": "E3D5647B-2B0E-43AA-BE3F-9FAD43D35581",
                "stage": "asleepCore",
                "startDate": "2025-03-25T22:00:00Z",
                "endDate": "2025-03-25T23:00:00Z",
                "source": SOURCE,
            }
        ]
        real_bulk_create_samples = import_service.timeseries_service.bulk_create_samples
        calls: list[int] = []

        def fail_the_workout_samples(*args: object, **kwargs: object) -> object:
            # The first sample write is the workouts' own, inside their savepoint, after their details.
            calls.append(1)
            if len(calls) == 1:
                raise RuntimeError("session value rejected")
            return real_bulk_create_samples(*args, **kwargs)

        with (
            captured_workout_webhooks() as (created, updated),
            patch.object(
                import_service.timeseries_service, "bulk_create_samples", side_effect=fail_the_workout_samples
            ),
            patch("app.services.sdk.import_service.handle_sleep_data") as handle_sleep,
        ):
            result = import_service.load_data(db, payload, user_id=str(user.id))
        db.expire_all()

        assert len(calls) == 2
        assert (result["workouts_saved"], result["records_saved"], result["sleep_saved"]) == (0, 1, 1)
        handle_sleep.assert_called_once()
        assert db.query(EventRecord).filter(EventRecord.external_id == WORKOUT_UUID).count() == 0
        assert (
            db.query(SeriesSample).filter(SeriesSample.external_id == "ED008640-6873-4647-92B2-24F7680014A0").count()
            == 1
        )
        created.assert_not_called()
        updated.assert_not_called()


class TestTombstonedWorkoutReaders:
    """R4: a tombstoned workout is absent from every 0.11 reader that serves workouts."""

    def _live_and_tombstoned(self, db: Session, import_service: ImportService) -> tuple[User, EventRecord]:
        user: User = UserFactory()
        live = sdk_workout(WORKOUT_UUID, distance_m=5000.0, elevation_m=40.0, active_kcal=400.0)
        gone = sdk_workout(
            OTHER_UUID,
            start="2025-03-27T07:00:00Z",
            end="2025-03-27T09:00:00Z",
            distance_m=42195.0,
            elevation_m=999.0,
            active_kcal=2800.0,
        )
        import_service.load_data(db, sdk_payload(live, gone), user_id=str(user.id))
        workout_by_external_id(db, OTHER_UUID).deleted_at = datetime(2025, 3, 28, tzinfo=timezone.utc)
        db.commit()
        return user, workout_by_external_id(db, WORKOUT_UUID)

    def test_absent_from_the_workout_list(self, db: Session, client: TestClient, import_service: ImportService) -> None:
        user, live = self._live_and_tombstoned(db, import_service)

        listed = listed_workouts(client, user.id)

        assert list(listed) == [str(live.id)]
        assert listed[str(live.id)]["distance_meters"] == 5000.0

    def test_absent_from_the_workout_totals(
        self, db: Session, client: TestClient, import_service: ImportService
    ) -> None:
        user, _ = self._live_and_tombstoned(db, import_service)

        totals = get_json(client, f"/api/v1/users/{user.id}/events/workouts/totals")

        assert totals["count"] == 1
        assert totals["duration_seconds"] == 5064
        assert totals["distance_meters"] == 5000.0
        assert totals["calories_kcal"] == 400.0

    def test_absent_from_the_activity_summaries(
        self, db: Session, client: TestClient, import_service: ImportService
    ) -> None:
        user, _ = self._live_and_tombstoned(db, import_service)

        days = get_json(client, f"/api/v1/users/{user.id}/summaries/activity", limit=100)["data"]

        # Only the live workout's day: the tombstoned one neither adds a day nor its elevation.
        assert [day["date"] for day in days] == ["2025-03-25"]
        assert days[0]["elevation_meters"] == 40.0

    def test_revived_by_a_re_upload_on_its_original_id(
        self, db: Session, client: TestClient, import_service: ImportService
    ) -> None:
        user, _ = self._live_and_tombstoned(db, import_service)
        tombstoned_id = workout_by_external_id(db, OTHER_UUID).id

        import_service.load_data(
            db,
            sdk_payload(sdk_workout(OTHER_UUID, start="2025-03-27T07:00:00Z", end="2025-03-27T09:00:00Z")),
            user_id=str(user.id),
        )

        assert str(tombstoned_id) in listed_workouts(client, user.id)
