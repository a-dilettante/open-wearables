"""Apple workout identity: one HealthKit workout is one row, forever.

The SDK sends a fresh batch on every sync and the device is free to correct a
workout, delete it, or re-export it under a new object UUID. None of those may
mint a second event record: the id is what every consumer already stored.
"""

import logging
from datetime import datetime, timezone
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.orm import Session

from app.models import EventRecord, User, WorkoutDetails
from app.schemas.model_crud.activities import EventRecordQueryParams
from app.services.event_record_service import event_record_service
from app.services.sdk.import_service import ImportService
from app.soft_delete import INCLUDE_DELETED
from tests.factories import UserFactory

WORKOUT_UUID = "801B68D7-F4AA-4A23-BD26-A3BA1BA6B08D"
OTHER_WORKOUT_UUID = "9A1C0F52-15A2-4A27-9F4B-6C1D2A9E4B77"

SDK_ENVELOPE: dict[str, str] = {
    "provider": "apple",
    "sdkVersion": "1.0.0",
    "syncTimestamp": "2025-04-10T12:00:00Z",
}

SOURCE = {
    "name": "Test Apple Watch",
    "bundleIdentifier": "com.apple.health",
    "deviceManufacturer": "Apple Inc.",
    "deviceModel": "Watch",
    "productType": "Watch7,5",
    "deviceHardwareVersion": "Watch7,5",
    "deviceSoftwareVersion": "10.3.1",
}


def workout_payload(
    workout_uuid: str = WORKOUT_UUID,
    *,
    start: str = "2025-03-25T17:27:00Z",
    end: str = "2025-03-25T18:51:24Z",
    distance_meters: float = 2165.35,
    workout_type: str = "walking",
) -> dict[str, Any]:
    return {
        **SDK_ENVELOPE,
        "data": {
            "records": [],
            "sleep": [],
            "workouts": [
                {
                    "id": workout_uuid,
                    "type": workout_type,
                    "startDate": start,
                    "endDate": end,
                    "source": SOURCE,
                    "values": [
                        {"type": "duration", "unit": "s", "value": 1683.27},
                        {"type": "activeEnergyBurned", "unit": "kcal", "value": 131.41},
                        {"type": "distance", "unit": "m", "value": distance_meters},
                    ],
                }
            ],
        },
    }


@pytest.fixture(autouse=True)
def mock_sleep_redis() -> Any:
    mock_redis = MagicMock()
    mock_redis.get.return_value = None
    with (
        patch("app.services.sdk.sleep_service.get_redis_client") as mock_get_redis,
        patch("app.integrations.celery.tasks.finalize_stale_sleep_task.finalize_stale_sleeps"),
    ):
        mock_get_redis.return_value = mock_redis
        yield mock_redis


@pytest.fixture
def import_service() -> ImportService:
    return ImportService(log=logging.getLogger("test"))


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


class _Webhooks:
    """Captures what the ingest path announced, without touching Svix."""

    def __init__(self, created: MagicMock, updated: MagicMock) -> None:
        self.created = created
        self.updated = updated

    @property
    def created_ids(self) -> list[Any]:
        return [call.kwargs["record_id"] for call in self.created.call_args_list]

    @property
    def updated_ids(self) -> list[Any]:
        return [call.kwargs["record_id"] for call in self.updated.call_args_list]

    def reset(self) -> None:
        self.created.reset_mock()
        self.updated.reset_mock()


@pytest.fixture
def webhooks() -> Any:
    with (
        patch("app.services.event_record_service.svix_service.is_enabled", return_value=True),
        patch("app.services.event_record_service.on_workout_created") as created,
        patch("app.services.event_record_service.on_workout_updated") as updated,
    ):
        yield _Webhooks(created, updated)


def workouts(db: Session, include_deleted: bool = False) -> list[EventRecord]:
    query = db.query(EventRecord).filter(EventRecord.category == "workout")
    if include_deleted:
        query = query.execution_options(**{INCLUDE_DELETED: True})
    return query.all()


class TestReplayedBatches:
    def test_reposting_the_same_batch_adds_no_row_and_announces_nothing(
        self, db: Session, import_service: ImportService, user: User, webhooks: _Webhooks
    ) -> None:
        payload = workout_payload()

        first = import_service.load_data(db, payload, user_id=str(user.id))
        assert first["workouts_saved"] == 1
        original_id = workouts(db)[0].id
        assert webhooks.created_ids == [original_id]
        webhooks.reset()

        second = import_service.load_data(db, payload, user_id=str(user.id))

        assert second["workouts_saved"] == 0
        assert [record.id for record in workouts(db)] == [original_id]
        assert webhooks.created.call_count == 0
        assert webhooks.updated.call_count == 0

    def test_a_corrected_workout_keeps_its_id_and_is_announced_as_updated(
        self, db: Session, import_service: ImportService, user: User, webhooks: _Webhooks
    ) -> None:
        import_service.load_data(db, workout_payload(), user_id=str(user.id))
        original_id = workouts(db)[0].id
        webhooks.reset()

        import_service.load_data(db, workout_payload(distance_meters=2999.0), user_id=str(user.id))

        assert [record.id for record in workouts(db)] == [original_id]
        assert webhooks.created.call_count == 0
        assert webhooks.updated_ids == [original_id]
        detail = db.query(WorkoutDetails).filter(WorkoutDetails.record_id == original_id).one()
        assert float(detail.distance) == pytest.approx(2999.0)

    def test_a_rewritten_healthkit_uuid_in_the_same_window_is_an_update(
        self, db: Session, import_service: ImportService, user: User, webhooks: _Webhooks
    ) -> None:
        """Garmin Connect re-exports one session under a new object UUID.

        Nothing about the session changed, so the fallback identity - the same
        data source and the same window - has to recognise it.
        """
        import_service.load_data(db, workout_payload(), user_id=str(user.id))
        original_id = workouts(db)[0].id
        webhooks.reset()

        import_service.load_data(db, workout_payload(OTHER_WORKOUT_UUID), user_id=str(user.id))

        remaining = workouts(db)
        assert [record.id for record in remaining] == [original_id]
        assert remaining[0].external_id == OTHER_WORKOUT_UUID
        assert webhooks.created.call_count == 0
        assert webhooks.updated_ids == [original_id]

    def test_a_genuinely_different_workout_still_inserts(
        self, db: Session, import_service: ImportService, user: User, webhooks: _Webhooks
    ) -> None:
        import_service.load_data(db, workout_payload(), user_id=str(user.id))
        import_service.load_data(
            db,
            workout_payload(
                OTHER_WORKOUT_UUID,
                start="2025-03-26T17:27:00Z",
                end="2025-03-26T18:51:24Z",
            ),
            user_id=str(user.id),
        )

        assert len(workouts(db)) == 2


class TestTombstonedWorkouts:
    def _tombstone(self, db: Session, record_id: Any) -> None:
        record = (
            db.query(EventRecord).filter(EventRecord.id == record_id).execution_options(**{INCLUDE_DELETED: True}).one()
        )
        record.deleted_at = datetime(2025, 3, 26, tzinfo=timezone.utc)
        db.commit()

    def test_a_tombstoned_workout_is_invisible_to_reads(
        self, db: Session, import_service: ImportService, user: User, webhooks: _Webhooks
    ) -> None:
        import_service.load_data(db, workout_payload(), user_id=str(user.id))
        record_id = workouts(db)[0].id
        self._tombstone(db, record_id)

        assert workouts(db) == []
        assert len(workouts(db, include_deleted=True)) == 1

        listed = event_record_service.get_records_response(
            db,
            EventRecordQueryParams(category="workout"),
            user_id=str(user.id),
        )
        assert listed == []

    def test_a_later_batch_revives_the_same_row(
        self, db: Session, import_service: ImportService, user: User, webhooks: _Webhooks
    ) -> None:
        import_service.load_data(db, workout_payload(), user_id=str(user.id))
        record_id = workouts(db)[0].id
        self._tombstone(db, record_id)
        webhooks.reset()

        import_service.load_data(db, workout_payload(), user_id=str(user.id))

        revived = workouts(db)
        assert [record.id for record in revived] == [record_id], "revival must not mint a new id"
        assert revived[0].deleted_at is None
        assert webhooks.created.call_count == 0
        assert webhooks.updated_ids == [record_id]

    def test_the_revival_names_the_tombstone_it_cleared(
        self, db: Session, import_service: ImportService, user: User, webhooks: _Webhooks
    ) -> None:
        import_service.load_data(db, workout_payload(), user_id=str(user.id))
        record_id = workouts(db)[0].id
        self._tombstone(db, record_id)
        webhooks.reset()

        import_service.load_data(db, workout_payload(), user_id=str(user.id))

        restoration = webhooks.updated.call_args.kwargs["restoration"]
        assert restoration.prior_deleted_at == datetime(2025, 3, 26, tzinfo=timezone.utc)
        assert restoration.restored_at > restoration.prior_deleted_at

    def test_an_ordinary_correction_carries_no_restoration(
        self, db: Session, import_service: ImportService, user: User, webhooks: _Webhooks
    ) -> None:
        import_service.load_data(db, workout_payload(), user_id=str(user.id))
        webhooks.reset()

        import_service.load_data(db, workout_payload(distance_meters=2999.0), user_id=str(user.id))

        assert webhooks.updated.call_args.kwargs["restoration"] is None


class TestWorkoutFailureIsolation:
    """One workout the store rejects must not cost the batch its sleep and samples.

    The SDK advances its HealthKit anchors once a batch is accepted, so whatever
    a failed batch carried is never sent again.
    """

    def test_a_rejected_workout_still_saves_the_batch_records_and_sleep(
        self, db: Session, import_service: ImportService, user: User
    ) -> None:
        payload = workout_payload()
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

        with (
            patch.object(
                import_service.event_record_service, "bulk_create", side_effect=RuntimeError("window collision")
            ),
            patch("app.services.sdk.import_service.handle_sleep_data") as handle_sleep,
        ):
            result = import_service.load_data(db, payload, str(user.id))

        assert result["workouts_saved"] == 0
        assert result["records_saved"] == 1
        assert result["sleep_saved"] == 1
        handle_sleep.assert_called_once()
