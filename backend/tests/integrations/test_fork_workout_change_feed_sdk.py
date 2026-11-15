"""Circle fork: the workout change feed on the SDK upload path.

The feed is written by database triggers in the transaction that changes the workout. The SDK
saves a batch's workouts inside a savepoint; a workout rolled back with that savepoint must leave
no change row and no clock gap, while the rest of the batch commits.
"""

from collections.abc import Iterator
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.orm import Session

from app.models import EventRecord, SeriesSample, User
from app.services.sdk.import_service import ImportService
from tests.factories import UserFactory
from tests.fork_workout_change_feed import clock_revision, install_workout_change_triggers, workout_changes
from tests.integrations.fork_sdk_workouts import (
    SOURCE,
    new_import_service,
    patched_sleep_redis,
    sdk_payload,
    sdk_workout,
    workout_by_external_id,
)

KEPT_UUID = "6F1C2E0A-7B11-4C55-9E0F-2B7A3D9C1E01"
ROLLED_BACK_UUID = "0B9D4C3E-2A11-4F77-8C21-5E6A7B8C9D02"
RECORD_ID = "ED008640-6873-4647-92B2-24F7680014A0"


@pytest.fixture(autouse=True)
def _sleep_redis() -> Iterator[MagicMock]:
    with patched_sleep_redis() as mock_redis:
        yield mock_redis


@pytest.fixture
def import_service(db: Session) -> ImportService:
    install_workout_change_triggers(db)
    return new_import_service()


def _resting_heart_rate() -> dict[str, object]:
    return {
        "id": RECORD_ID,
        "type": "HKQuantityTypeIdentifierRestingHeartRate",
        "unit": "count/min",
        "value": 43,
        "startDate": "2025-03-27T23:00:00Z",
        "endDate": "2025-03-27T23:00:00Z",
        "source": SOURCE,
    }


def test_a_committed_sdk_workout_is_in_the_feed(db: Session, import_service: ImportService) -> None:
    user: User = UserFactory()

    import_service.load_data(db, sdk_payload(sdk_workout(KEPT_UUID)), user_id=str(user.id))
    db.expire_all()

    record = workout_by_external_id(db, KEPT_UUID)
    changes = workout_changes(db, user.id)
    assert changes, "a committed SDK workout must reach the feed"
    assert changes[0].event_type == "workout.created"
    assert {change.event_record_id for change in changes} == {record.id}
    assert [change.revision for change in changes] == list(range(1, len(changes) + 1))


def test_a_workout_rolled_back_in_the_savepoint_leaves_no_change(db: Session, import_service: ImportService) -> None:
    user: User = UserFactory()
    import_service.load_data(db, sdk_payload(sdk_workout(KEPT_UUID)), user_id=str(user.id))
    db.expire_all()
    committed = [(change.revision, change.event_type, change.payload) for change in workout_changes(db, user.id)]
    committed_clock = clock_revision(db, user.id)

    payload = sdk_payload(
        sdk_workout(
            ROLLED_BACK_UUID,
            start="2025-03-27T07:00:00Z",
            end="2025-03-27T08:00:00Z",
            # A session statistic, so the workout writes samples of its own inside the savepoint.
            extra=[{"type": "averageMETs", "unit": "kcal/hr·kg", "value": 8.0}],
        ),
    )
    payload["data"]["records"] = [_resting_heart_rate()]
    real_bulk_create_samples = import_service.timeseries_service.bulk_create_samples
    calls: list[int] = []  # feed size seen at each sample write

    def fail_the_workout_samples(*args: object, **kwargs: object) -> object:
        # The first sample write is the workouts' own, inside their savepoint, after their
        # event_record and workout_details rows were written (and captured by the triggers).
        calls.append(len(workout_changes(db, user.id)))
        if len(calls) == 1:
            raise RuntimeError("session value rejected")
        return real_bulk_create_samples(*args, **kwargs)

    with patch.object(import_service.timeseries_service, "bulk_create_samples", side_effect=fail_the_workout_samples):
        result = import_service.load_data(db, payload, user_id=str(user.id))
    db.expire_all()

    assert len(calls) == 2
    # Inside the savepoint the rolled-back workout had been captured; the rollback removed it.
    assert calls[0] > len(committed)
    assert (result["workouts_saved"], result["records_saved"]) == (0, 1)
    assert db.query(EventRecord).filter(EventRecord.external_id == ROLLED_BACK_UUID).count() == 0
    assert db.query(SeriesSample).filter(SeriesSample.external_id == RECORD_ID).count() == 1
    after = [(change.revision, change.event_type, change.payload) for change in workout_changes(db, user.id)]
    assert after == committed
    assert clock_revision(db, user.id) == committed_clock
