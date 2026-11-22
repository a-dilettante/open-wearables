"""Circle fork: a Garmin Personal projection that fails after its page was written announces nothing.

``normalize_personal_page`` registers its workout announcements for the session's commit. When a later step of
the same projection raises (rebuilding saved originals, recording the receipt), the Personal step rolls the
session back and then commits its failure bookkeeping on it; that commit must not announce workouts the
rollback undid. The happy path still announces once its projection commits.
"""

from datetime import date, datetime, timezone
from hashlib import sha256
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import event as sa_event
from sqlalchemy.orm import Session

from app.models import GarminPersonalRecord, WorkoutDetailGeneration
from app.repositories.garmin_personal_repository import personal_repository
from app.schemas.auth import ConnectionStatus
from app.services.providers.garmin import personal_service as service_module
from app.services.providers.garmin.personal_service import personal_service
from tests.factories import UserConnectionFactory, UserFactory
from tests.fixtures.fit_builder import _UINT8, _UINT16, _UINT32, _data_msg, _definition_msg, _Field, _fit_file, _fit_ts
from tests.integrations.fork_sdk_workouts import captured_workout_webhooks

ACTIVITY_ID = 55667788
ACTIVITY = {
    "activityId": ACTIVITY_ID,
    "activityName": "Announced run",
    "activityType": {"typeKey": "running"},
    "startTimeGMT": "2025-04-02T06:00:00",
    "duration": 1800,
    "distance": 5000.0,
    "maxHR": 171,
    "calories": 390.0,
}


def _archived_activity(db: Session, user_id: UUID) -> GarminPersonalRecord:
    row = GarminPersonalRecord(
        id=uuid4(),
        user_id=user_id,
        endpoint="activity",
        request_key=str(ACTIVITY_ID),
        resource_key=str(ACTIVITY_ID),
        activity_id=ACTIVITY_ID,
        item_index=0,
        observed_date=datetime(2025, 4, 2, tzinfo=timezone.utc).date(),
        payload={"data": ACTIVITY},
        content_hash=sha256(repr(ACTIVITY).encode()).hexdigest(),
        fetched_at=datetime(2025, 4, 2, 7, tzinfo=timezone.utc),
    )
    db.add(row)
    db.commit()
    return row


def _commit_bookkeeping(db: Session, user_id: UUID) -> None:
    """A real commit on the session, as the step's outcome write is (an empty commit fires no event)."""
    personal_repository.ensure_checkpoint(db, user_id, "activity", "live", date(2025, 4, 1), date(2025, 4, 3))
    db.commit()


@pytest.mark.parametrize("failing_step", ["refresh_personal_activity_generations", "mark_projected"])
def test_a_projection_rolled_back_after_its_page_announces_nothing(
    db: Session, monkeypatch: pytest.MonkeyPatch, failing_step: str
) -> None:
    user = UserFactory()
    row = _archived_activity(db, user.id)
    failure = MagicMock(side_effect=RuntimeError(f"{failing_step} failed"))
    if failing_step == "mark_projected":
        monkeypatch.setattr(personal_repository, "mark_projected", failure)
    else:
        monkeypatch.setattr(service_module, failing_step, failure)

    with captured_workout_webhooks() as (created, updated):
        with pytest.raises(RuntimeError):
            personal_service._project_rows(db, user.id, "activity", [row])
        failure.assert_called_once()
        # What the Personal step does next: roll back, then commit its failed outcome on the same session.
        db.rollback()
        _commit_bookkeeping(db, user.id)
        _commit_bookkeeping(db, user.id)

    created.assert_not_called()
    updated.assert_not_called()

    # Nothing stayed registered either: projecting it again once the step works announces the workout once.
    monkeypatch.undo()
    with captured_workout_webhooks() as (created, updated):
        assert personal_service._project_rows(db, user.id, "activity", [row]) == 1
        _commit_bookkeeping(db, user.id)

    created.assert_called_once()
    updated.assert_not_called()


def test_a_projection_that_commits_announces_its_workout(db: Session) -> None:
    user = UserFactory()
    row = _archived_activity(db, user.id)

    with captured_workout_webhooks() as (created, updated):
        assert personal_service._project_rows(db, user.id, "activity", [row]) == 1
        _commit_bookkeeping(db, user.id)
        _commit_bookkeeping(db, user.id)

    created.assert_called_once()
    updated.assert_not_called()


ACTIVITY_START = datetime(2025, 4, 2, 6, tzinfo=timezone.utc)


def _original_with_session() -> bytes:
    """Heart-rate records and one session on the activity's clock: publication refines the clock in a savepoint."""
    start = _fit_ts(ACTIVITY_START)
    record_fields = [_Field(253, _UINT32, 4), _Field(3, _UINT8, 1)]
    messages = _definition_msg(record_fields)
    for second in range(0, 1800, 60):
        messages += _data_msg(record_fields, [start + second, 140])
    session_fields = [_Field(254, _UINT16, 2), _Field(2, _UINT32, 4), _Field(5, _UINT8, 1), _Field(7, _UINT32, 4)]
    messages += _definition_msg(session_fields, local_type=1, global_num=18)
    messages += _data_msg(session_fields, [0, start, 1, ACTIVITY["duration"] * 1000], local_type=1)
    return _fit_file(messages)


def _archived_original(db: Session, user_id: UUID) -> None:
    original = _original_with_session()
    db.add(
        GarminPersonalRecord(
            id=uuid4(),
            user_id=user_id,
            endpoint="activity_files",
            request_key=str(ACTIVITY_ID),
            resource_key=str(ACTIVITY_ID),
            activity_id=ACTIVITY_ID,
            item_index=0,
            observed_date=date(2025, 4, 2),
            payload={"data": {"activityId": ACTIVITY_ID}},
            binary_payload=original,
            content_hash=sha256(original).hexdigest(),
            fetched_at=datetime(2025, 4, 2, 7, tzinfo=timezone.utc),
        )
    )
    db.commit()


def test_savepoints_released_by_the_real_original_rebuild_send_nothing_before_a_later_failure(
    db: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The page's announcements survive the rebuild's SAVEPOINT releases unsent, then die with the rollback."""
    user = UserFactory()
    UserConnectionFactory(user=user, provider="garmin", auth_mode="personal_api", status=ConnectionStatus.ACTIVE)
    row = _archived_activity(db, user.id)
    _archived_original(db, user.id)
    published: list[int] = []
    released: list[bool] = []

    def fail_after_the_rebuild(*args: object, **kwargs: object) -> None:
        published.append(db.query(WorkoutDetailGeneration).count())
        raise RuntimeError("mark_projected failed")

    monkeypatch.setattr(personal_repository, "mark_projected", fail_after_the_rebuild)
    # Record every SAVEPOINT release (SQLAlchemy dispatches after_commit for those as well).
    sa_event.listen(db, "after_commit", lambda session: released.append(session.in_nested_transaction()))

    with captured_workout_webhooks() as (created, updated):
        with pytest.raises(RuntimeError):
            personal_service._project_rows(db, user.id, "activity", [row])
        # The real rebuild ran and published through its savepoints, and nothing was announced at their release.
        assert published == [1]
        assert released
        assert all(released)
        created.assert_not_called()
        db.rollback()
        _commit_bookkeeping(db, user.id)

    created.assert_not_called()
    updated.assert_not_called()
