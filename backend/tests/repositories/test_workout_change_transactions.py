"""Database triggers publish source changes in the source transaction."""

from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord
from app.schemas.enums import EventCategory
from app.schemas.model_crud.activities import EventRecordDetailCreate
from app.services.event_record_service import event_record_service
from tests.factories import DataSourceFactory
from tests.fork_workout_change_feed import clock_revision, install_workout_change_triggers, workout_changes


@pytest.fixture
def captured_source(db: Session) -> Iterator[DataSource]:
    source = DataSourceFactory(provider="garmin")
    install_workout_change_triggers(db)
    yield source
    db.rollback()


def _record(source: DataSource, category: EventCategory = EventCategory.WORKOUT) -> EventRecord:
    start = datetime(2026, 10, 25, 12, tzinfo=timezone.utc)
    return EventRecord(
        id=uuid4(),
        data_source_id=source.id,
        external_id=str(uuid4()),
        category=category,
        type="cycling",
        source_name="garmin",
        duration_seconds=600,
        start_datetime=start,
        end_datetime=start + timedelta(minutes=10),
    )


def test_source_rollback_cannot_leave_a_notification(db: Session, captured_source: DataSource) -> None:
    record = _record(captured_source)
    db.add(record)
    db.flush()
    owner = captured_source.user_id
    assert [change.event_type for change in workout_changes(db, owner)] == ["workout.created"]
    with db.begin_nested() as savepoint:
        record.duration_seconds = 601
        db.flush()
        assert len(workout_changes(db, owner)) == 2
        savepoint.rollback()
    assert len(workout_changes(db, owner)) == 1
    # The clock rolled back with the row, so the next committed change takes the next revision.
    assert clock_revision(db, owner) == 1


def test_delete_retracts_old_payload_and_restore_orders_after_tombstone(
    db: Session, captured_source: DataSource
) -> None:
    record = _record(captured_source)
    db.add(record)
    db.flush()
    deleted_at = datetime.now(timezone.utc)
    record.deleted_at = deleted_at
    db.flush()
    changes = workout_changes(db, captured_source.user_id)
    assert len(changes) == 1
    assert changes[0].event_type == "workout.deleted"
    assert "duration_seconds" not in changes[0].payload["data"]
    deleted_revision = changes[0].revision
    record.deleted_at = None
    db.flush()
    restored = workout_changes(db, captured_source.user_id)[-1]
    assert restored.revision > deleted_revision
    assert restored.event_type == "workout.updated"
    assert datetime.fromisoformat(restored.payload["data"]["restored_at"]) > deleted_at


def test_identical_write_does_not_publish_a_revision(db: Session, captured_source: DataSource) -> None:
    record = _record(captured_source)
    db.add(record)
    db.flush()
    db.execute(text("UPDATE event_record SET duration_seconds=duration_seconds WHERE id=:id"), {"id": record.id})
    assert len(workout_changes(db, captured_source.user_id)) == 1


def test_detail_write_through_the_detail_repository_publishes_an_update(
    db: Session, captured_source: DataSource
) -> None:
    """0.11 writes workout summaries through the detail repository, which also mirrors them to aggregates."""
    record = _record(captured_source)
    db.add(record)
    db.flush()

    event_record_service.event_record_detail_repo.bulk_create(
        db, [EventRecordDetailCreate(record_id=record.id, distance=Decimal("12000"))], detail_type=EventCategory.WORKOUT
    )
    db.flush()

    changes = workout_changes(db, captured_source.user_id)
    assert [change.event_type for change in changes] == ["workout.created", "workout.updated"]
    assert {change.event_record_id for change in changes} == {record.id}
    source = changes[-1].payload["data"]["source"]
    assert (source["provider"], source["source_app_id"]) == ("garmin", captured_source.source_app_id)


def test_non_workout_records_are_not_published(db: Session, captured_source: DataSource) -> None:
    db.add(_record(captured_source, EventCategory.SLEEP))
    db.flush()
    assert workout_changes(db, captured_source.user_id) == []


def test_data_source_removal_leaves_one_tombstone_per_workout(db: Session, captured_source: DataSource) -> None:
    record = _record(captured_source)
    db.add(record)
    db.flush()
    db.execute(text("DELETE FROM data_source WHERE id = :id"), {"id": captured_source.id})

    changes = workout_changes(db, captured_source.user_id)
    assert [(change.event_record_id, change.event_type) for change in changes] == [(record.id, "workout.deleted")]
    assert changes[0].payload["data"]["source"] == {"provider": "garmin"}
