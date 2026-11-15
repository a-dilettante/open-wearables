"""Database triggers publish source changes in the source transaction."""

import importlib.util
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord
from app.models.workout_change import WorkoutChange
from tests.factories import DataSourceFactory


@pytest.fixture
def captured_source(db: Session) -> Iterator[DataSource]:
    source = DataSourceFactory(provider="garmin")
    path = Path(__file__).resolve().parents[2] / "migrations/versions/2026_10_25_1700-workout_change_feed.py"
    spec = importlib.util.spec_from_file_location("workout_change_migration", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    db.execute(text(module.DDL[module.DDL.index("CREATE FUNCTION") :]))
    yield source
    db.rollback()


def _record(source: DataSource) -> EventRecord:
    start = datetime(2026, 10, 25, 12, tzinfo=timezone.utc)
    return EventRecord(
        id=uuid4(),
        data_source_id=source.id,
        external_id=str(uuid4()),
        category="workout",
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
    first = db.scalars(select(WorkoutChange).where(WorkoutChange.user_id == owner)).all()
    assert len(first) == 1
    with db.begin_nested() as savepoint:
        record.duration_seconds = 601
        db.flush()
        assert len(db.scalars(select(WorkoutChange).where(WorkoutChange.user_id == owner)).all()) == 2
        savepoint.rollback()
    assert len(db.scalars(select(WorkoutChange).where(WorkoutChange.user_id == owner)).all()) == 1


def test_delete_retracts_old_payload_and_restore_orders_after_tombstone(
    db: Session, captured_source: DataSource
) -> None:
    record = _record(captured_source)
    db.add(record)
    db.flush()
    deleted_at = datetime.now(timezone.utc)
    record.deleted_at = deleted_at
    db.flush()
    changes = list(db.scalars(select(WorkoutChange).where(WorkoutChange.user_id == captured_source.user_id)))
    assert len(changes) == 1
    assert changes[0].event_type == "workout.deleted"
    assert "duration_seconds" not in changes[0].payload["data"]
    deleted_revision = changes[0].revision
    record.deleted_at = None
    db.flush()
    restored = db.scalars(
        select(WorkoutChange)
        .where(WorkoutChange.user_id == captured_source.user_id)
        .order_by(WorkoutChange.revision.desc())
    ).first()
    assert restored.revision > deleted_revision
    assert restored.event_type == "workout.updated"
    assert datetime.fromisoformat(restored.payload["data"]["restored_at"]) > deleted_at


def test_identical_write_does_not_publish_a_revision(db: Session, captured_source: DataSource) -> None:
    record = _record(captured_source)
    db.add(record)
    db.flush()
    db.execute(text("UPDATE event_record SET duration_seconds=duration_seconds WHERE id=:id"), {"id": record.id})
    assert len(list(db.scalars(select(WorkoutChange).where(WorkoutChange.user_id == captured_source.user_id)))) == 1
