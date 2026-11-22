"""Circle fork: workout announcements are sent by the root commit of the transaction that wrote them, only.

SQLAlchemy dispatches ``after_commit`` for a SAVEPOINT release as well as for the root commit, and a session
listener outlives a rollback or a ``Session.close()``. ``announce_after_commit`` must send a batch exactly when
the root transaction it was written in commits.
"""

from collections.abc import Iterator
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.services.workout_lifecycle import _PENDING_KEY, CREATED, WorkoutAnnouncement, announce_after_commit


@pytest.fixture
def emitted() -> Iterator[MagicMock]:
    with patch("app.services.workout_lifecycle.event_record_service._emit_event_record_webhook") as emit:
        yield emit


def _write(db: Session) -> None:
    """Any statement: it begins the root transaction a commit then ends (an empty commit fires no event)."""
    db.execute(text("SELECT 1"))


def _announce(db: Session) -> WorkoutAnnouncement:
    announcement = WorkoutAnnouncement(MagicMock(), MagicMock(), MagicMock(), CREATED, None)
    announce_after_commit(db, [announcement])
    return announcement


def test_a_savepoint_release_sends_nothing_and_the_root_commit_sends_once(db: Session, emitted: MagicMock) -> None:
    _write(db)
    _announce(db)
    with db.begin_nested():
        _write(db)
    emitted.assert_not_called()

    db.commit()
    _write(db)
    db.commit()

    emitted.assert_called_once()


def test_registered_in_a_released_savepoint_then_rolled_back_at_the_root_sends_nothing(
    db: Session, emitted: MagicMock
) -> None:
    _write(db)
    with db.begin_nested():
        _announce(db)
    with db.begin_nested():
        _write(db)
    db.rollback()
    _write(db)
    db.commit()

    emitted.assert_not_called()


def test_the_savepoint_it_was_written_in_rolling_back_drops_it_and_a_sibling_does_not(
    db: Session, emitted: MagicMock
) -> None:
    _write(db)
    dropped = db.begin_nested()
    _announce(db)
    dropped.rollback()
    kept = _announce(db)
    sibling = db.begin_nested()
    sibling.rollback()

    db.commit()

    assert [call.args[0] for call in emitted.call_args_list] == [kept.record]


def test_a_closed_session_reused_sends_nothing_stale(db: Session, emitted: MagicMock) -> None:
    _write(db)
    _announce(db)
    db.close()
    # Dropped when the root ended, not merely never matched again: nothing holds its ORM objects.
    assert db.info.get(_PENDING_KEY) == []
    _write(db)
    db.commit()

    emitted.assert_not_called()


def test_rollback_and_commit_cycles_keep_three_listeners_and_no_batches(db: Session, emitted: MagicMock) -> None:
    for _ in range(50):
        _write(db)
        _announce(db)
        db.rollback()
        _write(db)
        _announce(db)
        db.commit()

    assert emitted.call_count == 50
    assert db.info.get(_PENDING_KEY) == []
    assert [len(list(listeners)) for listeners in (db.dispatch.after_commit, db.dispatch.after_soft_rollback)] == [
        1,
        1,
    ]
