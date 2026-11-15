"""Circle fork test helpers: the workout change feed's capture triggers on a ``create_all`` database.

``create_all`` builds the ``workout_change`` tables from the model but not the triggers that write
them; those live only in the ``workout_change_feed`` migration. Tests that exercise the feed install
the migration's functions and triggers into their own transaction, so they vanish with its rollback.
"""

import importlib.util
from pathlib import Path
from uuid import UUID

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.models import WorkoutChange, WorkoutChangeClock

_MIGRATION = Path(__file__).resolve().parents[1] / "migrations/versions/2026_10_25_1700-workout_change_feed.py"


def _capture_ddl() -> str:
    spec = importlib.util.spec_from_file_location("workout_change_feed_migration", _MIGRATION)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load {_MIGRATION}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    ddl: str = module.DDL
    # The tables already exist (create_all); install everything from the first function on.
    return ddl[ddl.index("CREATE FUNCTION") :]


def install_workout_change_triggers(db: Session) -> None:
    """Install the capture functions and triggers, committed so an application rollback keeps them.

    The ``db`` fixture turns a commit into a released savepoint inside the test's outer transaction,
    which is still rolled back at teardown.
    """
    db.execute(text(_capture_ddl()))
    db.commit()


def workout_changes(db: Session, user_id: UUID) -> list[WorkoutChange]:
    return list(
        db.scalars(select(WorkoutChange).where(WorkoutChange.user_id == user_id).order_by(WorkoutChange.revision))
    )


def clock_revision(db: Session, user_id: UUID) -> int:
    revision = db.scalar(select(WorkoutChangeClock.revision).where(WorkoutChangeClock.user_id == user_id))
    return revision or 0
