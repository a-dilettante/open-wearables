"""Circle fork: tombstoned rows (``SoftDeletable``) and the ORM listener that hides them.

Kept out of upstream's ``app.database``. The listener is registered on the ``Session`` class when this
module is imported, which every process does as soon as it maps a soft-deletable model:
``app.models.event_record`` imports ``SoftDeletable`` from here, so the API, Celery workers and scripts
all filter tombstones as soon as they can query ``EventRecord`` at all.
"""

from datetime import datetime

from sqlalchemy import event
from sqlalchemy.orm import Mapped, ORMExecuteState, Session, mapped_column, with_loader_criteria

INCLUDE_DELETED = "include_deleted"


class SoftDeletable:
    """Mixin for rows that are tombstoned rather than destroyed.

    A source that says a record is gone must not take the record's identity with
    it: a later correction has to resolve back onto the same row, and every child
    the row owns (detail, generations, identity) has to survive the announcement.
    ``deleted_at`` therefore replaces the DELETE, and the listener below filters
    every ORM read so a tombstoned row is invisible without each call site
    remembering to say so. A read that deliberately needs the tombstone -
    identity resolution, revival - opts in with
    ``.execution_options(**{INCLUDE_DELETED: True})``. Raw SQL and Core (table-level)
    statements bypass the listener and must state ``deleted_at IS NULL`` themselves.
    """

    deleted_at: Mapped[datetime | None] = mapped_column(default=None)


@event.listens_for(Session, "do_orm_execute")
def _exclude_soft_deleted(execute_state: ORMExecuteState) -> None:
    """Add ``deleted_at IS NULL`` to every ORM SELECT touching a SoftDeletable entity.

    Relationship and column loads are skipped: ``with_loader_criteria`` propagates to the loads
    of objects that the filtered statement returned.
    """
    if (
        not execute_state.is_select
        or execute_state.is_column_load
        or execute_state.is_relationship_load
        or execute_state.execution_options.get(INCLUDE_DELETED, False)
    ):
        return
    execute_state.statement = execute_state.statement.options(
        with_loader_criteria(
            SoftDeletable,
            lambda cls: cls.deleted_at.is_(None),
            include_aliases=True,
        )
    )
