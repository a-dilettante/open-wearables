"""Circle fork: announcing a workout's lifecycle - created, corrected, restored - from the fork's write paths.

Upstream announces a workout once, from ``EventRecordService.bulk_create_details``, on the commit of
whatever transaction wrote it. The fork's SDK path corrects workouts in place inside a savepoint, so
it collects its announcements here and registers them only once that savepoint has been released: a
workout rolled back with the savepoint must never be announced. The owned-detail surface announces
tombstone revivals and end-precision refinements through ``emit_workout_lifecycle_event``.

Every announcement is rendered by upstream's ``EventRecordService._emit_event_record_webhook``.
"""

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import event as sa_event
from sqlalchemy.orm import SessionTransaction

from app.database import DbSession
from app.models import DataSource, EventRecord
from app.repositories.event_record_identity_repository import get_many_with_data_source, get_with_data_source
from app.schemas.enums import EventCategory
from app.schemas.model_crud.activities import EventRecordDetailCreate
from app.services.event_record_service import event_record_service
from app.services.outgoing_webhooks import svix as svix_service
from app.services.outgoing_webhooks.workout_lifecycle_events import WorkoutRestoration
from app.utils.context import current_sync_payload

CREATED = "created"
UPDATED = "updated"


@dataclass(frozen=True)
class WorkoutAnnouncement:
    """One workout webhook, resolved while the session can still read the rows it describes."""

    record: EventRecord
    data_source: DataSource
    detail: EventRecordDetailCreate
    action: str
    restoration: WorkoutRestoration | None


def collect_announcements(
    db_session: DbSession,
    details: Sequence[EventRecordDetailCreate],
    *,
    existing_ids: Collection[UUID],
    changed_ids: Collection[UUID],
    revived: Mapping[UUID, datetime],
) -> list[WorkoutAnnouncement]:
    """The announcements a batch of workout details warrants; nothing is dispatched yet.

    A workout that already existed is announced as ``updated``, and only when this batch changed it
    (``changed_ids``: its own columns or its detail); a replay says nothing. ``revived`` maps a workout
    brought back from a tombstone to the ``deleted_at`` it cleared.
    """
    if not details or not svix_service.is_enabled():
        return []
    announced = [d for d in details if d.record_id not in existing_ids or d.record_id in changed_ids]
    joined = get_many_with_data_source(db_session, [d.record_id for d in announced])
    by_record_id = {record.id: (record, data_source) for record, data_source in joined}
    # Detached so expire_on_commit cannot expire them before the after-commit dispatch reads them; the
    # same data source backs many records, so each object is expunged once.
    for instance in {id(obj): obj for pair in joined for obj in pair}.values():
        db_session.expunge(instance)

    restored_now = datetime.now(timezone.utc)
    announcements: list[WorkoutAnnouncement] = []
    for detail in announced:
        pair = by_record_id.get(detail.record_id)
        if pair is None:
            continue
        restoration = (
            WorkoutRestoration.after(revived[detail.record_id], restored_now) if detail.record_id in revived else None
        )
        action = UPDATED if detail.record_id in existing_ids else CREATED
        announcements.append(WorkoutAnnouncement(*pair, detail, action, restoration))
    return announcements


@dataclass(frozen=True)
class _PendingAnnouncements:
    """Announcements written in ``holder`` (the innermost transaction then), due when ``root`` commits."""

    root: SessionTransaction
    holder: SessionTransaction
    announcements: tuple[WorkoutAnnouncement, ...]
    sync: dict[str, str] | None


# Session.info key of the session's pending announcements; the listeners below are registered once per session.
_PENDING_KEY = "circle_fork_pending_workout_announcements"


def _holds(transaction: SessionTransaction | None, rolled_back: SessionTransaction) -> bool:
    """Whether ``rolled_back`` is ``transaction`` or one of the transactions it is nested in."""
    while transaction is not None:
        if transaction is rolled_back:
            return True
        transaction = transaction.parent
    return False


def _pending(session: DbSession) -> list[_PendingAnnouncements]:
    return session.info.get(_PENDING_KEY, [])


def _keep(session: DbSession, kept: list[_PendingAnnouncements]) -> None:
    session.info[_PENDING_KEY] = kept


def _on_commit(session: DbSession) -> None:
    # SQLAlchemy also dispatches after_commit when a SAVEPOINT is released; only the root commit makes writes stand.
    if session.in_nested_transaction() or not _pending(session):
        return
    root = session.get_transaction()
    due = [batch for batch in _pending(session) if batch.root is root]
    _keep(session, [batch for batch in _pending(session) if batch.root is not root])
    for batch in due:
        for item in batch.announcements:
            event_record_service._emit_event_record_webhook(
                item.record, item.data_source, item.detail, batch.sync, item.action, item.restoration
            )


def _on_rollback(session: DbSession, previous_transaction: SessionTransaction) -> None:
    _keep(session, [batch for batch in _pending(session) if not _holds(batch.holder, previous_transaction)])


def _on_transaction_end(session: DbSession, transaction: SessionTransaction) -> None:
    # The root ended without committing them (a rollback, Session.close()): its announcements are void.
    if transaction.parent is None and _pending(session):
        _keep(session, [batch for batch in _pending(session) if batch.root is not transaction])


def _listen_once_per_session(session: DbSession) -> None:
    if sa_event.contains(session, "after_commit", _on_commit):
        return
    sa_event.listen(session, "after_commit", _on_commit)
    sa_event.listen(session, "after_soft_rollback", _on_rollback)
    sa_event.listen(session, "after_transaction_end", _on_transaction_end)


def announce_after_commit(db_session: DbSession, announcements: list[WorkoutAnnouncement]) -> None:
    """Dispatch the announcements once the root transaction holding their writes commits; never otherwise.

    SQLAlchemy dispatches ``after_commit`` for a SAVEPOINT release too, and a bare listener outlives a rollback:
    a caller that rolls the writes back and then commits its own bookkeeping on the same session (the Garmin
    Personal step records a failed outcome) would announce workouts that no longer exist. So a batch is sent
    only by the commit of the root transaction it was written in, and dropped when the transaction it was
    written in (the innermost savepoint then, or one it is nested in) rolls back, or when that root ends any
    other way. A sibling savepoint rolling back leaves it standing. Three listeners per session, whatever the
    number of batches; a batch leaves ``Session.info`` as soon as it is sent or dropped.
    """
    if not announcements:
        return
    root = db_session.get_transaction()
    if root is None:
        raise RuntimeError("Workout announcements must be registered inside the transaction that wrote them")
    holder = db_session.get_nested_transaction() or root
    _listen_once_per_session(db_session)
    batch = _PendingAnnouncements(root, holder, tuple(announcements), current_sync_payload())
    _keep(db_session, [*_pending(db_session), batch])


def emit_workout_lifecycle_event(
    db_session: DbSession,
    record_id: UUID,
    action: str,
    restoration: WorkoutRestoration | None = None,
) -> None:
    """Announce a workout that changed outside the ingest batch path, now (the caller has committed).

    Used by the owned-detail surface, where a tombstone or a revival happens without any summary
    batch. A revival passes ``restoration`` so the event can be ordered against the tombstone.
    """
    if not svix_service.is_enabled():
        return
    joined = get_with_data_source(db_session, record_id, include_deleted=True)
    if joined is None:
        return
    record, data_source = joined
    stored = event_record_service.event_record_detail_repo.get_by_record_id(
        db_session, record_id, EventCategory.WORKOUT
    )
    detail = (
        EventRecordDetailCreate.model_validate(stored, from_attributes=True)
        if stored is not None
        else EventRecordDetailCreate(record_id=record_id)
    )
    event_record_service._emit_event_record_webhook(
        record, data_source, detail, current_sync_payload(), action, restoration
    )
