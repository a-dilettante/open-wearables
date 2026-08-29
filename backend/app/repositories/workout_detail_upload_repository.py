"""Data access for chunked workout-detail upload staging.

These methods flush rather than commit. Publication has to commit the parent,
every changed child, the new generation and the outbox event in one database
transaction, so the unit of work belongs to the service; a repository that
committed per call would tear that apart and let a reader observe half a route.

That is also why this does not extend ``CrudRepository``: its ``create`` commits
and refreshes, and the lookup key here is (data_source, upload_id) rather than a
primary key.
"""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import delete, func, select, update

from app.database import DbSession
from app.models import WorkoutDetailStagedChunk, WorkoutDetailUpload

STATE_EXPIRED = "expired"

# A successfully resolved upload keeps its row forever: it is the receipt a
# replaying device reads, and it has no staged chunks left to leak.
_SWEEP_EXEMPT_STATES = ("published", "noop", STATE_EXPIRED)


class WorkoutDetailUploadRepository:
    """Staging rows and their staged chunk payloads."""

    def get(
        self,
        db_session: DbSession,
        data_source_ids: Sequence[UUID],
        upload_id: str,
        for_update: bool = False,
    ) -> WorkoutDetailUpload | None:
        """Fetch one staging row, scoped to the caller's own data sources.

        Scoping by data source is the owner check: an upload id is opaque and
        guessable in principle, so it is never resolved globally.

        ``for_update`` takes a row lock so two concurrent completions of the same
        upload serialize instead of both trying to publish.
        """
        if not data_source_ids:
            return None

        statement = (
            select(WorkoutDetailUpload)
            .where(
                WorkoutDetailUpload.data_source_id.in_(data_source_ids),
                WorkoutDetailUpload.upload_id == upload_id,
            )
            .order_by(WorkoutDetailUpload.created_at)
        )
        if for_update:
            statement = statement.with_for_update()
        return db_session.execute(statement).scalars().first()

    def add(self, db_session: DbSession, upload: WorkoutDetailUpload) -> WorkoutDetailUpload:
        db_session.add(upload)
        db_session.flush()
        return upload

    def staged_chunks(self, db_session: DbSession, upload_pk: UUID) -> list[WorkoutDetailStagedChunk]:
        statement = (
            select(WorkoutDetailStagedChunk)
            .where(WorkoutDetailStagedChunk.upload_pk == upload_pk)
            .order_by(
                WorkoutDetailStagedChunk.family,
                WorkoutDetailStagedChunk.metric,
                WorkoutDetailStagedChunk.part_index,
                WorkoutDetailStagedChunk.chunk_index,
            )
        )
        return list(db_session.execute(statement).scalars().all())

    def staged_chunk_at_index(
        self,
        db_session: DbSession,
        upload_pk: UUID,
        family: str,
        metric: str,
        chunk_index: int,
    ) -> WorkoutDetailStagedChunk | None:
        """Find a staged chunk by its family-global index, ignoring part.

        Route chunk indexes are family-global, so the same index arriving with a
        different ``part_index`` is a conflict rather than a second chunk. The
        five-column uniqueness constraint alone would happily store both.
        """
        statement = select(WorkoutDetailStagedChunk).where(
            WorkoutDetailStagedChunk.upload_pk == upload_pk,
            WorkoutDetailStagedChunk.family == family,
            WorkoutDetailStagedChunk.metric == metric,
            WorkoutDetailStagedChunk.chunk_index == chunk_index,
        )
        return db_session.execute(statement).scalars().one_or_none()

    def add_staged_chunk(
        self,
        db_session: DbSession,
        chunk: WorkoutDetailStagedChunk,
    ) -> WorkoutDetailStagedChunk:
        db_session.add(chunk)
        db_session.flush()
        return chunk

    def purge_staged_chunks(self, db_session: DbSession, upload_pk: UUID) -> None:
        """Drop staged payloads once the upload reaches a terminal state.

        Staged chunks hold precise location and physiological points. Keeping
        them after publication would leave a second copy of the same sensitive
        data with no owner and no retention story.
        """
        db_session.execute(delete(WorkoutDetailStagedChunk).where(WorkoutDetailStagedChunk.upload_pk == upload_pk))
        db_session.flush()

    # --- TTL sweep ---

    def stale_upload_ids(self, db_session: DbSession, now: datetime, limit: int) -> list[UUID]:
        """Uploads past their TTL that still hold staging state.

        ``published`` and ``noop`` are excluded: their chunks were already
        purged at completion and the row itself is the idempotency receipt a
        replaying device still needs. Everything else - ``staging``,
        ``validating`` and every ``failed`` row - is a staging attempt that
        stopped, and its chunks are still on disk.

        Ordered oldest-first and bounded, so one sweep cannot try to process an
        unbounded backlog in a single transaction; the hourly schedule picks up
        whatever is left.
        """
        statement = (
            select(WorkoutDetailUpload.id)
            .where(
                WorkoutDetailUpload.expires_at < now,
                WorkoutDetailUpload.state.not_in(_SWEEP_EXEMPT_STATES),
            )
            .order_by(WorkoutDetailUpload.expires_at)
            .limit(limit)
        )
        return list(db_session.execute(statement).scalars().all())

    def staged_chunk_totals(self, db_session: DbSession, upload_pks: Sequence[UUID]) -> tuple[int, int]:
        """(chunk count, compressed bytes) still staged against these uploads.

        Read before the delete so the sweep can report what it removed. Both are
        aggregates over a bounded id list - never a payload, never a point.
        """
        if not upload_pks:
            return (0, 0)

        statement = select(
            func.count(WorkoutDetailStagedChunk.id),
            func.coalesce(func.sum(func.length(WorkoutDetailStagedChunk.payload)), 0),
        ).where(WorkoutDetailStagedChunk.upload_pk.in_(upload_pks))
        chunks, compressed_bytes = db_session.execute(statement).one()
        return (int(chunks), int(compressed_bytes))

    def expire(self, db_session: DbSession, upload_pks: Sequence[UUID], now: datetime) -> int:
        """Delete the staged payloads and mark the uploads expired.

        Chunks go first: if the transaction fails between the two statements
        the row keeps a state that still describes what is on disk. The reverse
        order could leave an ``expired`` upload whose sensitive payloads are
        still there, which is the one outcome this sweep exists to prevent.

        ``failure_reason`` is deliberately preserved. The row is now expired,
        but why it stopped is the only forensic trail left once the chunks are
        gone.
        """
        if not upload_pks:
            return 0

        db_session.execute(delete(WorkoutDetailStagedChunk).where(WorkoutDetailStagedChunk.upload_pk.in_(upload_pks)))
        # RETURNING rather than rowcount: the count is what gets logged and
        # alerted on, so it should be the rows this statement actually changed
        # rather than the size of the list it was asked about.
        updated = db_session.execute(
            update(WorkoutDetailUpload)
            .where(WorkoutDetailUpload.id.in_(upload_pks))
            .values(state=STATE_EXPIRED, updated_at=now)
            .returning(WorkoutDetailUpload.id)
        )
        expired = len(list(updated.scalars().all()))
        db_session.flush()
        return expired

    def mark_state(
        self,
        db_session: DbSession,
        upload: WorkoutDetailUpload,
        state: str,
        updated_at: datetime,
        failure_reason: str | None = None,
        published_generation_id: UUID | None = None,
    ) -> WorkoutDetailUpload:
        upload.state = state
        upload.failure_reason = failure_reason
        upload.updated_at = updated_at
        if published_generation_id is not None:
            upload.published_generation_id = published_generation_id
        db_session.add(upload)
        db_session.flush()
        return upload
