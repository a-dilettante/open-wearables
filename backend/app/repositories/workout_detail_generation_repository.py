"""Data access for published workout-detail generations and their families.

Publication is one atomic flip. The database enforces it: a partial unique index
on (event_record_id) WHERE is_published means two published generations for one
workout are impossible, whatever two concurrent writers try. This layer just has
to demote before it promotes, and flush between the two so the index sees an
ordered pair rather than a momentary duplicate.

Every method flushes; the service owns the single commit.
"""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError

from app.database import DbSession
from app.models import (
    EventRecord,
    WorkoutActivityEntry,
    WorkoutDetailGeneration,
    WorkoutDetailRevisionOutbox,
    WorkoutEventEntry,
    WorkoutRouteChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from app.soft_delete import INCLUDE_DELETED


class WorkoutClockConflictError(RuntimeError):
    """A precise workout end would collide with a different source object."""


class WorkoutDetailGenerationRepository:
    """Generations, their family rows, and the transactional outbox."""

    def lock_event_record(self, db_session: DbSession, event_record_id: UUID) -> EventRecord | None:
        """Serialize publication per workout.

        Two uploads for the same workout can complete at the same instant. The
        generation-number allocation and the published flip both read then
        write, so they need the parent row locked, not just the upload row.
        """
        statement = select(EventRecord).where(EventRecord.id == event_record_id).with_for_update()
        return (
            db_session.execute(statement.execution_options(populate_existing=True, **{INCLUDE_DELETED: True}))
            .scalars()
            .one_or_none()
        )

    def refine_workout_end(self, db_session: DbSession, event_record: EventRecord, end: datetime) -> None:
        """Persist a validated precision refinement without changing reported duration."""
        try:
            with db_session.begin_nested():
                event_record.end_datetime = end
                db_session.flush()
        except IntegrityError as error:
            raise WorkoutClockConflictError("precise end belongs to another workout") from error

    def refine_workout_clock(
        self, db_session: DbSession, event_record: EventRecord, start: datetime, end: datetime
    ) -> None:
        """Accept an identity-proven provider clock without changing reported timer duration."""
        try:
            with db_session.begin_nested():
                event_record.start_datetime = start
                event_record.end_datetime = end
                db_session.flush()
        except IntegrityError as error:
            raise WorkoutClockConflictError("precise clock belongs to another workout") from error

    def published(self, db_session: DbSession, event_record_id: UUID) -> WorkoutDetailGeneration | None:
        statement = select(WorkoutDetailGeneration).where(
            WorkoutDetailGeneration.event_record_id == event_record_id,
            WorkoutDetailGeneration.is_published.is_(True),
        )
        return db_session.execute(statement).scalars().one_or_none()

    def get(self, db_session: DbSession, generation_id: UUID) -> WorkoutDetailGeneration | None:
        statement = select(WorkoutDetailGeneration).where(WorkoutDetailGeneration.id == generation_id)
        return db_session.execute(statement).scalars().one_or_none()

    def next_generation_number(self, db_session: DbSession, event_record_id: UUID) -> int:
        """Server-assigned and monotonic per workout.

        A client revision counter resets on reinstall, so it can never order
        anything; the server allocates from what it already stored.
        """
        statement = select(func.coalesce(func.max(WorkoutDetailGeneration.generation_number), 0)).where(
            WorkoutDetailGeneration.event_record_id == event_record_id
        )
        return int(db_session.execute(statement).scalar_one()) + 1

    def add(self, db_session: DbSession, generation: WorkoutDetailGeneration) -> WorkoutDetailGeneration:
        db_session.add(generation)
        db_session.flush()
        return generation

    def demote_published(self, db_session: DbSession, event_record_id: UUID, exclude_id: UUID) -> None:
        """Clear the published flag before setting the new one.

        The flush matters: without it SQLAlchemy is free to order the UPDATE
        statements the other way round and the partial unique index rejects the
        transaction.
        """
        db_session.execute(
            update(WorkoutDetailGeneration)
            .where(
                WorkoutDetailGeneration.event_record_id == event_record_id,
                WorkoutDetailGeneration.is_published.is_(True),
                WorkoutDetailGeneration.id != exclude_id,
            )
            .values(is_published=False)
        )
        db_session.flush()

    def promote(
        self,
        db_session: DbSession,
        generation: WorkoutDetailGeneration,
        published_at: datetime,
    ) -> WorkoutDetailGeneration:
        generation.is_published = True
        generation.published_at = published_at
        db_session.add(generation)
        db_session.flush()
        return generation

    # --- family reads, used to carry an omitted family forward ---

    def route_manifest(self, db_session: DbSession, generation_id: UUID) -> WorkoutRouteManifest | None:
        statement = select(WorkoutRouteManifest).where(WorkoutRouteManifest.generation_id == generation_id)
        return db_session.execute(statement).scalars().one_or_none()

    def route_parts(self, db_session: DbSession, route_manifest_id: UUID) -> list[WorkoutRoutePart]:
        statement = (
            select(WorkoutRoutePart)
            .where(WorkoutRoutePart.route_manifest_id == route_manifest_id)
            .order_by(WorkoutRoutePart.part_index)
        )
        return list(db_session.execute(statement).scalars().all())

    def route_chunks(self, db_session: DbSession, route_part_id: UUID) -> list[WorkoutRouteChunk]:
        statement = (
            select(WorkoutRouteChunk)
            .where(WorkoutRouteChunk.route_part_id == route_part_id)
            .order_by(WorkoutRouteChunk.chunk_index)
        )
        return list(db_session.execute(statement).scalars().all())

    def stream_manifests(self, db_session: DbSession, generation_id: UUID) -> list[WorkoutStreamManifest]:
        statement = (
            select(WorkoutStreamManifest)
            .where(WorkoutStreamManifest.generation_id == generation_id)
            .order_by(WorkoutStreamManifest.metric, WorkoutStreamManifest.source_key)
        )
        return list(db_session.execute(statement).scalars().all())

    def stream_chunks(self, db_session: DbSession, stream_manifest_id: UUID) -> list[WorkoutStreamChunk]:
        statement = (
            select(WorkoutStreamChunk)
            .where(WorkoutStreamChunk.stream_manifest_id == stream_manifest_id)
            .order_by(WorkoutStreamChunk.chunk_index)
        )
        return list(db_session.execute(statement).scalars().all())

    def event_entries(self, db_session: DbSession, generation_id: UUID) -> list[WorkoutEventEntry]:
        statement = (
            select(WorkoutEventEntry)
            .where(WorkoutEventEntry.generation_id == generation_id)
            .order_by(WorkoutEventEntry.event_index)
        )
        return list(db_session.execute(statement).scalars().all())

    def activity_entries(self, db_session: DbSession, generation_id: UUID) -> list[WorkoutActivityEntry]:
        statement = (
            select(WorkoutActivityEntry)
            .where(WorkoutActivityEntry.generation_id == generation_id)
            .order_by(WorkoutActivityEntry.position)
        )
        return list(db_session.execute(statement).scalars().all())

    # --- writes ---

    def add_all(self, db_session: DbSession, rows: list[Any]) -> None:
        if not rows:
            return
        db_session.add_all(rows)
        db_session.flush()

    def add_outbox_event(
        self,
        db_session: DbSession,
        outbox: WorkoutDetailRevisionOutbox,
    ) -> WorkoutDetailRevisionOutbox:
        """Write the revision event in the publishing transaction.

        The existing Svix path dispatches after the commit, so a lost enqueue
        silently drops the event. Here the row and the generation commit
        together or neither does; a relay delivers it afterwards.
        """
        db_session.add(outbox)
        db_session.flush()
        return outbox
