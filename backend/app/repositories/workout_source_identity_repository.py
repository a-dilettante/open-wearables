"""Data access for the logical HealthKit identity of a workout.

Identity is never resolved by a start/end time window. ``event_record`` is keyed
by (data_source, start, end), which no provider correction survives: a recorder
that shifts a workout by two seconds would look like a different workout, and a
device that re-exports the same session would look like the same one. The rules
here use only identifiers the source actually owns.
"""

from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import func, select

from app.database import DbSession
from app.models import EventRecord, WorkoutSourceIdentity
from app.schemas.enums import EventCategory
from app.soft_delete import INCLUDE_DELETED


class WorkoutSourceIdentityRepository:
    """Lookups over the identity table and the workouts it points at."""

    def by_sync_identifier(
        self,
        db_session: DbSession,
        data_source_ids: Sequence[UUID],
        source_bundle_id: str | None,
        sync_identifier: str,
    ) -> list[WorkoutSourceIdentity]:
        """Precedence 1: the identity the source itself declares as stable.

        ``source_bundle_id`` is folded through COALESCE to match the partial
        unique index: PostgreSQL treats NULLs as distinct, so comparing the
        column directly would miss the row whenever the bundle id is absent.
        """
        if not data_source_ids:
            return []
        statement = select(WorkoutSourceIdentity).where(
            WorkoutSourceIdentity.data_source_id.in_(data_source_ids),
            func.coalesce(WorkoutSourceIdentity.source_bundle_id, "") == (source_bundle_id or ""),
            WorkoutSourceIdentity.healthkit_sync_identifier == sync_identifier,
        )
        return list(db_session.execute(statement).scalars().all())

    def by_workout_uuid(
        self,
        db_session: DbSession,
        data_source_ids: Sequence[UUID],
        workout_uuid: str,
    ) -> list[WorkoutSourceIdentity]:
        """Precedence 2: the HealthKit object UUID."""
        if not data_source_ids:
            return []
        statement = select(WorkoutSourceIdentity).where(
            WorkoutSourceIdentity.data_source_id.in_(data_source_ids),
            WorkoutSourceIdentity.healthkit_workout_uuid == workout_uuid,
        )
        return list(db_session.execute(statement).scalars().all())

    def for_event_record(
        self, db_session: DbSession, event_record_id: UUID, *, refresh: bool = False
    ) -> WorkoutSourceIdentity | None:
        statement = select(WorkoutSourceIdentity).where(WorkoutSourceIdentity.event_record_id == event_record_id)
        if refresh:
            statement = statement.execution_options(populate_existing=True)
        return db_session.execute(statement).scalars().one_or_none()

    def event_records_by_external_id(
        self,
        db_session: DbSession,
        data_source_ids: Sequence[UUID],
        external_id: str,
        include_deleted: bool = False,
    ) -> list[EventRecord]:
        """Precedence 3: a workout imported before identities existed.

        Returns every match. More than one is ambiguous and the caller must fail
        the upload rather than pick one - attaching a route to the wrong workout
        is worse than not attaching it at all.
        """
        if not data_source_ids:
            return []
        statement = select(EventRecord).where(
            EventRecord.data_source_id.in_(data_source_ids),
            EventRecord.category == EventCategory.WORKOUT,
            EventRecord.external_id == external_id,
        )
        if include_deleted:
            statement = statement.execution_options(**{INCLUDE_DELETED: True})
        return list(db_session.execute(statement).scalars().all())

    def add(self, db_session: DbSession, identity: WorkoutSourceIdentity) -> WorkoutSourceIdentity:
        db_session.add(identity)
        db_session.flush()
        return identity
