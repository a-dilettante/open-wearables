"""Circle fork: a writer that sends an existing workout whole replaces its provider statistics.

0.11 keeps a workout's statistics in two places that both merge writes: ``workout_details`` (its upsert keeps a
stored value the write does not carry, because Garmin's business API sends one workout from several endpoints)
and ``event_record_aggregate`` (whose upsert also keeps the greatest max and the least min across writes). That
is right for one version arriving in pieces and wrong for a writer whose every write is the whole workout - a
HealthKit rewrite, a Garmin Personal re-poll: a corrected, lower max heart rate would never replace the old one,
and a statistic the provider stopped reporting would stay. Such a writer calls both helpers for the workouts
that already existed, then writes its details through ``EventRecordDetailRepository.bulk_create``, which mirrors
them back. A writer whose responses are partial merges instead, then rebuilds the aggregates from the merged row
(``remirror_stored_statistics``). Our own (``open_wearables``) aggregate rows stay for the rollup.
"""

from typing import cast
from uuid import UUID

from sqlalchemy import Table, delete, or_, update

from app.constants.series_types.workout_detail_stats import WORKOUT_DETAIL_STATS
from app.database import DbSession
from app.models import EventRecordAggregate, WorkoutDetails
from app.repositories.event_record_detail_repository import EventRecordDetailRepository
from app.schemas.enums import ComputedBy, EventCategory, SeriesType
from app.schemas.model_crud.activities import EventRecordDetailCreate

# The workout_details statistic columns a whole-workout writer replaces.
STAT_COLUMNS = frozenset({*WORKOUT_DETAIL_STATS, "energy_burned"})


def clear_provider_session_values(db_session: DbSession, record_ids: set[UUID]) -> None:
    """Drop the provider statistics existing workouts hold before their new version writes its own."""
    if not record_ids:
        return
    db_session.execute(
        delete(EventRecordAggregate).where(
            EventRecordAggregate.record_id.in_(record_ids),
            EventRecordAggregate.computed_by == ComputedBy.PROVIDER,
        )
    )


def clear_omitted_statistics(db_session: DbSession, details: list[EventRecordDetailCreate]) -> set[UUID]:
    """Null the statistic columns a rewritten workout no longer reports; returns the records this changed.

    Left in place, ``workout_details`` would keep a value whose aggregate row was just cleared, the list would
    fall back to it for calories, and a later lifecycle event would announce it.
    """
    table = cast(Table, WorkoutDetails.__table__)
    by_omitted: dict[frozenset[str], list[UUID]] = {}
    for detail in details:
        omitted = frozenset(column for column in STAT_COLUMNS if getattr(detail, column, None) is None)
        if omitted:
            by_omitted.setdefault(omitted, []).append(detail.record_id)
    cleared: set[UUID] = set()
    for omitted, record_ids in by_omitted.items():
        columns = sorted(omitted)
        result = db_session.execute(
            update(table)
            .where(table.c.record_id.in_(record_ids), or_(*[table.c[column].is_not(None) for column in columns]))
            .values(dict.fromkeys(columns))
            .returning(table.c.record_id)
        )
        cleared.update(row[0] for row in result.fetchall())
    return cleared


def replace_workout_statistics(db_session: DbSession, rewritten: list[EventRecordDetailCreate]) -> set[UUID]:
    """Both steps for the details of workouts that already existed; returns the records whose columns changed."""
    clear_provider_session_values(db_session, {detail.record_id for detail in rewritten})
    return clear_omitted_statistics(db_session, rewritten)


def remirror_stored_statistics(
    db_session: DbSession,
    detail_repository: EventRecordDetailRepository,
    record_ids: set[UUID],
    energy_series: SeriesType | None,
) -> None:
    """Rebuild these workouts' provider aggregate rows from their stored ``workout_details`` row.

    For a writer whose responses are partial (a list DTO without the minima, say): the detail upsert merges what
    a response carries into the stored row, and the aggregates then hold exactly that row - a max the response
    corrects downward replaces the old one, a statistic it does not carry keeps its stored value.
    """
    if not record_ids:
        return
    clear_provider_session_values(db_session, record_ids)
    stored = (
        db_session.query(WorkoutDetails)
        .filter(WorkoutDetails.record_id.in_(record_ids))
        .execution_options(populate_existing=True)
        .all()
    )
    creators = [
        EventRecordDetailCreate.model_validate(row, from_attributes=True).model_copy(
            update={"energy_series": energy_series}
        )
        for row in stored
    ]
    detail_repository._mirror_workout_stats(db_session, creators, EventCategory.WORKOUT)
