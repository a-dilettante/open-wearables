"""Circle fork: how an SDK batch's workouts are written - by HealthKit identity, inside their own savepoint.

Upstream writes SDK workouts with ``ON CONFLICT DO NOTHING`` and keeps only the rows it inserted,
so a re-exported (rewritten) HealthKit workout loses its new statistics and its session values.
Here a workout that already exists - by HealthKit UUID or window, tombstone included - is
corrected in place under its original id (``EventRecordRepository.bulk_create`` resolves it),
its detail and its session values follow that persisted id, and the provider's session values it
held are replaced by the ones the rewrite carries rather than merged with them.

The whole write runs in a savepoint: a workout the store rejects must not cost the batch its
samples and sleep, because the SDK has already advanced its anchors and never sends them again.
"""

from collections.abc import Callable, Iterable
from logging import Logger
from typing import NamedTuple
from uuid import UUID

from app.database import DbSession
from app.repositories.event_record_identity_repository import EventRecordUpsertResult
from app.schemas.enums import EventCategory
from app.schemas.model_crud.activities import EventRecordCreate, EventRecordDetailCreate, TimeSeriesSampleCreate
from app.services.event_record_service import EventRecordService
from app.services.timeseries_service import TimeSeriesService
from app.services.workout_lifecycle import WorkoutAnnouncement, announce_after_commit, collect_announcements
from app.services.workout_statistics_rewrite import replace_workout_statistics
from app.utils.structured_logging import log_structured

type WorkoutBundle = tuple[EventRecordCreate, EventRecordDetailCreate, list[TimeSeriesSampleCreate]]


class WorkoutSaveResult(NamedTuple):
    workouts_saved: int
    records_saved: int
    records_inserted: int
    records_updated: int
    types: frozenset[str]
    announcements: tuple[WorkoutAnnouncement, ...] = ()


NOTHING_SAVED = WorkoutSaveResult(0, 0, 0, 0, frozenset())


def _details_on_persisted_ids(
    bundles: list[WorkoutBundle], upsert: EventRecordUpsertResult
) -> list[EventRecordDetailCreate]:
    """One detail per persisted workout: a workout that already existed keeps its id, so its detail follows it."""
    persisted = set(upsert.persisted_ids)
    details: dict[UUID, EventRecordDetailCreate] = {}
    for _, detail, _ in bundles:
        record_id = upsert.persisted_id(detail.record_id)
        if record_id not in persisted:
            continue
        details[record_id] = (
            detail if record_id == detail.record_id else detail.model_copy(update={"record_id": record_id})
        )
    return list(details.values())


def _samples_on_persisted_ids(
    bundles: list[WorkoutBundle], upsert: EventRecordUpsertResult
) -> list[TimeSeriesSampleCreate]:
    """The workouts' samples, their session values attached to the RESOLVED record id.

    Upstream drops the session values of a workout that already existed; the fork knows the id it
    resolved onto, so a rewritten workout's statistics land on its original record.
    """
    samples: list[TimeSeriesSampleCreate] = []
    for _, _, bundle_samples in bundles:
        for sample in bundle_samples:
            session = sample.session
            if session is not None and upsert.persisted_id(session.record_id) != session.record_id:
                sample = sample.model_copy(
                    update={"session": session.model_copy(update={"record_id": upsert.persisted_id(session.record_id)})}
                )
            samples.append(sample)
    return samples


def save_workouts(
    db_session: DbSession,
    bundles: list[WorkoutBundle],
    event_records: EventRecordService,
    timeseries: TimeSeriesService,
) -> WorkoutSaveResult:
    """Upsert the batch's workouts, their details and their embedded samples. The caller commits.

    The webhooks this warrants come back in ``announcements``, for the caller to register once the
    write is known to stand.
    """
    if not bundles:
        return NOTHING_SAVED

    upsert = event_records.bulk_create(db_session, [record for record, _, _ in bundles])
    db_session.flush()

    details = _details_on_persisted_ids(bundles, upsert)
    existing_ids = {*upsert.updated_ids, *upsert.unchanged_ids}
    rewritten = [detail for detail in details if detail.record_id in existing_ids]
    # A HealthKit rewrite is the whole workout: its statistics replace the stored ones, not merge with them.
    cleared_ids = replace_workout_statistics(db_session, rewritten)
    # Through the detail repository, so every write - an update included - reaches event_record_aggregate.
    changed_detail_ids = event_records.event_record_detail_repo.bulk_create(
        db_session, details, detail_type=EventCategory.WORKOUT
    )
    announcements = collect_announcements(
        db_session,
        details,
        existing_ids=existing_ids,
        changed_ids={*upsert.updated_ids, *cleared_ids, *changed_detail_ids},
        revived=upsert.revived,
    )

    samples = _samples_on_persisted_ids(bundles, upsert)
    counts = timeseries.bulk_create_samples(db_session, samples) if samples else None
    return WorkoutSaveResult(
        workouts_saved=len(upsert.inserted_ids),
        records_saved=len(samples),
        records_inserted=counts.inserted if counts else 0,
        records_updated=counts.updated if counts else 0,
        types=frozenset(sample.series_type.value for sample in samples),
        announcements=tuple(announcements),
    )


def save_workouts_isolated(
    db_session: DbSession,
    build_bundles: Callable[[], Iterable[WorkoutBundle]],
    event_records: EventRecordService,
    timeseries: TimeSeriesService,
    *,
    log: Logger,
    provider: str,
    user_id: str,
    batch_id: str | None,
    incoming_workouts: int,
) -> WorkoutSaveResult:
    """``save_workouts`` inside a savepoint; a failure is logged and costs only the workouts.

    The workouts' webhooks are registered only after the savepoint is released, so a workout rolled
    back with it is never announced.
    """
    try:
        with db_session.begin_nested():
            saved = save_workouts(db_session, list(build_bundles()), event_records, timeseries)
    except Exception as exc:
        log_structured(
            log,
            "error",
            f"Workout upsert failed for user {user_id}; continuing with records and sleep: {exc}",
            provider=provider,
            action="apple_sdk_workouts_failed",
            batch_id=batch_id,
            user_id=user_id,
            incoming_workouts=incoming_workouts,
            error=str(exc),
        )
        return NOTHING_SAVED
    announce_after_commit(db_session, list(saved.announcements))
    return saved
