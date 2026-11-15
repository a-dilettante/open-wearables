"""Resolving an upload onto the workout it actually belongs to.

The precedence is strict and never guesses. Attaching a route to the wrong
workout is worse than not attaching it: the wrong map is indistinguishable from
a real one, and nothing downstream can detect the error.

A start/end time window is never used. ``event_record`` is keyed by
(data_source, start, end), so a recorder that corrects a workout by two seconds
would look like a new workout and a re-export would look like the same one -
exactly backwards from what a correction needs.
"""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError

from app.constants.workout_types import get_unified_sdk_workout_type
from app.database import DbSession
from app.integrations.rollup_queue import mark_dirty_days
from app.models import DataSource, EventRecord, EventRecordDetail, WorkoutSourceIdentity
from app.repositories.data_type_coverage_repository import data_type_coverage_repository
from app.repositories.event_record_detail_repository import EventRecordDetailRepository
from app.repositories.event_record_repository import local_days
from app.repositories.workout_source_identity_repository import WorkoutSourceIdentityRepository
from app.schemas.data_type_coverage import CoverageSpan
from app.schemas.enums import EventCategory
from app.schemas.model_crud.activities import EventRecordDetailCreate
from app.schemas.sync_status import DataTypeKind
from app.schemas.workout_owned_detail import FailureReason, IdentityEnvelope, TombstoneIdentity
from app.soft_delete import INCLUDE_DELETED

_detail_repository = EventRecordDetailRepository(EventRecordDetail)

# Anything carrying these identity fields can be resolved.
type ResolvableIdentity = IdentityEnvelope | TombstoneIdentity


@dataclass(frozen=True)
class IdentityFailure:
    reason: FailureReason
    detail: str


@dataclass
class ResolvedIdentity:
    event_record: EventRecord
    identity_row: WorkoutSourceIdentity | None
    created: bool


def identity_key(identity: ResolvableIdentity) -> str:
    """The logical key, used only to derive a non-reversible log/outbox tag.

    Mirrors the device's own derivation so the two sides agree on what "the same
    workout" means: bundle plus sync identifier when the source declares one,
    otherwise the HealthKit object UUID.
    """
    if identity.healthkit_sync_identifier:
        return f"{identity.provider}|{identity.source_bundle_id or ''}|{identity.healthkit_sync_identifier}"
    return f"{identity.provider}|{identity.healthkit_workout_uuid or ''}"


def _pick(
    matches: list[WorkoutSourceIdentity],
    preferred_data_source_id: UUID | None,
) -> WorkoutSourceIdentity | None | IdentityFailure:
    """Choose one match, preferring the data source this upload arrived on.

    Lookups span every Apple data source the *user* owns rather than only the
    one derived from this manifest: a device-model or source-name drift between
    the legacy sync path and this upload must not silently fork the workout into
    a duplicate. Ambiguity the preferred data source cannot break is a failure,
    never a coin flip.
    """
    if not matches:
        return None
    if len(matches) == 1:
        return matches[0]

    preferred = [row for row in matches if row.data_source_id == preferred_data_source_id]
    if len(preferred) == 1:
        return preferred[0]
    return IdentityFailure(FailureReason.AMBIGUOUS_IDENTITY, "several stored identities match this upload")


def resolve(
    db_session: DbSession,
    repository: WorkoutSourceIdentityRepository,
    identity: ResolvableIdentity,
    candidate_data_source_ids: list[UUID],
    preferred_data_source_id: UUID | None = None,
    include_deleted: bool = False,
) -> ResolvedIdentity | IdentityFailure | None:
    """Find the workout this identity refers to, without creating anything.

    Returns ``None`` when nothing matches - the caller decides whether that
    means "create it" (an upload) or "already gone" (a tombstone).

    A tombstoned workout is "nothing" by default, so a repeated tombstone is a
    no-op. An upload passes ``include_deleted`` because a source that sends
    detail for a workout it previously deleted is restoring it, and restoring it
    onto its original id is the whole point of keeping the row.
    """
    if identity.healthkit_sync_identifier:
        matches = repository.by_sync_identifier(
            db_session,
            candidate_data_source_ids,
            identity.source_bundle_id,
            identity.healthkit_sync_identifier,
        )
        chosen = _pick(matches, preferred_data_source_id)
        if isinstance(chosen, IdentityFailure):
            return chosen
        if chosen is not None:
            return _from_identity_row(db_session, chosen, include_deleted)

    if identity.healthkit_workout_uuid:
        matches = repository.by_workout_uuid(db_session, candidate_data_source_ids, identity.healthkit_workout_uuid)
        chosen = _pick(matches, preferred_data_source_id)
        if isinstance(chosen, IdentityFailure):
            return chosen
        if chosen is not None:
            return _from_identity_row(db_session, chosen, include_deleted)

        # A workout imported before identities existed carries the HealthKit
        # UUID as its external id.
        records = repository.event_records_by_external_id(
            db_session, candidate_data_source_ids, identity.healthkit_workout_uuid, include_deleted
        )
        if len(records) > 1:
            return IdentityFailure(
                FailureReason.AMBIGUOUS_IDENTITY,
                "several workouts share this external id",
            )
        if len(records) == 1:
            return ResolvedIdentity(event_record=records[0], identity_row=None, created=False)

    return None


def _from_identity_row(
    db_session: DbSession,
    row: WorkoutSourceIdentity,
    include_deleted: bool = False,
) -> ResolvedIdentity | IdentityFailure | None:
    event_record = (
        db_session.query(EventRecord)
        .filter(EventRecord.id == row.event_record_id)
        .execution_options(**{INCLUDE_DELETED: True})
        .one_or_none()
    )
    if event_record is None:
        return IdentityFailure(FailureReason.IDENTITY_CONFLICT, "stored identity points at a missing workout")
    if event_record.deleted_at is not None and not include_deleted:
        # Tombstoned: the identity is remembered, the workout is gone.
        return None
    return ResolvedIdentity(event_record=event_record, identity_row=row, created=False)


def create_workout(
    db_session: DbSession,
    envelope: IdentityEnvelope,
    data_source: DataSource,
) -> ResolvedIdentity | IdentityFailure:
    """Create the workout this upload describes, with no aggregates.

    HealthKit detail can arrive before the workout summary does, so the owned
    detail must be able to stand up its own parent. Aggregates stay absent
    rather than being derived from the streams: missing is never zero, and a
    computed average would be indistinguishable from one the recorder reported.
    """
    workout_type = get_unified_sdk_workout_type(envelope.workout_type.lower())
    duration = int((envelope.end_datetime - envelope.start_datetime).total_seconds())

    event_record = EventRecord(
        id=uuid4(),
        external_id=envelope.healthkit_workout_uuid,
        data_source_id=data_source.id,
        category=EventCategory.WORKOUT,
        type=workout_type.value if workout_type else None,
        source_name=envelope.source_name or envelope.source_bundle_id or "unknown",
        duration_seconds=duration,
        start_datetime=envelope.start_datetime,
        end_datetime=envelope.end_datetime,
        zone_offset=envelope.original_timezone_offset,
    )

    # A savepoint keeps a losing race recoverable: event_record still carries a
    # unique index on (data_source, start, end), and a different workout already
    # occupying that window is a conflict to report, not a crash.
    savepoint = db_session.begin_nested()
    try:
        db_session.add(event_record)
        db_session.flush()
        # Through the detail repository, so the workout_details row reaches event_record_aggregate
        # the way every upstream writer's does (0.11 reads workout summaries from the aggregate).
        _detail_repository.create_and_flush(
            db_session, EventRecordDetailCreate(record_id=event_record.id), EventCategory.WORKOUT
        )
        savepoint.commit()
    except IntegrityError:
        savepoint.rollback()
        return IdentityFailure(
            FailureReason.IDENTITY_CONFLICT,
            "another workout already occupies this source and time window",
        )

    # What upstream's event-record writers do as well: widen the held workout span, and let the rollup
    # recompute the workout's own statistics from the days it starts and ends on.
    data_type_coverage_repository.record(
        db_session,
        [
            CoverageSpan(
                user_id=data_source.user_id,
                provider=data_source.provider,
                data_type=EventCategory.WORKOUT,
                kind=DataTypeKind.EVENT,
                start=event_record.start_datetime,
                end=event_record.end_datetime,
            )
        ],
    )
    mark_dirty_days(
        db_session,
        local_days(data_source.id, event_record.start_datetime, event_record.end_datetime, event_record.zone_offset),
    )
    return ResolvedIdentity(event_record=event_record, identity_row=None, created=True)


def upsert_identity_row(
    db_session: DbSession,
    repository: WorkoutSourceIdentityRepository,
    resolved: ResolvedIdentity,
    envelope: IdentityEnvelope,
    data_source: DataSource,
    now: datetime,
) -> WorkoutSourceIdentity:
    """Record or refresh the provenance this upload carries.

    Provenance is stored, not logged: the brief requires source UUIDs and device
    identity to be preserved on the record while being kept out of every log
    line, trace and metric label.
    """
    row = resolved.identity_row or repository.for_event_record(db_session, resolved.event_record.id)

    if row is None:
        row = WorkoutSourceIdentity(
            id=uuid4(),
            event_record_id=resolved.event_record.id,
            data_source_id=data_source.id,
            provider=envelope.provider,
            updated_at=now,
        )

    changed = {
        field: value for field, value in _merged_provenance(row, envelope).items() if getattr(row, field) != value
    }
    for field, value in changed.items():
        setattr(row, field, value)
    # updated_at is the provenance's last change, not its last sighting: an identical re-upload or SDK retry
    # leaves the row untouched, so it neither moves the analytics-evidence fence nor appends a workout change.
    if changed or row.updated_at is None:
        row.updated_at = now

    return repository.add(db_session, row)


def _merged_provenance(row: WorkoutSourceIdentity, envelope: IdentityEnvelope) -> dict[str, object]:
    """The provenance after this upload: a value the envelope carries wins, a missing one keeps the stored one."""
    return {
        "healthkit_workout_uuid": envelope.healthkit_workout_uuid or row.healthkit_workout_uuid,
        "source_bundle_id": envelope.source_bundle_id or row.source_bundle_id,
        "healthkit_sync_identifier": envelope.healthkit_sync_identifier or row.healthkit_sync_identifier,
        "healthkit_sync_version": (
            envelope.healthkit_sync_version
            if envelope.healthkit_sync_version is not None
            else row.healthkit_sync_version
        ),
        "external_uuid": envelope.external_uuid or row.external_uuid,
        "source_name": envelope.source_name or row.source_name,
        "source_version": envelope.source_version or row.source_version,
        "device_manufacturer": envelope.device_manufacturer or row.device_manufacturer,
        "device_model": envelope.device_model or row.device_model,
        "device_product_type": envelope.device_product_type or row.device_product_type,
        "original_timezone_offset": envelope.original_timezone_offset or row.original_timezone_offset,
    }


def check_sync_version(
    stored: WorkoutSourceIdentity | None,
    envelope: IdentityEnvelope,
) -> IdentityFailure | None:
    """Reject a correction that is older than what is already published.

    Sync versions order corrections *only* inside one sync identifier. Comparing
    them across identities would be meaningless: the counter resets on reinstall
    and each writer maintains its own. Both sides must therefore have a version,
    under the same identifier, before ordering means anything. Everything else
    converges by content hash instead.
    """
    if stored is None or envelope.healthkit_sync_version is None or stored.healthkit_sync_version is None:
        return None
    if not envelope.healthkit_sync_identifier or not stored.healthkit_sync_identifier:
        return None
    if envelope.healthkit_sync_identifier != stored.healthkit_sync_identifier:
        return None

    if envelope.healthkit_sync_version < stored.healthkit_sync_version:
        return IdentityFailure(
            FailureReason.STALE_SYNC_VERSION,
            "the incoming sync version is older than the stored one",
        )
    return None
