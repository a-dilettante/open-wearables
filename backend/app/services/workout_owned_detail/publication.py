"""Atomic publication of one workout-detail generation.

Everything below happens inside the caller's single transaction: the generation,
every family row, the published flip and the outbox event commit together or not
at all. A reader therefore never sees half a route, and a delivered revision
event never describes a generation that failed to land.

Family semantics (brief 6.4):

* a populated authoritative family replaces that family;
* an omitted family - or one the device reported as unreadable - carries the
  previously published family forward unchanged;
* the same effective content as the published generation is a no-op.

There is deliberately no per-family tombstone in wire version 1. Deletion is
workout-level only, so nothing a device can send will clear a single family; an
empty or opaque HealthKit read is indistinguishable from a denied one, and
treating it as authoritative would delete a route the user can still see in the
Health app.

Carry-forward *copies* rows rather than re-referencing them. Every generation
then owns its own children outright, which is what makes the cascade honest: an
old generation can be pruned without reaching into a newer one, and an immutable
generation stays readable exactly as published. Re-referencing would need
reference counting and would turn ``ON DELETE CASCADE`` into a data-loss bug.
The duplicated bytes are already on disk and cost far less than asking a phone
to re-upload an unchanged route over cellular.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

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
from app.repositories.workout_detail_generation_repository import WorkoutDetailGenerationRepository
from app.schemas.workout_owned_detail import (
    LOG_ID_PREFIX_LENGTH,
    SCHEMA_VERSION,
    STORAGE_FAMILY_ROUTE,
    UploadManifest,
)
from app.services.workout_owned_detail.hashing import (
    activities_family_hash,
    events_family_hash,
    identity_hash_prefix,
    root_hash,
)
from app.services.workout_owned_detail.validation import (
    ValidatedRouteFamily,
    ValidatedStreamFamily,
    ValidatedUpload,
)


@dataclass
class PublicationOutcome:
    state: str
    generation_number: int
    generation_id: UUID
    root_content_hash: str
    replaced_families: list[str]
    carried_families: list[str]
    parent_clock_changed: bool = False


def _elapsed_to_timestamp(workout_start: datetime, elapsed_us: int) -> datetime:
    return workout_start + timedelta(microseconds=elapsed_us)


def published_family_hashes(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    generation: WorkoutDetailGeneration,
) -> dict[str, str]:
    """Family hashes of the currently published generation.

    Route and stream families store their hash directly. Events and activities
    do not carry a family-level hash column - they are lists of entries - so
    their family hash is recomputed from the stored entries with the same recipe
    the device used.
    """
    hashes: dict[str, str] = {}

    route = repository.route_manifest(db_session, generation.id)
    if route is not None:
        hashes[STORAGE_FAMILY_ROUTE] = route.content_hash

    for manifest in repository.stream_manifests(db_session, generation.id):
        hashes[manifest.metric] = manifest.content_hash

    events = repository.event_entries(db_session, generation.id)
    if events:
        hashes["events"] = events_family_hash(entry.content_id for entry in events)

    activities = repository.activity_entries(db_session, generation.id)
    if activities:
        hashes["activities"] = activities_family_hash(entry.content_hash for entry in activities)

    return hashes


def publish(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    manifest: UploadManifest,
    validated: ValidatedUpload,
    event_record: EventRecord,
    provenance: dict[str, Any] | None,
    now: datetime,
    same_workout_uuid: bool,
) -> PublicationOutcome:
    """Create and publish the next generation, or report a no-op."""
    # The caller holds the workout lock across identity/version checks and
    # publication, so both the parent clock and generation allocation serialize.

    # Restore only the demonstrated precision loss for the same HealthKit object.
    # Moving/timer duration and larger clock corrections do not participate.
    incoming = manifest.identity
    parent_clock_changed = bool(
        same_workout_uuid
        and incoming.start_datetime == event_record.start_datetime
        and incoming.end_datetime != event_record.end_datetime
        and incoming.end_datetime.replace(microsecond=0) == event_record.end_datetime
    )
    if parent_clock_changed:
        repository.refine_workout_end(db_session, event_record, incoming.end_datetime)

    previous = repository.published(db_session, event_record.id)
    previous_hashes = published_family_hashes(db_session, repository, previous) if previous else {}

    effective = dict(previous_hashes)
    effective.update(validated.family_hashes)

    replaced = sorted(validated.family_hashes)
    carried = sorted(set(previous_hashes) - set(validated.family_hashes))

    content_hash = root_hash(effective)
    if previous is not None and previous.root_content_hash == content_hash and not parent_clock_changed:
        return PublicationOutcome(
            state="noop",
            generation_number=previous.generation_number,
            generation_id=previous.id,
            root_content_hash=content_hash,
            replaced_families=[],
            carried_families=sorted(previous_hashes),
        )

    generation = repository.add(
        db_session,
        WorkoutDetailGeneration(
            id=uuid4(),
            event_record_id=event_record.id,
            generation_number=repository.next_generation_number(db_session, event_record.id),
            root_content_hash=content_hash,
            schema_version=SCHEMA_VERSION,
            source_sync_version=manifest.identity.healthkit_sync_version,
            is_published=False,
            published_at=None,
        ),
    )

    workout_start = manifest.identity.start_datetime

    if validated.route is not None:
        _write_route(db_session, repository, generation.id, validated.route, now)
    elif previous is not None and STORAGE_FAMILY_ROUTE in carried:
        _copy_route(db_session, repository, previous.id, generation.id, now)

    replaced_metrics = {stream.metric for stream in validated.streams}
    for stream in validated.streams:
        _write_stream(db_session, repository, generation.id, stream, workout_start, provenance, now)
    if previous is not None:
        _copy_streams(db_session, repository, previous.id, generation.id, replaced_metrics, now)

    if manifest.families.events is not None:
        _write_events(db_session, repository, generation.id, manifest)
    elif previous is not None and "events" in carried:
        _copy_events(db_session, repository, previous.id, generation.id)

    if manifest.families.activities is not None:
        _write_activities(db_session, repository, generation.id, manifest)
    elif previous is not None and "activities" in carried:
        _copy_activities(db_session, repository, previous.id, generation.id)

    # Demote first and flush, so the partial unique index on
    # (event_record_id) WHERE is_published never sees two published rows.
    repository.demote_published(db_session, event_record.id, exclude_id=generation.id)
    repository.promote(db_session, generation, published_at=now)

    return PublicationOutcome(
        state="published",
        generation_number=generation.generation_number,
        generation_id=generation.id,
        root_content_hash=content_hash,
        replaced_families=replaced,
        carried_families=carried,
        parent_clock_changed=parent_clock_changed,
    )


def write_outbox_event(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    event_record_id: UUID | None,
    generation_id: UUID | None,
    event_type: str,
    payload: dict[str, Any],
) -> WorkoutDetailRevisionOutbox:
    """Append a revision event inside the publishing transaction."""
    return repository.add_outbox_event(
        db_session,
        WorkoutDetailRevisionOutbox(
            id=uuid4(),
            event_record_id=event_record_id,
            generation_id=generation_id,
            event_type=event_type,
            payload=payload,
        ),
    )


def publication_payload(
    outcome: PublicationOutcome,
    event_record_id: UUID,
    identity_key_value: str,
    user_id: UUID | None = None,
) -> dict[str, Any]:
    """Outbox payload: identifiers, hashes and family names only.

    No coordinates, no sample values, no HealthKit UUID and no source name. The
    consumer resolves what it needs from the identifiers through an owner-scoped
    read.
    """
    return {
        "event_record_id": str(event_record_id),
        "generation_id": str(outcome.generation_id),
        "generation_number": outcome.generation_number,
        "root_content_hash": outcome.root_content_hash,
        "identity_hash_prefix": identity_hash_prefix(identity_key_value, LOG_ID_PREFIX_LENGTH),
        "replaced_families": outcome.replaced_families,
        "carried_families": outcome.carried_families,
        "schema_version": SCHEMA_VERSION,
        "provider": "apple",
        "deleted": False,
        **({"user_id": str(user_id)} if user_id is not None else {}),
    }


# --- family writers -------------------------------------------------------


def _write_route(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    generation_id: UUID,
    route: ValidatedRouteFamily,
    now: datetime,
) -> None:
    manifest_row = WorkoutRouteManifest(
        id=uuid4(),
        generation_id=generation_id,
        availability=route.block.availability,
        part_count=len(route.parts),
        point_count=route.block.point_count,
        bounds=route.block.bounds.model_dump() if route.block.bounds else None,
        gap_count=route.block.gap_count,
        content_hash=route.content_hash,
        schema_version=SCHEMA_VERSION,
        observed_at=None,
        received_at=now,
    )
    repository.add_all(db_session, [manifest_row])

    # Parts are flushed before their chunks. These tables are joined by plain
    # foreign-key columns rather than an ORM relationship, so the unit of work
    # has no dependency to order the inserts by and would otherwise be free to
    # write a chunk before the part it points at.
    part_rows = [
        WorkoutRoutePart(
            id=uuid4(),
            route_manifest_id=manifest_row.id,
            part_index=part.descriptor.part_index,
            source_route_uuid=part.descriptor.source_route_uuid,
            point_count=part.descriptor.point_count,
            content_hash=part.content_hash,
        )
        for part in route.parts
    ]
    repository.add_all(db_session, part_rows)

    chunk_rows: list[Any] = []
    for part, part_row in zip(route.parts, part_rows):
        # Staged route chunk indexes are family-global; storage keys chunks per
        # part, so they are re-indexed from 0 within the part while preserving
        # the staged order.
        for local_index, chunk in enumerate(sorted(part.chunks, key=lambda item: item.chunk_index)):
            chunk_rows.append(
                WorkoutRouteChunk(
                    id=uuid4(),
                    route_part_id=part_row.id,
                    chunk_index=local_index,
                    point_count=chunk.parsed.point_count,
                    start_elapsed_us=chunk.parsed.elapsed_us[0],
                    end_elapsed_us=chunk.parsed.elapsed_us[-1],
                    payload=chunk.payload,
                    uncompressed_bytes=chunk.uncompressed_bytes,
                    checksum=chunk.checksum,
                )
            )
    repository.add_all(db_session, chunk_rows)


def _write_stream(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    generation_id: UUID,
    stream: ValidatedStreamFamily,
    workout_start: datetime,
    provenance: dict[str, Any] | None,
    now: datetime,
) -> None:
    block = stream.block
    first = stream.chunks[0].parsed.elapsed_us[0] if stream.chunks else None
    last = stream.chunks[-1].parsed.elapsed_us[-1] if stream.chunks else None

    manifest_row = WorkoutStreamManifest(
        id=uuid4(),
        generation_id=generation_id,
        metric=stream.metric,
        source_key=block.source_key,
        canonical_unit=block.unit,
        source_type_identifier=block.source_type_identifier,
        axis=block.axis,
        availability=block.availability,
        sample_count=block.point_count,
        min_timestamp=_elapsed_to_timestamp(workout_start, first) if first is not None else None,
        max_timestamp=_elapsed_to_timestamp(workout_start, last) if last is not None else None,
        min_elapsed_us=first,
        max_elapsed_us=last,
        coverage=block.coverage.model_dump() if block.coverage else None,
        gaps=[gap.model_dump() for gap in block.gaps] or None,
        provenance=(block.provenance.model_dump() if block.provenance is not None else provenance),
        content_hash=stream.content_hash,
        schema_version=SCHEMA_VERSION,
        observed_at=None,
        received_at=now,
    )
    repository.add_all(db_session, [manifest_row])

    repository.add_all(
        db_session,
        [
            WorkoutStreamChunk(
                id=uuid4(),
                stream_manifest_id=manifest_row.id,
                chunk_index=chunk.chunk_index,
                point_count=chunk.parsed.point_count,
                start_elapsed_us=chunk.parsed.elapsed_us[0],
                end_elapsed_us=chunk.parsed.elapsed_us[-1],
                payload=chunk.payload,
                uncompressed_bytes=chunk.uncompressed_bytes,
                checksum=chunk.checksum,
            )
            for chunk in stream.chunks
        ],
    )


def _write_events(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    generation_id: UUID,
    manifest: UploadManifest,
) -> None:
    events = manifest.families.events
    if events is None:
        return
    repository.add_all(
        db_session,
        [
            WorkoutEventEntry(
                id=uuid4(),
                generation_id=generation_id,
                event_index=entry.event_index,
                event_type=entry.event_type,
                start_timestamp=entry.start_timestamp,
                end_timestamp=entry.end_timestamp,
                start_elapsed_us=entry.start_elapsed_us,
                end_elapsed_us=entry.end_elapsed_us,
                source_metadata=entry.source_metadata,
                content_id=entry.content_id,
            )
            for entry in events.entries
        ],
    )


def _write_activities(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    generation_id: UUID,
    manifest: UploadManifest,
) -> None:
    activities = manifest.families.activities
    if activities is None:
        return
    repository.add_all(
        db_session,
        [
            WorkoutActivityEntry(
                id=uuid4(),
                generation_id=generation_id,
                position=entry.position,
                activity_uuid=entry.activity_uuid,
                activity_type=entry.activity_type,
                start_timestamp=entry.start_timestamp,
                end_timestamp=entry.end_timestamp,
                start_elapsed_us=entry.start_elapsed_us,
                end_elapsed_us=entry.end_elapsed_us,
                statistics=entry.statistics,
                configuration=entry.configuration,
                content_hash=entry.content_hash,
            )
            for entry in activities.entries
        ],
    )


# --- carry-forward copies -------------------------------------------------


def _copy_route(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    source_generation_id: UUID,
    target_generation_id: UUID,
    now: datetime,
) -> None:
    source = repository.route_manifest(db_session, source_generation_id)
    if source is None:
        return

    manifest_row = WorkoutRouteManifest(
        id=uuid4(),
        generation_id=target_generation_id,
        availability=source.availability,
        part_count=source.part_count,
        point_count=source.point_count,
        bounds=source.bounds,
        gap_count=source.gap_count,
        content_hash=source.content_hash,
        schema_version=source.schema_version,
        observed_at=source.observed_at,
        # The points are unchanged, but this generation received them now.
        received_at=now,
    )
    repository.add_all(db_session, [manifest_row])

    # Same ordering rule as the fresh write: parts land before their chunks.
    sources = repository.route_parts(db_session, source.id)
    part_rows = [
        WorkoutRoutePart(
            id=uuid4(),
            route_manifest_id=manifest_row.id,
            part_index=part.part_index,
            source_route_uuid=part.source_route_uuid,
            point_count=part.point_count,
            content_hash=part.content_hash,
        )
        for part in sources
    ]
    repository.add_all(db_session, part_rows)

    chunk_rows: list[Any] = []
    for part, part_row in zip(sources, part_rows):
        chunk_rows += [
            WorkoutRouteChunk(
                id=uuid4(),
                route_part_id=part_row.id,
                chunk_index=chunk.chunk_index,
                point_count=chunk.point_count,
                start_elapsed_us=chunk.start_elapsed_us,
                end_elapsed_us=chunk.end_elapsed_us,
                payload=chunk.payload,
                uncompressed_bytes=chunk.uncompressed_bytes,
                checksum=chunk.checksum,
            )
            for chunk in repository.route_chunks(db_session, part.id)
        ]
    repository.add_all(db_session, chunk_rows)


def _copy_streams(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    source_generation_id: UUID,
    target_generation_id: UUID,
    replaced_metrics: set[str],
    now: datetime,
) -> None:
    for source in repository.stream_manifests(db_session, source_generation_id):
        if source.metric in replaced_metrics:
            continue

        manifest_row = WorkoutStreamManifest(
            id=uuid4(),
            generation_id=target_generation_id,
            metric=source.metric,
            source_key=source.source_key,
            canonical_unit=source.canonical_unit,
            source_type_identifier=source.source_type_identifier,
            axis=source.axis,
            availability=source.availability,
            sample_count=source.sample_count,
            min_timestamp=source.min_timestamp,
            max_timestamp=source.max_timestamp,
            min_elapsed_us=source.min_elapsed_us,
            max_elapsed_us=source.max_elapsed_us,
            coverage=source.coverage,
            gaps=source.gaps,
            provenance=source.provenance,
            content_hash=source.content_hash,
            schema_version=source.schema_version,
            observed_at=source.observed_at,
            received_at=now,
        )
        repository.add_all(db_session, [manifest_row])
        repository.add_all(
            db_session,
            [
                WorkoutStreamChunk(
                    id=uuid4(),
                    stream_manifest_id=manifest_row.id,
                    chunk_index=chunk.chunk_index,
                    point_count=chunk.point_count,
                    start_elapsed_us=chunk.start_elapsed_us,
                    end_elapsed_us=chunk.end_elapsed_us,
                    payload=chunk.payload,
                    uncompressed_bytes=chunk.uncompressed_bytes,
                    checksum=chunk.checksum,
                )
                for chunk in repository.stream_chunks(db_session, source.id)
            ],
        )


def _copy_events(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    source_generation_id: UUID,
    target_generation_id: UUID,
) -> None:
    repository.add_all(
        db_session,
        [
            WorkoutEventEntry(
                id=uuid4(),
                generation_id=target_generation_id,
                event_index=entry.event_index,
                event_type=entry.event_type,
                start_timestamp=entry.start_timestamp,
                end_timestamp=entry.end_timestamp,
                start_elapsed_us=entry.start_elapsed_us,
                end_elapsed_us=entry.end_elapsed_us,
                source_metadata=entry.source_metadata,
                content_id=entry.content_id,
            )
            for entry in repository.event_entries(db_session, source_generation_id)
        ],
    )


def _copy_activities(
    db_session: DbSession,
    repository: WorkoutDetailGenerationRepository,
    source_generation_id: UUID,
    target_generation_id: UUID,
) -> None:
    repository.add_all(
        db_session,
        [
            WorkoutActivityEntry(
                id=uuid4(),
                generation_id=target_generation_id,
                position=entry.position,
                activity_uuid=entry.activity_uuid,
                activity_type=entry.activity_type,
                start_timestamp=entry.start_timestamp,
                end_timestamp=entry.end_timestamp,
                start_elapsed_us=entry.start_elapsed_us,
                end_elapsed_us=entry.end_elapsed_us,
                statistics=entry.statistics,
                configuration=entry.configuration,
                content_hash=entry.content_hash,
            )
            for entry in repository.activity_entries(db_session, source_generation_id)
        ],
    )
