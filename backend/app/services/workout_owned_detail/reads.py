"""Serving the stored workout-owned detail generation.

Every read here is a plain database read of one atomically published generation.
There is deliberately no Apple call, no provider call and no OW-internal HTTP
request anywhere in this module: HealthKit is device-local and push-only, so a
"live" fetch is impossible, and reaching for the existing cloud-provider proxy
would silently turn an owner-scoped stored read into an upstream request against
a provider that has no such API.

Three invariants shape the whole module.

**Ownership before existence.** A workout is resolved by joining through
``data_source.user_id``. An unknown id, another user's id and a workout with no
published generation all produce the same ``None``, which the routes turn into
one identical 404. A caller must not be able to learn that a workout exists by
comparing error shapes.

**Manifests are not points.** ``detail`` answers "what exists" from manifest rows
alone and never decompresses a chunk. Only ``streams`` and ``route`` pay to
decode, and both bound the result before it is serialized.

**Projections are rebuilt, never stored.** The polyline, the downsampled arrays
and the route quality counters are derived on every request from canonical rows.
They are deterministic, so the same generation always yields the same bytes -
which is what lets the routes hand out a meaningful ETag.
"""

import json
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, cast
from uuid import UUID

from sqlalchemy import select

from app.database import DbSession
from app.models import (
    DataSource,
    EventRecord,
    WorkoutDetailGeneration,
    WorkoutRouteManifest,
    WorkoutSourceIdentity,
    WorkoutStreamManifest,
)
from app.repositories.workout_detail_generation_repository import WorkoutDetailGenerationRepository
from app.repositories.workout_source_identity_repository import WorkoutSourceIdentityRepository
from app.schemas.enums import EventCategory
from app.schemas.responses.activity import Workout
from app.schemas.utils import SourceMetadata
from app.schemas.workout_owned_detail import (
    ActivitiesFamilyManifest,
    AvailabilityState,
    EventsFamilyManifest,
    OwnedDetailFamilies,
    OwnedDetailIdentity,
    RouteBounds,
    RouteFamilyManifest,
    RoutePartSummary,
    RouteQuality,
    SensorSource,
    ServedActivities,
    ServedActivityEntry,
    ServedEventEntry,
    ServedEvents,
    ServedPolyline,
    ServedStream,
    StreamCoverage,
    StreamFamilyManifest,
    StreamGap,
    StreamPoints,
    WorkoutEventType,
    WorkoutOwnedDetailResponse,
    WorkoutRouteResponse,
    WorkoutSourceDetail,
    WorkoutStreamsResponse,
    WorkoutStructureResponse,
    derive_indoor,
)
from app.schemas.workout_owned_detail.read_responses import RouteReliefPoint
from app.services.event_record_service import event_record_service
from app.services.workout_owned_detail.downsampling import Gap, StreamSample, downsample
from app.services.workout_owned_detail.hashing import activities_family_hash, events_family_hash
from app.services.workout_owned_detail.polyline import RoutePoint, encode_polyline, simplify_parts
from app.services.workout_owned_detail.transport import decompress_bounded
from app.utils.conversion import as_float, as_int

# Apple's own guidance to apps *recording* routes is to discard locations worse
# than 50 m horizontal accuracy. Points that bad are still stored - deleting a
# user's only record of where they went is worse than showing it - but they are
# counted here so a consumer can caveat the map instead of trusting it silently.
LOW_ACCURACY_HORIZONTAL_METRES = 50.0

# Per-point quality flags the device may set. The server counts them; it never
# re-derives geometry from them and never interpolates a flagged point away.
ROUTE_FLAG_LOW_ACCURACY = "low_accuracy"
ROUTE_FLAG_TELEPORT = "teleport"

# Availability of an inline family. Events and activities have no availability
# column: they travel whole inside the manifest, so "there are entries" and "the
# family is available" are the same statement.
_AVAILABLE: AvailabilityState = "available"
_ABSENT: AvailabilityState = "not_available_or_not_authorized"


@dataclass(frozen=True)
class ResolvedOwnedDetail:
    """One owner-scoped workout and the generation currently published for it."""

    event_record: EventRecord
    data_source: DataSource
    generation: WorkoutDetailGeneration

    @property
    def event_record_id(self) -> str:
        return str(self.event_record.id)


def build_etag(resolved: ResolvedOwnedDetail, endpoint: str, params: str) -> str:
    """A weak validator over everything that can change the response bytes.

    Weak rather than strong because the body is a rebuilt projection: two runs
    are byte-identical today, but claiming strong equivalence would forbid ever
    changing a serializer's whitespace.

    The generation number and the root hash both appear: the number alone would
    collide across a republished-then-rolled-back sequence, and the hash alone
    would not move when only the generation counter did. The endpoint and the
    normalized query parameters are included because one generation legitimately
    has several representations - a 100-point chart and a 600-point chart of the
    same stream must not share a validator.
    """
    digest = resolved.generation.root_content_hash[:16]
    return (
        f'W/"owd-read3-{resolved.event_record_id}-{resolved.generation.generation_number}-{digest}-{endpoint}-{params}"'
    )


class OwnedDetailReadService:
    """Assembles the four read responses from one published generation."""

    def __init__(self) -> None:
        self.generations = WorkoutDetailGenerationRepository()
        self.identities = WorkoutSourceIdentityRepository()

    # --- resolution ------------------------------------------------------

    def resolve(self, db_session: DbSession, user_id: UUID, event_record_id: UUID) -> ResolvedOwnedDetail | None:
        """The published generation of a workout this user owns, or ``None``.

        One ``None`` covers every negative case on purpose - unknown workout,
        another user's workout, a workout that exists but has never had detail
        published. Distinguishing them would leak the existence of other users'
        records to anyone holding an API key.
        """
        statement = (
            select(EventRecord, DataSource)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .where(
                EventRecord.id == event_record_id,
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.WORKOUT,
            )
        )
        row = db_session.execute(statement).one_or_none()
        if row is None:
            return None

        event_record, data_source = row
        generation = self.generations.published(db_session, event_record.id)
        if generation is None:
            return None

        return ResolvedOwnedDetail(event_record=event_record, data_source=data_source, generation=generation)

    # --- detail ----------------------------------------------------------

    def detail(self, db_session: DbSession, resolved: ResolvedOwnedDetail) -> WorkoutOwnedDetailResponse:
        """Manifests, identity, aggregates and bounded source detail.

        Reads manifest rows only. A workout with a 20 000-point route costs the
        same here as one with none, which is what makes this the endpoint a
        consumer can call for every item in a list.
        """
        generation = resolved.generation
        identity_row = self.identities.for_event_record(db_session, resolved.event_record.id)

        return WorkoutOwnedDetailResponse(
            event_record_id=resolved.event_record_id,
            generation_number=generation.generation_number,
            root_content_hash=generation.root_content_hash,
            schema_version=generation.schema_version,
            published_at=generation.published_at,
            identity=_identity(resolved, identity_row),
            aggregates=_workout_summary(db_session, resolved.event_record, resolved.data_source),
            families=self._families(db_session, generation),
            source_detail=_source_detail(resolved, identity_row),
        )

    def _families(self, db_session: DbSession, generation: WorkoutDetailGeneration) -> OwnedDetailFamilies:
        route = self.generations.route_manifest(db_session, generation.id)
        streams = self.generations.stream_manifests(db_session, generation.id)
        events = self.generations.event_entries(db_session, generation.id)
        activities = self.generations.activity_entries(db_session, generation.id)

        return OwnedDetailFamilies(
            route=_route_family(route),
            heart_rate=_stream_family(_pick_stream(streams, "heart_rate")),
            events=EventsFamilyManifest(
                availability=_AVAILABLE,
                content_hash=events_family_hash(entry.content_id for entry in events),
                entry_count=len(events),
                # Sorted and de-duplicated: this is a capability list ("are
                # there laps?"), not the event sequence, which /structure owns.
                types_present=sorted({cast(WorkoutEventType, entry.event_type) for entry in events}),
            )
            if events
            else None,
            activities=ActivitiesFamilyManifest(
                availability=_AVAILABLE,
                content_hash=activities_family_hash(entry.content_hash for entry in activities),
                entry_count=len(activities),
            )
            if activities
            else None,
        )

    # --- streams ---------------------------------------------------------

    def streams(
        self,
        db_session: DbSession,
        resolved: ResolvedOwnedDetail,
        metrics: list[str],
        max_points: int,
    ) -> WorkoutStreamsResponse:
        """The requested metrics, each downsampled to the display budget.

        A metric with no published stream is absent from ``streams`` rather than
        served as an empty one: an empty series carrying a fabricated unit and
        source key would read as a real measurement of nothing. ``/detail`` is
        where per-family availability is reported.
        """
        manifests = self.generations.stream_manifests(db_session, resolved.generation.id)

        served: dict[str, ServedStream] = {}
        for metric in metrics:
            manifest = _pick_stream(manifests, metric)
            if manifest is not None:
                served[metric] = self._served_stream(db_session, manifest, max_points)

        return WorkoutStreamsResponse(
            event_record_id=resolved.event_record_id,
            generation_number=resolved.generation.generation_number,
            root_content_hash=resolved.generation.root_content_hash,
            workout_start_datetime=resolved.event_record.start_datetime,
            streams=served,
        )

    def _served_stream(
        self,
        db_session: DbSession,
        manifest: WorkoutStreamManifest,
        max_points: int,
    ) -> ServedStream:
        samples = self._decode_stream(db_session, manifest)
        gaps = [StreamGap.model_validate(gap) for gap in (manifest.gaps or [])]
        result = downsample(
            samples,
            [Gap(gap.start_elapsed_us, gap.end_elapsed_us) for gap in gaps],
            max_points,
        )

        interval = manifest.axis == "interval"
        return ServedStream(
            availability=cast(AvailabilityState, manifest.availability),
            unit=manifest.canonical_unit,
            axis=cast(Any, manifest.axis),
            source_key=manifest.source_key,
            sensor_source=SensorSource.model_validate(manifest.provenance) if manifest.provenance else None,
            sample_count_full=len(samples),
            downsampled=result.downsampled,
            points=StreamPoints(
                elapsed_us=[sample.elapsed_us for sample in result.samples],
                value=[sample.value for sample in result.samples],
                # Absent entirely on a point axis. Preserving intervals means
                # carrying the ends the source gave, not inventing one per point.
                end_elapsed_us=[sample.end_elapsed_us for sample in result.samples] if interval else None,
            ),
            gaps=gaps,
        )

    def _decode_stream(self, db_session: DbSession, manifest: WorkoutStreamManifest) -> list[StreamSample]:
        """Inflate every chunk of one stream, in chunk order.

        Chunk order is the stream's order: the ingest path only accepts chunks
        whose ``(elapsed_us, ordinal)`` pairs strictly increase, so concatenating
        them by index reproduces the canonical series without re-sorting.
        """
        samples: list[StreamSample] = []
        for chunk in self.generations.stream_chunks(db_session, manifest.id):
            payload = _inflate(chunk.payload)
            elapsed = payload["elapsed_us"]
            values = payload["value"]
            # Point samples may serialize their equal start/end timestamps. They
            # are not intervals: retaining those ends would make every point
            # a mandatory gap anchor and defeat the display budget.
            ends = payload.get("end_elapsed_us") if manifest.axis == "interval" else None
            samples.extend(
                StreamSample(
                    elapsed_us=elapsed[index],
                    value=values[index],
                    end_elapsed_us=ends[index] if ends is not None else None,
                )
                for index in range(len(elapsed))
            )
        return samples

    # --- route -----------------------------------------------------------

    def route(
        self,
        db_session: DbSession,
        resolved: ResolvedOwnedDetail,
        max_points: int,
    ) -> WorkoutRouteResponse:
        """Return map geometry plus a bounded full-resolution relief recording.

        Relief samples retain timestamps and altitude before display reduction.
        Beyond the relief budget only the simplified map is served. Consumers
        must not log or persist the precise route body in general telemetry.
        """
        generation = resolved.generation
        manifest = self.generations.route_manifest(db_session, generation.id)

        base: dict[str, Any] = {
            "event_record_id": resolved.event_record_id,
            "workout_start_datetime": resolved.event_record.start_datetime,
            "generation_number": generation.generation_number,
            "root_content_hash": generation.root_content_hash,
        }

        if manifest is None:
            return WorkoutRouteResponse(**base, availability=_ABSENT)

        parts, quality = self._decode_route(db_session, manifest)
        full_count = sum(len(part) for part in parts)
        simplified = simplify_parts(parts, max_points) if parts else []
        encoded_points = [(point.lat, point.lng) for part in simplified for point in part]

        return WorkoutRouteResponse(
            **base,
            availability=cast(AvailabilityState, manifest.availability),
            # Parts are encoded contiguously in part order. The jump between two
            # parts is a real discontinuity, which is exactly what ``gaps``
            # describes; a consumer breaks the decoded line there rather than
            # drawing a straight leg across the pause.
            polyline=ServedPolyline(
                encoded=encode_polyline(encoded_points),
                point_count_full=full_count,
                point_count_encoded=len(encoded_points),
            )
            if encoded_points
            else None,
            bounds=RouteBounds.model_validate(manifest.bounds) if manifest.bounds else None,
            gap_count=manifest.gap_count,
            gaps=_inter_part_gaps(parts),
            parts=[
                RoutePartSummary(part_index=index, point_count=len(part)) for index, part in enumerate(parts) if part
            ],
            quality=quality,
            relief_parts=[
                [
                    RouteReliefPoint(
                        elapsed_us=p.elapsed_us,
                        latitude=p.lat,
                        longitude=p.lng,
                        altitude_m=p.altitude_m,
                        vertical_accuracy_m=p.vertical_accuracy_m,
                    )
                    for p in part
                ]
                for part in parts
            ]
            if full_count <= 20000
            else [],
        )

    def _decode_route(
        self,
        db_session: DbSession,
        manifest: WorkoutRouteManifest,
    ) -> tuple[list[list[RoutePoint]], RouteQuality]:
        """Inflate every part in part order, counting quality on the way through.

        Quality is derived rather than stored because it is a function of the
        canonical channels: recomputing costs one pass over data already in
        memory and can never drift from the points actually being served.
        """
        parts: list[list[RoutePoint]] = []
        low_accuracy = 0
        teleports = 0

        for part in self.generations.route_parts(db_session, manifest.id):
            points: list[RoutePoint] = []
            for chunk in self.generations.route_chunks(db_session, part.id):
                payload = _inflate(chunk.payload)
                elapsed = payload["elapsed_us"]
                latitudes = payload["lat"]
                longitudes = payload["lng"]
                altitudes = payload.get("altitude")
                vertical = payload.get("v_acc")
                horizontal = payload.get("h_acc")
                flags = payload.get("flags")

                for index in range(len(elapsed)):
                    points.append(
                        RoutePoint(
                            elapsed[index],
                            latitudes[index],
                            longitudes[index],
                            altitudes[index] if altitudes else None,
                            vertical[index] if vertical else None,
                        )
                    )
                    entry_flags = flags[index] if flags is not None else ()
                    accuracy = horizontal[index] if horizontal is not None else None
                    if (accuracy is not None and accuracy > LOW_ACCURACY_HORIZONTAL_METRES) or (
                        ROUTE_FLAG_LOW_ACCURACY in entry_flags
                    ):
                        low_accuracy += 1
                    if ROUTE_FLAG_TELEPORT in entry_flags:
                        teleports += 1
            parts.append(points)

        return parts, RouteQuality(low_accuracy_point_count=low_accuracy, teleport_flag_count=teleports)

    # --- structure -------------------------------------------------------

    def structure(self, db_session: DbSession, resolved: ResolvedOwnedDetail) -> WorkoutStructureResponse:
        """Recorder events and activities, whole and in recorder order.

        Both families are bounded at ingest (2 000 events, 200 activities), so
        there is nothing to paginate. Laps, segments, pauses and markers keep
        their distinct native types, and a zero-duration legacy lap keeps its
        ``null`` end rather than being handed a synthetic one.
        """
        events = self.generations.event_entries(db_session, resolved.generation.id)
        activities = self.generations.activity_entries(db_session, resolved.generation.id)

        return WorkoutStructureResponse(
            event_record_id=resolved.event_record_id,
            generation_number=resolved.generation.generation_number,
            root_content_hash=resolved.generation.root_content_hash,
            events=ServedEvents(
                availability=_AVAILABLE if events else _ABSENT,
                entries=[
                    ServedEventEntry(
                        event_index=entry.event_index,
                        event_type=entry.event_type,
                        start_elapsed_us=entry.start_elapsed_us,
                        end_elapsed_us=entry.end_elapsed_us,
                        start_timestamp=entry.start_timestamp,
                        end_timestamp=entry.end_timestamp,
                    )
                    for entry in events
                ],
            ),
            activities=ServedActivities(
                availability=_AVAILABLE if activities else _ABSENT,
                entries=[
                    ServedActivityEntry(
                        position=entry.position,
                        activity_type=entry.activity_type,
                        start_elapsed_us=entry.start_elapsed_us,
                        end_elapsed_us=entry.end_elapsed_us,
                        start_timestamp=entry.start_timestamp,
                        end_timestamp=entry.end_timestamp,
                        statistics=entry.statistics,
                    )
                    for entry in activities
                ],
            ),
        )


# --- helpers -------------------------------------------------------------


def _inflate(payload: bytes) -> dict[str, Any]:
    """Gunzip a stored chunk back to its columnar JSON.

    Routed through the same bounded inflater the upload path uses. These bytes
    were validated before they were stored, so the ceiling should never fire -
    which is exactly why it is cheap to keep, and why a corrupted row becomes an
    error rather than an allocation the process cannot survive.
    """
    return json.loads(decompress_bounded(payload))


def _pick_stream(manifests: list[WorkoutStreamManifest], metric: str) -> WorkoutStreamManifest | None:
    """The best manifest for a metric when several sources recorded it.

    A watch, a paired chest strap and a third-party app can each write heart
    rate for one workout, and storage keeps them apart on purpose. The read
    surface serves one series per metric, so it picks the most complete one and
    names its ``source_key`` in the response - merging them would invent a series
    no device produced. ``source_key`` breaks ties so the choice is stable.
    """
    candidates = [manifest for manifest in manifests if manifest.metric == metric]
    if not candidates:
        return None
    return max(candidates, key=lambda manifest: (manifest.sample_count, manifest.source_key))


def _route_family(manifest: WorkoutRouteManifest | None) -> RouteFamilyManifest | None:
    if manifest is None:
        return None
    return RouteFamilyManifest(
        availability=cast(AvailabilityState, manifest.availability),
        content_hash=manifest.content_hash,
        part_count=manifest.part_count,
        point_count=manifest.point_count,
        gap_count=manifest.gap_count,
        bounds=RouteBounds.model_validate(manifest.bounds) if manifest.bounds else None,
        observed_at=manifest.observed_at,
        received_at=manifest.received_at,
    )


def _stream_family(manifest: WorkoutStreamManifest | None) -> StreamFamilyManifest | None:
    if manifest is None:
        return None
    return StreamFamilyManifest(
        availability=cast(AvailabilityState, manifest.availability),
        content_hash=manifest.content_hash,
        sample_count=manifest.sample_count,
        unit=manifest.canonical_unit,
        axis=cast(Any, manifest.axis),
        source_key=manifest.source_key,
        sensor_source=SensorSource.model_validate(manifest.provenance) if manifest.provenance else None,
        coverage=StreamCoverage.model_validate(manifest.coverage) if manifest.coverage else None,
        gaps=[StreamGap.model_validate(gap) for gap in (manifest.gaps or [])],
        observed_at=manifest.observed_at,
    )


def _identity(resolved: ResolvedOwnedDetail, row: WorkoutSourceIdentity | None) -> OwnedDetailIdentity:
    """Provenance from the identity row, falling back to the data source.

    A workout imported before identities existed has no row yet. Its provider
    still comes from the data source it arrived through, so the consumer gets an
    honest partial answer rather than a missing field.
    """
    if row is None:
        return OwnedDetailIdentity(
            provider=str(resolved.data_source.provider),
            source_name=resolved.data_source.source,
            device_model=resolved.data_source.device_model,
            original_timezone_offset=resolved.event_record.zone_offset,
            healthkit_workout_uuid=resolved.event_record.external_id,
        )

    return OwnedDetailIdentity(
        provider=row.provider,
        source_name=row.source_name,
        source_bundle_id=row.source_bundle_id,
        device_manufacturer=row.device_manufacturer,
        device_model=row.device_model,
        device_product_type=row.device_product_type,
        original_timezone_offset=row.original_timezone_offset,
        healthkit_workout_uuid=row.healthkit_workout_uuid,
        healthkit_sync_identifier=row.healthkit_sync_identifier,
        healthkit_sync_version=row.healthkit_sync_version,
    )


@dataclass(frozen=True)
class _UpstreamWorkoutParts:
    """What the summary takes from upstream's workout read path."""

    statistics: dict[str, Decimal | None]
    avg_heart_rate_bpm: int | None
    source: SourceMetadata


def _upstream_workout_parts(
    db_session: DbSession, record: EventRecord, data_source: DataSource
) -> _UpstreamWorkoutParts:
    """The only place this module reaches into ``EventRecordService`` internals.

    ``/events/workouts`` builds its rows from these same calls; an upstream rename breaks here alone.
    """
    statistics = event_record_service.crud.get_workout_statistics(db_session, [record.id])
    return _UpstreamWorkoutParts(
        statistics=statistics.get(record.id, {}),
        avg_heart_rate_bpm=event_record_service._resolve_avg_hr(db_session, [record], statistics).get(record.id),
        source=event_record_service._map_source(data_source),
    )


def _first_set(*values: Decimal | None) -> float | None:
    """The first value that is set, so a provider's 0 kcal is kept rather than skipped."""
    return next((float(value) for value in values if value is not None), None)


def _workout_summary(db_session: DbSession, record: EventRecord, data_source: DataSource) -> Workout:
    """Build the shared workout summary without coupling to list pagination.

    Summary statistics come from event_record_aggregate, as ``/events/workouts`` reads them on 0.11;
    the field subset is the one the 0.10 fork served.
    """
    details = record.workout_detail
    parts = _upstream_workout_parts(db_session, record, data_source)
    stats = parts.statistics
    return Workout(
        id=record.id,
        type=record.type or "unknown",
        name=None,
        start_time=record.start_datetime,
        end_time=record.end_datetime,
        zone_offset=record.zone_offset,
        duration_seconds=record.duration_seconds,
        source=parts.source,
        calories_kcal=_first_set(
            stats.get("provider_energy"), details.energy_burned if details else None, stats.get("own_energy")
        ),
        distance_meters=as_float(stats.get("distance")),
        avg_heart_rate_bpm=parts.avg_heart_rate_bpm,
        max_heart_rate_bpm=as_int(stats.get("heart_rate_max")),
        avg_pace_sec_per_km=None,
        elevation_gain_meters=as_float(stats.get("total_elevation_gain")),
    )


def _source_detail(resolved: ResolvedOwnedDetail, row: WorkoutSourceIdentity | None) -> WorkoutSourceDetail | None:
    """The bounded Apple allowlist, or ``None`` when no provenance was stored."""
    if row is None:
        return None

    workout_type = resolved.event_record.type
    return WorkoutSourceDetail(
        workout_type=workout_type,
        is_indoor=derive_indoor(workout_type),
        source_bundle_id=row.source_bundle_id,
        source_name=row.source_name,
        source_version=row.source_version,
        device_manufacturer=row.device_manufacturer,
        device_model=row.device_model,
        device_product_type=row.device_product_type,
        original_timezone_offset=row.original_timezone_offset,
    )


def _inter_part_gaps(parts: list[list[RoutePoint]]) -> list[StreamGap]:
    """The discontinuities the stored geometry actually exhibits.

    A route is split into parts precisely where recording stopped - a pause, a
    tunnel, a stretch of unusable accuracy - so the span between the last point
    of one part and the first of the next *is* the gap. The recorder's own
    ``gap_count`` is served alongside, unmodified; when the two disagree the
    consumer is seeing exactly that disagreement rather than a reconciled number
    neither side reported.
    """
    populated = [part for part in parts if part]
    return [
        StreamGap(
            start_elapsed_us=previous[-1].elapsed_us,
            end_elapsed_us=following[0].elapsed_us,
        )
        for previous, following in zip(populated, populated[1:])
    ]


owned_detail_read_service = OwnedDetailReadService()

__all__ = [
    "LOW_ACCURACY_HORIZONTAL_METRES",
    "ROUTE_FLAG_LOW_ACCURACY",
    "ROUTE_FLAG_TELEPORT",
    "OwnedDetailReadService",
    "ResolvedOwnedDetail",
    "build_etag",
    "owned_detail_read_service",
]
