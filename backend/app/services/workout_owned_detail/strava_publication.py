"""Publish verified Strava refreshes into exact-workout generations.

This writer is intentionally separate from the HealthKit upload publisher.
Strava returns provider-owned key-by-type streams rather than the device upload
manifest, and a successful fetch replaces the source's stream set (including an
empty set). Failed stream requests may carry still-live prior generations, but
their original source expiry is copied unchanged.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal, TypedDict
from uuid import UUID, uuid4

from app.database import DbSession
from app.models import (
    EventRecord,
    WorkoutActivityEntry,
    WorkoutDetailGeneration,
    WorkoutEventEntry,
    WorkoutRouteChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from app.repositories.workout_detail_generation_repository import WorkoutDetailGenerationRepository
from app.schemas.workout_owned_detail.constants import MAX_CHUNK_POINTS, SCHEMA_VERSION
from app.services.workout_owned_detail.hashing import (
    activities_family_hash,
    events_family_hash,
    root_hash,
    route_family_hash,
    route_part_hash,
    stream_family_hash,
)

MAX_STREAM_POINTS = 1_000_000
MAX_ROUTE_PARTS = 256

STREAMS: dict[str, tuple[str, str]] = {
    "heartrate": ("heart_rate", "count/min"),
    "velocity_smooth": ("speed", "m/s"),
    "cadence": ("cadence", "count/min"),
    "watts": ("power", "W"),
    "altitude": ("elevation", "m"),
    "distance": ("distance", "m"),
    "grade_smooth": ("grade", "percent"),
}

NONNEGATIVE_METRICS = frozenset({"speed", "cadence", "power", "distance"})


@dataclass(frozen=True)
class AcceptedActivityClock:
    """Exact provider origin and duration; never a corrected/resampled axis."""

    start: datetime
    end: datetime
    duration_seconds: int


def validated_activity_clock(start_date: object, elapsed_time: object) -> AcceptedActivityClock | None:
    """Validate only the two original detail scalars without coercing a clock."""
    if not isinstance(start_date, str) or type(elapsed_time) is not int or elapsed_time < 0:
        return None
    try:
        start = datetime.fromisoformat(start_date.replace("Z", "+00:00"))
        if start.tzinfo is None or start.utcoffset() is None:
            return None
        start = start.astimezone(timezone.utc)
        return AcceptedActivityClock(start, start + timedelta(seconds=elapsed_time), elapsed_time)
    except (ValueError, OverflowError):
        return None


def clock_matches_event(clock: AcceptedActivityClock | None, event: EventRecord) -> bool:
    """Clock proof must match the current locked/read parent, with no tolerance."""
    return bool(
        clock is not None
        and event.start_datetime.tzinfo is not None
        and event.end_datetime.tzinfo is not None
        and clock.start == event.start_datetime
        and clock.end == event.end_datetime
        and (event.duration_seconds is None or clock.duration_seconds == event.duration_seconds)
    )


class StreamGap(TypedDict):
    start_elapsed_us: int
    end_elapsed_us: int


class StreamCanonicalChunk(TypedDict):
    schema_version: int
    metric: str
    elapsed_us: list[int]
    value: list[float]
    ordinal: list[int]


class StreamChunk(TypedDict):
    payload: bytes
    uncompressed_bytes: int
    checksum: str
    point_count: int
    start_elapsed_us: int
    end_elapsed_us: int


class PreparedStream(TypedDict):
    metric: str
    upstream_key: str
    unit: str
    elapsed: list[int]
    values: list[float]
    gaps: list[StreamGap]
    chunks: list[StreamChunk]
    content_hash: str
    availability: Literal["available", "partial"]
    fetched_at: datetime


class RoutePoint(TypedDict):
    elapsed_us: int
    lat: float
    lng: float
    altitude: float | None
    speed: float | None


class RouteCanonicalChunk(TypedDict):
    schema_version: int
    part_index: int
    elapsed_us: list[int]
    lat: list[float]
    lng: list[float]
    altitude: list[float | None]
    speed: list[float | None]


class RouteChunk(TypedDict):
    payload: bytes
    uncompressed_bytes: int
    checksum: str
    point_count: int
    start_elapsed_us: int
    end_elapsed_us: int


class RoutePart(TypedDict):
    points: list[RoutePoint]
    chunks: list[RouteChunk]
    content_hash: str


class RouteBoundsPayload(TypedDict):
    min_lat: float
    max_lat: float
    min_lng: float
    max_lng: float


class PreparedRoute(TypedDict):
    parts: list[RoutePart]
    part_hashes: dict[int, str]
    point_count: int
    content_hash: str
    availability: Literal["available", "partial"]
    gap_count: int
    bounds: RouteBoundsPayload
    fetched_at: datetime


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def payload_hash(payload: dict[str, Any]) -> str:
    """Hash one exact JSON component with stable ordering."""
    return _sha256(_canonical(payload))


def _gzip_payload(payload: StreamCanonicalChunk | RouteCanonicalChunk) -> tuple[bytes, int, str]:
    raw = _canonical(payload)
    return gzip.compress(raw, mtime=0), len(raw), _sha256(raw)


def _finite_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


def _stream_payload(streams: dict[str, Any], key: str) -> list[Any] | None:
    stream = streams.get(key)
    if stream is None:
        return None
    if not isinstance(stream, dict) or not isinstance(stream.get("data"), list):
        return None
    return stream["data"]


def _timestamps(streams: dict[str, Any]) -> list[int] | None:
    seconds = _stream_payload(streams, "time")
    if seconds is None or len(seconds) > MAX_STREAM_POINTS:
        return None
    elapsed: list[int] = []
    previous = -1
    for value in seconds:
        numeric = _finite_number(value)
        if numeric is None or numeric < 0:
            return None
        offset = round(numeric * 1_000_000)
        if offset < previous:
            return None
        elapsed.append(offset)
        previous = offset
    return elapsed


def _gaps(elapsed: list[int], valid: list[bool]) -> list[StreamGap]:
    """Represent provider null/invalid readings without inventing samples."""
    result: list[StreamGap] = []
    index = 0
    while index < len(valid):
        if valid[index]:
            index += 1
            continue
        start = index
        while index + 1 < len(valid) and not valid[index + 1]:
            index += 1
        end = index
        left = max(0, start - 1)
        right = min(len(elapsed) - 1, end + 1)
        if elapsed[right] >= elapsed[left]:
            gap: StreamGap = {"start_elapsed_us": elapsed[left], "end_elapsed_us": elapsed[right]}
            result.append(gap)
        index += 1
    return result


def _chunks_for_stream(
    metric: str,
    elapsed: list[int],
    values: list[float],
    gaps: list[StreamGap],
) -> tuple[list[StreamChunk], str]:
    """Make bounded canonical chunks and return their source-family hash."""
    chunks: list[StreamChunk] = []
    checksums: list[str] = []
    ordinal = list(range(len(elapsed)))
    for chunk_index, start in enumerate(range(0, len(elapsed), MAX_CHUNK_POINTS)):
        stop = min(len(elapsed), start + MAX_CHUNK_POINTS)
        payload: StreamCanonicalChunk = {
            "schema_version": SCHEMA_VERSION,
            "metric": metric,
            "elapsed_us": elapsed[start:stop],
            "value": values[start:stop],
            "ordinal": ordinal[start:stop],
        }
        compressed, raw_size, checksum = _gzip_payload(payload)
        chunk: StreamChunk = {
            "payload": compressed,
            "uncompressed_bytes": raw_size,
            "checksum": checksum,
            "point_count": stop - start,
            "start_elapsed_us": elapsed[start],
            "end_elapsed_us": elapsed[stop - 1],
        }
        chunks.append(chunk)
        checksums.append(checksum)

    provenance = {"association": "exact_workout", "provider": "strava", "source_name": "Strava"}
    return chunks, stream_family_hash(metric, f"strava:{metric}", len(elapsed), checksums, provenance)


def _prepare_streams(
    streams: dict[str, Any], fetched_at: datetime
) -> tuple[list[PreparedStream], PreparedRoute | None]:
    """Convert only time-aligned scalar arrays and lat/lng into canonical rows."""
    elapsed = _timestamps(streams)
    if elapsed is None:
        return [], None
    prepared: list[PreparedStream] = []
    for upstream_key, (metric, unit) in STREAMS.items():
        source_values = _stream_payload(streams, upstream_key)
        if source_values is None or not source_values:
            continue
        if len(source_values) != len(elapsed):
            # Never align by index across different stream clocks.
            continue

        kept_elapsed: list[int] = []
        values: list[float] = []
        valid: list[bool] = []
        for offset, raw in zip(elapsed, source_values):
            number = _finite_number(raw)
            is_valid = number is not None and (metric not in NONNEGATIVE_METRICS or number >= 0)
            valid.append(is_valid)
            if is_valid:
                kept_elapsed.append(offset)
                values.append(number)  # type: ignore[arg-type]
        if not values:
            continue
        gaps = _gaps(elapsed, valid)
        chunks, content_hash = _chunks_for_stream(metric, kept_elapsed, values, gaps)
        item: PreparedStream = {
            "metric": metric,
            "upstream_key": upstream_key,
            "unit": unit,
            "elapsed": kept_elapsed,
            "values": values,
            "gaps": gaps,
            "chunks": chunks,
            "content_hash": content_hash,
            "availability": "partial" if len(values) != len(source_values) else "available",
            "fetched_at": fetched_at,
        }
        prepared.append(item)

    return prepared, _prepare_route(streams, elapsed, fetched_at)


def _prepare_route(streams: dict[str, Any], elapsed: list[int], fetched_at: datetime) -> PreparedRoute | None:
    coordinates = _stream_payload(streams, "latlng")
    if not coordinates or len(coordinates) != len(elapsed):
        return None
    altitude = _stream_payload(streams, "altitude")
    speed = _stream_payload(streams, "velocity_smooth")
    segments: list[list[RoutePoint]] = []
    segment: list[RoutePoint] = []
    had_invalid = False
    for index, coordinate in enumerate(coordinates):
        if not isinstance(coordinate, (list, tuple)) or len(coordinate) != 2:
            had_invalid = True
            if segment:
                segments.append(segment)
                segment = []
            continue
        lat = _finite_number(coordinate[0])
        lng = _finite_number(coordinate[1])
        if lat is None or lng is None or not (-90 <= lat <= 90 and -180 <= lng <= 180):
            had_invalid = True
            if segment:
                segments.append(segment)
                segment = []
            continue
        point: RoutePoint = {
            "elapsed_us": elapsed[index],
            "lat": lat,
            "lng": lng,
            "altitude": _finite_number(altitude[index])
            if altitude is not None and len(altitude) == len(elapsed)
            else None,
            "speed": _finite_number(speed[index]) if speed is not None and len(speed) == len(elapsed) else None,
        }
        segment.append(point)
    if segment:
        segments.append(segment)
    segments = [part for part in segments if part]
    if len(segments) > MAX_ROUTE_PARTS:
        # A corrupt provider series should not create an unbounded fan-out.
        return None
    if not segments:
        return None

    parts: list[RoutePart] = []
    part_hashes: dict[int, str] = {}
    total_points = 0
    for part_index, points in enumerate(segments):
        part_chunks: list[RouteChunk] = []
        checksums: list[str] = []
        for start in range(0, len(points), MAX_CHUNK_POINTS):
            chunk_points = points[start : start + MAX_CHUNK_POINTS]
            payload: RouteCanonicalChunk = {
                "schema_version": SCHEMA_VERSION,
                "part_index": part_index,
                "elapsed_us": [point["elapsed_us"] for point in chunk_points],
                "lat": [point["lat"] for point in chunk_points],
                "lng": [point["lng"] for point in chunk_points],
                "altitude": [point["altitude"] for point in chunk_points],
                "speed": [point["speed"] for point in chunk_points],
            }
            compressed, raw_size, checksum = _gzip_payload(payload)
            chunk: RouteChunk = {
                "payload": compressed,
                "uncompressed_bytes": raw_size,
                "checksum": checksum,
                "point_count": len(chunk_points),
                "start_elapsed_us": chunk_points[0]["elapsed_us"],
                "end_elapsed_us": chunk_points[-1]["elapsed_us"],
            }
            part_chunks.append(chunk)
            checksums.append(checksum)
        part_hash = route_part_hash(part_index, len(points), checksums)
        part_hashes[part_index] = part_hash
        part: RoutePart = {"points": points, "chunks": part_chunks, "content_hash": part_hash}
        parts.append(part)
        total_points += len(points)

    all_points = [point for part in segments for point in part]
    bounds: RouteBoundsPayload = {
        "min_lat": min(point["lat"] for point in all_points),
        "max_lat": max(point["lat"] for point in all_points),
        "min_lng": min(point["lng"] for point in all_points),
        "max_lng": max(point["lng"] for point in all_points),
    }
    route: PreparedRoute = {
        "parts": parts,
        "part_hashes": part_hashes,
        "point_count": total_points,
        "content_hash": route_family_hash(total_points, part_hashes),
        "availability": "partial" if had_invalid else "available",
        "gap_count": max(0, len(parts) - 1),
        "bounds": bounds,
        "fetched_at": fetched_at,
    }
    return route


def _write_stream(
    db: DbSession,
    repository: WorkoutDetailGenerationRepository,
    generation_id: UUID,
    event_record: EventRecord,
    prepared: PreparedStream,
    refresh_id: str,
    connection_revision: str,
    expires_at: datetime,
    now: datetime,
) -> None:
    chunks = prepared["chunks"]
    elapsed = prepared["elapsed"]
    manifest = WorkoutStreamManifest(
        id=uuid4(),
        generation_id=generation_id,
        metric=prepared["metric"],
        source_key=f"strava:{prepared['metric']}",
        canonical_unit=prepared["unit"],
        source_type_identifier=f"org.strava.stream.{prepared['upstream_key']}",
        axis="point",
        availability=prepared["availability"],
        sample_count=len(elapsed),
        min_timestamp=event_record.start_datetime + timedelta(microseconds=elapsed[0]),
        max_timestamp=event_record.start_datetime + timedelta(microseconds=elapsed[-1]),
        min_elapsed_us=elapsed[0],
        max_elapsed_us=elapsed[-1],
        coverage={"observed_from_elapsed_us": elapsed[0], "observed_through_elapsed_us": elapsed[-1]},
        gaps=prepared["gaps"] or None,
        provenance={"association": "exact_workout", "provider": "strava", "source_name": "Strava"},
        source_provider="strava",
        source_fetched_at=prepared["fetched_at"],
        source_expires_at=expires_at,
        source_refresh_id=refresh_id,
        source_connection_revision=connection_revision,
        content_hash=prepared["content_hash"],
        schema_version=SCHEMA_VERSION,
        observed_at=None,
        received_at=prepared["fetched_at"],
    )
    repository.add_all(db, [manifest])
    chunk_rows = []
    for chunk_index, chunk in enumerate(chunks):
        chunk_rows.append(
            WorkoutStreamChunk(
                id=uuid4(),
                stream_manifest_id=manifest.id,
                chunk_index=chunk_index,
                point_count=chunk["point_count"],
                start_elapsed_us=chunk["start_elapsed_us"],
                end_elapsed_us=chunk["end_elapsed_us"],
                payload=chunk["payload"],
                uncompressed_bytes=chunk["uncompressed_bytes"],
                checksum=chunk["checksum"],
            )
        )
    repository.add_all(db, chunk_rows)


def _write_route(
    db: DbSession,
    repository: WorkoutDetailGenerationRepository,
    generation_id: UUID,
    route: PreparedRoute,
    refresh_id: str,
    connection_revision: str,
    expires_at: datetime,
) -> None:
    manifest = WorkoutRouteManifest(
        id=uuid4(),
        generation_id=generation_id,
        availability=route["availability"],
        part_count=len(route["parts"]),
        point_count=route["point_count"],
        bounds=route["bounds"],
        gap_count=route["gap_count"],
        content_hash=route["content_hash"],
        schema_version=SCHEMA_VERSION,
        source_provider="strava",
        source_fetched_at=route["fetched_at"],
        source_expires_at=expires_at,
        source_refresh_id=refresh_id,
        source_connection_revision=connection_revision,
        observed_at=None,
        received_at=route["fetched_at"],
    )
    repository.add_all(db, [manifest])
    part_rows = [
        WorkoutRoutePart(
            id=uuid4(),
            route_manifest_id=manifest.id,
            part_index=index,
            source_route_uuid=None,
            point_count=len(part["points"]),
            content_hash=part["content_hash"],
        )
        for index, part in enumerate(route["parts"])
    ]
    repository.add_all(db, part_rows)
    chunk_rows = []
    for part, part_row in zip(route["parts"], part_rows):
        for chunk_index, chunk in enumerate(part["chunks"]):
            chunk_rows.append(
                WorkoutRouteChunk(
                    id=uuid4(),
                    route_part_id=part_row.id,
                    chunk_index=chunk_index,
                    point_count=chunk["point_count"],
                    start_elapsed_us=chunk["start_elapsed_us"],
                    end_elapsed_us=chunk["end_elapsed_us"],
                    payload=chunk["payload"],
                    uncompressed_bytes=chunk["uncompressed_bytes"],
                    checksum=chunk["checksum"],
                )
            )
    repository.add_all(db, chunk_rows)


def _copy_streams(
    db: DbSession,
    repository: WorkoutDetailGenerationRepository,
    source_generation_id: UUID,
    target_generation_id: UUID,
    *,
    replace_strava: bool,
    now: datetime,
) -> list[WorkoutStreamManifest]:
    copied: list[WorkoutStreamManifest] = []
    for source in repository.stream_manifests(db, source_generation_id):
        if source.source_expires_at is not None and source.source_expires_at <= now:
            continue
        if replace_strava and source.source_provider == "strava":
            continue
        manifest = WorkoutStreamManifest(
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
            source_provider=source.source_provider,
            source_fetched_at=source.source_fetched_at,
            source_expires_at=source.source_expires_at,
            source_refresh_id=source.source_refresh_id,
            source_connection_revision=source.source_connection_revision,
            content_hash=source.content_hash,
            schema_version=source.schema_version,
            observed_at=source.observed_at,
            received_at=source.received_at,
        )
        repository.add_all(db, [manifest])
        repository.add_all(
            db,
            [
                WorkoutStreamChunk(
                    id=uuid4(),
                    stream_manifest_id=manifest.id,
                    chunk_index=chunk.chunk_index,
                    point_count=chunk.point_count,
                    start_elapsed_us=chunk.start_elapsed_us,
                    end_elapsed_us=chunk.end_elapsed_us,
                    payload=chunk.payload,
                    uncompressed_bytes=chunk.uncompressed_bytes,
                    checksum=chunk.checksum,
                )
                for chunk in repository.stream_chunks(db, source.id)
            ],
        )
        copied.append(manifest)
    return copied


def _copy_route(
    db: DbSession,
    repository: WorkoutDetailGenerationRepository,
    source_generation_id: UUID,
    target_generation_id: UUID,
    *,
    replace_strava: bool,
    now: datetime,
) -> WorkoutRouteManifest | None:
    source = repository.route_manifest(db, source_generation_id)
    if source is None or (source.source_expires_at is not None and source.source_expires_at <= now):
        return None
    if replace_strava and source.source_provider == "strava":
        return None
    manifest = WorkoutRouteManifest(
        id=uuid4(),
        generation_id=target_generation_id,
        availability=source.availability,
        part_count=source.part_count,
        point_count=source.point_count,
        bounds=source.bounds,
        gap_count=source.gap_count,
        content_hash=source.content_hash,
        schema_version=source.schema_version,
        source_provider=source.source_provider,
        source_fetched_at=source.source_fetched_at,
        source_expires_at=source.source_expires_at,
        source_refresh_id=source.source_refresh_id,
        source_connection_revision=source.source_connection_revision,
        observed_at=source.observed_at,
        received_at=source.received_at,
    )
    repository.add_all(db, [manifest])
    source_parts = repository.route_parts(db, source.id)
    parts = [
        WorkoutRoutePart(
            id=uuid4(),
            route_manifest_id=manifest.id,
            part_index=part.part_index,
            source_route_uuid=part.source_route_uuid,
            point_count=part.point_count,
            content_hash=part.content_hash,
        )
        for part in source_parts
    ]
    repository.add_all(db, parts)
    chunks = []
    for old_part, new_part in zip(source_parts, parts):
        chunks.extend(
            WorkoutRouteChunk(
                id=uuid4(),
                route_part_id=new_part.id,
                chunk_index=chunk.chunk_index,
                point_count=chunk.point_count,
                start_elapsed_us=chunk.start_elapsed_us,
                end_elapsed_us=chunk.end_elapsed_us,
                payload=chunk.payload,
                uncompressed_bytes=chunk.uncompressed_bytes,
                checksum=chunk.checksum,
            )
            for chunk in repository.route_chunks(db, old_part.id)
        )
    repository.add_all(db, chunks)
    return manifest


def _copy_structure(
    db: DbSession,
    repository: WorkoutDetailGenerationRepository,
    source_generation_id: UUID,
    target_generation_id: UUID,
) -> tuple[list[WorkoutEventEntry], list[WorkoutActivityEntry]]:
    events = repository.event_entries(db, source_generation_id)
    activities = repository.activity_entries(db, source_generation_id)
    copied_events = [
        WorkoutEventEntry(
            id=uuid4(),
            generation_id=target_generation_id,
            event_index=row.event_index,
            event_type=row.event_type,
            start_timestamp=row.start_timestamp,
            end_timestamp=row.end_timestamp,
            start_elapsed_us=row.start_elapsed_us,
            end_elapsed_us=row.end_elapsed_us,
            source_metadata=row.source_metadata,
            content_id=row.content_id,
        )
        for row in events
    ]
    copied_activities = [
        WorkoutActivityEntry(
            id=uuid4(),
            generation_id=target_generation_id,
            position=row.position,
            activity_uuid=row.activity_uuid,
            activity_type=row.activity_type,
            start_timestamp=row.start_timestamp,
            end_timestamp=row.end_timestamp,
            start_elapsed_us=row.start_elapsed_us,
            end_elapsed_us=row.end_elapsed_us,
            statistics=row.statistics,
            configuration=row.configuration,
            content_hash=row.content_hash,
        )
        for row in activities
    ]
    repository.add_all(db, copied_events + copied_activities)
    return copied_events, copied_activities


def publish_strava_refresh_generation(
    db: DbSession,
    repository: WorkoutDetailGenerationRepository,
    event_record: EventRecord,
    *,
    user_id: UUID,
    refresh_id: str,
    connection_revision: str,
    detail_content_hash: str | None,
    streams_payload: dict[str, Any] | None,
    streams_fetched_at: datetime | None,
    streams_expires_at: datetime | None,
    streams_replaced: bool,
    now: datetime,
) -> WorkoutDetailGeneration:
    """Atomically publish one accepted Strava refresh and its family copies.

    The caller already holds the workout row lock and updates its durable
    receipt/outbox in this same transaction. ``streams_replaced`` means a
    successful upstream stream response, even when empty; failed/unavailable
    responses preserve only still-live prior Strava stream families.
    """
    previous = repository.published(db, event_record.id)
    prepared_streams: list[PreparedStream] = []
    prepared_route: PreparedRoute | None = None
    streams_hash: str | None = None
    # Families are hashed into the root before they are written, so prepare them only when
    # they can be written: a Strava manifest without an expiry is refused by the database.
    if (
        streams_replaced
        and streams_payload is not None
        and streams_fetched_at is not None
        and streams_expires_at is not None
    ):
        prepared_streams, prepared_route = _prepare_streams(streams_payload, streams_fetched_at)
        streams_hash = payload_hash(streams_payload)

    previous_streams: list[WorkoutStreamManifest] = []
    previous_route: WorkoutRouteManifest | None = None
    previous_events: list[WorkoutEventEntry] = []
    previous_activities: list[WorkoutActivityEntry] = []
    previous_stream_hashes: dict[str, str] = {}
    if previous is not None:
        previous_streams = [
            manifest
            for manifest in repository.stream_manifests(db, previous.id)
            if (manifest.source_expires_at is None or manifest.source_expires_at > now)
            and not (streams_replaced and manifest.source_provider == "strava")
        ]
        previous_route = repository.route_manifest(db, previous.id)
        if previous_route is not None and (
            (previous_route.source_expires_at is not None and previous_route.source_expires_at <= now)
            or (streams_replaced and previous_route.source_provider == "strava")
        ):
            previous_route = None
        previous_events = repository.event_entries(db, previous.id)
        previous_activities = repository.activity_entries(db, previous.id)
        previous_stream_hashes = {
            f"stream:{manifest.metric}:{manifest.source_key}": manifest.content_hash for manifest in previous_streams
        }

    family_hashes = dict(previous_stream_hashes)
    if previous_route is not None:
        family_hashes["route"] = previous_route.content_hash
    if previous_events:
        family_hashes["events"] = events_family_hash(row.content_id for row in previous_events)
    if previous_activities:
        family_hashes["activities"] = activities_family_hash(row.content_hash for row in previous_activities)
    if detail_content_hash is not None:
        family_hashes["strava_detail"] = detail_content_hash
    if streams_hash is not None:
        family_hashes["strava_streams"] = streams_hash
    family_hashes.update(
        {f"stream:{item['metric']}:{'strava:' + item['metric']}": item["content_hash"] for item in prepared_streams}
    )
    if prepared_route is not None:
        family_hashes["route"] = prepared_route["content_hash"]

    generation = repository.add(
        db,
        WorkoutDetailGeneration(
            id=uuid4(),
            event_record_id=event_record.id,
            generation_number=repository.next_generation_number(db, event_record.id),
            root_content_hash=root_hash(family_hashes),
            schema_version=SCHEMA_VERSION,
            source_sync_version=None,
            is_published=False,
            published_at=None,
        ),
    )

    if previous is not None:
        _copy_streams(db, repository, previous.id, generation.id, replace_strava=streams_replaced, now=now)
        _copy_route(db, repository, previous.id, generation.id, replace_strava=streams_replaced, now=now)
        _copy_structure(db, repository, previous.id, generation.id)

    if streams_expires_at is not None:
        for item in prepared_streams:
            _write_stream(
                db,
                repository,
                generation.id,
                event_record,
                item,
                refresh_id,
                connection_revision,
                streams_expires_at,
                now,
            )
    if prepared_route is not None and streams_expires_at is not None:
        _write_route(
            db,
            repository,
            generation.id,
            prepared_route,
            refresh_id,
            connection_revision,
            streams_expires_at,
        )

    repository.demote_published(db, event_record.id, exclude_id=generation.id)
    repository.promote(db, generation, now)
    return generation


__all__ = ["payload_hash", "publish_strava_refresh_generation"]
