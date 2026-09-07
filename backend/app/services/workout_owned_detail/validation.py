"""Completion-time validation of a staged workout-detail upload.

Nothing is published until every declared chunk has arrived, every checksum
matches its body, every count adds up and every family hash recomputes to what
the manifest promised. A family that fails any of those is rejected with a typed
reason rather than repaired: a clamped coordinate or an interpolated teleport
would look like real data forever after.

Failure details are deliberately structural - family, index, counts. Coordinates
and sample values never leave this module, so a rejection can be logged and
stored without leaking the health data that caused it.
"""

import json
from dataclasses import dataclass, field
from typing import Any

from pydantic import ValidationError

from app.models import WorkoutDetailStagedChunk
from app.schemas.workout_owned_detail import (
    BOUNDARY_TOLERANCE_US,
    STORAGE_FAMILY_ROUTE,
    STORAGE_FAMILY_STREAM,
    STREAM_FAMILIES,
    FailureReason,
    MissingChunk,
    RouteChunkPayload,
    RouteFamilyBlock,
    RoutePartDescriptor,
    StreamChunkPayload,
    StreamFamilyBlock,
    UploadManifest,
)
from app.services.workout_owned_detail.hashing import (
    activities_family_hash,
    events_family_hash,
    route_family_hash,
    route_part_hash,
    stream_family_hash,
)
from app.services.workout_owned_detail.transport import ChunkTransportError, decode_and_verify


def storage_key(wire_family: str) -> tuple[str, str]:
    """Map a wire family name onto the (family, metric) pair used in storage.

    "heart_rate" is a family on the wire and a metric in storage. Keeping the
    stream family generic means a second metric needs no new table, no new
    column and no migration - only a new entry in ``STREAM_FAMILIES``.
    """
    if wire_family == STORAGE_FAMILY_ROUTE:
        return STORAGE_FAMILY_ROUTE, ""
    metric, _unit = STREAM_FAMILIES[wire_family]
    return STORAGE_FAMILY_STREAM, metric


@dataclass(frozen=True)
class ValidationFailure:
    """A typed rejection. ``detail`` never contains a coordinate or a value."""

    reason: FailureReason
    detail: str
    missing: list[MissingChunk] = field(default_factory=list)


@dataclass(frozen=True)
class DecodedStreamChunk:
    chunk_index: int
    checksum: str
    payload: bytes
    uncompressed_bytes: int
    parsed: StreamChunkPayload


@dataclass(frozen=True)
class DecodedRouteChunk:
    chunk_index: int
    part_index: int
    checksum: str
    payload: bytes
    uncompressed_bytes: int
    parsed: RouteChunkPayload


@dataclass
class ValidatedRoutePart:
    descriptor: RoutePartDescriptor
    chunks: list[DecodedRouteChunk]
    content_hash: str


@dataclass
class ValidatedRouteFamily:
    block: RouteFamilyBlock
    parts: list[ValidatedRoutePart]
    content_hash: str


@dataclass
class ValidatedStreamFamily:
    metric: str
    block: StreamFamilyBlock
    chunks: list[DecodedStreamChunk]
    content_hash: str


@dataclass
class ValidatedUpload:
    """Everything the publisher needs, already proven consistent."""

    route: ValidatedRouteFamily | None = None
    streams: list[ValidatedStreamFamily] = field(default_factory=list)
    family_hashes: dict[str, str] = field(default_factory=dict)


def authoritative_chunked_families(manifest: UploadManifest) -> dict[str, int]:
    """Wire family name -> declared chunk count, for families that carry data.

    A family reporting ``pending_enrichment`` or
    ``not_available_or_not_authorized`` declares no chunks and is not waited on:
    the device is saying it could not read that family, not that the family is
    empty.
    """
    expected: dict[str, int] = {}
    if manifest.families.route is not None and manifest.families.route.is_authoritative:
        expected[STORAGE_FAMILY_ROUTE] = manifest.families.route.chunk_count
    if manifest.families.heart_rate is not None and manifest.families.heart_rate.is_authoritative:
        expected["heart_rate"] = manifest.families.heart_rate.chunk_count
    return expected


def missing_chunks(manifest: UploadManifest, staged: list[WorkoutDetailStagedChunk]) -> list[MissingChunk]:
    """Which promised chunks have not been staged yet, in family/index order."""
    arrived: set[tuple[str, str, int]] = {(row.family, row.metric, row.chunk_index) for row in staged}

    outstanding: list[MissingChunk] = []
    for wire_family, chunk_count in authoritative_chunked_families(manifest).items():
        family, metric = storage_key(wire_family)
        for index in range(chunk_count):
            if (family, metric, index) not in arrived:
                outstanding.append(MissingChunk(family=wire_family, chunk_index=index))
    return outstanding


def validate_completion(
    manifest: UploadManifest,
    staged: list[WorkoutDetailStagedChunk],
) -> ValidatedUpload | ValidationFailure:
    """Prove the staged upload is exactly what the manifest declared."""
    outstanding = missing_chunks(manifest, staged)
    if outstanding:
        return ValidationFailure(
            reason=FailureReason.MISSING_CHUNKS,
            detail=f"{len(outstanding)} declared chunk(s) have not been staged",
            missing=outstanding,
        )

    expected = authoritative_chunked_families(manifest)
    for row in staged:
        wire_family = _wire_family_for(row)
        if wire_family is None or wire_family not in expected:
            return ValidationFailure(
                FailureReason.CHUNK_COUNT_MISMATCH,
                "a staged chunk belongs to a family this manifest does not declare",
            )
        if row.chunk_index >= expected[wire_family]:
            return ValidationFailure(
                FailureReason.CHUNK_COUNT_MISMATCH,
                f"family={wire_family} staged chunk_index exceeds the declared chunk_count",
            )

    validated = ValidatedUpload()
    duration_us = manifest.identity.duration_us

    route_block = manifest.families.route
    if route_block is not None and route_block.is_authoritative:
        route_result = _validate_route(route_block, staged, duration_us)
        if isinstance(route_result, ValidationFailure):
            return route_result
        validated.route = route_result
        validated.family_hashes[STORAGE_FAMILY_ROUTE] = route_result.content_hash

    stream_block = manifest.families.heart_rate
    if stream_block is not None and stream_block.is_authoritative:
        stream_result = _validate_stream("heart_rate", stream_block, staged, duration_us)
        if isinstance(stream_result, ValidationFailure):
            return stream_result
        validated.streams.append(stream_result)
        validated.family_hashes["heart_rate"] = stream_result.content_hash

    if manifest.families.events is not None:
        computed = events_family_hash(entry.content_id for entry in manifest.families.events.entries)
        if computed != manifest.families.events.content_hash:
            return ValidationFailure(FailureReason.FAMILY_HASH_MISMATCH, "family=events declared hash does not match")
        validated.family_hashes["events"] = computed

    if manifest.families.activities is not None:
        computed = activities_family_hash(entry.content_hash for entry in manifest.families.activities.entries)
        if computed != manifest.families.activities.content_hash:
            return ValidationFailure(
                FailureReason.FAMILY_HASH_MISMATCH, "family=activities declared hash does not match"
            )
        validated.family_hashes["activities"] = computed

    return validated


def _wire_family_for(row: WorkoutDetailStagedChunk) -> str | None:
    if row.family == STORAGE_FAMILY_ROUTE:
        return STORAGE_FAMILY_ROUTE
    if row.family == STORAGE_FAMILY_STREAM:
        return row.metric if row.metric in STREAM_FAMILIES else None
    return None


def _decode(row: WorkoutDetailStagedChunk) -> bytes | ValidationFailure:
    """Re-verify the stored payload. Cheap insurance against storage corruption."""
    try:
        decoded = decode_and_verify(bytes(row.payload), row.checksum, row.uncompressed_bytes)
    except ChunkTransportError as error:
        return ValidationFailure(error.reason, f"chunk_index={row.chunk_index} failed transport verification")
    return decoded.raw


def _parse(raw: bytes, model: type[Any], chunk_index: int) -> Any | ValidationFailure:
    """Parse a chunk body without letting its values into the error message."""
    try:
        return model.model_validate(json.loads(raw))
    except json.JSONDecodeError:
        return ValidationFailure(FailureReason.INVALID_CHUNK_PAYLOAD, f"chunk_index={chunk_index} is not valid JSON")
    except ValidationError as error:
        # Pydantic's own message quotes the offending value, which for a route
        # is a coordinate, so nothing from it is propagated. The chunk models
        # lead each message with a failure-reason code precisely so the reason
        # survives without the value.
        reason = _reason_from_errors(error)
        fields = sorted({str(item["loc"][0]) for item in error.errors() if item.get("loc")})
        located = f" on field(s): {', '.join(fields)}" if fields else ""
        return ValidationFailure(reason, f"chunk_index={chunk_index} rejected{located}")


def _reason_from_errors(error: ValidationError) -> FailureReason:
    """Read the reason code the payload validators embed in their messages.

    A model-level validator reports no field location, so mapping on field names
    alone would collapse every structural rejection into one generic reason and
    the device would lose the signal it branches on.
    """
    messages = " ".join(str(item.get("msg", "")) for item in error.errors())
    for reason in (
        FailureReason.VALUE_OUT_OF_RANGE,
        FailureReason.NON_MONOTONIC_ORDERING,
        FailureReason.BOUNDARY_OUT_OF_RANGE,
    ):
        if reason.value in messages:
            return reason

    fields = {str(item["loc"][0]) for item in error.errors() if item.get("loc")}
    if fields & {"lat", "lng", "value", "altitude", "speed", "course", "h_acc", "v_acc"}:
        return FailureReason.VALUE_OUT_OF_RANGE
    return FailureReason.INVALID_CHUNK_PAYLOAD


def _elapsed_in_range(values: list[int], duration_us: int) -> bool:
    """A sample may sit slightly outside the declared window, but not wildly."""
    return all(-BOUNDARY_TOLERANCE_US <= value <= duration_us + BOUNDARY_TOLERANCE_US for value in values)


def _validate_stream(
    wire_family: str,
    block: StreamFamilyBlock,
    staged: list[WorkoutDetailStagedChunk],
    duration_us: int,
) -> ValidatedStreamFamily | ValidationFailure:
    family, metric = storage_key(wire_family)
    rows = sorted(
        (row for row in staged if row.family == family and row.metric == metric),
        key=lambda row: row.chunk_index,
    )

    decoded: list[DecodedStreamChunk] = []
    for row in rows:
        raw = _decode(row)
        if isinstance(raw, ValidationFailure):
            return raw
        parsed = _parse(raw, StreamChunkPayload, row.chunk_index)
        if isinstance(parsed, ValidationFailure):
            return parsed
        if parsed.metric != metric:
            return ValidationFailure(
                FailureReason.INVALID_CHUNK_PAYLOAD,
                f"family={wire_family} chunk_index={row.chunk_index} declares a different metric",
            )
        if block.axis == "interval" and parsed.end_elapsed_us is None:
            return ValidationFailure(
                FailureReason.INVALID_CHUNK_PAYLOAD,
                f"family={wire_family} declares an interval axis but chunk_index={row.chunk_index} has no ends",
            )
        if not _elapsed_in_range(parsed.elapsed_us, duration_us):
            return ValidationFailure(
                FailureReason.BOUNDARY_OUT_OF_RANGE,
                f"family={wire_family} chunk_index={row.chunk_index} has offsets outside the workout plus tolerance",
            )
        decoded.append(
            DecodedStreamChunk(
                chunk_index=row.chunk_index,
                checksum=row.checksum,
                payload=bytes(row.payload),
                uncompressed_bytes=row.uncompressed_bytes,
                parsed=parsed,
            )
        )

    # Ordering has to hold across the chunk boundary too, or two chunks could
    # each be internally sorted while the series as a whole runs backwards.
    for previous, current in zip(decoded, decoded[1:]):
        tail = (previous.parsed.elapsed_us[-1], previous.parsed.ordinal[-1])
        head = (current.parsed.elapsed_us[0], current.parsed.ordinal[0])
        if head <= tail:
            return ValidationFailure(
                FailureReason.NON_MONOTONIC_ORDERING,
                f"family={wire_family} chunk_index={current.chunk_index} does not continue the previous chunk",
            )

    point_count = sum(chunk.parsed.point_count for chunk in decoded)
    if point_count != block.point_count:
        return ValidationFailure(
            FailureReason.POINT_COUNT_MISMATCH,
            f"family={wire_family} declared {block.point_count} points, staged {point_count}",
        )

    byte_count = sum(chunk.uncompressed_bytes for chunk in decoded)
    if byte_count != block.uncompressed_bytes:
        return ValidationFailure(
            FailureReason.BYTE_COUNT_MISMATCH,
            f"family={wire_family} declared {block.uncompressed_bytes} bytes, staged {byte_count}",
        )

    if block.coverage is not None and decoded:
        observed_from = decoded[0].parsed.elapsed_us[0]
        observed_through = decoded[-1].parsed.elapsed_us[-1]
        if (
            block.coverage.observed_from_elapsed_us > observed_from
            or block.coverage.observed_through_elapsed_us < observed_through
        ):
            return ValidationFailure(
                FailureReason.BOUNDARY_OUT_OF_RANGE,
                f"family={wire_family} declared coverage does not contain the staged points",
            )

    content_hash = stream_family_hash(
        metric,
        block.source_key,
        point_count,
        [c.checksum for c in decoded],
        block.provenance.model_dump() if block.provenance is not None else None,
    )
    if content_hash != block.content_hash:
        return ValidationFailure(
            FailureReason.FAMILY_HASH_MISMATCH,
            f"family={wire_family} declared hash does not match the staged chunks",
        )

    return ValidatedStreamFamily(metric=metric, block=block, chunks=decoded, content_hash=content_hash)


def _validate_route(
    block: RouteFamilyBlock,
    staged: list[WorkoutDetailStagedChunk],
    duration_us: int,
) -> ValidatedRouteFamily | ValidationFailure:
    rows = sorted(
        (row for row in staged if row.family == STORAGE_FAMILY_ROUTE),
        key=lambda row: row.chunk_index,
    )

    decoded: list[DecodedRouteChunk] = []
    for row in rows:
        raw = _decode(row)
        if isinstance(raw, ValidationFailure):
            return raw
        parsed = _parse(raw, RouteChunkPayload, row.chunk_index)
        if isinstance(parsed, ValidationFailure):
            return parsed
        if parsed.part_index != row.part_index:
            return ValidationFailure(
                FailureReason.INVALID_CHUNK_PAYLOAD,
                f"family=route chunk_index={row.chunk_index} part_index disagrees with its upload path",
            )
        if not _elapsed_in_range(parsed.elapsed_us, duration_us):
            return ValidationFailure(
                FailureReason.BOUNDARY_OUT_OF_RANGE,
                f"family=route chunk_index={row.chunk_index} has offsets outside the workout plus tolerance",
            )
        decoded.append(
            DecodedRouteChunk(
                chunk_index=row.chunk_index,
                part_index=row.part_index,
                checksum=row.checksum,
                payload=bytes(row.payload),
                uncompressed_bytes=row.uncompressed_bytes,
                parsed=parsed,
            )
        )

    declared_parts = {part.part_index: part for part in block.parts}
    staged_parts = {chunk.part_index for chunk in decoded}
    if staged_parts - set(declared_parts):
        return ValidationFailure(
            FailureReason.CHUNK_COUNT_MISMATCH, "family=route staged a chunk for an undeclared part"
        )
    if set(declared_parts) - staged_parts:
        return ValidationFailure(FailureReason.MISSING_CHUNKS, "family=route declared a part with no staged chunk")

    parts: list[ValidatedRoutePart] = []
    part_hashes: dict[int, str] = {}
    for part_index in sorted(declared_parts):
        descriptor = declared_parts[part_index]
        chunks = [chunk for chunk in decoded if chunk.part_index == part_index]

        for previous, current in zip(chunks, chunks[1:]):
            if current.parsed.elapsed_us[0] < previous.parsed.elapsed_us[-1]:
                return ValidationFailure(
                    FailureReason.NON_MONOTONIC_ORDERING,
                    f"family=route part_index={part_index} chunks are not in time order",
                )

        part_points = sum(chunk.parsed.point_count for chunk in chunks)
        if part_points != descriptor.point_count:
            return ValidationFailure(
                FailureReason.POINT_COUNT_MISMATCH,
                f"family=route part_index={part_index} declared {descriptor.point_count} points, staged {part_points}",
            )

        computed = route_part_hash(part_index, part_points, [chunk.checksum for chunk in chunks])
        if computed != descriptor.content_hash:
            return ValidationFailure(
                FailureReason.ROUTE_PART_HASH_MISMATCH,
                f"family=route part_index={part_index} declared hash does not match the staged chunks",
            )

        part_hashes[part_index] = computed
        parts.append(ValidatedRoutePart(descriptor=descriptor, chunks=chunks, content_hash=computed))

    point_count = sum(chunk.parsed.point_count for chunk in decoded)
    if point_count != block.point_count:
        return ValidationFailure(
            FailureReason.POINT_COUNT_MISMATCH,
            f"family=route declared {block.point_count} points, staged {point_count}",
        )

    byte_count = sum(chunk.uncompressed_bytes for chunk in decoded)
    if byte_count != block.uncompressed_bytes:
        return ValidationFailure(
            FailureReason.BYTE_COUNT_MISMATCH,
            f"family=route declared {block.uncompressed_bytes} bytes, staged {byte_count}",
        )

    content_hash = route_family_hash(point_count, part_hashes)
    if content_hash != block.content_hash:
        return ValidationFailure(
            FailureReason.FAMILY_HASH_MISMATCH, "family=route declared hash does not match the staged parts"
        )

    return ValidatedRouteFamily(block=block, parts=parts, content_hash=content_hash)
