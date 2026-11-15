"""Request builders for the workout-owned detail upload contract.

The device and the server agree on the content-hash recipes, so these builders
compute family hashes with the same functions the server verifies against. That
would be tautological on its own, which is why the suite also asserts explicit
mismatch cases: a hand-corrupted hash, checksum or count must be rejected, which
proves the checks actually run.
"""

import gzip
import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from app.services.workout_owned_detail.hashing import (
    activities_family_hash,
    events_family_hash,
    route_family_hash,
    route_part_hash,
    stream_family_hash,
)

WORKOUT_START = datetime(2026, 8, 16, 9, 0, tzinfo=timezone(timedelta(hours=-4)))
WORKOUT_END = WORKOUT_START + timedelta(minutes=30)
SOURCE_KEY = "synthetic-watch"
BUNDLE_ID = "com.example.recorder"


@dataclass
class StagedChunk:
    """One ready-to-send chunk plus the metadata its family block must declare."""

    family: str
    chunk_index: int
    part_index: int | None
    body: bytes
    checksum: str
    uncompressed_bytes: int
    point_count: int


def _encode(payload: dict[str, Any]) -> tuple[bytes, str, int]:
    raw = json.dumps(payload).encode()
    return gzip.compress(raw), hashlib.sha256(raw).hexdigest(), len(raw)


def heart_rate_chunk(
    chunk_index: int,
    points: list[tuple[int, float, int]],
    ends: list[int | None] | None = None,
) -> StagedChunk:
    """points: (elapsed_us, value, ordinal).

    ``ends`` adds the interval channel. Omitting it keeps the point axis, which
    is what a plain heart-rate sample is; an interval sample carries the end its
    source reported rather than one invented per point.
    """
    payload: dict[str, Any] = {
        "schema_version": 1,
        "metric": "heart_rate",
        "elapsed_us": [p[0] for p in points],
        "value": [p[1] for p in points],
        "ordinal": [p[2] for p in points],
    }
    if ends is not None:
        payload["end_elapsed_us"] = ends
    body, checksum, size = _encode(payload)
    return StagedChunk("heart_rate", chunk_index, None, body, checksum, size, len(points))


def route_chunk(
    chunk_index: int,
    part_index: int,
    points: list[tuple[int, float, float]],
    *,
    altitude: list[float | None] | None = None,
) -> StagedChunk:
    """points: (elapsed_us, lat, lng)."""
    payload = {
        "schema_version": 1,
        "part_index": part_index,
        "elapsed_us": [p[0] for p in points],
        "lat": [p[1] for p in points],
        "lng": [p[2] for p in points],
    }
    if altitude is not None:
        payload["altitude"] = altitude
    body, checksum, size = _encode(payload)
    return StagedChunk("route", chunk_index, part_index, body, checksum, size, len(points))


def heart_rate_family(
    chunks: list[StagedChunk],
    source_key: str = SOURCE_KEY,
    axis: str = "point",
    gaps: list[dict[str, int]] | None = None,
    coverage: dict[str, int] | None = None,
) -> dict[str, Any]:
    points = sum(chunk.point_count for chunk in chunks)
    block: dict[str, Any] = {
        "content_hash": stream_family_hash("heart_rate", source_key, points, [c.checksum for c in chunks]),
        "chunk_count": len(chunks),
        "point_count": points,
        "uncompressed_bytes": sum(c.uncompressed_bytes for c in chunks),
        "availability": "available",
        "source_key": source_key,
        "unit": "count/min",
        "axis": axis,
        "source_type_identifier": "HKQuantityTypeIdentifierHeartRate",
    }
    if gaps is not None:
        block["gaps"] = gaps
    if coverage is not None:
        block["coverage"] = coverage
    return block


def unread_route_family(availability: str = "pending_enrichment") -> dict[str, Any]:
    """A route the device could not read yet.

    A non-authoritative block declares no chunks, no points and no parts - the
    device is reporting "I could not read this", not "this is empty" - so it
    never clears a published route.
    """
    return {
        "content_hash": route_family_hash(0, {}),
        "chunk_count": 0,
        "point_count": 0,
        "uncompressed_bytes": 0,
        "availability": availability,
        "gap_count": 0,
        "parts": [],
    }


def route_family(chunks: list[StagedChunk], gap_count: int = 0) -> dict[str, Any]:
    by_part: dict[int, list[StagedChunk]] = {}
    for chunk in sorted(chunks, key=lambda c: c.chunk_index):
        by_part.setdefault(chunk.part_index or 0, []).append(chunk)

    descriptors = []
    part_hashes: dict[int, str] = {}
    for part_index in sorted(by_part):
        part_chunks = by_part[part_index]
        points = sum(c.point_count for c in part_chunks)
        digest = route_part_hash(part_index, points, [c.checksum for c in part_chunks])
        part_hashes[part_index] = digest
        descriptors.append(
            {
                "part_index": part_index,
                "source_route_uuid": f"00000000-0000-4000-8000-0000000f{part_index:04d}",
                "point_count": points,
                "content_hash": digest,
            }
        )

    total_points = sum(c.point_count for c in chunks)
    return {
        "content_hash": route_family_hash(total_points, part_hashes),
        "chunk_count": len(chunks),
        "point_count": total_points,
        "uncompressed_bytes": sum(c.uncompressed_bytes for c in chunks),
        "availability": "available",
        "gap_count": gap_count,
        "bounds": {"min_lat": 37.33, "max_lat": 37.34, "min_lng": -122.04, "max_lng": -122.03},
        "parts": descriptors,
    }


def event_entry(
    index: int,
    event_type: str,
    start_us: int,
    end_us: int | None = None,
    content_id: str | None = None,
) -> dict[str, Any]:
    start = WORKOUT_START + timedelta(microseconds=start_us)
    end = WORKOUT_START + timedelta(microseconds=end_us) if end_us is not None else None
    return {
        "event_index": index,
        "event_type": event_type,
        "start_timestamp": start.isoformat(),
        "end_timestamp": end.isoformat() if end else None,
        "start_elapsed_us": start_us,
        "end_elapsed_us": end_us,
        "content_id": content_id or f"event-{index}",
        "source_metadata": None,
    }


def events_family(entries: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "content_hash": events_family_hash(entry["content_id"] for entry in entries),
        "entries": entries,
    }


def activity_entry(position: int, activity_type: str, start_us: int, end_us: int | None = None) -> dict[str, Any]:
    start = WORKOUT_START + timedelta(microseconds=start_us)
    end = WORKOUT_START + timedelta(microseconds=end_us) if end_us is not None else None
    return {
        "position": position,
        "activity_uuid": f"00000000-0000-4000-8000-0000000a{position:04d}",
        "activity_type": activity_type,
        "start_timestamp": start.isoformat(),
        "end_timestamp": end.isoformat() if end else None,
        "start_elapsed_us": start_us,
        "end_elapsed_us": end_us,
        "statistics": None,
        "configuration": None,
        "content_hash": hashlib.sha256(f"activity-{position}".encode()).hexdigest(),
    }


def activities_family(entries: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "content_hash": activities_family_hash(entry["content_hash"] for entry in entries),
        "entries": entries,
    }


def identity(
    workout_uuid: str | None = "00000000-0000-4000-8000-000000000001",
    sync_identifier: str | None = None,
    sync_version: int | None = None,
    start: datetime = WORKOUT_START,
    end: datetime = WORKOUT_END,
) -> dict[str, Any]:
    return {
        "provider": "apple",
        "healthkit_workout_uuid": workout_uuid,
        "source_bundle_id": BUNDLE_ID,
        "healthkit_sync_identifier": sync_identifier,
        "healthkit_sync_version": sync_version,
        "source_name": "Synthetic Watch",
        "device_model": "Watch7,1",
        "original_timezone_offset": "-04:00",
        "start_datetime": start.isoformat(),
        "end_datetime": end.isoformat(),
        "workout_type": "running",
    }


@dataclass
class Upload:
    """A manifest plus the chunks it promises."""

    manifest: dict[str, Any]
    chunks: list[StagedChunk] = field(default_factory=list)


def build_upload(
    identity_block: dict[str, Any] | None = None,
    heart_rate_chunks: list[StagedChunk] | None = None,
    route_chunks: list[StagedChunk] | None = None,
    events: list[dict[str, Any]] | None = None,
    activities: list[dict[str, Any]] | None = None,
    omitted: list[str] | None = None,
    heart_rate_block: dict[str, Any] | None = None,
    route_block: dict[str, Any] | None = None,
) -> Upload:
    """Assemble a manifest and the chunks it promises.

    ``heart_rate_block`` / ``route_block`` override the family block a caller
    would otherwise get from the default builders, for cases that need a
    non-default axis, declared gaps, or an unread family.
    """
    families: dict[str, Any] = {}
    chunks: list[StagedChunk] = []

    if heart_rate_chunks:
        families["heart_rate"] = heart_rate_block or heart_rate_family(heart_rate_chunks)
        chunks += heart_rate_chunks
    if route_chunks:
        families["route"] = route_block or route_family(route_chunks)
        chunks += route_chunks
    elif route_block is not None:
        families["route"] = route_block
    if events is not None:
        families["events"] = events_family(events)
    if activities is not None:
        families["activities"] = activities_family(activities)

    manifest = {
        "schema_version": 1,
        "identity": identity_block or identity(),
        "families": families,
        "omitted_families": omitted or [],
    }
    return Upload(manifest=manifest, chunks=chunks)


class UploadApi:
    """Thin wrapper over the five wire endpoints, so tests read as a flow."""

    def __init__(self, client: Any, prefix: str, user_id: Any, token: str) -> None:
        self.client = client
        self.base = f"{prefix}/sdk/users/{user_id}/workout-details"
        self.headers = {"Authorization": f"Bearer {token}"}

    def put_manifest(self, upload_id: str, manifest: dict[str, Any]) -> Any:
        return self.client.put(f"{self.base}/uploads/{upload_id}", json=manifest, headers=self.headers)

    def put_chunk(
        self,
        upload_id: str,
        chunk: StagedChunk,
        checksum: str | None = None,
        uncompressed_bytes: int | None = None,
        body: bytes | None = None,
    ) -> Any:
        url = f"{self.base}/uploads/{upload_id}/chunks/{chunk.family}/{chunk.chunk_index}"
        if chunk.part_index is not None:
            url = f"{url}?part_index={chunk.part_index}"
        headers = {
            **self.headers,
            "Content-Encoding": "gzip",
            "X-Chunk-Checksum": checksum or chunk.checksum,
            "X-Uncompressed-Bytes": str(chunk.uncompressed_bytes if uncompressed_bytes is None else uncompressed_bytes),
        }
        return self.client.put(url, content=body if body is not None else chunk.body, headers=headers)

    def complete(self, upload_id: str) -> Any:
        return self.client.post(f"{self.base}/uploads/{upload_id}/complete", headers=self.headers)

    def state(self, upload_id: str) -> Any:
        return self.client.get(f"{self.base}/uploads/{upload_id}", headers=self.headers)

    def tombstone(self, body: dict[str, Any]) -> Any:
        return self.client.post(f"{self.base}/tombstones", json=body, headers=self.headers)

    def publish(self, upload_id: str, upload: Upload) -> Any:
        """Manifest, every chunk, then completion - the whole happy flow."""
        assert self.put_manifest(upload_id, upload.manifest).status_code == 200
        for chunk in upload.chunks:
            assert self.put_chunk(upload_id, chunk).status_code == 200
        return self.complete(upload_id)
