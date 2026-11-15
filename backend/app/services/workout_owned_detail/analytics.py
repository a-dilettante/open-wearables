"""Owned native evidence from current immutable generations, without source fetch.

The publication root attests storage lineage. The analytics receipt additionally
binds native semantics and read eligibility metadata that the root does not hash.
Legacy provenance without a supported per-stream recipe is deliberately excluded.
"""

import json
from datetime import datetime, timezone
from hashlib import sha256
from typing import Any
from uuid import UUID

from pydantic import ValidationError

from app.database import DbSession
from app.models import WorkoutStreamChunk, WorkoutStreamManifest
from app.repositories.workout_analytics_evidence_repository import WorkoutAnalyticsEvidenceRepository
from app.schemas.workout_owned_detail.analytics_responses import (
    CONTRACT_NAME,
    CONTRACT_VERSION,
    MAX_ANALYTICS_MANIFESTS,
    MAX_PAGE_CHUNKS,
    NATIVE_METRICS,
    AnalyticsChunkPage,
    AnalyticsGeneration,
    AnalyticsManifestEntry,
    AnalyticsManifestExclusion,
    AnalyticsManifestResponse,
    AnalyticsRecordingIdentity,
    NativeChunkDescriptor,
    NativeChunkResponse,
    NativeStreamChunkPayload,
)
from app.schemas.workout_owned_detail.constants import MAX_CHUNKS_PER_FAMILY, MAX_COMPRESSED_CHUNK_BYTES
from app.schemas.workout_owned_detail.manifest import StreamProvenance
from app.schemas.workout_owned_detail.recorder import GarminStreamProvenance
from app.services.workout_owned_detail.hashing import stream_family_hash
from app.services.workout_owned_detail.reads import (
    NativeStreamResolutionLimitError,
    ResolvedOwnedDetail,
    _manifest_is_eligible,
    _provider_value,
    owned_detail_read_service,
    refresh_owned_resolution,
)
from app.services.workout_owned_detail.transport import ChunkTransportError, decode_and_verify


class AnalyticsEvidenceError(Exception):
    """Safe constant refusal; never includes native bytes or sample values."""

    def __init__(self, status_code: int, reason: str) -> None:
        super().__init__(reason)
        self.status_code = status_code
        self.reason = reason


def receipt_hash(
    recording: AnalyticsRecordingIdentity, generation: AnalyticsGeneration, manifest: AnalyticsManifestEntry
) -> str:
    """Hash exact JSON wire fields, excluding only the receipt itself.

    The consumer hashes the received wire strings before datetime normalization.
    All metadata is string/null/integer; no float-canonicalization convention is
    needed. Unicode is escaped with Python JSON's ensure_ascii=True convention.
    """
    body = {
        "contract": CONTRACT_NAME,
        "version": CONTRACT_VERSION,
        "recording": recording.model_dump(mode="json"),
        "generation": generation.model_dump(mode="json"),
        "manifest": manifest.model_dump(mode="json", exclude={"manifest_receipt_hash"}),
    }
    return sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    ).hexdigest()


def recognized_provenance(manifest: WorkoutStreamManifest, provider: str) -> dict[str, str | None] | None:
    """Only current provider/schema mappings with exact per-stream hash inputs.

    This is the producer-v1 invariant, not a dictionary-key heuristic. Apple
    must have the full materialized maintained StreamProvenance schema; envelope
    fallback and unknown shapes are excluded. Strava's maintained writer has one
    exact provenance recipe. Never probe alternative hashes to admit a row.
    """
    if manifest.schema_version != 1 or not isinstance(manifest.provenance, dict):
        return None
    if provider == "strava" and manifest.source_provider == "strava":
        expected: dict[str, str | None] = {
            "association": "exact_workout",
            "provider": "strava",
            "source_name": "Strava",
        }
        return expected if manifest.provenance == expected else None
    if provider == "garmin" and manifest.source_provider == "garmin":
        try:
            provenance = GarminStreamProvenance.model_validate(manifest.provenance, strict=True).model_dump()
        except ValidationError:
            return None
        return provenance if provenance == manifest.provenance else None
    if provider == "apple" and manifest.source_provider is None:
        try:
            provenance = StreamProvenance.model_validate(manifest.provenance, strict=True).model_dump()
        except ValidationError:
            return None
        if provenance == manifest.provenance:
            return provenance
    return None


def descriptor(chunk: WorkoutStreamChunk) -> NativeChunkDescriptor:
    return NativeChunkDescriptor(
        chunk_index=chunk.chunk_index,
        point_count=chunk.point_count,
        uncompressed_bytes=chunk.uncompressed_bytes,
        checksum=chunk.checksum,
        start_elapsed_us=chunk.start_elapsed_us,
        end_elapsed_us=chunk.end_elapsed_us,
    )


def build_entry(
    recording: AnalyticsRecordingIdentity,
    generation: AnalyticsGeneration,
    manifest: WorkoutStreamManifest,
    chunks: list[WorkoutStreamChunk],
    provenance: dict[str, str | None],
    component_generation_id: UUID | None,
) -> AnalyticsManifestEntry:
    """Validate the bounded inventory without reading any chunk payload."""
    if len(chunks) > MAX_CHUNKS_PER_FAMILY:
        raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
    inventory = [descriptor(row) for row in chunks]
    if [row.chunk_index for row in inventory] != list(range(len(inventory))):
        raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
    if sum(row.point_count for row in inventory) != manifest.sample_count:
        raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
    if any(row.end_elapsed_us < row.start_elapsed_us for row in inventory) or any(
        right.start_elapsed_us < left.end_elapsed_us for left, right in zip(inventory, inventory[1:])
    ):
        raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
    digest = stream_family_hash(
        manifest.metric, manifest.source_key, manifest.sample_count, [row.checksum for row in inventory], provenance
    )
    if digest != manifest.content_hash:
        raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
    entry = AnalyticsManifestEntry(
        manifest_id=manifest.id,
        manifest_receipt_hash="0" * 64,
        metric=manifest.metric,
        source_key=manifest.source_key,
        unit=manifest.canonical_unit,
        source_type_identifier=manifest.source_type_identifier,
        axis=manifest.axis,  # ty:ignore[invalid-argument-type]  # validated by the response model
        value_semantics="point_observation" if manifest.axis == "point" else "unknown",
        cadence_convention="cycles_per_minute"
        if manifest.source_provider == "garmin" and manifest.metric == "cadence"
        else "unknown",
        availability=manifest.availability,  # ty:ignore[invalid-argument-type]
        schema_version=manifest.schema_version,  # ty:ignore[invalid-argument-type]
        content_hash=manifest.content_hash,
        hash_recipe="owd1_stream_provenance",
        provenance=provenance,
        coverage=manifest.coverage,
        gaps=manifest.gaps,
        sample_count=manifest.sample_count,
        chunk_count=len(inventory),
        chunks=inventory,
        source_provider=manifest.source_provider,
        source_refresh_id=manifest.source_refresh_id,
        component_generation_id=component_generation_id,
        source_connection_revision=manifest.source_connection_revision,
        source_fetched_at=manifest.source_fetched_at,
        source_expires_at=manifest.source_expires_at,
        observed_at=manifest.observed_at,
        received_at=manifest.received_at,
    )
    entry.manifest_receipt_hash = receipt_hash(recording, generation, entry)
    return entry


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate_json_key")
        result[key] = value
    return result


def decode_native_chunk(
    chunk: WorkoutStreamChunk, expected: NativeChunkDescriptor, metric: str
) -> tuple[NativeChunkResponse, NativeStreamChunkPayload]:
    """Verify exact stored UTF-8 bytes, then validate columns without reserialization."""
    try:
        if len(chunk.payload) > MAX_COMPRESSED_CHUNK_BYTES or descriptor(chunk) != expected:
            raise ValueError("invalid_descriptor")
        decoded = decode_and_verify(chunk.payload, expected.checksum, expected.uncompressed_bytes)
        raw_json = decoded.raw.decode("utf-8", errors="strict")
        payload = NativeStreamChunkPayload.model_validate(
            json.loads(raw_json, object_pairs_hook=_unique_object), strict=True
        )
        if (
            payload.metric != metric
            or payload.point_count != expected.point_count
            or payload.elapsed_us[0] != expected.start_elapsed_us
            or payload.elapsed_us[-1] != expected.end_elapsed_us
        ):
            raise ValueError("invalid_descriptor")
        return NativeChunkResponse(descriptor=expected, raw_json=raw_json), payload
    except (ChunkTransportError, ValidationError, ValueError, UnicodeError, RecursionError):
        raise AnalyticsEvidenceError(409, "evidence_integrity_failed") from None


class WorkoutAnalyticsEvidenceService:
    def __init__(self) -> None:
        self.repository = WorkoutAnalyticsEvidenceRepository()

    def _resolve(self, db: DbSession, owner_id: UUID, event_id: UUID) -> ResolvedOwnedDetail:
        try:
            resolved = owned_detail_read_service.resolve(db, owner_id, event_id, native_streams_only=True)
        except NativeStreamResolutionLimitError:
            raise AnalyticsEvidenceError(409, "evidence_integrity_failed") from None
        if resolved is None or resolved.event_record.deleted_at is not None:
            raise AnalyticsEvidenceError(404, "no_owned_detail")
        if not resolved.generation.is_published or resolved.generation.published_at is None:
            raise AnalyticsEvidenceError(404, "no_owned_detail")
        return resolved

    def _snapshot(self, db: DbSession, resolved: ResolvedOwnedDetail) -> AnalyticsManifestResponse:
        identity = owned_detail_read_service.identities.for_event_record(db, resolved.event_record.id)
        if identity is not None and identity.data_source_id != resolved.data_source.id:
            raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
        recording = AnalyticsRecordingIdentity(
            owner_id=resolved.owner_id,
            event_record_id=resolved.event_record.id,
            data_source_id=resolved.data_source.id,
            source_identity_id=identity.id if identity else None,
            source_identity_updated_at=identity.updated_at if identity else None,
            source_sync_version=identity.healthkit_sync_version if identity else None,
            provider=_provider_value(resolved.data_source.provider),
            provider_resource_id=resolved.event_record.external_id,
            workout_start=resolved.event_record.start_datetime,
            workout_end=resolved.event_record.end_datetime,
        )
        generation = AnalyticsGeneration(
            generation_id=resolved.generation.id,
            generation_number=resolved.generation.generation_number,
            root_content_hash=resolved.generation.root_content_hash,
            schema_version=resolved.generation.schema_version,  # ty:ignore[invalid-argument-type]
            published_at=resolved.generation.published_at,  # ty:ignore[invalid-argument-type]  # resolved = published
        )
        manifests = self.repository.manifests(db, resolved.generation.id)
        if len(manifests) > MAX_ANALYTICS_MANIFESTS:
            raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
        entries: list[AnalyticsManifestEntry] = []
        exclusions: list[AnalyticsManifestExclusion] = []
        for manifest in manifests:
            if manifest.availability not in {"available", "partial"} or not _manifest_is_eligible(
                resolved, manifest, "streams", resolved.read_at
            ):
                continue
            provenance = recognized_provenance(manifest, recording.provider)
            reason = (
                "unsupported_schema"
                if manifest.schema_version != 1
                else "unsupported_metric"
                if manifest.metric not in NATIVE_METRICS
                else "unsupported_hash_recipe"
                if provenance is None
                else None
            )
            if reason is not None:
                exclusions.append(
                    AnalyticsManifestExclusion(
                        manifest_id=manifest.id, metric=manifest.metric, source_key=manifest.source_key, reason=reason
                    )
                )
                continue
            assert provenance is not None
            receipt = resolved.refresh_for(manifest.source_refresh_id)
            entries.append(
                build_entry(
                    recording,
                    generation,
                    manifest,
                    self.repository.inventory(db, manifest.id),
                    provenance,
                    receipt.streams_generation_id if receipt else None,
                )
            )
        # Inventory queries can wait past an original deadline. Recheck only
        # already-loaded authority with a time sampled after the last query;
        # expired material never enters the returned inventory/page proof.
        now = datetime.now(timezone.utc)
        live_ids = {row.id for row in manifests if _manifest_is_eligible(resolved, row, "streams", now)}
        return AnalyticsManifestResponse(
            recording=recording,
            generation=generation,
            manifests=[entry for entry in entries if entry.manifest_id in live_ids],
            exclusions=[entry for entry in exclusions if entry.manifest_id in live_ids],
        )

    def _refresh(self, db: DbSession, resolved: ResolvedOwnedDetail) -> ResolvedOwnedDetail:
        try:
            fresh = refresh_owned_resolution(db, resolved, native_streams_only=True)
        except NativeStreamResolutionLimitError:
            raise AnalyticsEvidenceError(409, "evidence_integrity_failed") from None
        if fresh is None or fresh.event_record.deleted_at is not None or fresh.generation.published_at is None:
            raise AnalyticsEvidenceError(404, "no_owned_detail")
        return fresh

    def manifest(self, db: DbSession, owner_id: UUID, event_id: UUID) -> AnalyticsManifestResponse:
        try:
            resolved = self._resolve(db, owner_id, event_id)
            snapshot = self._snapshot(db, resolved)
            if self._snapshot(db, self._refresh(db, resolved)) != snapshot:
                raise AnalyticsEvidenceError(409, "evidence_generation_changed")
            return snapshot
        except ValidationError:
            raise AnalyticsEvidenceError(409, "evidence_integrity_failed") from None

    def chunks(
        self,
        db: DbSession,
        owner_id: UUID,
        event_id: UUID,
        manifest_id: UUID,
        generation_id: UUID,
        root_content_hash: str,
        manifest_receipt_hash: str,
        start_chunk: int,
        max_chunks: int,
    ) -> AnalyticsChunkPage:
        if start_chunk < 0 or not 1 <= max_chunks <= MAX_PAGE_CHUNKS:
            raise AnalyticsEvidenceError(422, "chunk_page_out_of_range")
        try:
            resolved = self._resolve(db, owner_id, event_id)
            if resolved.generation.id != generation_id or resolved.generation.root_content_hash != root_content_hash:
                raise AnalyticsEvidenceError(409, "evidence_generation_changed")
            snapshot = self._snapshot(db, resolved)
            entry = next((row for row in snapshot.manifests if row.manifest_id == manifest_id), None)
            if entry is None:
                raise AnalyticsEvidenceError(404, "no_owned_detail")
            if entry.manifest_receipt_hash != manifest_receipt_hash:
                raise AnalyticsEvidenceError(409, "evidence_generation_changed")
            if start_chunk >= entry.chunk_count and not (start_chunk == 0 and entry.chunk_count == 0):
                raise AnalyticsEvidenceError(422, "chunk_page_out_of_range")
            stop = min(start_chunk + max_chunks, entry.chunk_count)
            # One preceding chunk checks ordering at a page boundary; never the
            # full recording. The wire page remains capped at max_chunks.
            guard_start = max(0, start_chunk - 1)
            rows = self.repository.page(db, manifest_id, guard_start, stop - guard_start)
            if [row.chunk_index for row in rows] != list(range(guard_start, stop)):
                raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
            chunks: list[NativeChunkResponse] = []
            previous: tuple[int, int] | None = None
            for row in rows:
                chunk, payload = decode_native_chunk(row, entry.chunks[row.chunk_index], entry.metric)
                first = (payload.elapsed_us[0], payload.ordinal[0])
                if previous is not None and first <= previous:
                    raise AnalyticsEvidenceError(409, "evidence_integrity_failed")
                previous = (payload.elapsed_us[-1], payload.ordinal[-1])
                if row.chunk_index >= start_chunk:
                    chunks.append(chunk)
            current = self._snapshot(db, self._refresh(db, resolved))
            current_entry = next((row for row in current.manifests if row.manifest_id == manifest_id), None)
            if current_entry is None:
                raise AnalyticsEvidenceError(404, "no_owned_detail")
            if (
                current.generation != snapshot.generation
                or current_entry != entry
                or current.recording != snapshot.recording
            ):
                raise AnalyticsEvidenceError(409, "evidence_generation_changed")
            return AnalyticsChunkPage(
                recording=snapshot.recording,
                generation=snapshot.generation,
                manifest_id=manifest_id,
                manifest_receipt_hash=entry.manifest_receipt_hash,
                start_chunk=start_chunk,
                next_chunk=stop if stop < entry.chunk_count else None,
                total_chunk_count=entry.chunk_count,
                total_sample_count=entry.sample_count,
                complete=stop == entry.chunk_count,
                chunks=chunks,
            )
        except ValidationError:
            raise AnalyticsEvidenceError(409, "evidence_integrity_failed") from None


workout_analytics_evidence_service = WorkoutAnalyticsEvidenceService()
