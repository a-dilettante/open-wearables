"""Internal native evidence contract; never a display or qualification payload."""

from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import Field, model_validator

from app.schemas.workout_owned_detail.chunks import ChunkPayload
from app.schemas.workout_owned_detail.constants import (
    MAX_CHUNK_POINTS,
    MAX_CHUNKS_PER_FAMILY,
    MAX_UNCOMPRESSED_CHUNK_BYTES,
)
from app.schemas.workout_owned_detail.manifest import OwnedDetailModel, StreamCoverage, StreamGap, require_finite
from app.schemas.workout_owned_detail.recorder import GARMIN_METRICS

CONTRACT_NAME = "workout-analytics-evidence-v1"
CONTRACT_VERSION = "1.0.0"
MAX_ANALYTICS_MANIFESTS = 64
MAX_PAGE_CHUNKS = 4
NATIVE_METRICS = frozenset(
    {"heart_rate", "speed", "cadence", "power", "elevation", "distance", "grade"} | GARMIN_METRICS
)
Digest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class NativeStreamChunkPayload(ChunkPayload):
    """Native columnar storage, including provider metrics outside Apple uploads.

    Ends are fidelity metadata, never an assertion that values are constant or
    means. Equal clocks are preserved and ordered by their native ordinal.
    """

    metric: str = Field(min_length=1, max_length=50)
    end_elapsed_us: list[int | None] | None = None
    value: list[float]
    ordinal: list[int]
    flags: list[list[str]] | None = None

    @model_validator(mode="after")
    def validate_native_columns(self) -> "NativeStreamChunkPayload":
        if self.metric not in NATIVE_METRICS:
            raise ValueError("unsupported_native_metric")
        self._require_aligned(
            {"value": self.value, "ordinal": self.ordinal, "end_elapsed_us": self.end_elapsed_us, "flags": self.flags}
        )
        require_finite(self.value, "value")
        order = list(zip(self.elapsed_us, self.ordinal, strict=True))
        if any(right <= left for left, right in zip(order, order[1:])):
            raise ValueError("non_monotonic_ordering")
        if self.end_elapsed_us is not None and any(
            end is not None and end < start for start, end in zip(self.elapsed_us, self.end_elapsed_us, strict=True)
        ):
            raise ValueError("invalid_interval_end")
        return self


class AnalyticsRecordingIdentity(OwnedDetailModel):
    owner_id: UUID
    event_record_id: UUID
    data_source_id: UUID
    source_identity_id: UUID | None
    source_identity_updated_at: datetime | None
    source_sync_version: int | None
    provider: str = Field(min_length=1, max_length=50)
    provider_resource_id: str | None = Field(max_length=100)
    workout_start: datetime
    workout_end: datetime


class AnalyticsGeneration(OwnedDetailModel):
    generation_id: UUID
    generation_number: int = Field(ge=1)
    root_content_hash: Digest
    schema_version: Literal[1]
    published_at: datetime


class NativeChunkDescriptor(OwnedDetailModel):
    chunk_index: int = Field(ge=0, lt=MAX_CHUNKS_PER_FAMILY)
    point_count: int = Field(ge=1, le=MAX_CHUNK_POINTS)
    uncompressed_bytes: int = Field(ge=1, le=MAX_UNCOMPRESSED_CHUNK_BYTES)
    checksum: Digest
    start_elapsed_us: int
    end_elapsed_us: int


class AnalyticsManifestEntry(OwnedDetailModel):
    manifest_id: UUID
    manifest_receipt_hash: Digest
    metric: str = Field(min_length=1, max_length=50)
    source_key: str = Field(min_length=1, max_length=255)
    unit: str = Field(min_length=1, max_length=50)
    source_type_identifier: str = Field(min_length=1, max_length=100)
    axis: Literal["point", "interval"]
    value_semantics: Literal["point_observation", "unknown"]
    cadence_convention: Literal["unknown", "cycles_per_minute"]
    availability: Literal["available", "partial"]
    schema_version: Literal[1]
    content_hash: Digest
    hash_recipe: Literal["owd1_stream_provenance"]
    provenance: dict[str, str | None]
    coverage: StreamCoverage | None
    gaps: list[StreamGap] | None
    sample_count: int = Field(ge=0)
    chunk_count: int = Field(ge=0, le=MAX_CHUNKS_PER_FAMILY)
    chunks: list[NativeChunkDescriptor] = Field(max_length=MAX_CHUNKS_PER_FAMILY)
    source_provider: str | None = Field(max_length=50)
    source_refresh_id: str | None = Field(max_length=255)
    component_generation_id: UUID | None
    source_connection_revision: str | None = Field(max_length=255)
    source_fetched_at: datetime | None
    source_expires_at: datetime | None
    observed_at: datetime | None
    received_at: datetime


class AnalyticsManifestExclusion(OwnedDetailModel):
    manifest_id: UUID
    metric: str = Field(min_length=1, max_length=50)
    source_key: str = Field(min_length=1, max_length=255)
    reason: Literal["unsupported_hash_recipe", "unsupported_schema", "unsupported_metric"]


class AnalyticsManifestResponse(OwnedDetailModel):
    contract: Literal["workout-analytics-evidence-v1"] = CONTRACT_NAME
    version: Literal["1.0.0"] = CONTRACT_VERSION
    recording: AnalyticsRecordingIdentity
    generation: AnalyticsGeneration
    manifests: list[AnalyticsManifestEntry] = Field(max_length=MAX_ANALYTICS_MANIFESTS)
    exclusions: list[AnalyticsManifestExclusion] = Field(max_length=MAX_ANALYTICS_MANIFESTS)


class NativeChunkResponse(OwnedDetailModel):
    descriptor: NativeChunkDescriptor
    raw_json: str = Field(max_length=MAX_UNCOMPRESSED_CHUNK_BYTES)


class AnalyticsChunkPage(OwnedDetailModel):
    contract: Literal["workout-analytics-evidence-v1"] = CONTRACT_NAME
    version: Literal["1.0.0"] = CONTRACT_VERSION
    recording: AnalyticsRecordingIdentity
    generation: AnalyticsGeneration
    manifest_id: UUID
    manifest_receipt_hash: Digest
    start_chunk: int = Field(ge=0)
    next_chunk: int | None
    total_chunk_count: int = Field(ge=0)
    total_sample_count: int = Field(ge=0)
    complete: bool
    chunks: list[NativeChunkResponse] = Field(max_length=MAX_PAGE_CHUNKS)
