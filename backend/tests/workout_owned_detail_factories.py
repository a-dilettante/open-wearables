"""Circle fork: factory_boy factories for the iOS workout-owned detail tables.

Kept apart from the upstream ``tests/factories.py`` so upgrades do not conflict on it.
"""

from __future__ import annotations

import gzip
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

from factory import LazyFunction, Sequence

from app.models import (
    WorkoutActivityEntry,
    WorkoutDetailGeneration,
    WorkoutDetailRevisionOutbox,
    WorkoutDetailStagedChunk,
    WorkoutDetailUpload,
    WorkoutEventEntry,
    WorkoutRouteChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutSourceIdentity,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from tests.factories import BaseFactory, DataSourceFactory, EventRecordFactory


def _synthetic_hash() -> str:
    """A 64-character hex digest stand-in. Deterministic shape, random value."""
    return f"{uuid4().hex}{uuid4().hex}"


def _synthetic_payload() -> bytes:
    """Gzip-compressed columnar JSON, matching the real chunk encoding."""
    return gzip.compress(b'{"t_us":[0,1000000],"v":[131.0,132.0]}')


class WorkoutSourceIdentityFactory(BaseFactory):
    """Factory for WorkoutSourceIdentity model."""

    class Meta:
        model = WorkoutSourceIdentity

    id = LazyFunction(uuid4)
    provider = "apple"
    healthkit_workout_uuid = LazyFunction(lambda: str(uuid4()))
    source_bundle_id = "com.example.recorder"
    healthkit_sync_identifier = None
    healthkit_sync_version = None
    source_name = "Synthetic Watch"
    updated_at = LazyFunction(lambda: datetime.now(timezone.utc))

    @classmethod
    def _create(cls, model_class: type[WorkoutSourceIdentity], *args: Any, **kwargs: Any) -> WorkoutSourceIdentity:
        """Bind to an event record, defaulting its data source to the same one."""
        event_record = kwargs.pop("event_record", None)
        data_source = kwargs.pop("data_source", None)

        if event_record is None:
            event_record = EventRecordFactory(category="workout", data_source=data_source)
        kwargs.setdefault("event_record_id", event_record.id)
        kwargs.setdefault(
            "data_source_id",
            data_source.id if data_source is not None else event_record.data_source_id,
        )
        return super()._create(model_class, *args, **kwargs)


class WorkoutDetailGenerationFactory(BaseFactory):
    """Factory for WorkoutDetailGeneration model."""

    class Meta:
        model = WorkoutDetailGeneration

    id = LazyFunction(uuid4)
    generation_number = Sequence(lambda n: n + 1)
    root_content_hash = LazyFunction(_synthetic_hash)
    schema_version = 1
    source_sync_version = None
    is_published = False
    published_at = None

    @classmethod
    def _create(cls, model_class: type[WorkoutDetailGeneration], *args: Any, **kwargs: Any) -> WorkoutDetailGeneration:
        """Bind to an event record, creating a workout one when absent."""
        event_record = kwargs.pop("event_record", None)
        if event_record is None:
            event_record = EventRecordFactory(category="workout")
        kwargs.setdefault("event_record_id", event_record.id)

        # A published generation always carries a publication timestamp.
        if kwargs.get("is_published") and kwargs.get("published_at") is None:
            kwargs["published_at"] = datetime.now(timezone.utc)
        return super()._create(model_class, *args, **kwargs)


class _GenerationChildFactory(BaseFactory):
    """Shared parent resolution for the per-generation family tables."""

    class Meta:
        abstract = True

    @classmethod
    def _create(cls, model_class: type[Any], *args: Any, **kwargs: Any) -> Any:
        generation = kwargs.pop("generation", None)
        if generation is None:
            generation = WorkoutDetailGenerationFactory()
        kwargs.setdefault("generation_id", generation.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutStreamManifestFactory(_GenerationChildFactory):
    """Factory for WorkoutStreamManifest model."""

    class Meta:
        model = WorkoutStreamManifest

    id = LazyFunction(uuid4)
    metric = "heart_rate"
    source_key = "synthetic-watch"
    canonical_unit = "count/min"
    source_type_identifier = "HKQuantityTypeIdentifierHeartRate"
    axis = "point"
    availability = "available"
    sample_count = 2
    min_elapsed_us = 0
    max_elapsed_us = 1_000_000
    coverage = LazyFunction(lambda: {"observed_from_us": 0, "observed_through_us": 1_000_000})
    gaps = None
    provenance = LazyFunction(lambda: {"source_name": "Synthetic Watch"})
    content_hash = LazyFunction(_synthetic_hash)
    schema_version = 1
    observed_at = LazyFunction(lambda: datetime.now(timezone.utc))
    received_at = LazyFunction(lambda: datetime.now(timezone.utc))


class WorkoutStreamChunkFactory(BaseFactory):
    """Factory for WorkoutStreamChunk model."""

    class Meta:
        model = WorkoutStreamChunk

    id = LazyFunction(uuid4)
    chunk_index = 0
    point_count = 2
    start_elapsed_us = 0
    end_elapsed_us = 1_000_000
    payload = LazyFunction(_synthetic_payload)
    uncompressed_bytes = 38
    checksum = LazyFunction(_synthetic_hash)

    @classmethod
    def _create(cls, model_class: type[WorkoutStreamChunk], *args: Any, **kwargs: Any) -> WorkoutStreamChunk:
        """Bind to a stream manifest, creating one when absent."""
        manifest = kwargs.pop("stream_manifest", None)
        if manifest is None:
            manifest = WorkoutStreamManifestFactory()
        kwargs.setdefault("stream_manifest_id", manifest.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutRouteManifestFactory(_GenerationChildFactory):
    """Factory for WorkoutRouteManifest model."""

    class Meta:
        model = WorkoutRouteManifest

    id = LazyFunction(uuid4)
    availability = "available"
    part_count = 1
    point_count = 2
    bounds = LazyFunction(lambda: {"min_lat": 0.0, "max_lat": 0.01, "min_lon": 0.0, "max_lon": 0.01})
    gap_count = 0
    content_hash = LazyFunction(_synthetic_hash)
    schema_version = 1
    observed_at = LazyFunction(lambda: datetime.now(timezone.utc))
    received_at = LazyFunction(lambda: datetime.now(timezone.utc))


class WorkoutRoutePartFactory(BaseFactory):
    """Factory for WorkoutRoutePart model."""

    class Meta:
        model = WorkoutRoutePart

    id = LazyFunction(uuid4)
    part_index = 0
    source_route_uuid = LazyFunction(lambda: str(uuid4()))
    point_count = 2
    content_hash = LazyFunction(_synthetic_hash)

    @classmethod
    def _create(cls, model_class: type[WorkoutRoutePart], *args: Any, **kwargs: Any) -> WorkoutRoutePart:
        """Bind to a route manifest, creating one when absent."""
        route_manifest = kwargs.pop("route_manifest", None)
        if route_manifest is None:
            route_manifest = WorkoutRouteManifestFactory()
        kwargs.setdefault("route_manifest_id", route_manifest.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutRouteChunkFactory(BaseFactory):
    """Factory for WorkoutRouteChunk model."""

    class Meta:
        model = WorkoutRouteChunk

    id = LazyFunction(uuid4)
    chunk_index = 0
    point_count = 2
    start_elapsed_us = 0
    end_elapsed_us = 1_000_000
    payload = LazyFunction(_synthetic_payload)
    uncompressed_bytes = 38
    checksum = LazyFunction(_synthetic_hash)

    @classmethod
    def _create(cls, model_class: type[WorkoutRouteChunk], *args: Any, **kwargs: Any) -> WorkoutRouteChunk:
        """Bind to a route part, creating one when absent."""
        route_part = kwargs.pop("route_part", None)
        if route_part is None:
            route_part = WorkoutRoutePartFactory()
        kwargs.setdefault("route_part_id", route_part.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutEventEntryFactory(_GenerationChildFactory):
    """Factory for WorkoutEventEntry model."""

    class Meta:
        model = WorkoutEventEntry

    id = LazyFunction(uuid4)
    event_index = 0
    event_type = "lap"
    start_timestamp = LazyFunction(lambda: datetime.now(timezone.utc))
    end_timestamp = None
    start_elapsed_us = 0
    end_elapsed_us = None
    source_metadata = None
    content_id = LazyFunction(_synthetic_hash)


class WorkoutActivityEntryFactory(_GenerationChildFactory):
    """Factory for WorkoutActivityEntry model."""

    class Meta:
        model = WorkoutActivityEntry

    id = LazyFunction(uuid4)
    position = 0
    activity_uuid = LazyFunction(lambda: str(uuid4()))
    activity_type = "running"
    start_timestamp = LazyFunction(lambda: datetime.now(timezone.utc))
    end_timestamp = None
    start_elapsed_us = 0
    end_elapsed_us = None
    statistics = None
    configuration = None
    content_hash = LazyFunction(_synthetic_hash)


class WorkoutDetailUploadFactory(BaseFactory):
    """Factory for WorkoutDetailUpload model."""

    class Meta:
        model = WorkoutDetailUpload

    id = LazyFunction(uuid4)
    upload_id = Sequence(lambda n: f"synthetic-upload-{n}")
    identity_envelope = LazyFunction(lambda: {"provider": "apple", "healthkit_workout_uuid": str(uuid4())})
    expected_families = LazyFunction(dict)
    schema_version = 1
    state = "staging"
    failure_reason = None
    published_generation_id = None
    updated_at = LazyFunction(lambda: datetime.now(timezone.utc))
    expires_at = LazyFunction(lambda: datetime.now(timezone.utc) + timedelta(days=1))

    @classmethod
    def _create(cls, model_class: type[WorkoutDetailUpload], *args: Any, **kwargs: Any) -> WorkoutDetailUpload:
        """Bind to a data source, creating one when absent."""
        data_source = kwargs.pop("data_source", None)
        if data_source is None:
            data_source = DataSourceFactory()
        kwargs.setdefault("data_source_id", data_source.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutDetailStagedChunkFactory(BaseFactory):
    """Factory for WorkoutDetailStagedChunk model."""

    class Meta:
        model = WorkoutDetailStagedChunk

    id = LazyFunction(uuid4)
    family = "stream"
    metric = "heart_rate"
    part_index = 0
    chunk_index = 0
    checksum = LazyFunction(_synthetic_hash)
    payload = LazyFunction(_synthetic_payload)
    uncompressed_bytes = 38
    received_at = LazyFunction(lambda: datetime.now(timezone.utc))

    @classmethod
    def _create(
        cls, model_class: type[WorkoutDetailStagedChunk], *args: Any, **kwargs: Any
    ) -> WorkoutDetailStagedChunk:
        """Bind to an upload, creating one when absent."""
        upload = kwargs.pop("upload", None)
        if upload is None:
            upload = WorkoutDetailUploadFactory()
        kwargs.setdefault("upload_pk", upload.id)
        return super()._create(model_class, *args, **kwargs)


class WorkoutDetailRevisionOutboxFactory(BaseFactory):
    """Factory for WorkoutDetailRevisionOutbox model."""

    class Meta:
        model = WorkoutDetailRevisionOutbox

    id = LazyFunction(uuid4)
    event_type = "published"
    delivered_at = None
    attempts = 0

    @classmethod
    def _create(
        cls, model_class: type[WorkoutDetailRevisionOutbox], *args: Any, **kwargs: Any
    ) -> WorkoutDetailRevisionOutbox:
        """Bind to a generation and its owning event record."""
        generation = kwargs.pop("generation", None)
        if generation is None:
            generation = WorkoutDetailGenerationFactory()
        kwargs.setdefault("generation_id", generation.id)
        kwargs.setdefault("event_record_id", generation.event_record_id)
        # Identifiers and hashes only - never points or coordinates.
        kwargs.setdefault(
            "payload",
            {
                "event_record_id": str(generation.event_record_id),
                "generation_id": str(generation.id),
                "root_content_hash": generation.root_content_hash,
            },
        )
        return super()._create(model_class, *args, **kwargs)


__all__ = [
    "WorkoutSourceIdentityFactory",
    "WorkoutDetailGenerationFactory",
    "WorkoutStreamManifestFactory",
    "WorkoutStreamChunkFactory",
    "WorkoutRouteManifestFactory",
    "WorkoutRoutePartFactory",
    "WorkoutRouteChunkFactory",
    "WorkoutEventEntryFactory",
    "WorkoutActivityEntryFactory",
    "WorkoutDetailUploadFactory",
    "WorkoutDetailStagedChunkFactory",
    "WorkoutDetailRevisionOutboxFactory",
]
