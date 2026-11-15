from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, Index, UniqueConstraint, text
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import (
    PrimaryKey,
    json_binary,
    json_object,
    str_10,
    str_50,
    str_64,
    str_100,
    str_255,
)
from app.mappings_fork import (
    FKWorkoutDetailGeneration,
    FKWorkoutStreamManifest,
    big_int,
    large_binary,
)


class WorkoutStreamManifest(BaseDbModel):
    """One quantity stream of a published generation, per metric and source.

    Each metric keeps its own clock: HealthKit gives no guarantee that heart
    rate, speed or cadence share timestamps or array lengths, so a manifest
    describes one metric's axis, coverage and declared gaps independently.

    ``source_key`` is the device/source arbitration key. It stops Apple Watch,
    a chest strap, the phone and a third-party app from being silently merged
    into one series - provenance is preserved rather than discarded.

    ``availability`` is one of available / partial / pending_enrichment /
    not_available_or_not_authorized / invalid. HealthKit makes a denied read
    indistinguishable from missing data, so there is deliberately no
    ``permission_denied`` state.
    """

    __tablename__ = "workout_stream_manifest"
    __table_args__ = (
        CheckConstraint(
            "source_expires_at IS NULL OR source_fetched_at IS NOT NULL",
            name="ck_workout_stream_manifest_expiry_evidence",
        ),
        CheckConstraint(
            "source_expires_at IS NULL OR (source_expires_at > source_fetched_at "
            "AND source_expires_at <= source_fetched_at + interval '7 days')",
            name="ck_workout_stream_manifest_retention",
        ),
        CheckConstraint(
            "source_provider IS DISTINCT FROM 'strava' OR "
            "(source_fetched_at IS NOT NULL AND source_expires_at IS NOT NULL "
            "AND source_refresh_id IS NOT NULL AND source_connection_revision IS NOT NULL)",
            name="ck_workout_stream_manifest_strava_expiry_required",
        ),
        Index(
            "ix_workout_stream_manifest_source_expiry",
            "source_expires_at",
            postgresql_where=text("source_expires_at IS NOT NULL"),
        ),
        UniqueConstraint(
            "generation_id",
            "metric",
            "source_key",
            name="uq_workout_stream_manifest_generation_metric_source",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    generation_id: Mapped[FKWorkoutDetailGeneration]

    metric: Mapped[str_50]
    source_key: Mapped[str_255]
    canonical_unit: Mapped[str_50]
    source_type_identifier: Mapped[str_100]
    # point | interval - intervals are preserved rather than expanded into
    # invented point timestamps when HealthKit coalesced equal values.
    axis: Mapped[str_10]
    availability: Mapped[str_50]

    sample_count: Mapped[int]
    min_timestamp: Mapped[datetime | None]
    max_timestamp: Mapped[datetime | None]
    min_elapsed_us: Mapped[big_int | None]
    max_elapsed_us: Mapped[big_int | None]

    coverage: Mapped[json_object | None]
    gaps: Mapped[json_binary | None]
    # Bounded writer/device provenance only - never points or coordinates.
    provenance: Mapped[json_object | None]

    # Provider data can expire independently by fetched component. Apple uploads
    # leave these null (their source material is device owned); provider refresh
    # writers set all three so a later response cannot extend an older stream.
    source_provider: Mapped[str_50 | None]
    source_fetched_at: Mapped[datetime | None]
    source_expires_at: Mapped[datetime | None]
    source_refresh_id: Mapped[str_255 | None]
    source_connection_revision: Mapped[str_255 | None]

    content_hash: Mapped[str_64]
    schema_version: Mapped[int]

    observed_at: Mapped[datetime | None]
    received_at: Mapped[datetime]


class WorkoutStreamChunk(BaseDbModel):
    """An immutable slice of one stream manifest's points.

    ``payload`` is gzip-compressed columnar JSON: aligned arrays of equal
    cardinality (elapsed offset, value, ordinal, and interval flags), stored at
    full double precision. Chunks are never mutated inside a published
    generation; a correction produces a new generation instead.
    """

    __tablename__ = "workout_stream_chunk"
    __table_args__ = (
        UniqueConstraint(
            "stream_manifest_id",
            "chunk_index",
            name="uq_workout_stream_chunk_manifest_index",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    stream_manifest_id: Mapped[FKWorkoutStreamManifest]

    chunk_index: Mapped[int]
    point_count: Mapped[int]
    start_elapsed_us: Mapped[big_int]
    end_elapsed_us: Mapped[big_int]

    payload: Mapped[large_binary]
    uncompressed_bytes: Mapped[int]
    checksum: Mapped[str_64]
