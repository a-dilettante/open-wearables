from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, Index, UniqueConstraint, text
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import (
    PrimaryKey,
    json_object,
    str_50,
    str_64,
    str_100,
    str_255,
)
from app.mappings_fork import (
    FKWorkoutDetailGeneration,
    FKWorkoutRouteManifest,
    FKWorkoutRoutePart,
    big_int,
    large_binary,
)


class WorkoutRouteManifest(BaseDbModel):
    """The route family of a published generation - at most one per generation.

    A HealthKit workout can expose several ``HKWorkoutRoute`` objects, so the
    family fans out into ordered parts rather than assuming a single route.
    ``bounds`` is a cheap serving projection; the canonical geometry lives in
    the route chunks. Polyline encodings are rebuildable projections and are
    deliberately not stored as canonical route data.
    """

    __tablename__ = "workout_route_manifest"
    __table_args__ = (
        CheckConstraint(
            "source_expires_at IS NULL OR source_fetched_at IS NOT NULL",
            name="ck_workout_route_manifest_expiry_evidence",
        ),
        CheckConstraint(
            "source_expires_at IS NULL OR (source_expires_at > source_fetched_at "
            "AND source_expires_at <= source_fetched_at + interval '7 days')",
            name="ck_workout_route_manifest_retention",
        ),
        CheckConstraint(
            "source_provider IS DISTINCT FROM 'strava' OR "
            "(source_fetched_at IS NOT NULL AND source_expires_at IS NOT NULL "
            "AND source_refresh_id IS NOT NULL AND source_connection_revision IS NOT NULL)",
            name="ck_workout_route_manifest_strava_expiry_required",
        ),
        Index(
            "ix_workout_route_manifest_source_expiry",
            "source_expires_at",
            postgresql_where=text("source_expires_at IS NOT NULL"),
        ),
        UniqueConstraint("generation_id", name="uq_workout_route_manifest_generation"),
    )

    id: Mapped[PrimaryKey[UUID]]
    generation_id: Mapped[FKWorkoutDetailGeneration]

    availability: Mapped[str_50]
    part_count: Mapped[int]
    point_count: Mapped[int]
    bounds: Mapped[json_object | None]
    gap_count: Mapped[int]

    content_hash: Mapped[str_64]
    schema_version: Mapped[int]

    # Nullable for non-expiring device-owned route uploads. Provider route
    # material carries its own fetch epoch and deadline.
    source_provider: Mapped[str_50 | None]
    source_fetched_at: Mapped[datetime | None]
    source_expires_at: Mapped[datetime | None]
    source_refresh_id: Mapped[str_255 | None]
    source_connection_revision: Mapped[str_255 | None]

    observed_at: Mapped[datetime | None]
    received_at: Mapped[datetime]


class WorkoutRoutePart(BaseDbModel):
    """One ordered ``HKWorkoutRoute`` object inside the route family.

    ``source_route_uuid`` is retained so a HealthKit tombstone for a single
    route object can locate exactly what it removes without touching the rest
    of the workout.
    """

    __tablename__ = "workout_route_part"
    __table_args__ = (
        UniqueConstraint(
            "route_manifest_id",
            "part_index",
            name="uq_workout_route_part_manifest_index",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    route_manifest_id: Mapped[FKWorkoutRouteManifest]

    part_index: Mapped[int]
    source_route_uuid: Mapped[str_100 | None]
    point_count: Mapped[int]
    content_hash: Mapped[str_64]


class WorkoutRouteChunk(BaseDbModel):
    """An immutable slice of one route part's points.

    ``payload`` is gzip-compressed columnar JSON holding aligned arrays of equal
    cardinality: elapsed offset, latitude, longitude, and the optional altitude,
    speed, course and accuracy channels. Coordinates keep full double precision
    in that representation - the six-decimal-place fidelity requirement cannot
    survive a fixed-scale numeric column.
    """

    __tablename__ = "workout_route_chunk"
    __table_args__ = (
        UniqueConstraint(
            "route_part_id",
            "chunk_index",
            name="uq_workout_route_chunk_part_index",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    route_part_id: Mapped[FKWorkoutRoutePart]

    chunk_index: Mapped[int]
    point_count: Mapped[int]
    start_elapsed_us: Mapped[big_int]
    end_elapsed_us: Mapped[big_int]

    payload: Mapped[large_binary]
    uncompressed_bytes: Mapped[int]
    checksum: Mapped[str_64]
