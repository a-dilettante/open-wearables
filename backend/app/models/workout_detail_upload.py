from datetime import datetime
from uuid import UUID

from sqlalchemy import UniqueConstraint, text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import (
    FKDataSource,
    PrimaryKey,
    json_object,
    str_32,
    str_50,
    str_64,
    str_255,
)
from app.mappings_fork import (
    FKWorkoutDetailGenerationSetNull,
    FKWorkoutDetailUpload,
    large_binary,
)


class WorkoutDetailUpload(BaseDbModel):
    """Idempotency scope for one client upload of workout detail.

    Chunks arrive out of order and across several requests, so they are staged
    against this row and only become readable once every expected chunk of every
    expected family has arrived and validated. ``expected_families`` carries the
    client's declared content hash, chunk count, point count and uncompressed
    byte count per family, which is what makes "all chunks arrived" provable
    rather than assumed.

    ``upload_id`` is client-supplied and unique per data source, so a retried
    upload lands on the same staging row instead of creating a second one. A
    terminal state (published / noop / failed / expired) is what the client may
    treat as a publication receipt; HTTP acceptance of a chunk is not.

    ``published_generation_id`` detaches rather than cascades: the staging trail
    should survive a superseded generation being removed.
    """

    __tablename__ = "workout_detail_upload"
    __table_args__ = (
        UniqueConstraint("data_source_id", "upload_id", name="uq_workout_detail_upload_source_upload_id"),
    )

    id: Mapped[PrimaryKey[UUID]]
    upload_id: Mapped[str_64]
    data_source_id: Mapped[FKDataSource]

    identity_envelope: Mapped[json_object]
    expected_families: Mapped[json_object]
    schema_version: Mapped[int]

    # staging | validating | published | noop | failed | expired
    state: Mapped[str_32]
    failure_reason: Mapped[str_255 | None]
    published_generation_id: Mapped[FKWorkoutDetailGenerationSetNull]

    updated_at: Mapped[datetime]
    expires_at: Mapped[datetime]


class WorkoutDetailStagedChunk(BaseDbModel):
    """One staged chunk of an in-flight upload, unique within its upload.

    ``metric`` and ``part_index`` are NOT NULL with neutral defaults rather than
    nullable. PostgreSQL treats NULLs as distinct in unique constraints, so a
    nullable ``metric`` would let the same route chunk be staged twice and defeat
    the idempotency the constraint exists to provide. ``""`` means the family has
    no metric axis (route, events, activities) and ``0`` means it has no part
    axis (streams), so the five-column constraint enforces for every family.
    """

    __tablename__ = "workout_detail_staged_chunk"
    __table_args__ = (
        UniqueConstraint(
            "upload_pk",
            "family",
            "metric",
            "part_index",
            "chunk_index",
            name="uq_workout_detail_staged_chunk_identity",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    upload_pk: Mapped[FKWorkoutDetailUpload]

    family: Mapped[str_32]
    metric: Mapped[str_50] = mapped_column(default="", server_default="")
    part_index: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    chunk_index: Mapped[int]

    checksum: Mapped[str_64]
    payload: Mapped[large_binary]
    uncompressed_bytes: Mapped[int]
    received_at: Mapped[datetime]
