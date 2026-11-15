"""Generation-owned provider recorder evidence, separate from display projections."""

from uuid import UUID

from sqlalchemy import Index, UniqueConstraint
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import PrimaryKey, json_object, str_32, str_64, str_255
from app.mappings_fork import FKWorkoutDetailGeneration


class WorkoutRecorderSnapshot(BaseDbModel):
    __tablename__ = "workout_recorder_snapshot"
    __table_args__ = (
        UniqueConstraint("generation_id", name="uq_workout_recorder_snapshot_generation"),
        Index("ix_workout_recorder_snapshot_source", "provider", "source_activity_id"),
    )

    id: Mapped[PrimaryKey[UUID]]
    generation_id: Mapped[FKWorkoutDetailGeneration]
    provider: Mapped[str_32]
    schema_version: Mapped[int]
    source_revision: Mapped[str_255]
    source_connection_revision: Mapped[str_255]
    source_content_hash: Mapped[str_64]
    provider_resource_id: Mapped[str_255]
    source_activity_id: Mapped[str_255]
    aggregates: Mapped[json_object]
    manifest: Mapped[json_object]


class WorkoutRecorderEntry(BaseDbModel):
    __tablename__ = "workout_recorder_entry"
    __table_args__ = (
        UniqueConstraint("generation_id", "position", name="uq_workout_recorder_entry_position"),
        Index("ix_workout_recorder_entry_section", "generation_id", "section", "position"),
    )

    id: Mapped[PrimaryKey[UUID]]
    generation_id: Mapped[FKWorkoutDetailGeneration]
    position: Mapped[int]
    section: Mapped[str_32]
    entry_index: Mapped[int]
    data: Mapped[json_object]
