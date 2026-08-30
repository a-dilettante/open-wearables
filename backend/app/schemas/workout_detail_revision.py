"""Versioned Svix contract for workout-owned detail revision notifications."""

from datetime import datetime, timezone
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

WORKOUT_DETAIL_REVISION_EVENT_TYPE = "workout_detail.revision.v1"
WORKOUT_DETAIL_REVISION_SCHEMA_VERSION = 1


class _WorkoutDetailRevisionData(BaseModel):
    """Fields shared by every recognized v1 lifecycle variant."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = WORKOUT_DETAIL_REVISION_SCHEMA_VERSION
    event_id: UUID
    occurred_at: datetime
    event_record_id: UUID
    detail_schema_version: int = Field(ge=1)

    @field_validator("occurred_at")
    @classmethod
    def normalize_occurred_at(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("occurred_at must include a UTC offset")
        return value.astimezone(timezone.utc)


class WorkoutDetailPublishedRevision(_WorkoutDetailRevisionData):
    event_type: Literal["published"]
    generation_id: UUID
    generation_number: int = Field(ge=1)
    root_content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


class WorkoutDetailDeletedRevision(_WorkoutDetailRevisionData):
    event_type: Literal["deleted"]
    generation_id: None = None
    generation_number: int | None = Field(default=None, ge=1)
    root_content_hash: None = None


WorkoutDetailRevisionData = Annotated[
    WorkoutDetailPublishedRevision | WorkoutDetailDeletedRevision,
    Field(discriminator="event_type"),
]


class WorkoutDetailRevisionEnvelope(BaseModel):
    """Small identity/revision/state message; samples and user PII stay in OW."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["workout_detail.revision.v1"] = WORKOUT_DETAIL_REVISION_EVENT_TYPE
    data: WorkoutDetailRevisionData


__all__ = [
    "WORKOUT_DETAIL_REVISION_EVENT_TYPE",
    "WORKOUT_DETAIL_REVISION_SCHEMA_VERSION",
    "WorkoutDetailDeletedRevision",
    "WorkoutDetailPublishedRevision",
    "WorkoutDetailRevisionData",
    "WorkoutDetailRevisionEnvelope",
]
