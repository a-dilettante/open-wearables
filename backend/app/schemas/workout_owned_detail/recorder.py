"""Bounded read contracts for exact Garmin recorder evidence."""

from typing import Literal
from uuid import UUID

from pydantic import Field, JsonValue, field_validator

from app.schemas.workout_owned_detail.manifest import OwnedDetailModel, _check_metadata

RECORDER_SCHEMA_VERSION = 1
RECORDER_PAGE_LIMIT = 500
RECORDER_SECTIONS = frozenset(
    {"session", "lap", "length", "split", "set", "timer_event", "workout", "workout_step", "device"}
)
GARMIN_METRICS = frozenset(
    {
        "heart_rate",
        "speed",
        "cadence",
        "power",
        "elevation",
        "distance",
        "air_temperature",
        "running_vertical_oscillation",
        "running_ground_contact_time",
        "running_stride_length",
        "running_vertical_ratio",
        "running_stance_time_balance",
    }
)


class RecorderCapability(OwnedDetailModel):
    status: Literal["available", "absent", "pending", "failed"]
    entry_count: int = Field(ge=0)


class RecorderSection(OwnedDetailModel):
    entry_count: int = Field(ge=0)
    content_hash: str = Field(pattern=r"^[0-9a-f]{64}$")


class RecorderManifest(OwnedDetailModel):
    hash_version: Literal[1, 2] = 1
    provider: Literal["garmin"] = "garmin"
    schema_version: Literal[1] = RECORDER_SCHEMA_VERSION
    generation_id: UUID
    source_revision: str = Field(max_length=255)
    source_connection_revision: str = Field(max_length=255)
    capabilities: dict[str, RecorderCapability]
    sections: dict[str, RecorderSection]


class RecorderEntry(OwnedDetailModel):
    section: str = Field(max_length=32)
    index: int = Field(ge=0)
    data: dict[str, JsonValue]

    @field_validator("data")
    @classmethod
    def bounded_data(cls, value: dict[str, JsonValue]) -> dict[str, JsonValue]:
        _check_metadata(value, "recorder entry")
        return value


class RecorderPage(OwnedDetailModel):
    schema_version: Literal[1] = RECORDER_SCHEMA_VERSION
    generation_id: UUID
    source_revision: str
    entries: list[RecorderEntry] = Field(max_length=RECORDER_PAGE_LIMIT)
    next_cursor: int | None
    total_entries: int = Field(ge=0)


class GarminStreamProvenance(OwnedDetailModel):
    association: Literal["exact_workout"] = "exact_workout"
    provider: Literal["garmin"] = "garmin"
    source_name: Literal["Garmin FIT"] = "Garmin FIT"
    source_revision: str = Field(max_length=255)
    source_connection_revision: str = Field(max_length=255)
