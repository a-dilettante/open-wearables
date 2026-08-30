"""Typed provider-resource invalidation webhook contract."""

from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator


class WellnessSourceDeletedCounts(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_records: int = Field(ge=0)
    data_points: int = Field(ge=0)
    health_scores: int = Field(ge=0)


class WellnessSourceInvalidationWebhookData(BaseModel):
    """A durable, bounded receipt for one revoked provider resource."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    receipt_id: UUID
    revision: int = Field(ge=1)
    user_id: UUID
    provider: str = Field(min_length=1, max_length=50)
    resource_type: str = Field(min_length=1, max_length=64)
    provider_resource_id: str = Field(min_length=1, max_length=255)
    invalidated_at: AwareDatetime
    affected_start: AwareDatetime | None = None
    affected_end: AwareDatetime | None = None
    deleted: WellnessSourceDeletedCounts

    @model_validator(mode="after")
    def validate_half_open_range(self) -> "WellnessSourceInvalidationWebhookData":
        if (self.affected_start is None) != (self.affected_end is None):
            raise ValueError("affected_start and affected_end must both be present or both be null")
        if (
            self.affected_start is not None
            and self.affected_end is not None
            and self.affected_start >= self.affected_end
        ):
            raise ValueError("affected range must be non-empty and half-open")
        return self


__all__ = ["WellnessSourceDeletedCounts", "WellnessSourceInvalidationWebhookData"]
