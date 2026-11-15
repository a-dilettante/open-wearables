"""Typed response contract for demand refreshes of one Strava activity."""

from datetime import timedelta
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue, model_validator

STRAVA_REFRESH_TTL = timedelta(days=7)
RefreshReason = Annotated[str, Field(min_length=1, max_length=96, pattern=r"^[a-z0-9_.-]+$")]
RefreshStatus = Literal["running", "succeeded", "partial", "failed", "unavailable"]


class StravaRefreshComponent(BaseModel):
    """Fetch evidence and the eligible payload for one independent component."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["ready", "empty", "failed", "unavailable"]
    fetched_at: AwareDatetime | None = None
    expires_at: AwareDatetime | None = None
    generation_id: str | None = None
    content_hash: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")] | None = None
    payload: dict[str, JsonValue] | None = None

    @model_validator(mode="after")
    def validate_freshness_evidence(self) -> "StravaRefreshComponent":
        if self.status in {"ready", "empty"}:
            if self.fetched_at is None or self.expires_at is None:
                raise ValueError("successful components require upstream fetch and expiry times")
            if not self.fetched_at < self.expires_at <= self.fetched_at + STRAVA_REFRESH_TTL:
                raise ValueError("component retention must be positive and at most seven days")
            if self.status == "ready" and self.payload is not None and not (self.generation_id and self.content_hash):
                raise ValueError("usable components require committed generation and content identities")
        elif self.payload is not None:
            raise ValueError("unsuccessful components cannot carry usable payloads")
        return self


class StravaRefreshComponents(BaseModel):
    model_config = ConfigDict(extra="forbid")

    detail: StravaRefreshComponent
    streams: StravaRefreshComponent


class StravaActivityRefreshReceipt(BaseModel):
    """Durable OW receipt bound to the caller, source and provider activity."""

    model_config = ConfigDict(extra="forbid")

    refresh_id: str = Field(min_length=1, max_length=255)
    user_id: str
    provider: Literal["strava"] = "strava"
    provider_activity_id: str
    event_record_id: str | None = None
    connection_revision: str | None = None
    status: RefreshStatus
    requested_at: AwareDatetime
    completed_at: AwareDatetime | None = None
    retry_after_s: int | None = Field(default=None, ge=1, le=86_400)
    reason_code: RefreshReason | None = None
    components: StravaRefreshComponents

    @model_validator(mode="after")
    def validate_completion(self) -> "StravaActivityRefreshReceipt":
        if self.status in {"succeeded", "partial"} and self.completed_at is None:
            raise ValueError("successful receipts must have a completion time")
        if self.status in {"succeeded", "partial"} and not self.connection_revision:
            raise ValueError("successful receipts require a connection revision")
        if self.completed_at is not None and self.completed_at < self.requested_at:
            raise ValueError("receipt completion precedes request")
        if self.completed_at is not None:
            for component in (self.components.detail, self.components.streams):
                if component.status in {"ready", "empty"} and not (
                    component.fetched_at is not None and self.requested_at <= component.fetched_at <= self.completed_at
                ):
                    raise ValueError("component was not fetched during this request")
        return self


__all__ = [
    "STRAVA_REFRESH_TTL",
    "RefreshStatus",
    "StravaActivityRefreshReceipt",
    "StravaRefreshComponent",
    "StravaRefreshComponents",
]
