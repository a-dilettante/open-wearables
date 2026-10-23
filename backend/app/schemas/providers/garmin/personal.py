"""Owner-scoped Garmin Personal API responses; never include credentials."""

from datetime import date, datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, JsonValue


class PersonalStatus(BaseModel):
    configured: bool
    connected: bool
    auth_mode: str | None = None
    key_configured: bool
    history_start: date
    token_expires_at: datetime | None = None


class PersonalEndpointCoverage(BaseModel):
    endpoint: str
    lane: Literal["historical", "live"]
    status: str
    next_date: date | None = None
    cursor: str | None = None
    error_code: str | None = None
    updated_at: datetime
    record_count: int = 0
    earliest_date: date | None = None
    latest_date: date | None = None
    successful_windows: int = 0
    empty_windows: int = 0
    unavailable_windows: int = 0
    failed_windows: int = 0


class PersonalCoverage(BaseModel):
    endpoints: list[PersonalEndpointCoverage]
    records: int
    active: bool


class PersonalRecordRead(BaseModel):
    id: UUID
    endpoint: str
    request_key: str
    observed_date: date
    fetched_at: datetime
    has_binary: bool
    payload: JsonValue


class PersonalRecordsRead(BaseModel):
    records: list[PersonalRecordRead]
    total: int


class PersonalSyncRequest(BaseModel):
    historical: bool = True
    retry_endpoints: list[str] | None = Field(default=None, min_length=1, max_length=26)


class PersonalSyncQueued(BaseModel):
    task_id: str
    status: Literal["queued"] = "queued"


class PersonalBatchResult(BaseModel):
    processed: int = 0
    pending: bool = False
    retry_after: int = Field(default=5, ge=1)
