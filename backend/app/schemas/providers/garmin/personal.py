"""Owner-scoped Garmin Personal API responses; never include credentials."""

from datetime import date, datetime
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, Field, JsonValue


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
    unsupported_windows: int = 0


class PersonalCoverage(BaseModel):
    endpoints: list[PersonalEndpointCoverage]
    records: int
    active: bool = Field(description="Historical checkpoints are pending or running.")
    live_active: bool = Field(default=False, description="The recent-days live pass is pending or running.")


class PersonalProjectionReceipt(BaseModel):
    normalized_hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    normalizer_version: str
    normalized_at: AwareDatetime
    source_activity_ids: list[str] = Field(default_factory=list)
    input_fingerprint: str | None = Field(None, pattern=r"^[0-9a-f]{64}$")


class PersonalReplayFailure(BaseModel):
    record_id: UUID
    error_code: str


class PersonalReplayResult(BaseModel):
    processed: int = 0
    skipped: int = 0
    failed: int = 0
    unsupported: int = 0
    next_cursor: UUID | None = None
    has_more: bool = False
    failures: list[PersonalReplayFailure] = Field(default_factory=list)
    downloaded: int = 0
    unavailable: int = 0
    deferred: bool = False
    retry_after: int = 0
    oldest_processed_date: date | None = None


class PersonalReplayProgress(BaseModel):
    """Current-version durable totals; records and failures survive operator restarts."""

    normalizer_version: str
    saved_originals: int = 0
    remaining_originals: int = Field(
        0,
        description="Raw originals without a current-version attempt; composite freshness is checked during the scan",
    )
    missing_originals: int = 0
    unavailable_originals: int = 0
    failed_originals: int = 0
    processed: int = 0
    skipped: int = 0
    failed: int = 0
    unavailable: int = 0
    timed_out: int = 0
    malformed: int = 0
    unsupported: int = 0
    oldest_processed_date: date | None = None


class PersonalRecordRead(BaseModel):
    id: UUID
    endpoint: str
    request_key: str
    observed_date: date
    fetched_at: datetime
    has_binary: bool
    payload: JsonValue
    source_revision: str | None = None
    source_revision_at: datetime | None = None
    source_activity_ids: list[str] = Field(default_factory=list)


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
