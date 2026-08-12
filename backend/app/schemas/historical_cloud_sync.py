"""Typed contracts for durable cloud-provider historical callback evidence."""

from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class HistoricalProviderCorrelationMode(StrEnum):
    PROVIDER_REQUEST_ID = "provider_request_id"
    ACTIVE_REQUEST = "active_request"


class HistoricalProviderRequestState(StrEnum):
    PENDING = "pending"
    PROVIDER_ACCEPTED = "provider_accepted"
    RECEIVING = "receiving"
    PAUSED = "paused"
    COMPLETED = "completed"
    PARTIAL = "partial"
    FAILED = "failed"
    CANCELLED = "cancelled"
    EXPIRED = "expired"


class HistoricalCallbackReceiptState(StrEnum):
    RECEIVED = "received"
    PROCESSING = "processing"
    MATERIALIZED = "materialized"
    FAILED = "failed"
    DEAD_LETTER = "dead_letter"
    IGNORED = "ignored"


class HistoricalCallbackDisposition(StrEnum):
    PENDING = "pending"
    CANONICALIZED = "canonicalized"
    DROPPED = "dropped"


class HistoricalCallbackDropReason(StrEnum):
    VALIDATION_ERROR = "validation_error"
    UNSUPPORTED_TYPE = "unsupported_type"
    MISSING_IDENTITY = "missing_identity"
    NOT_MATERIALIZED = "not_materialized"
    DUPLICATE = "duplicate"
    OUTSIDE_WINDOW = "outside_window"
    PROVIDER_LIMITED = "provider_limited"
    ACCOUNT_DELETED = "account_deleted"


class HistoricalProviderRequestCreate(BaseModel):
    session_id: UUID
    provider: str = Field(min_length=1, max_length=32)
    provider_user_id: str = Field(min_length=1, max_length=255)
    request_type: str = Field(min_length=1, max_length=64)
    idempotency_key: str = Field(min_length=1, max_length=160)
    correlation_mode: HistoricalProviderCorrelationMode
    provider_request_id: str | None = Field(default=None, min_length=1, max_length=160)
    requested_from: datetime
    requested_to: datetime
    deadline_at: datetime

    @field_validator("requested_from", "requested_to", "deadline_at")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_request(self) -> Self:
        if self.requested_to <= self.requested_from:
            raise ValueError("requested_to must be after requested_from")
        return self


class HistoricalCallbackItemCreate(BaseModel):
    original_index: int = Field(ge=0)
    provider_item_id: str | None = Field(default=None, max_length=200)
    original_payload: dict[str, Any]


class HistoricalCallbackReceiptCreate(BaseModel):
    provider: str = Field(min_length=1, max_length=32)
    provider_user_id: str = Field(min_length=1, max_length=255)
    request_type: str = Field(min_length=1, max_length=64)
    callback_identity: str = Field(min_length=1, max_length=200)
    raw_body: bytes
    payload: dict[str, Any]
    items: list[HistoricalCallbackItemCreate]
    provider_request_id: str | None = Field(default=None, min_length=1, max_length=160)

    @model_validator(mode="after")
    def unique_original_indexes(self) -> Self:
        indexes = [item.original_index for item in self.items]
        if len(indexes) != len(set(indexes)):
            raise ValueError("callback item original indexes must be unique")
        return self


class HistoricalCallbackItemDispositionUpdate(BaseModel):
    disposition: HistoricalCallbackDisposition
    drop_reason: HistoricalCallbackDropReason | None = None
    drop_detail: str | None = Field(default=None, max_length=500)
    canonical_workout_ids: list[UUID] = Field(default_factory=list)
    canonical_metric_ids: list[UUID] = Field(default_factory=list)
    canonical_sleep_ids: list[UUID] = Field(default_factory=list)
    normalized_values: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def validate_disposition(self) -> Self:
        canonical_ids = [
            *self.canonical_workout_ids,
            *self.canonical_metric_ids,
            *self.canonical_sleep_ids,
        ]
        if self.disposition == HistoricalCallbackDisposition.PENDING:
            raise ValueError("a materialization update cannot restore a pending disposition")
        if self.disposition == HistoricalCallbackDisposition.CANONICALIZED:
            if self.drop_reason is not None or not canonical_ids:
                raise ValueError("canonicalized items require canonical IDs and cannot have a drop reason")
        elif self.drop_reason is None or canonical_ids:
            raise ValueError("dropped items require a bounded reason and cannot have canonical IDs")
        return self


class HistoricalProviderRequestProjection(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    session_id: UUID
    user_id: UUID
    provider: str
    provider_user_id: str
    request_type: str
    correlation_mode: HistoricalProviderCorrelationMode
    provider_request_id: str | None
    requested_from: datetime
    requested_to: datetime
    state: HistoricalProviderRequestState
    attempt_count: int
    deadline_at: datetime
    error_code: str | None


class HistoricalPullRequestProjection(HistoricalProviderRequestProjection):
    run_id: str
    task_id: str
    replayed: bool = False
    coalesced: bool = False


class HistoricalCallbackReceiptProjection(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    provider_request_id: UUID
    callback_identity: str
    payload_checksum: str
    state: HistoricalCallbackReceiptState
    attempt_count: int


class HistoricalCallbackReceiptResult(BaseModel):
    receipt: HistoricalCallbackReceiptProjection
    replayed: bool
