"""Durable historical synchronization contracts for SDK history uploads."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any, Literal, Self
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.schemas.enums import ProviderName
from app.schemas.providers.mobile_sdk import SyncRequestData
from app.utils.dates import ZoneOffset


def historical_materialization_delivery_checksum(payload: dict[str, Any]) -> str:
    """Hash the complete immutable delivery authority except the checksum itself."""
    checksum_payload = {key: value for key, value in payload.items() if key != "delivery_checksum"}
    return hashlib.sha256(json.dumps(checksum_payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class HistoricalSyncSessionState(StrEnum):
    ACCEPTED = "accepted"
    PROCESSING = "processing"
    PERSISTED = "persisted"
    FAILED = "failed"
    COMPLETE = "complete"
    EMPTY = "empty"
    CAPPED = "capped"
    CANCELLED = "cancelled"
    PAUSED = "paused"
    EXPIRED = "expired"


class HistoricalSyncBatchState(StrEnum):
    ACCEPTED = "accepted"
    PROCESSING = "processing"
    PERSISTED = "persisted"
    FAILED = "failed"
    DEAD_LETTER = "dead_letter"


class HistoricalSyncScope(StrEnum):
    APPLE_COACHING_V1 = "apple_coaching_v1"


APPLE_COACHING_V1_TYPE_MANIFEST: tuple[str, ...] = (
    "HKWorkoutTypeIdentifier",
    "HKQuantityTypeIdentifierHeartRate",
    "HKQuantityTypeIdentifierRestingHeartRate",
    "HKQuantityTypeIdentifierHeartRateVariabilitySDNN",
    "HKQuantityTypeIdentifierVO2Max",
    "HKCategoryTypeIdentifierSleepAnalysis",
    "HKQuantityTypeIdentifierActiveEnergyBurned",
    "HKQuantityTypeIdentifierStepCount",
)


class HistoricalSyncTypeOutcomeState(StrEnum):
    READABLE_SAMPLES = "queried_readable_samples"
    NO_READABLE_SAMPLES = "queried_no_readable_samples"
    UNSUPPORTED = "unsupported"
    RETRYABLE_FAILURE = "retryable_failure"


class HistoricalSyncTypeOutcome(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type_identifier: str = Field(min_length=1, max_length=100)
    state: HistoricalSyncTypeOutcomeState
    completed_from: datetime
    completed_through: datetime
    readable_samples: int = Field(default=0, ge=0)
    error_code: str | None = Field(default=None, max_length=64)

    @field_validator("completed_from", "completed_through")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_outcome(self) -> Self:
        if self.completed_through <= self.completed_from:
            raise ValueError("completed_through must be after completed_from")
        if self.state == HistoricalSyncTypeOutcomeState.READABLE_SAMPLES and self.readable_samples == 0:
            raise ValueError("queried_readable_samples requires readable_samples > 0")
        if self.state != HistoricalSyncTypeOutcomeState.READABLE_SAMPLES and self.readable_samples != 0:
            raise ValueError("only queried_readable_samples may report readable samples")
        if self.state == HistoricalSyncTypeOutcomeState.RETRYABLE_FAILURE and not self.error_code:
            raise ValueError("retryable_failure requires error_code")
        if self.state != HistoricalSyncTypeOutcomeState.RETRYABLE_FAILURE and self.error_code is not None:
            raise ValueError("error_code is reserved for retryable_failure")
        return self


class HistoricalSyncSessionCreate(BaseModel):
    provider: ProviderName
    source_installation_id: str = Field(min_length=1, max_length=100)
    request_id: str = Field(min_length=1, max_length=100)
    idempotency_key: str = Field(min_length=1, max_length=100)
    requested_from: datetime
    requested_to: datetime
    scope_id: HistoricalSyncScope | None = None
    requested_type_manifest: list[str] = Field(default_factory=list, max_length=100)
    sdk_version: str | None = Field(default=None, min_length=1, max_length=64)
    platform_version: str | None = Field(default=None, min_length=1, max_length=64)
    discovered_items: int | None = Field(default=None, ge=0)
    provider_available_from: datetime | None = None

    @field_validator("requested_from", "requested_to", "provider_available_from")
    @classmethod
    def require_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)

    @field_validator("provider")
    @classmethod
    def require_external_provider(cls, value: ProviderName) -> ProviderName:
        if value in (ProviderName.UNKNOWN, ProviderName.INTERNAL):
            raise ValueError("provider must identify an external data source")
        return value

    @model_validator(mode="after")
    def validate_range(self) -> Self:
        if self.requested_to <= self.requested_from:
            raise ValueError("requested_to must be after requested_from")
        if self.requested_to - self.requested_from > timedelta(days=365):
            raise ValueError("historical sync range cannot exceed 365 days")
        if self.provider_available_from is not None and self.provider_available_from > self.requested_to:
            raise ValueError("provider_available_from cannot be after requested_to")
        if self.provider == ProviderName.APPLE:
            if self.scope_id != HistoricalSyncScope.APPLE_COACHING_V1:
                raise ValueError("Apple historical sessions require apple_coaching_v1")
            if tuple(self.requested_type_manifest) != APPLE_COACHING_V1_TYPE_MANIFEST:
                raise ValueError("requested_type_manifest must exactly match apple_coaching_v1")
            if self.sdk_version is None or self.platform_version is None:
                raise ValueError("Apple historical sessions require sdk_version and platform_version")
        elif self.scope_id is not None or self.requested_type_manifest or self.sdk_version or self.platform_version:
            raise ValueError("versioned coaching scope metadata is supported only for Apple")
        return self


class HistoricalSyncTypeOutcomesUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    outcomes: list[HistoricalSyncTypeOutcome]

    @model_validator(mode="after")
    def require_unique_types(self) -> Self:
        identifiers = [outcome.type_identifier for outcome in self.outcomes]
        if len(identifiers) != len(set(identifiers)):
            raise ValueError("type outcomes must be unique")
        return self


class HistoricalSyncCheckpointBatchReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ordinal: int = Field(ge=0)
    idempotency_key: str = Field(min_length=1, max_length=100)
    payload_checksum: str = Field(pattern=r"^[0-9a-f]{64}$")


class HistoricalSyncCheckpointCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    milestone_days: Literal[7, 28, 90, 365]
    covered_from: datetime
    covered_through: datetime
    type_outcomes: list[HistoricalSyncTypeOutcome]
    discovered_items: int = Field(ge=0)
    final_batch_ordinal: int | None = Field(default=None, ge=0)
    batch_receipts: list[HistoricalSyncCheckpointBatchReceipt]

    @field_validator("covered_from", "covered_through")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        return HistoricalSyncTypeOutcome.require_utc(value)

    @model_validator(mode="after")
    def validate_checkpoint(self) -> Self:
        if self.covered_through <= self.covered_from:
            raise ValueError("covered_through must be after covered_from")
        if (self.final_batch_ordinal is None) != (not self.batch_receipts):
            raise ValueError("final_batch_ordinal and batch_receipts must both be present or empty")
        if self.final_batch_ordinal is not None and {receipt.ordinal for receipt in self.batch_receipts} != set(
            range(self.final_batch_ordinal + 1)
        ):
            raise ValueError("checkpoint receipts must contain every ordinal through final_batch_ordinal")
        return self


class HistoricalSyncCheckpointState(StrEnum):
    PENDING_PERSISTENCE = "pending_persistence"
    PENDING_CIRCLE = "pending_circle"
    CANDIDATE_DELIVERED = "candidate_delivered"
    ACKNOWLEDGED = "acknowledged"


class HistoricalSyncCheckpointProjection(HistoricalSyncCheckpointCreate):
    state: HistoricalSyncCheckpointState


class HistoricalSyncOutcomeBatchReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid")

    batch_id: UUID
    payload_checksum: str = Field(pattern=r"^[0-9a-f]{64}$")
    persisted_items: int = Field(ge=0)


class HistoricalSyncDiscoveryUpdate(BaseModel):
    discovered_items: int = Field(ge=0)
    final_batch_ordinal: int | None = Field(default=None, ge=0)
    provider_available_from: datetime | None = None

    @field_validator("provider_available_from")
    @classmethod
    def require_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def require_manifest(self) -> Self:
        if self.discovered_items == 0 and self.final_batch_ordinal is not None:
            raise ValueError("an empty discovery cannot declare a final batch ordinal")
        if self.discovered_items > 0 and self.final_batch_ordinal is None:
            raise ValueError("a non-empty discovery requires final_batch_ordinal")
        return self


class HistoricalSyncBatchCreate(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=100)
    ordinal: int = Field(ge=0)
    source_from: datetime
    source_to: datetime
    data: SyncRequestData = Field(default_factory=SyncRequestData)

    @field_validator("source_from", "source_to")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_range(self) -> Self:
        if self.source_to <= self.source_from:
            raise ValueError("source_to must be after source_from")
        return self

    @property
    def accepted_items(self) -> int:
        return len(self.data.records) + len(self.data.sleep) + len(self.data.workouts)

    def canonical_payload(self) -> dict[str, Any]:
        return {
            "ordinal": self.ordinal,
            "source_from": self.source_from.isoformat(timespec="milliseconds"),
            "source_to": self.source_to.isoformat(timespec="milliseconds"),
            "data": self.data.model_dump(mode="json", by_alias=True),
        }


class HistoricalSyncBatchReceipt(BaseModel):
    sync_session_id: UUID
    batch_id: UUID
    task_id: str
    accepted_items: int
    payload_checksum: str = Field(pattern=r"^[0-9a-f]{64}$")
    session_revision: int
    state: HistoricalSyncBatchState


class HistoricalSyncBatchPersisted(BaseModel):
    persisted_items: int = Field(ge=0)
    rejected_items: int = Field(default=0, ge=0)


class HistoricalSyncCircleAcknowledgement(BaseModel):
    materialized_items: int = Field(ge=0)


class HistoricalSyncSessionCoverageAcknowledgement(BaseModel):
    covered_from: datetime
    covered_through: datetime

    @field_validator("covered_from", "covered_through")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_range(self) -> Self:
        if self.covered_through <= self.covered_from:
            raise ValueError("covered_through must be after covered_from")
        return self


class HistoricalSyncTerminalUpdate(BaseModel):
    state: HistoricalSyncSessionState
    error_code: str | None = Field(default=None, max_length=64)

    @model_validator(mode="after")
    def require_transport_outcome(self) -> Self:
        allowed = {
            HistoricalSyncSessionState.EMPTY,
            HistoricalSyncSessionState.CAPPED,
            HistoricalSyncSessionState.CANCELLED,
            HistoricalSyncSessionState.PAUSED,
            HistoricalSyncSessionState.EXPIRED,
            HistoricalSyncSessionState.FAILED,
        }
        if self.state not in allowed:
            raise ValueError("state is not an SDK-reported transport outcome")
        return self


class HistoricalSyncBatchProjection(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    session_id: UUID
    ordinal: int
    state: HistoricalSyncBatchState
    accepted_items: int
    persisted_items: int
    materialized_items: int
    rejected_items: int
    coverage_proven: bool
    attempt_count: int
    priority: int
    source_from: datetime
    source_to: datetime
    circle_covered_from: datetime | None
    circle_covered_through: datetime | None


class HistoricalSyncBatchResumeProjection(BaseModel):
    """Stable server receipt used to recover local upload state after reconnect."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    session_id: UUID
    ordinal: int
    idempotency_key: str
    payload_checksum: str
    task_id: str
    receipt_session_revision: int
    state: HistoricalSyncBatchState
    accepted_items: int
    persisted_items: int
    materialized_items: int
    rejected_items: int
    source_from: datetime
    source_to: datetime


class HistoricalSyncSessionProjection(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    user_id: UUID
    provider: str
    source_installation_id: str
    request_id: str
    scope_id: HistoricalSyncScope | None
    requested_type_manifest: list[str]
    sdk_version: str | None
    platform_version: str | None
    type_outcomes: list[HistoricalSyncTypeOutcome]
    checkpoints: list[HistoricalSyncCheckpointProjection]
    priority: int
    requested_from: datetime
    requested_to: datetime
    provider_available_from: datetime | None
    state: HistoricalSyncSessionState
    reported_terminal_state: HistoricalSyncSessionState | None
    discovered_items: int | None
    discovery_complete: bool
    final_batch_ordinal: int | None
    accepted_items: int
    persisted_items: int
    materialized_items: int
    rejected_items: int
    covered_from: datetime | None
    covered_through: datetime | None
    last_batch_ordinal: int | None
    revision: int
    started_at: datetime
    updated_at: datetime
    terminal_at: datetime | None
    error_code: str | None


class HistoricalSyncCanonicalSource(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: str = Field(min_length=1, max_length=32)
    source: str | None = Field(default=None, max_length=255)
    device: str | None = Field(default=None, max_length=255)
    device_type: str | None = Field(max_length=32)
    source_name: str | None = Field(default=None, max_length=255)
    device_model: str | None = Field(default=None, max_length=255)
    upstream_source_key: str | None = Field(default=None, max_length=100)
    recording_method: str | None = Field(default=None, max_length=32)


class HistoricalSyncWorkoutSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    duration_seconds: float | None = Field(default=None, ge=0)
    distance_meters: float | None = Field(default=None, ge=0)
    elevation_gain_meters: float | None = None
    energy_kcal: float | None = Field(default=None, ge=0)
    heart_rate_avg_bpm: int | None = Field(default=None, ge=0)
    heart_rate_max_bpm: int | None = Field(default=None, ge=0)


class HistoricalSyncCanonicalWorkout(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ow_event_record_id: UUID
    external_id: str | None = Field(default=None, max_length=255)
    input_item_keys: list[str] = Field(min_length=1)
    normalized_type: str = Field(min_length=1, max_length=64)
    start_at: datetime
    end_at: datetime | None = None
    source: HistoricalSyncCanonicalSource
    summary: HistoricalSyncWorkoutSummary

    @field_validator("start_at", "end_at")
    @classmethod
    def require_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)


class HistoricalSyncCanonicalMetric(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ow_sample_id: UUID
    external_id: str | None = Field(default=None, max_length=255)
    input_item_keys: list[str] = Field(min_length=1)
    normalized_series_type: str = Field(min_length=1, max_length=64)
    recorded_at: datetime
    zone_offset: ZoneOffset = ...
    normalized_value: float
    unit: str | None = Field(default=None, max_length=32)
    source: HistoricalSyncCanonicalSource
    measurement_definition: str = Field(min_length=1, max_length=100)
    measurement_context: str = Field(min_length=1, max_length=32)
    provider_resource_id: str | None = Field(default=None, max_length=255)
    is_daily_total: bool = False

    @field_validator("recorded_at")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        normalized = HistoricalSyncCanonicalWorkout.require_utc(value)
        assert normalized is not None
        return normalized


class HistoricalSyncSleepSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    duration_seconds: float | None = Field(default=None, ge=0)
    total_minutes: float | None = Field(default=None, ge=0)
    in_bed_minutes: float | None = Field(default=None, ge=0)
    deep_minutes: float | None = Field(default=None, ge=0)
    rem_minutes: float | None = Field(default=None, ge=0)
    light_minutes: float | None = Field(default=None, ge=0)
    awake_minutes: float | None = Field(default=None, ge=0)
    efficiency_percent: float | None = Field(default=None, ge=0, le=100)


class HistoricalSyncCanonicalSleep(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ow_event_record_id: UUID
    external_id: str | None = Field(default=None, max_length=255)
    input_item_keys: list[str] = Field(min_length=1)
    start_at: datetime
    end_at: datetime
    zone_offset: ZoneOffset = ...
    is_nap: bool | None
    source: HistoricalSyncCanonicalSource
    summary: HistoricalSyncSleepSummary

    @field_validator("start_at", "end_at")
    @classmethod
    def require_utc(cls, value: datetime) -> datetime:
        normalized = HistoricalSyncCanonicalWorkout.require_utc(value)
        assert normalized is not None
        return normalized


class HistoricalSyncCanonicalBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    workouts: list[HistoricalSyncCanonicalWorkout] = Field(default_factory=list)
    metrics: list[HistoricalSyncCanonicalMetric] = Field(default_factory=list)
    sleep_sessions: list[HistoricalSyncCanonicalSleep] = Field(default_factory=list)

    def represented_item_keys(self) -> set[str]:
        return {
            item_key
            for row in [*self.workouts, *self.metrics, *self.sleep_sessions]
            for item_key in row.input_item_keys
        }


class HistoricalSyncOriginalBatchData(BaseModel):
    model_config = ConfigDict(extra="forbid")

    records: list[dict[str, object]] = Field(default_factory=list)
    sleep: list[dict[str, object]] = Field(default_factory=list)
    workouts: list[dict[str, object]] = Field(default_factory=list)

    def item_keys(self) -> set[str]:
        return {
            f"{collection}:{index}"
            for collection, rows in (
                ("records", self.records),
                ("sleep", self.sleep),
                ("workouts", self.workouts),
            )
            for index in range(len(rows))
        }


class HistoricalSyncDroppedItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    collection: Literal["records", "sleep", "workouts"]
    index: int = Field(ge=0)
    loc: str = Field(default="", max_length=255)
    msg: str | None = Field(default=None, max_length=500)
    type: str | None = Field(default=None, max_length=100)

    @property
    def item_key(self) -> str:
        return f"{self.collection}:{self.index}"


class HistoricalSyncMaterializationEnvelope(BaseModel):
    model_config = ConfigDict(extra="forbid")

    ow_user_id: UUID
    sync_session_id: UUID
    batch_id: UUID
    correlation_id: str = Field(min_length=1, max_length=100)
    idempotency_key: str = Field(min_length=1, max_length=100)
    payload_checksum: str = Field(pattern=r"^[0-9a-f]{64}$")
    delivery_checksum: str = Field(pattern=r"^[0-9a-f]{64}$")
    provider: str = Field(min_length=1, max_length=32)
    scope_id: HistoricalSyncScope | None = None
    requested_type_manifest: list[str] = Field(default_factory=list)
    sdk_version: str | None = Field(default=None, max_length=64)
    platform_version: str | None = Field(default=None, max_length=64)
    type_outcomes: list[HistoricalSyncTypeOutcome] = Field(default_factory=list)
    ordinal: int = Field(ge=0)
    session_revision: int = Field(ge=1)
    accepted_items: int = Field(ge=0)
    persisted_items: int = Field(ge=0)
    coverage_proven: bool = Field(default=False, strict=True)
    requested_from: datetime
    requested_to: datetime
    provider_available_from: datetime | None
    source_from: datetime
    source_to: datetime
    persisted_at: datetime
    data: HistoricalSyncOriginalBatchData
    canonical: HistoricalSyncCanonicalBatch
    dropped_items: list[HistoricalSyncDroppedItem] = Field(default_factory=list)

    @field_validator(
        "requested_from",
        "requested_to",
        "provider_available_from",
        "source_from",
        "source_to",
        "persisted_at",
    )
    @classmethod
    def require_utc(cls, value: datetime | None) -> datetime | None:
        return HistoricalSyncCanonicalWorkout.require_utc(value)

    @model_validator(mode="after")
    def validate_authority(self) -> Self:
        if self.persisted_items > self.accepted_items:
            raise ValueError("persisted_items cannot exceed accepted_items")
        if self.requested_to <= self.requested_from:
            raise ValueError("requested_to must be after requested_from")
        if self.source_to <= self.source_from:
            raise ValueError("source_to must be after source_from")
        if self.source_from < self.requested_from or self.source_to > self.requested_to:
            raise ValueError("batch source range must be inside the requested range")
        if self.provider_available_from is not None and self.provider_available_from > self.requested_to:
            raise ValueError("provider_available_from cannot be after requested_to")
        if self.coverage_proven:
            raise ValueError("batch materialization cannot prove session coverage")
        if self.provider == "apple" and (
            self.scope_id != HistoricalSyncScope.APPLE_COACHING_V1
            or tuple(self.requested_type_manifest) != APPLE_COACHING_V1_TYPE_MANIFEST
            or self.sdk_version is None
            or self.platform_version is None
        ):
            raise ValueError("Apple materialization must carry exact apple_coaching_v1 authority")
        original_keys = self.data.item_keys()
        dropped_keys = {item.item_key for item in self.dropped_items}
        represented_keys = self.canonical.represented_item_keys()
        if len(original_keys) != self.accepted_items:
            raise ValueError("accepted_items must equal original durable item count")
        if dropped_keys & represented_keys:
            raise ValueError("a dropped item cannot also be represented canonically")
        if represented_keys | dropped_keys != original_keys:
            raise ValueError("every original item must be canonical or explicitly dropped")
        if self.persisted_items != len(original_keys - dropped_keys):
            raise ValueError("persisted_items must equal original items not dropped by OW")
        canonical_sources = [
            row.source.provider
            for row in [*self.canonical.workouts, *self.canonical.metrics, *self.canonical.sleep_sessions]
        ]
        if any(provider != self.provider for provider in canonical_sources):
            raise ValueError("canonical source provider must match the session provider")
        checksum_payload = self.model_dump(mode="json", exclude={"delivery_checksum"})
        expected_checksum = historical_materialization_delivery_checksum(checksum_payload)
        if self.delivery_checksum != expected_checksum:
            raise ValueError("delivery_checksum does not match immutable envelope")
        return self


class HistoricalSyncMaterializationCommit(BaseModel):
    sync_session_id: UUID
    batch_id: UUID
    materialized_items: int = Field(ge=0)
    covered_from: datetime | None = None
    covered_through: datetime | None = None
    readiness_revision: int = Field(ge=1)
    replayed: bool

    @field_validator("covered_from", "covered_through")
    @classmethod
    def require_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_range(self) -> Self:
        if self.covered_from is not None or self.covered_through is not None:
            raise ValueError("ordinary batch acknowledgement cannot establish coverage")
        return self


class HistoricalSyncSessionOutcome(BaseModel):
    """Immutable, revisioned source outcome delivered to Circle."""

    model_config = ConfigDict(extra="forbid")

    ow_user_id: UUID
    sync_session_id: UUID
    correlation_id: str = Field(min_length=1, max_length=100)
    idempotency_key: str = Field(min_length=1, max_length=160)
    session_revision: int = Field(ge=1)
    provider: str = Field(min_length=1, max_length=32)
    scope_id: HistoricalSyncScope | None = None
    requested_type_manifest: list[str] = Field(default_factory=list)
    sdk_version: str | None = Field(default=None, max_length=64)
    platform_version: str | None = Field(default=None, max_length=64)
    type_outcomes: list[HistoricalSyncTypeOutcome] = Field(default_factory=list)
    milestone_days: Literal[7, 28, 90, 365] | None = None
    batch_receipts: list[HistoricalSyncOutcomeBatchReceipt] = Field(default_factory=list)
    coverage_proven: bool = Field(default=False, strict=True)
    state: Literal[
        "coverage_candidate",
        "complete",
        "empty",
        "capped",
        "failed",
        "cancelled",
        "paused",
        "expired",
    ]
    requested_from: datetime
    requested_to: datetime
    provider_available_from: datetime | None = None
    discovered_items: int = Field(ge=0)
    accepted_items: int = Field(ge=0)
    persisted_items: int = Field(ge=0)
    covered_from: datetime | None = None
    covered_through: datetime | None = None
    occurred_at: datetime
    delivery_checksum: str = Field(pattern=r"^[0-9a-f]{64}$")

    @field_validator(
        "requested_from",
        "requested_to",
        "provider_available_from",
        "covered_from",
        "covered_through",
        "occurred_at",
    )
    @classmethod
    def require_utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a UTC offset")
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def validate_authority(self) -> Self:
        if self.requested_to <= self.requested_from:
            raise ValueError("requested_to must be after requested_from")
        if self.persisted_items > self.accepted_items:
            raise ValueError("persisted_items cannot exceed accepted_items")
        if self.state == "empty" and (
            self.discovered_items != 0 or self.accepted_items != 0 or self.persisted_items != 0
        ):
            raise ValueError("empty outcome requires zero discovered, accepted, and persisted items")
        if self.state == "capped" and self.provider_available_from is None:
            raise ValueError("capped outcome requires provider_available_from")
        if (self.covered_from is None) != (self.covered_through is None):
            raise ValueError("covered range bounds must be present together")
        if self.coverage_proven and self.covered_from is None:
            raise ValueError("proven coverage requires a covered range")
        if self.state == "coverage_candidate" and (self.coverage_proven or self.covered_from is None):
            raise ValueError("coverage_candidate requires an unproven candidate range")
        if self.provider == "apple" and (
            self.scope_id != HistoricalSyncScope.APPLE_COACHING_V1
            or tuple(self.requested_type_manifest) != APPLE_COACHING_V1_TYPE_MANIFEST
            or self.sdk_version is None
            or self.platform_version is None
        ):
            raise ValueError("Apple outcome must carry exact apple_coaching_v1 authority")
        checksum_payload = self.model_dump(mode="json", exclude={"delivery_checksum"})
        if self.delivery_checksum != historical_materialization_delivery_checksum(checksum_payload):
            raise ValueError("delivery_checksum does not match immutable outcome")
        return self


class HistoricalSyncSessionOutcomeAcknowledgement(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sync_session_id: UUID
    session_revision: int = Field(ge=1)
    readiness_revision: int = Field(ge=1)
    materialized_items: int = Field(ge=0)
    covered_from: datetime | None = None
    covered_through: datetime | None = None
    replayed: bool
