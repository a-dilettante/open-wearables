# ruff: noqa: N815

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, Field


class DataTypeCount(BaseModel):
    """Count of records for a specific data type."""

    type: str
    count: int = Field(ge=0)


class TimeRange(BaseModel):
    # startDate is absent when the SDK syncs the full available history (no syncDaysBack
    # limit configured) — both the iOS and Android SDKs omit it in that case.
    startDate: datetime | None = None
    endDate: datetime


class HistoricalDataSyncStartEvent(BaseModel):
    eventType: Literal["historical_data_sync_start"]
    timestamp: datetime
    dataTypeCounts: list[DataTypeCount] = Field(default_factory=list)
    timeRange: TimeRange | None = None


class HistoricalDataTypeSyncEndEvent(BaseModel):
    eventType: Literal["historical_data_type_sync_end"]
    timestamp: datetime
    dataType: str
    success: bool
    recordCount: int | None = None
    durationMs: int | None = None


class DeviceStateEvent(BaseModel):
    eventType: Literal["device_state"]
    timestamp: datetime
    batteryLevel: float | None = Field(None, ge=0.0, le=1.0)
    batteryState: str | None = None
    isLowPowerMode: bool | None = None
    thermalState: str | None = None
    taskType: str | None = None
    availableRamBytes: int | None = None
    totalRamBytes: int | None = None


class EnrichmentPassStartEvent(BaseModel):
    """A workout-detail enrichment pass began."""

    eventType: Literal["enrichment_pass_start"]
    timestamp: datetime
    schemaVersion: int | None = None
    # observer | manual | foreground | sync — kept open so a new trigger cannot 400 a batch.
    reason: str | None = None


class EnrichmentPassSkippedEvent(BaseModel):
    """A pass declined to run. Most often the device has not been unlocked since boot,
    so HealthKit would return empty families over good published data."""

    eventType: Literal["enrichment_pass_skipped"]
    timestamp: datetime
    schemaVersion: int | None = None
    reason: str | None = None
    cause: str | None = None


class EnrichmentPassEndEvent(BaseModel):
    """A pass finished. Carries the only server-visible signal of what HealthKit
    actually yielded, so an all-zero routePoints across many passes is the symptom
    of a route family that is never being collected.

    Every metric is optional: this endpoint is diagnostic, and a stricter contract is
    what previously rejected the whole batch when the SDK added these event types.
    """

    eventType: Literal["enrichment_pass_end"]
    timestamp: datetime
    schemaVersion: int | None = None
    reason: str | None = None
    durationMs: int | None = None
    collected: int | None = Field(None, ge=0)
    routePoints: int | None = Field(None, ge=0)
    heartRatePoints: int | None = Field(None, ge=0)
    uncompressedBytes: int | None = Field(None, ge=0)
    routePending: int | None = Field(None, ge=0)
    historicalProgress: int | None = Field(None, ge=0, le=100)
    countsByState: dict[str, int] = Field(default_factory=dict)
    errorClasses: list[str] = Field(default_factory=list)


SDKLogEvent = Annotated[
    HistoricalDataSyncStartEvent
    | HistoricalDataTypeSyncEndEvent
    | DeviceStateEvent
    | EnrichmentPassStartEvent
    | EnrichmentPassSkippedEvent
    | EnrichmentPassEndEvent,
    Field(discriminator="eventType"),
]


class SDKLogRequest(BaseModel):
    """Top-level request for SDK log events endpoint."""

    sdkVersion: str
    provider: str | None = None
    events: list[SDKLogEvent] = Field(..., min_length=1, max_length=100)
