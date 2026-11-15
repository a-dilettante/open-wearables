"""Upload manifest and tombstone contracts for iOS workout-owned detail.

The manifest is the parent of a chunked upload: it declares the logical workout
identity, and per family the content hash, chunk count, point count and byte
count that make "every expected chunk arrived" provable rather than assumed.

Two rules drive the whole shape:

* A family the device could not read is *omitted*, never sent empty. Omission
  means "leave the published family unchanged" - HealthKit cannot tell a denied
  read from an empty one, so an empty payload must never clear published data.
* Impossible data is rejected with a typed reason. Nothing here clamps a
  coordinate, interpolates a teleport or turns a missing value into zero.
"""

import json
import math
from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.schemas.workout_owned_detail.constants import (
    AUTHORITATIVE_AVAILABILITY,
    BOUNDARY_TOLERANCE_US,
    FAMILY_NAMES,
    HEX_64,
    MAX_ACTIVITY_ENTRIES,
    MAX_CHUNKS_PER_FAMILY,
    MAX_EVENT_ENTRIES,
    MAX_METADATA_BYTES,
    MAX_METADATA_DEPTH,
    MAX_ROUTE_PARTS,
    SCHEMA_VERSION,
    AvailabilityState,
    WorkoutEventType,
)

MICROSECONDS_PER_SECOND = 1_000_000


class OwnedDetailModel(BaseModel):
    """Strict base: unknown keys are a contract violation, not something to drop.

    ``allow_inf_nan=False`` rejects NaN and Infinity at parse time so a
    non-finite value can never reach storage or a derived aggregate.
    """

    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


def require_finite(values: list[float], field: str) -> list[float]:
    """Reject NaN and Infinity.

    The message leads with a failure-reason code and never quotes the value:
    a rejected coordinate must be safe to log.
    """
    for value in values:
        if not math.isfinite(value):
            raise ValueError(f"value_out_of_range: non-finite value in {field}")
    return values


def _check_metadata(value: dict[str, Any] | None, field: str) -> dict[str, Any] | None:
    """Bound free-form recorder metadata by nesting depth and serialized size."""
    if value is None:
        return None

    def depth(node: Any, level: int) -> int:
        if level > MAX_METADATA_DEPTH:
            return level
        if isinstance(node, dict):
            return max((depth(child, level + 1) for child in node.values()), default=level)
        if isinstance(node, list):
            return max((depth(child, level + 1) for child in node), default=level)
        return level

    if depth(value, 1) > MAX_METADATA_DEPTH:
        raise ValueError(f"{field} nests deeper than {MAX_METADATA_DEPTH} levels")
    if len(json.dumps(value, separators=(",", ":")).encode()) > MAX_METADATA_BYTES:
        raise ValueError(f"{field} exceeds {MAX_METADATA_BYTES} bytes")
    return value


class IdentityEnvelope(OwnedDetailModel):
    """The logical identity of one HealthKit workout, plus its provenance.

    At least one of ``healthkit_workout_uuid`` and ``healthkit_sync_identifier``
    must be present: without one the upload cannot be resolved to a workout, and
    the server never falls back to matching on a start/end time window.
    """

    provider: str = Field(pattern=r"^apple$")

    healthkit_workout_uuid: str | None = Field(None, max_length=100)
    source_bundle_id: str | None = Field(None, max_length=100)
    healthkit_sync_identifier: str | None = Field(None, max_length=255)
    healthkit_sync_version: int | None = Field(None, ge=0)
    external_uuid: str | None = Field(None, max_length=100)

    source_name: str | None = Field(None, max_length=100)
    source_version: str | None = Field(None, max_length=50)
    device_manufacturer: str | None = Field(None, max_length=100)
    device_model: str | None = Field(None, max_length=100)
    device_product_type: str | None = Field(None, max_length=100)

    original_timezone_offset: str | None = Field(None, max_length=10)

    start_datetime: datetime
    end_datetime: datetime
    workout_type: str = Field(min_length=1, max_length=64)

    @field_validator("start_datetime", "end_datetime")
    @classmethod
    def _require_offset(cls, value: datetime) -> datetime:
        # A naive timestamp cannot be placed on a real timeline, and HealthKit
        # always knows the offset it recorded in.
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamps must carry a UTC offset")
        return value

    @model_validator(mode="after")
    def _check_identity(self) -> "IdentityEnvelope":
        if not self.healthkit_workout_uuid and not self.healthkit_sync_identifier:
            raise ValueError("identity requires healthkit_workout_uuid or healthkit_sync_identifier")
        if self.end_datetime < self.start_datetime:
            raise ValueError("end_datetime precedes start_datetime")
        return self

    @property
    def duration_us(self) -> int:
        return int((self.end_datetime - self.start_datetime).total_seconds() * MICROSECONDS_PER_SECOND)


class RouteBounds(OwnedDetailModel):
    """Cheap serving projection of the route extent. Canonical geometry is in the chunks."""

    min_lat: float = Field(ge=-90.0, le=90.0)
    max_lat: float = Field(ge=-90.0, le=90.0)
    min_lng: float = Field(ge=-180.0, le=180.0)
    max_lng: float = Field(ge=-180.0, le=180.0)

    @model_validator(mode="after")
    def _check_ordering(self) -> "RouteBounds":
        if self.min_lat > self.max_lat or self.min_lng > self.max_lng:
            raise ValueError("bounds minimum exceeds maximum")
        return self


class RoutePartDescriptor(OwnedDetailModel):
    """One ordered ``HKWorkoutRoute`` object inside the route family."""

    part_index: int = Field(ge=0, lt=MAX_ROUTE_PARTS)
    source_route_uuid: str | None = Field(None, max_length=100)
    point_count: int = Field(ge=0)
    content_hash: str = Field(pattern=HEX_64)


class ChunkedFamilyBlock(OwnedDetailModel):
    """Shared declaration for the families whose points arrive as chunks."""

    content_hash: str = Field(pattern=HEX_64)
    chunk_count: int = Field(ge=0, le=MAX_CHUNKS_PER_FAMILY)
    point_count: int = Field(ge=0)
    uncompressed_bytes: int = Field(ge=0)
    availability: AvailabilityState

    @property
    def is_authoritative(self) -> bool:
        return self.availability in AUTHORITATIVE_AVAILABILITY

    @model_validator(mode="after")
    def _check_availability_consistency(self) -> "ChunkedFamilyBlock":
        # A non-authoritative block reports "I could not read this"; it carries
        # no data and leaves whatever is published alone.
        if not self.is_authoritative and (self.chunk_count or self.point_count or self.uncompressed_bytes):
            raise ValueError(f"availability '{self.availability}' cannot carry chunks or points")
        if self.is_authoritative and self.point_count and not self.chunk_count:
            raise ValueError("points declared without any chunk to carry them")
        return self


class RouteFamilyBlock(ChunkedFamilyBlock):
    """The route family. ``chunk_index`` is family-global; ``part_index`` says which part."""

    gap_count: int = Field(ge=0)
    bounds: RouteBounds | None = None
    parts: list[RoutePartDescriptor] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_parts(self) -> "RouteFamilyBlock":
        indexes = [part.part_index for part in self.parts]
        if len(set(indexes)) != len(indexes):
            raise ValueError("duplicate route part_index")
        if indexes and sorted(indexes) != list(range(len(indexes))):
            raise ValueError("route part_index must be contiguous from 0")
        if not self.is_authoritative and self.parts:
            raise ValueError(f"availability '{self.availability}' cannot declare route parts")
        if self.is_authoritative and sum(part.point_count for part in self.parts) != self.point_count:
            raise ValueError("route part point counts do not sum to the family point count")
        return self


class StreamCoverage(OwnedDetailModel):
    """Observed span of a metric, which is not the workout span."""

    observed_from_elapsed_us: int
    observed_through_elapsed_us: int

    @model_validator(mode="after")
    def _check_span(self) -> "StreamCoverage":
        if self.observed_through_elapsed_us < self.observed_from_elapsed_us:
            raise ValueError("coverage ends before it starts")
        return self


class StreamGap(OwnedDetailModel):
    """A declared hole in a metric. Missing is never zero, so gaps are stated, not filled."""

    start_elapsed_us: int
    end_elapsed_us: int

    @model_validator(mode="after")
    def _check_span(self) -> "StreamGap":
        if self.end_elapsed_us < self.start_elapsed_us:
            raise ValueError("gap ends before it starts")
        return self


class StreamProvenance(OwnedDetailModel):
    """Writer and HealthKit ownership result for one sensor stream."""

    association: str = Field(pattern=r"^(exact_workout|unresolved|unknown)$")
    source_bundle_id: str | None = Field(None, max_length=100)
    source_name: str | None = Field(None, max_length=100)
    source_version: str | None = Field(None, max_length=50)
    device_manufacturer: str | None = Field(None, max_length=100)
    device_model: str | None = Field(None, max_length=100)
    device_product_type: str | None = Field(None, max_length=100)
    healthkit_workout_uuid: str | None = Field(None, max_length=100)


class StreamFamilyBlock(ChunkedFamilyBlock):
    """One quantity stream. Each metric keeps its own clock, unit and source."""

    source_key: str = Field(min_length=1, max_length=255)
    unit: str = Field(min_length=1, max_length=50)
    axis: str = Field(pattern=r"^(point|interval)$")
    source_type_identifier: str = Field(min_length=1, max_length=100)
    provenance: StreamProvenance | None = None
    coverage: StreamCoverage | None = None
    gaps: list[StreamGap] = Field(default_factory=list)


class EventEntry(OwnedDetailModel):
    """One ``HKWorkoutEvent``, in recorder order.

    ``end_timestamp`` stays optional because legacy lap events are zero-duration
    markers; back-filling an end would invent structure the recorder never
    reported.
    """

    event_index: int = Field(ge=0)
    event_type: WorkoutEventType
    start_timestamp: datetime
    end_timestamp: datetime | None = None
    start_elapsed_us: int
    end_elapsed_us: int | None = None
    content_id: str = Field(min_length=1, max_length=64)
    source_metadata: dict[str, Any] | None = None

    @field_validator("source_metadata")
    @classmethod
    def _bound_metadata(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        return _check_metadata(value, "source_metadata")

    @model_validator(mode="after")
    def _check_span(self) -> "EventEntry":
        if self.end_timestamp is not None and self.end_timestamp < self.start_timestamp:
            raise ValueError("event ends before it starts")
        if self.end_elapsed_us is not None and self.end_elapsed_us < self.start_elapsed_us:
            raise ValueError("event elapsed span is negative")
        if (self.end_timestamp is None) != (self.end_elapsed_us is None):
            raise ValueError("event end_timestamp and end_elapsed_us must agree on presence")
        return self


class ActivityEntry(OwnedDetailModel):
    """One ``HKWorkoutActivity`` - a multisport leg, transition or interval activity."""

    position: int = Field(ge=0)
    activity_uuid: str | None = Field(None, max_length=100)
    activity_type: str = Field(min_length=1, max_length=50)
    start_timestamp: datetime
    end_timestamp: datetime | None = None
    start_elapsed_us: int
    end_elapsed_us: int | None = None
    statistics: dict[str, Any] | None = None
    configuration: dict[str, Any] | None = None
    content_hash: str = Field(pattern=HEX_64)

    @field_validator("statistics")
    @classmethod
    def _bound_statistics(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        return _check_metadata(value, "statistics")

    @field_validator("configuration")
    @classmethod
    def _bound_configuration(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        return _check_metadata(value, "configuration")

    @model_validator(mode="after")
    def _check_span(self) -> "ActivityEntry":
        if self.end_timestamp is not None and self.end_timestamp < self.start_timestamp:
            raise ValueError("activity ends before it starts")
        if self.end_elapsed_us is not None and self.end_elapsed_us < self.start_elapsed_us:
            raise ValueError("activity elapsed span is negative")
        if (self.end_timestamp is None) != (self.end_elapsed_us is None):
            raise ValueError("activity end_timestamp and end_elapsed_us must agree on presence")
        return self


def _check_lap_overlap(entries: list[EventEntry]) -> None:
    """Laps must not overlap other laps. Segments may, and are not checked.

    Legacy handling: a lap with no end is a zero-duration marker (older
    recorders emitted laps as instants). It is excluded from the overlap check
    rather than given a synthetic end.
    """
    laps = sorted(
        (entry for entry in entries if entry.event_type == "lap" and entry.end_elapsed_us is not None),
        key=lambda entry: entry.start_elapsed_us,
    )
    for previous, current in zip(laps, laps[1:]):
        # End is exclusive: a lap ending exactly where the next begins is
        # contiguous, not overlapping.
        if current.start_elapsed_us < (previous.end_elapsed_us or previous.start_elapsed_us):
            raise ValueError("lap events overlap")


class EventsFamilyBlock(OwnedDetailModel):
    """Recorder events, inline: they are few, small and meaningless when partial."""

    content_hash: str = Field(pattern=HEX_64)
    entries: list[EventEntry] = Field(max_length=MAX_EVENT_ENTRIES)

    @model_validator(mode="after")
    def _check_order(self) -> "EventsFamilyBlock":
        indexes = [entry.event_index for entry in self.entries]
        if indexes != list(range(len(indexes))):
            raise ValueError("event_index must be contiguous from 0 in recorder order")
        _check_lap_overlap(self.entries)
        return self


class ActivitiesFamilyBlock(OwnedDetailModel):
    """Recorder activities, inline, in recorder order."""

    content_hash: str = Field(pattern=HEX_64)
    entries: list[ActivityEntry] = Field(max_length=MAX_ACTIVITY_ENTRIES)

    @model_validator(mode="after")
    def _check_order(self) -> "ActivitiesFamilyBlock":
        positions = [entry.position for entry in self.entries]
        if positions != list(range(len(positions))):
            raise ValueError("activity position must be contiguous from 0 in recorder order")
        return self


class FamilyBlocks(OwnedDetailModel):
    """The families this upload addresses. Any family absent here carries forward."""

    route: RouteFamilyBlock | None = None
    heart_rate: StreamFamilyBlock | None = None
    events: EventsFamilyBlock | None = None
    activities: ActivitiesFamilyBlock | None = None

    def present_names(self) -> set[str]:
        return {name for name in FAMILY_NAMES if getattr(self, name) is not None}


class UploadManifest(OwnedDetailModel):
    """Parent manifest of one chunked workout-detail upload."""

    schema_version: int = Field(ge=SCHEMA_VERSION, le=SCHEMA_VERSION)
    identity: IdentityEnvelope
    families: FamilyBlocks = Field(default_factory=FamilyBlocks)
    omitted_families: list[str] = Field(default_factory=list)

    @field_validator("omitted_families")
    @classmethod
    def _check_names(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - set(FAMILY_NAMES))
        if unknown:
            raise ValueError(f"unrecognized family names: {', '.join(unknown)}")
        if len(set(value)) != len(value):
            raise ValueError("duplicate entries in omitted_families")
        return value

    @model_validator(mode="after")
    def _check_manifest(self) -> "UploadManifest":
        present = self.families.present_names()
        both = present & set(self.omitted_families)
        if both:
            raise ValueError(f"families cannot be both addressed and omitted: {', '.join(sorted(both))}")

        self._check_stream_units()
        self._check_structure_boundaries()
        return self

    def _check_stream_units(self) -> None:
        # Recognized metric and unit: the canonical unit is converted exactly
        # once, on the device, and the server refuses anything else rather than
        # guessing a scale factor.
        stream = self.families.heart_rate
        if stream is not None and stream.unit != "count/min":
            raise ValueError(f"heart_rate must be reported in count/min, got '{stream.unit}'")

    def _check_structure_boundaries(self) -> None:
        """Event and activity boundaries must sit inside the workout plus tolerance."""
        duration_us = self.identity.duration_us
        low = -BOUNDARY_TOLERANCE_US
        high = duration_us + BOUNDARY_TOLERANCE_US

        entries: list[tuple[str, int, int | None, datetime, datetime | None]] = []
        if self.families.events is not None:
            entries += [
                ("event", e.start_elapsed_us, e.end_elapsed_us, e.start_timestamp, e.end_timestamp)
                for e in self.families.events.entries
            ]
        if self.families.activities is not None:
            entries += [
                ("activity", a.start_elapsed_us, a.end_elapsed_us, a.start_timestamp, a.end_timestamp)
                for a in self.families.activities.entries
            ]

        for kind, start_us, end_us, start_ts, end_ts in entries:
            for offset in (start_us, end_us):
                if offset is not None and not low <= offset <= high:
                    raise ValueError(f"{kind} boundary {offset}us falls outside the workout plus tolerance")
            # The absolute timestamp and the elapsed offset are two views of the
            # same instant; disagreement means one of them is wrong.
            self._check_offset_agrees(kind, start_ts, start_us)
            if end_ts is not None and end_us is not None:
                self._check_offset_agrees(kind, end_ts, end_us)

    def _check_offset_agrees(self, kind: str, timestamp: datetime, elapsed_us: int) -> None:
        derived = int((timestamp - self.identity.start_datetime).total_seconds() * MICROSECONDS_PER_SECOND)
        if abs(derived - elapsed_us) > BOUNDARY_TOLERANCE_US:
            raise ValueError(f"{kind} timestamp and elapsed offset disagree by more than the tolerance")


class TombstoneIdentity(OwnedDetailModel):
    """The subset of identity a HealthKit deletion carries.

    A deleted object gives up its UUID and sync identifier only - never a start
    or end time - which is exactly why identity resolution never uses a window.
    """

    provider: str = Field(pattern=r"^apple$")
    healthkit_workout_uuid: str | None = Field(None, max_length=100)
    source_bundle_id: str | None = Field(None, max_length=100)
    healthkit_sync_identifier: str | None = Field(None, max_length=255)

    @model_validator(mode="after")
    def _check_identity(self) -> "TombstoneIdentity":
        if not self.healthkit_workout_uuid and not self.healthkit_sync_identifier:
            raise ValueError("tombstone requires healthkit_workout_uuid or healthkit_sync_identifier")
        return self


class WorkoutDetailTombstone(OwnedDetailModel):
    """An authoritative workout-level deletion from the source."""

    schema_version: int = Field(ge=SCHEMA_VERSION, le=SCHEMA_VERSION)
    identity: TombstoneIdentity
    deleted_at: datetime


__all__ = [
    "ActivitiesFamilyBlock",
    "ActivityEntry",
    "ChunkedFamilyBlock",
    "EventEntry",
    "EventsFamilyBlock",
    "FamilyBlocks",
    "IdentityEnvelope",
    "OwnedDetailModel",
    "RouteBounds",
    "RouteFamilyBlock",
    "RoutePartDescriptor",
    "StreamCoverage",
    "StreamFamilyBlock",
    "StreamGap",
    "TombstoneIdentity",
    "UploadManifest",
    "WorkoutDetailTombstone",
    "require_finite",
]
