"""Columnar chunk payload contracts.

A chunk is gzip-compressed columnar JSON: aligned arrays rather than an array of
objects, because a route or heart-rate series is thousands of points and the
per-object key repetition dominates the payload otherwise.

Every array in a chunk has the same cardinality. That is the invariant that lets
the server index across channels without inventing a value for a channel the
source never reported: an absent channel is ``null`` for the whole chunk, and an
absent single reading is ``null`` at its own index. Neither becomes zero.
"""

from typing import Any

from pydantic import Field, model_validator

from app.schemas.workout_owned_detail.constants import (
    MAX_CHUNK_POINTS,
    SCHEMA_VERSION,
    STREAM_FAMILIES,
)
from app.schemas.workout_owned_detail.manifest import OwnedDetailModel, require_finite


class ChunkPayload(OwnedDetailModel):
    """Shared alignment and ordering rules for every columnar chunk."""

    schema_version: int = Field(ge=SCHEMA_VERSION, le=SCHEMA_VERSION)
    elapsed_us: list[int] = Field(min_length=1, max_length=MAX_CHUNK_POINTS)

    @property
    def point_count(self) -> int:
        return len(self.elapsed_us)

    def _require_aligned(self, channels: dict[str, list[Any] | None]) -> None:
        expected = self.point_count
        for name, channel in channels.items():
            if channel is not None and len(channel) != expected:
                raise ValueError(f"invalid_chunk_payload: {name} has {len(channel)} entries, elapsed_us has {expected}")


class StreamChunkPayload(ChunkPayload):
    """One slice of a quantity stream.

    ``ordinal`` breaks ties: HealthKit legitimately reports several samples at
    the same instant (different devices, or a coalesced interval), so equal
    elapsed offsets are allowed and the ordinal orders them. The pair must still
    strictly increase, which is what makes a replayed chunk byte-identical.

    ``end_elapsed_us`` preserves interval semantics. An interval sample is never
    expanded into invented point timestamps.
    """

    metric: str = Field(min_length=1, max_length=50)
    end_elapsed_us: list[int | None] | None = None
    value: list[float]
    ordinal: list[int]
    flags: list[list[str]] | None = None

    @model_validator(mode="after")
    def _check_payload(self) -> "StreamChunkPayload":
        if self.metric not in STREAM_FAMILIES:
            raise ValueError("invalid_chunk_payload: unrecognized metric")

        self._require_aligned(
            {
                "value": self.value,
                "ordinal": self.ordinal,
                "end_elapsed_us": self.end_elapsed_us,
                "flags": self.flags,
            }
        )
        require_finite(self.value, "value")

        for index in range(1, self.point_count):
            previous = (self.elapsed_us[index - 1], self.ordinal[index - 1])
            current = (self.elapsed_us[index], self.ordinal[index])
            if current <= previous:
                raise ValueError("non_monotonic_ordering: (elapsed_us, ordinal) must strictly increase")

        if self.end_elapsed_us is not None:
            for start, end in zip(self.elapsed_us, self.end_elapsed_us):
                if end is not None and end < start:
                    raise ValueError("invalid_chunk_payload: interval end precedes its start")
        return self


class RouteChunkPayload(ChunkPayload):
    """One slice of a route part.

    Latitude and longitude are mandatory and range-checked; altitude, speed,
    course and the accuracy channels are optional because HealthKit does not
    guarantee them.

    Invalid readings must arrive as ``null``. CoreLocation reports an unusable
    speed, course or accuracy as a negative sentinel; the device converts those
    to ``null`` rather than shipping a number that would be read as real.
    """

    part_index: int = Field(ge=0)
    lat: list[float]
    lng: list[float]
    altitude: list[float | None] | None = None
    speed: list[float | None] | None = None
    course: list[float | None] | None = None
    h_acc: list[float | None] | None = None
    v_acc: list[float | None] | None = None
    flags: list[list[str]] | None = None

    @model_validator(mode="after")
    def _check_payload(self) -> "RouteChunkPayload":
        self._require_aligned(
            {
                "lat": self.lat,
                "lng": self.lng,
                "altitude": self.altitude,
                "speed": self.speed,
                "course": self.course,
                "h_acc": self.h_acc,
                "v_acc": self.v_acc,
                "flags": self.flags,
            }
        )

        require_finite(self.lat, "lat")
        require_finite(self.lng, "lng")
        if any(not -90.0 <= latitude <= 90.0 for latitude in self.lat):
            raise ValueError("value_out_of_range: latitude outside [-90, 90]")
        if any(not -180.0 <= longitude <= 180.0 for longitude in self.lng):
            raise ValueError("value_out_of_range: longitude outside [-180, 180]")

        self._check_optional_channel(self.altitude, "altitude")
        self._check_optional_channel(self.speed, "speed", minimum=0.0)
        self._check_optional_channel(self.course, "course", minimum=0.0, maximum=360.0)
        self._check_optional_channel(self.h_acc, "h_acc", minimum=0.0)
        self._check_optional_channel(self.v_acc, "v_acc", minimum=0.0)

        # A route has no ordinal channel, so equal timestamps are tolerated but
        # a backwards step is not.
        for index in range(1, self.point_count):
            if self.elapsed_us[index] < self.elapsed_us[index - 1]:
                raise ValueError("non_monotonic_ordering: route elapsed_us must not decrease")
        return self

    @staticmethod
    def _check_optional_channel(
        channel: list[float | None] | None,
        name: str,
        minimum: float | None = None,
        maximum: float | None = None,
    ) -> None:
        if channel is None:
            return
        present = [value for value in channel if value is not None]
        require_finite(present, name)
        for value in present:
            if minimum is not None and value < minimum:
                raise ValueError(f"value_out_of_range: {name} below {minimum}; report an invalid reading as null")
            if maximum is not None and value >= maximum:
                raise ValueError(f"value_out_of_range: {name} not below {maximum}")


__all__ = ["ChunkPayload", "RouteChunkPayload", "StreamChunkPayload"]
