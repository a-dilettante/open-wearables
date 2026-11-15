"""Response contracts for the stored workout-owned detail read API (version 1).

These four shapes are the consumer surface. They are pinned: Circle generates
types from them, so a renamed field or a changed nesting is a cross-repository
break, not a refactor.

Two separations run through the whole surface:

* **Manifests are not points.** ``/detail`` describes what exists - availability,
  counts, coverage, gaps, hashes - and never carries a coordinate or a sample.
  Points come from ``/streams``, geometry from ``/route``, and both are bounded
  by an explicit display budget.
* **Serving projections are not canonical data.** The polyline, the downsampled
  point arrays and the derived quality counters are rebuilt from stored canonical
  rows on every request. They are display representations of one published
  generation, so they always carry the generation number and root hash that
  produced them.

``availability`` is never "unknown": every family reports one of the five states,
because HealthKit makes a denied read indistinguishable from an empty one and a
consumer has to be able to tell "there is no route" from "the route has not
arrived yet".
"""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import Field

from app.schemas.responses.activity import Workout
from app.schemas.workout_owned_detail.constants import (
    AvailabilityState,
    WorkoutEventType,
)
from app.schemas.workout_owned_detail.manifest import (
    OwnedDetailModel,
    RouteBounds,
    StreamCoverage,
    StreamGap,
)
from app.schemas.workout_owned_detail.recorder import GARMIN_METRICS, RecorderManifest, RecorderPage
from app.schemas.workout_owned_detail.source_detail import WorkoutSourceDetail

# Bumped only when a serving projection changes in a way that makes an already
# rendered client-side view wrong. They are separate counters because the two
# algorithms evolve independently: a better route simplifier must not invalidate
# every cached heart-rate chart.
DOWNSAMPLE_VERSION = 1
SIMPLIFY_VERSION = 1

# The only polyline encoding this API emits. Named on the wire so a future
# precision-6 or protobuf encoding is a new value rather than a silent change of
# meaning for the same string.
POLYLINE_ENCODING = "google_polyline_5"

# Metrics the streams endpoint will serve. An unknown metric is a 422 rather
# than an empty stream: silently returning nothing would make a client typo
# indistinguishable from a workout with no heart rate.
STREAM_METRIC_ALLOWLIST: frozenset[str] = frozenset(
    {"heart_rate", "speed", "cadence", "power", "elevation", "distance", "grade"} | GARMIN_METRICS
)

# Activity Details Premium accepts at most 600 points per timeline series and
# defaults to 400. OW keeps full resolution internally; the cap is a property of
# the display contract, not of the storage.
STREAM_MAX_POINTS_DEFAULT = 400
STREAM_MAX_POINTS_MIN = 4
STREAM_MAX_POINTS_CAP = 600

# A route is served as one encoded string rather than N points, so its budget is
# larger: it bounds simplification work and response size rather than matching a
# chart series. Two is the smallest thing that is still a line.
ROUTE_MAX_POINTS_DEFAULT = 1500
ROUTE_MAX_POINTS_MIN = 2
ROUTE_MAX_POINTS_CAP = 5000


class OwnedDetailIdentity(OwnedDetailModel):
    """Which source and device produced this workout.

    HealthKit identifiers are included because the consumer needs them for exact
    correlation; they remain forbidden in logs, traces and metric labels.
    """

    provider: str
    source_name: str | None = None
    source_bundle_id: str | None = None
    device_manufacturer: str | None = None
    device_model: str | None = None
    device_product_type: str | None = None
    original_timezone_offset: str | None = None
    healthkit_workout_uuid: str | None = None
    healthkit_sync_identifier: str | None = None
    healthkit_sync_version: int | None = None


class SensorSource(OwnedDetailModel):
    """Writer/device lineage for one selected sensor stream."""

    association: Literal["exact_workout", "unresolved", "unknown"] = "unknown"
    provider: str | None = None
    source_name: str | None = None
    source_bundle_id: str | None = None
    source_version: str | None = None
    device_manufacturer: str | None = None
    device_model: str | None = None
    device_product_type: str | None = None
    healthkit_workout_uuid: str | None = None
    source_revision: str | None = None
    source_connection_revision: str | None = None


class RouteFamilyManifest(OwnedDetailModel):
    """What the route family contains - never where it went."""

    availability: AvailabilityState
    content_hash: str
    part_count: int
    point_count: int
    gap_count: int
    bounds: RouteBounds | None = None
    source_provider: str | None = None
    source_fetched_at: datetime | None = None
    source_expires_at: datetime | None = None
    observed_at: datetime | None = None
    received_at: datetime | None = None


class StreamFamilyManifest(OwnedDetailModel):
    """What one metric stream contains, on its own clock.

    ``coverage`` is the span the metric was actually observed over, which is not
    the workout span: a chest strap that dropped out for the last ten minutes
    reports that here rather than implying it covered the whole session.
    """

    availability: AvailabilityState
    content_hash: str
    sample_count: int
    unit: str
    axis: Literal["point", "interval"]
    source_key: str
    sensor_source: SensorSource | None = None
    coverage: StreamCoverage | None = None
    gaps: list[StreamGap] = Field(default_factory=list)
    source_provider: str | None = None
    source_fetched_at: datetime | None = None
    source_expires_at: datetime | None = None
    observed_at: datetime | None = None


class EventsFamilyManifest(OwnedDetailModel):
    """Recorder events.

    ``types_present`` lets a consumer decide whether a laps view is worth
    rendering without fetching every entry from ``/structure``.
    """

    availability: AvailabilityState
    content_hash: str
    entry_count: int
    types_present: list[WorkoutEventType] = Field(default_factory=list)


class ActivitiesFamilyManifest(OwnedDetailModel):
    """Recorder activities: multisport legs, transitions, interval activities."""

    availability: AvailabilityState
    content_hash: str
    entry_count: int


class OwnedDetailFamilies(OwnedDetailModel):
    """One slot per family. ``null`` means the published generation has none."""

    route: RouteFamilyManifest | None = None
    heart_rate: StreamFamilyManifest | None = None
    # All eligible, exact-generation sensor sources, keyed by
    # ``<metric>:<source_key>``. This preserves provider identity when two
    # devices supplied the same metric; ``heart_rate`` remains the compact
    # selected-family slot used by existing Apple detail consumers.
    streams_by_source: dict[str, StreamFamilyManifest] = Field(default_factory=dict)
    events: EventsFamilyManifest | None = None
    activities: ActivitiesFamilyManifest | None = None


class WorkoutOwnedDetailResponse(OwnedDetailModel):
    """``GET .../detail`` - manifests and provenance, no points.

    ``aggregates`` is the same workout summary the events list route serves, so
    a consumer never has to reconcile two renderings of one workout.
    """

    event_record_id: str
    generation_id: UUID | None = None
    generation_number: int
    root_content_hash: str
    schema_version: int
    published_at: datetime | None = None
    identity: OwnedDetailIdentity
    aggregates: Workout
    families: OwnedDetailFamilies
    source_detail: WorkoutSourceDetail | None = None
    recorder: RecorderManifest | None = None


class StreamPoints(OwnedDetailModel):
    """Columnar points: aligned arrays rather than an array of objects.

    ``end_elapsed_us`` is present only for an interval axis. An interval sample
    is never expanded into invented point timestamps, and an individual entry
    stays ``null`` when the source reported no end for that sample.
    """

    elapsed_us: list[int] = Field(default_factory=list)
    value: list[float] = Field(default_factory=list)
    end_elapsed_us: list[int | None] | None = None


class ServedStream(OwnedDetailModel):
    """One metric, bounded to the requested display budget.

    ``sample_count_full`` is the stored resolution and ``downsampled`` says
    whether the arrays below are the whole stream. A client that needs exact
    numbers reads the aggregates; this is a chart series.
    """

    availability: AvailabilityState
    unit: str
    axis: Literal["point", "interval"]
    source_key: str
    source_provider: str | None = None
    source_fetched_at: datetime | None = None
    source_expires_at: datetime | None = None
    sensor_source: SensorSource | None = None
    sample_count_full: int
    downsampled: bool
    downsample_version: int = DOWNSAMPLE_VERSION
    points: StreamPoints
    gaps: list[StreamGap] = Field(default_factory=list)


class WorkoutStreamsResponse(OwnedDetailModel):
    """``GET .../streams`` - the requested metrics, each on its own clock."""

    event_record_id: str
    generation_id: UUID | None = None
    generation_number: int
    root_content_hash: str
    workout_start_datetime: datetime
    streams: dict[str, ServedStream] = Field(default_factory=dict)


class ServedPolyline(OwnedDetailModel):
    """A server-derived encoded polyline. No raw coordinate arrays are served.

    ``point_count_full`` is the stored geometry and ``point_count_encoded`` is
    what survived simplification, so a consumer can tell a 40-point walk from a
    40-point simplification of a marathon.
    """

    encoding: Literal["google_polyline_5"] = POLYLINE_ENCODING
    encoded: str
    point_count_full: int
    point_count_encoded: int
    simplify_version: int = SIMPLIFY_VERSION


class RoutePartSummary(OwnedDetailModel):
    """One ``HKWorkoutRoute`` object, in recorder order."""

    part_index: int
    point_count: int


class RouteQuality(OwnedDetailModel):
    """Counts, not corrections.

    A low-accuracy or teleporting point is reported and still drawn as recorded.
    Interpolating it away would produce geometry the user never travelled and
    that nothing downstream could detect as invented.
    """

    low_accuracy_point_count: int = 0
    teleport_flag_count: int = 0


class RouteReliefPoint(OwnedDetailModel):
    elapsed_us: int
    latitude: float
    longitude: float
    altitude_m: float | None = None
    vertical_accuracy_m: float | None = None


class WorkoutRouteResponse(OwnedDetailModel):
    """``GET .../route`` - one encoded polyline plus the structure around it."""

    event_record_id: str
    generation_id: UUID | None = None
    workout_start_datetime: datetime
    generation_number: int
    root_content_hash: str
    availability: AvailabilityState
    polyline: ServedPolyline | None = None
    bounds: RouteBounds | None = None
    gap_count: int = 0
    gaps: list[StreamGap] = Field(default_factory=list)
    parts: list[RoutePartSummary] = Field(default_factory=list)
    quality: RouteQuality = Field(default_factory=RouteQuality)
    relief_parts: list[list[RouteReliefPoint]] = Field(default_factory=list)
    relief_point_limit: int = 20000


class ServedEventEntry(OwnedDetailModel):
    """One recorder event. Laps and segments stay distinct types."""

    event_index: int
    event_type: str
    start_elapsed_us: int
    end_elapsed_us: int | None = None
    start_timestamp: datetime
    end_timestamp: datetime | None = None


class ServedActivityEntry(OwnedDetailModel):
    """One recorder activity, with the per-activity statistics it carried."""

    position: int
    activity_type: str
    start_elapsed_us: int
    end_elapsed_us: int | None = None
    start_timestamp: datetime
    end_timestamp: datetime | None = None
    statistics: dict | None = None


class ServedEvents(OwnedDetailModel):
    availability: AvailabilityState
    entries: list[ServedEventEntry] = Field(default_factory=list)


class ServedActivities(OwnedDetailModel):
    availability: AvailabilityState
    entries: list[ServedActivityEntry] = Field(default_factory=list)


class WorkoutStructureResponse(OwnedDetailModel):
    """``GET .../structure`` - recorder events and activities in recorder order.

    Both families are bounded by the ingest limits (2 000 events, 200
    activities), so they are served whole rather than paginated.
    """

    event_record_id: str
    generation_id: UUID | None = None
    generation_number: int
    root_content_hash: str
    recorder: RecorderPage | None = None
    events: ServedEvents
    activities: ServedActivities


__all__ = [
    "DOWNSAMPLE_VERSION",
    "POLYLINE_ENCODING",
    "ROUTE_MAX_POINTS_CAP",
    "ROUTE_MAX_POINTS_DEFAULT",
    "ROUTE_MAX_POINTS_MIN",
    "SIMPLIFY_VERSION",
    "STREAM_MAX_POINTS_CAP",
    "STREAM_MAX_POINTS_DEFAULT",
    "STREAM_MAX_POINTS_MIN",
    "STREAM_METRIC_ALLOWLIST",
    "ActivitiesFamilyManifest",
    "EventsFamilyManifest",
    "OwnedDetailFamilies",
    "OwnedDetailIdentity",
    "RouteFamilyManifest",
    "RoutePartSummary",
    "RouteQuality",
    "ServedActivities",
    "ServedActivityEntry",
    "ServedEventEntry",
    "ServedEvents",
    "ServedPolyline",
    "ServedStream",
    "StreamFamilyManifest",
    "StreamPoints",
    "WorkoutOwnedDetailResponse",
    "WorkoutRouteResponse",
    "WorkoutStreamsResponse",
    "WorkoutStructureResponse",
]
