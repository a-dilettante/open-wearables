"""Circle fork: the bounded FIT recording parser behind Garmin Personal's exact recorder evidence.

Upstream's ``fit_parser.parse_fit_file`` stays the generic parser (with the small ``fit_parser_fork`` hook). The
Garmin Personal path needs more than it returns: samples handed off in bounded batches under a processing
deadline, every segment's native identity and timing, timer events, workout definitions, the device inventory
and per-session time-in-zone evidence. This module reads the same FIT messages with upstream's field helpers and
returns a ``FitRecording``.

A FIT record's ``distance`` is the distance covered so far, a cumulative stream. It is stored as
``SeriesType.distance_cumulative`` (fork id 9002), never as upstream's ``SeriesType.distance`` (185), which is a
whole-workout total that OW's rollup sums.
"""

import io
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from decimal import Decimal
from time import monotonic
from typing import Any, BinaryIO, TypedDict, cast
from uuid import UUID, uuid4

import fitdecode

from app.schemas.enums.series_types import SeriesType
from app.schemas.model_crud.activities.data_point_series import TimeSeriesSampleCreate
from app.schemas.model_crud.activities.zones import HRZone, HRZones, PowerZone, PowerZones
from app.services import fit_parser_fork
from app.services.fit_parser import (
    _LAP_NUMERIC,
    _LENGTH_ENUMS,
    _LENGTH_NUMERIC,
    _RECORD_FIELD_MAP,
    _SPLIT_ENUMS,
    _SPLIT_NUMERIC,
    _extract,
    _field_val,
    _FieldMapping,
    _iso,
    _r2,
    _timestamp,
)

logger = logging.getLogger(__name__)

MAX_FIT_METADATA_ENTRIES: int = 20_000
MAX_FIT_METADATA_BYTES: int = 16 * 1024 * 1024
DEFAULT_SAMPLE_BATCH_SIZE = 1000
# Frames read between deadline checks, and linked items between checks in the post-pass.
_FRAME_DEADLINE_STRIDE = 1000
_LINK_DEADLINE_STRIDE = 256
# FIT message_index reserves its high bits for selected/reserved flags.
_MESSAGE_INDEX_MASK = 0x0FFF

NumericFields = fit_parser_fork.NumericFields
EnumFields = fit_parser_fork.EnumFields


def _recording_field_map() -> tuple[_FieldMapping, ...]:
    """Upstream's record fields, plus fractional-precision cadence and the cumulative distance stream."""
    mappings = tuple(
        replace(mapping, fit_fields=("cadence256", "cadence")) if mapping.series_type == SeriesType.cadence else mapping
        for mapping in _RECORD_FIELD_MAP
    )
    return (*mappings, _FieldMapping(("distance",), SeriesType.distance_cumulative))


def _prefer_enhanced(numeric: NumericFields, names: frozenset[str]) -> NumericFields:
    """FIT 2.0's enhanced_* float fields come first; the first field present wins."""
    return tuple(
        entry
        for fit_name, out_name, scale in numeric
        for entry in (
            ((f"enhanced_{fit_name}", out_name, scale), (fit_name, out_name, scale))
            if fit_name in names
            else ((fit_name, out_name, scale),)
        )
    )


def _with_max_cadence(numeric: NumericFields) -> NumericFields:
    return tuple(
        entry
        for item in numeric
        for entry in ((item, ("max_cadence", "max_cadence", 1.0)) if item[0] == "avg_cadence" else (item,))
    )


_ENHANCED_SPEEDS = frozenset({"avg_speed", "max_speed"})
RECORD_FIELD_MAP: tuple[_FieldMapping, ...] = _recording_field_map()
LAP_NUMERIC: NumericFields = _with_max_cadence(_prefer_enhanced(_LAP_NUMERIC, _ENHANCED_SPEEDS))
SEGMENT_KINDS: dict[str, tuple[NumericFields, EnumFields]] = {
    "lap": (LAP_NUMERIC, ()),
    "split": (_prefer_enhanced(_SPLIT_NUMERIC, _ENHANCED_SPEEDS), _SPLIT_ENUMS),
    "length": (_prefer_enhanced(_LENGTH_NUMERIC, _ENHANCED_SPEEDS), _LENGTH_ENUMS),
    **fit_parser_fork.segment_kinds(LAP_NUMERIC),
}
_SEGMENT_INDEX_FIELDS = (
    "message_index",
    "first_lap_index",
    "num_laps",
    "first_length_index",
    "num_lengths",
    "num_active_lengths",
)
_METADATA_MESSAGES = frozenset({"event", "workout", "workout_step", "device_info"})


type FitValue = str | int | float | bool | None | list[FitValue]


class FitField(TypedDict):
    name: str
    value: FitValue
    units: str | None


class FitMessage(TypedDict, total=False):
    """Decoded FIT metadata. Fields retain contextual names, values and native units.

    The inventory describes devices present in the file; it does not prove which
    sensor produced a metric. Workout HR/power values keep FIT's encoded units
    (% or bpm / % or watts) rather than claiming absolute targets.
    """

    index: int
    reference_mesg: int | str
    reference_index: int
    source_message: str
    fields: list[FitField]
    timestamp: str
    event: str
    event_type: str
    event_group: int
    message_index: int
    workout_index: int
    device_index: int | str
    device_type: int | str
    antplus_device_type: int | str
    ble_device_type: int | str
    local_device_type: int | str
    manufacturer: int | str
    product: int | str
    garmin_product: int | str
    serial_number: int
    software_version: float
    hardware_version: int
    source_type: str
    descriptor: str
    product_name: str
    sensor_position: str
    ant_device_number: int
    sport: str
    sub_sport: str
    wkt_name: str
    wkt_description: str
    num_valid_steps: int
    wkt_step_name: str
    duration_type: str
    duration_value: int | float
    duration_time: float
    duration_distance: float
    duration_step: int
    target_type: str
    target_value: int | float
    target_speed_zone: int
    target_hr_zone: int
    target_cadence_zone: int
    target_power_zone: int
    custom_target_speed_low: float
    custom_target_speed_high: float
    custom_target_heart_rate_low: int
    custom_target_heart_rate_high: int
    custom_target_power_low: int
    custom_target_power_high: int
    custom_target_cadence_low: int
    custom_target_cadence_high: int
    repeat_steps: int
    repeat_time: float
    repeat_distance: float
    repeat_calories: int
    repeat_hr: int
    repeat_power: int
    intensity: str
    equipment: str
    notes: str


class FitZone(TypedDict, total=False):
    zone: int
    seconds: float
    max_bpm: int | None
    max_watts: int | None


class FitZoneSummary(TypedDict, total=False):
    zones: list[FitZone]
    max_hr: int | None
    threshold_hr: int | None
    ftp_watts: int | None


class FitSegment(TypedDict, total=False):
    fields: list[FitField]
    time_in_zones: list[FitMessage]
    hr_zones: FitZoneSummary
    power_zones: FitZoneSummary
    kind: str
    index: int
    message_index: int
    session_index: int
    lap_index: int
    first_lap_index: int
    num_laps: int
    first_length_index: int
    num_lengths: int
    num_active_lengths: int
    start_time: str
    end_time: str
    elapsed_seconds: float
    timer_seconds: float
    moving_seconds: float
    distance_meters: float
    pool_length_meters: float
    avg_heart_rate: float
    max_heart_rate: float
    avg_speed: float
    max_speed: float
    avg_power: float
    max_power: float
    normalized_power: float
    avg_cadence: float
    max_cadence: float
    total_strides: float
    total_ascent: float
    total_descent: float
    avg_vertical_oscillation: float
    avg_step_length: float
    avg_vertical_ratio: float
    avg_stance_time: float
    avg_stance_time_balance: float
    total_strokes: float
    repetitions: float
    weight_kg: float
    workout_step_index: float
    split_type: str
    swim_stroke: str
    length_type: str
    set_type: str
    sport: str
    sub_sport: str
    exercise_categories: list[str]
    exercise_subtypes: list[str]


@dataclass
class FitRecording:
    samples: list[TimeSeriesSampleCreate] = field(default_factory=list)
    segments: list[FitSegment] = field(default_factory=list)
    sessions: list[FitSegment] = field(default_factory=list)
    timer_events: list[FitMessage] = field(default_factory=list)
    workouts: list[FitMessage] = field(default_factory=list)
    workout_steps: list[FitMessage] = field(default_factory=list)
    devices: list[FitMessage] = field(default_factory=list)
    sample_count: int = 0
    developer_fields_found: list[str] = field(default_factory=list)
    hr_zones: HRZones | None = None
    power_zones: PowerZones | None = None


class UnsupportedFitStructureError(ValueError):
    """The FIT structure cannot establish an unambiguous recorder relationship."""


@dataclass
class _WorkoutFileContext:
    workout: FitMessage | None = None
    steps: list[FitMessage] = field(default_factory=list)


@dataclass
class _MetadataBudget:
    entries: int = 0
    encoded_bytes: int = 0

    def reserve(self, value: object, *, count_entry: bool = True) -> None:
        # Encode each new row once; never re-encode the accumulating recording.
        size = len(json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8"))
        self.entries += int(count_entry)
        self.encoded_bytes += size
        if self.entries > MAX_FIT_METADATA_ENTRIES or self.encoded_bytes > MAX_FIT_METADATA_BYTES:
            raise ValueError("FIT metadata exceeds processing limit")


@dataclass
class _SessionZoneEvidence:
    metadata: FitMessage
    hr_zones: HRZones | None
    power_zones: PowerZones | None


@dataclass
class _SampleHandoff:
    """Keeps every sample, or hands bounded batches to a sink that owns each list it receives."""

    result: FitRecording
    sink: Callable[[list[TimeSeriesSampleCreate]], None] | None
    batch_size: int
    batch: list[TimeSeriesSampleCreate] = field(default_factory=list)

    def add(self, sample: TimeSeriesSampleCreate) -> None:
        self.result.sample_count += 1
        if self.sink is None:
            self.result.samples.append(sample)
            return
        self.batch.append(sample)
        if len(self.batch) >= self.batch_size:
            self.sink(self.batch)
            self.batch = []

    def flush(self) -> None:
        if self.sink is not None and self.batch:
            self.sink(self.batch)
            self.batch = []


@dataclass
class _ParseState:
    result: FitRecording
    handoff: _SampleHandoff
    budget: _MetadataBudget = field(default_factory=_MetadataBudget)
    dev_fields_seen: set[str] = field(default_factory=set)
    segment_counters: dict[str, int] = field(default_factory=lambda: dict.fromkeys(SEGMENT_KINDS, 0))
    metadata_counters: dict[str, int] = field(default_factory=dict)
    zone_evidence: list[_SessionZoneEvidence] = field(default_factory=list)
    workout_contexts: dict[int, _WorkoutFileContext] = field(default_factory=dict)


def parse_fit_recording(
    data: bytes | BinaryIO,
    user_id: UUID,
    data_source_id: UUID | None = None,
    source: str | None = None,
    *,
    sample_sink: Callable[[list[TimeSeriesSampleCreate]], None] | None = None,
    sample_batch_size: int = DEFAULT_SAMPLE_BATCH_SIZE,
    deadline_monotonic: float | None = None,
) -> FitRecording:
    """Decode a FIT stream, optionally handing off bounded sample batches.

    Without a sink, callers receive the complete samples list. A sink owns each handed-off list; sink mode
    retains only metadata in the result. Parse/sink failures propagate so callers cannot publish a partial
    recording. The caller retains ownership of a supplied binary stream.
    """
    if sample_batch_size < 1:
        raise ValueError("FIT sample batch size must be positive")
    result = FitRecording()
    state = _ParseState(result, _SampleHandoff(result, sample_sink, sample_batch_size))
    _check_deadline(deadline_monotonic)

    with fitdecode.FitReader(io.BytesIO(data) if isinstance(data, bytes) else data) as fit:
        for frame_index, frame in enumerate(fit):
            if frame_index % _FRAME_DEADLINE_STRIDE == 0:
                _check_deadline(deadline_monotonic)
            if isinstance(frame, fitdecode.FitDataMessage):
                _read_frame(state, frame, user_id, data_source_id, source, fit.fit_file_index)

    _check_deadline(deadline_monotonic)
    state.handoff.flush()
    result.sessions = [segment for segment in result.segments if segment["kind"] == "session"]
    _link_workout_contexts(state.workout_contexts, state.budget, deadline_monotonic)
    _link_segments(result, deadline_monotonic)
    _link_session_zones(result, state.zone_evidence, state.budget, deadline_monotonic)
    _check_deadline(deadline_monotonic)
    # Preserve file order for simultaneous events; never collapse stop/start pairs.
    result.timer_events.sort(key=lambda event: (event.get("timestamp", ""), event["index"]))
    if state.segment_counters["session"] < fit_parser_fork.MIN_SESSIONS_FOR_LEGS:
        result.segments = [segment for segment in result.segments if segment["kind"] != "session"]
    result.developer_fields_found = sorted(state.dev_fields_seen)
    logger.debug(
        "FIT recording parsed: %d samples, %d segments, dev_fields=%s",
        result.sample_count,
        len(result.segments),
        result.developer_fields_found or "none",
    )
    return result


def _read_frame(
    state: _ParseState,
    frame: fitdecode.FitDataMessage,
    user_id: UUID,
    data_source_id: UUID | None,
    source: str | None,
    file_index: int | None,
) -> None:
    if frame.name == "record":
        _read_record(state, frame, user_id, data_source_id, source)
    elif frame.name == "time_in_zone":
        if _field_val(frame, "reference_mesg") == "session":
            metadata = _extract_metadata(frame, len(state.zone_evidence))
            state.budget.reserve(metadata)
            state.zone_evidence.append(
                _SessionZoneEvidence(metadata, _parse_hr_zones(frame), _parse_power_zones(frame))
            )
    elif frame.name in SEGMENT_KINDS:
        numeric, enums = SEGMENT_KINDS[frame.name]
        index = state.segment_counters[frame.name]
        segment = _extract_segment(frame, frame.name, index, numeric, enums)
        # Summary identity is useful even if timing is unavailable.
        if frame.name == "session" or segment.get("elapsed_seconds") is not None:
            state.budget.reserve(segment)
            state.result.segments.append(segment)
        state.segment_counters[frame.name] = index + 1
    elif frame.name in _METADATA_MESSAGES:
        _read_metadata(state, frame, file_index)


def _read_record(
    state: _ParseState,
    frame: fitdecode.FitDataMessage,
    user_id: UUID,
    data_source_id: UUID | None,
    source: str | None,
) -> None:
    ts = _timestamp(frame)
    if ts is None:
        return
    for item in frame.fields:
        if item.field is None and item.name not in (None, "unknown"):
            name = str(item.name)
            if name not in state.dev_fields_seen:
                state.budget.reserve(name)
                state.dev_fields_seen.add(name)
    for mapping in RECORD_FIELD_MAP:
        if (value := _extract(frame, mapping)) is None:
            continue
        if mapping.series_type == SeriesType.cadence and _field_val(frame, "cadence256") is None:
            # FIT cadence counts cycles/minute. Fractional cadence extends it;
            # running steps/minute is a display concern.
            fraction = _field_val(frame, "fractional_cadence")
            if fraction is not None:
                value += Decimal(str(fraction))
        state.handoff.add(
            TimeSeriesSampleCreate(
                id=uuid4(),
                user_id=user_id,
                data_source_id=data_source_id,
                source=source,
                recorded_at=ts,
                zone_offset=None,
                value=value,
                series_type=mapping.series_type,
            )
        )


def _read_metadata(state: _ParseState, frame: fitdecode.FitDataMessage, file_index: int | None) -> None:
    if frame.name == "event" and _field_val(frame, "event") != "timer":
        return
    index = state.metadata_counters.get(frame.name, 0)
    state.metadata_counters[frame.name] = index + 1
    metadata = _extract_metadata(frame, index)
    state.budget.reserve(metadata)
    result = state.result
    if frame.name in {"workout", "workout_step"}:
        if file_index is None:
            raise UnsupportedFitStructureError("FIT workout file context is unavailable")
        context = state.workout_contexts.setdefault(file_index, _WorkoutFileContext())
        if frame.name == "workout":
            if context.workout is not None:
                raise UnsupportedFitStructureError("FIT file contains ambiguous workout definitions")
            context.workout = metadata
            result.workouts.append(metadata)
        else:
            context.steps.append(metadata)
            result.workout_steps.append(metadata)
    elif frame.name == "event":
        result.timer_events.append(metadata)
    else:
        result.devices.append(metadata)


def _link_workout_contexts(
    contexts: dict[int, _WorkoutFileContext],
    budget: _MetadataBudget,
    deadline_monotonic: float | None,
) -> None:
    """Associate by physical file, never by a nearby workout header.

    Garmin's Activity file definition permits a maximum of one workout message;
    workout/step messages need not be adjacent or even header-first. A stream
    containing concatenated FIT files has explicit file boundaries, so each
    singleton workout receives its stable parsed ordinal as recording context.
    Original native message_index values remain available separately.
    """
    seen: set[tuple[int | None, int]] = set()
    for context in contexts.values():
        _check_deadline(deadline_monotonic)
        workout_index = context.workout["index"] if context.workout is not None else None
        if context.workout is not None:
            context.workout["workout_index"] = workout_index
            budget.reserve({"workout_index": workout_index}, count_entry=False)
        for index, step in enumerate(context.steps):
            if index % _LINK_DEADLINE_STRIDE == 0:
                _check_deadline(deadline_monotonic)
            identity = (workout_index, step.get("message_index", step["index"]))
            if identity in seen:
                raise UnsupportedFitStructureError("FIT workout step identity is ambiguous")
            seen.add(identity)
            if workout_index is not None:
                step["workout_index"] = workout_index
                budget.reserve({"workout_index": workout_index}, count_entry=False)


def _link_session_zones(
    result: FitRecording,
    evidence: list[_SessionZoneEvidence],
    budget: _MetadataBudget,
    deadline_monotonic: float | None,
) -> None:
    by_index: dict[int, list[FitSegment]] = {}
    for session in result.sessions:
        by_index.setdefault(_native_index(session), []).append(session)
    for index, item in enumerate(evidence):
        if index % _LINK_DEADLINE_STRIDE == 0:
            _check_deadline(deadline_monotonic)
        reference = item.metadata.get("reference_index")
        if isinstance(reference, int):
            matching = by_index.get(reference & _MESSAGE_INDEX_MASK, [])
        else:
            # Missing references cannot safely be assigned across sport legs.
            matching = result.sessions if len(result.sessions) == 1 else []
        if len(matching) == 1:
            _attach_zones(matching[0], item, budget)
        # The whole-file zones are valid only for an unambiguous single session
        # (or old zone-only files with no declared reference index).
        if (len(result.sessions) == 1 and len(matching) == 1) or (
            not result.sessions and reference is None and len(evidence) == 1
        ):
            if item.hr_zones is not None:
                result.hr_zones = item.hr_zones
            if item.power_zones is not None:
                result.power_zones = item.power_zones


def _attach_zones(session: FitSegment, item: _SessionZoneEvidence, budget: _MetadataBudget) -> None:
    session.setdefault("time_in_zones", []).append(item.metadata)
    if item.hr_zones is not None:
        summary = cast(FitZoneSummary, item.hr_zones.model_dump(mode="json"))
        budget.reserve(summary, count_entry=False)
        session["hr_zones"] = summary
    if item.power_zones is not None:
        summary = cast(FitZoneSummary, item.power_zones.model_dump(mode="json"))
        budget.reserve(summary, count_entry=False)
        session["power_zones"] = summary


def _check_deadline(deadline_monotonic: float | None) -> None:
    if deadline_monotonic is not None and monotonic() >= deadline_monotonic:
        raise TimeoutError("FIT parsing exceeded its processing deadline")


def _fit_value(value: object) -> FitValue:
    if isinstance(value, datetime):
        return _iso(value)
    if isinstance(value, (tuple, list)):
        return [_fit_value(entry) for entry in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _extract_metadata(frame: fitdecode.FitDataMessage, index: int) -> FitMessage:
    fields: list[FitField] = [
        {"name": str(item.name), "value": _fit_value(item.value), "units": item.units}
        for item in frame.fields
        if item.name and item.value is not None
    ]
    # Retain decoded names as keys for consumers and the field list for values
    # whose meaning is contextual (e.g. repeat targets and encoded HR units).
    return cast(
        FitMessage,
        {
            **{item["name"]: item["value"] for item in fields},
            "index": index,
            "source_message": frame.name,
            "fields": fields,
        },
    )


def _native_index(segment: FitSegment) -> int:
    return segment.get("message_index", segment["index"])


def _in_native_range(child: FitSegment, parent: FitSegment, first_key: str, count_key: str) -> bool:
    first, count = parent.get(first_key), parent.get(count_key)
    return isinstance(first, int) and isinstance(count, int) and first <= _native_index(child) < first + count


def _contains_start(parent: FitSegment, child: FitSegment) -> bool:
    start, elapsed, child_start = parent.get("start_time"), parent.get("elapsed_seconds"), child.get("start_time")
    return bool(
        start
        and elapsed is not None
        and child_start
        and datetime.fromisoformat(start)
        <= datetime.fromisoformat(child_start)
        < datetime.fromisoformat(start) + timedelta(seconds=elapsed)
    )


def _link_segments(result: FitRecording, deadline_monotonic: float | None) -> None:
    laps = [segment for segment in result.segments if segment["kind"] == "lap"]
    for index, lap in enumerate(laps):
        if index % _LINK_DEADLINE_STRIDE == 0:
            _check_deadline(deadline_monotonic)
        # Native references take precedence; timestamp fallback is only used
        # when the parent does not declare a lap range.
        matching = [
            session
            for session in result.sessions
            if _in_native_range(lap, session, "first_lap_index", "num_laps")
            or ("first_lap_index" not in session and _contains_start(session, lap))
        ]
        if len(matching) == 1:
            lap["session_index"] = _native_index(matching[0])
    for index, length in enumerate(result.segments):
        if index % _LINK_DEADLINE_STRIDE == 0:
            _check_deadline(deadline_monotonic)
        if length["kind"] == "length":
            _link_length(result, laps, length)


def _link_length(result: FitRecording, laps: list[FitSegment], length: FitSegment) -> None:
    matching_laps = [lap for lap in laps if _in_native_range(length, lap, "first_length_index", "num_lengths")]
    if len(matching_laps) == 1:
        length["lap_index"] = _native_index(matching_laps[0])
        if "session_index" in matching_laps[0]:
            length["session_index"] = matching_laps[0]["session_index"]
    matching_sessions = [
        session
        for session in result.sessions
        if ("session_index" in length and _native_index(session) == length["session_index"])
        or ("session_index" not in length and _contains_start(session, length))
    ]
    if len(matching_sessions) == 1:
        session = matching_sessions[0]
        length["session_index"] = _native_index(session)
        # Pool length is stored in meters by FIT regardless of the display-unit preference.
        if length.get("length_type") == "active" and session.get("pool_length_meters", 0) > 0:
            length["distance_meters"] = session["pool_length_meters"]
    if length.get("length_type") == "idle":
        length["distance_meters"] = 0.0


def _extract_segment(
    frame: fitdecode.FitDataMessage,
    kind: str,
    index: int,
    numeric: NumericFields,
    enums: EnumFields = (),
) -> FitSegment:
    elapsed_field = fit_parser_fork.SET_ELAPSED_FIELD if kind == "set" else "total_elapsed_time"
    segment: dict[str, Any] = {
        "kind": kind,
        "index": index,
        "fields": _extract_metadata(frame, index)["fields"],
        "start_time": _iso(_field_val(frame, "start_time")),
        "end_time": _iso(_field_val(frame, "timestamp")),
        "timer_seconds": _r2(_field_val(frame, "total_timer_time")),
        "moving_seconds": _r2(_field_val(frame, "total_moving_time")),
        "elapsed_seconds": _r2(_field_val(frame, elapsed_field)),
    }
    for fit_name, out_name, scale in numeric:
        value = _field_val(frame, fit_name)
        if value is not None and out_name not in segment:
            segment[out_name] = _r2(value * scale)
    for name in _SEGMENT_INDEX_FIELDS:
        value = _field_val(frame, name)
        if isinstance(value, int):
            segment[name] = value & _MESSAGE_INDEX_MASK if name == "message_index" else value
    for name in ("avg_cadence", "max_cadence"):
        fractional = _field_val(frame, name.replace("cadence", "fractional_cadence"))
        if fractional is not None and segment.get(name) is not None:
            segment[name] = round(segment[name] + float(fractional), 6)
    for fit_name, out_name in enums:
        value = _field_val(frame, fit_name)
        if value is not None:
            segment[out_name] = str(value)
    segment.update(fit_parser_fork.set_list_fields(frame, kind))
    return cast(FitSegment, {key: value for key, value in segment.items() if value is not None})


type FitZoneValues = int | float | tuple[int | float | None, ...] | list[int | float | None] | None


def _zone_values(value: FitZoneValues) -> tuple[int | float | None, ...]:
    # FIT array fields decode as scalars when their on-disk array has one item.
    if value is None:
        return ()
    if isinstance(value, (tuple, list)):
        return tuple(value)
    return (value,)


def _build_zone_entries(
    seconds_values: FitZoneValues, boundaries: FitZoneValues
) -> list[tuple[float | None, int | None]]:
    """Pair scalar/array zone fields without dropping zero or missing positions.

    N boundaries describe N+1 zones. Missing boundaries remain unavailable in
    their original positions; recorded durations beyond them remain evidence.
    FIT invalid sentinels decode to None: missing time is not measured zero.
    """
    seconds = _zone_values(seconds_values)
    bounds = _zone_values(boundaries)
    entries: list[tuple[float | None, int | None]] = []
    for index in range(max(len(bounds) + 1, len(seconds))):
        raw_seconds = seconds[index] if index < len(seconds) else None
        raw_boundary = bounds[index] if index < len(bounds) else None
        duration = round(float(raw_seconds), 1) if raw_seconds is not None else None
        boundary = int(raw_boundary) if raw_boundary is not None else None
        entries.append((duration, boundary))
    while entries and entries[-1] in {(0.0, None), (None, None)}:
        entries.pop()
    return entries if any(duration is not None for duration, _ in entries) else []


def _parse_hr_zones(frame: fitdecode.FitDataMessage) -> HRZones | None:
    entries = _build_zone_entries(_field_val(frame, "time_in_hr_zone"), _field_val(frame, "hr_zone_high_boundary"))
    if not entries:
        return None
    raw_max_hr = _field_val(frame, "max_heart_rate")
    raw_threshold = _field_val(frame, "threshold_heart_rate")
    return HRZones(
        zones=[HRZone(zone=i, seconds=s, max_bpm=b) for i, (s, b) in enumerate(entries) if s is not None],
        max_hr=int(raw_max_hr) if raw_max_hr else None,
        threshold_hr=int(raw_threshold) if raw_threshold else None,
    )


def _parse_power_zones(frame: fitdecode.FitDataMessage) -> PowerZones | None:
    entries = _build_zone_entries(
        _field_val(frame, "time_in_power_zone"), _field_val(frame, "power_zone_high_boundary")
    )
    if not entries:
        return None
    raw_ftp = _field_val(frame, "functional_threshold_power")
    return PowerZones(
        zones=[PowerZone(zone=i, seconds=s, max_watts=b) for i, (s, b) in enumerate(entries) if s is not None],
        ftp_watts=int(raw_ftp) if raw_ftp else None,
    )
