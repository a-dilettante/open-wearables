"""Generic ANT+ FIT file parser — provider-agnostic (Garmin, Polar, Suunto, etc.)."""

import io
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from time import monotonic
from typing import Any, BinaryIO, TypedDict, cast
from uuid import UUID, uuid4

import fitdecode

from app.schemas.enums.series_types import SeriesType
from app.schemas.model_crud.activities.data_point_series import TimeSeriesSampleCreate
from app.schemas.model_crud.activities.zones import HRZone, HRZones, PowerZone, PowerZones

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Field map — ANT+ FIT Protocol standard field names → SeriesType
#
# fit_fields is ordered: first field present in the record message wins.
# This lets us prefer enhanced_* variants (FIT 2.0 float) over their uint16
# base equivalents without duplicating logic in the parser.
# ---------------------------------------------------------------------------

_SEMICIRCLES_TO_DEGREES: float = 180.0 / (2**31)
MAX_FIT_METADATA_ENTRIES: int = 20_000
MAX_FIT_METADATA_BYTES: int = 16 * 1024 * 1024


def _scale(factor: float) -> Callable[[float], Decimal]:
    def _fn(v: float) -> Decimal:
        return Decimal(str(round(v * factor, 6)))

    return _fn


@dataclass(frozen=True)
class _FieldMapping:
    fit_fields: tuple[str, ...]
    series_type: SeriesType
    transform: Callable[[float], Decimal] | None = None


_RECORD_FIELD_MAP: tuple[_FieldMapping, ...] = (
    _FieldMapping(("heart_rate",), SeriesType.heart_rate),
    _FieldMapping(("enhanced_speed", "speed"), SeriesType.speed),
    _FieldMapping(("cadence256", "cadence"), SeriesType.cadence),
    _FieldMapping(("distance",), SeriesType.distance),
    _FieldMapping(("power",), SeriesType.power),
    # FIT stores vertical_oscillation in mm, SeriesType unit is cm
    _FieldMapping(("vertical_oscillation",), SeriesType.running_vertical_oscillation, _scale(0.1)),
    _FieldMapping(("stance_time",), SeriesType.running_ground_contact_time),
    # Historical series name; FIT step_length means distance per STEP, not per stride.
    # Preserve its recorded value (mm → cm), without inventing a two-step stride.
    _FieldMapping(("step_length",), SeriesType.running_stride_length, _scale(0.1)),
    _FieldMapping(("enhanced_altitude", "altitude"), SeriesType.elevation),
    _FieldMapping(("position_lat",), SeriesType.latitude, _scale(_SEMICIRCLES_TO_DEGREES)),
    _FieldMapping(("position_long",), SeriesType.longitude, _scale(_SEMICIRCLES_TO_DEGREES)),
    _FieldMapping(("temperature",), SeriesType.air_temperature),
    # fitdecode auto-applies scale=100 for these fields; value arrives already in percent
    _FieldMapping(("vertical_ratio",), SeriesType.running_vertical_ratio),
    _FieldMapping(("stance_time_balance",), SeriesType.running_stance_time_balance),
)

# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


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
class FitParseResult:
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

    def reserve(self, value: Any, *, count_entry: bool = True) -> None:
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


def parse_fit_file(
    data: bytes | BinaryIO,
    user_id: UUID,
    data_source_id: UUID | None = None,
    source: str | None = None,
    *,
    sample_sink: Callable[[list[TimeSeriesSampleCreate]], None] | None = None,
    sample_batch_size: int = 1000,
    deadline_monotonic: float | None = None,
) -> FitParseResult:
    """Decode a FIT stream, optionally handing off bounded sample batches.

    Without a sink, maintained callers receive the complete samples list. A sink
    owns each handed-off list; sink mode retains only metadata in the result.
    Parse/sink failures propagate so callers cannot publish a partial recording.
    The caller retains ownership of a supplied binary stream.
    """
    if sample_batch_size < 1:
        raise ValueError("FIT sample batch size must be positive")
    result = FitParseResult()
    batch: list[TimeSeriesSampleCreate] = []
    dev_fields_seen: set[str] = set()
    seg_counters: dict[str, int] = {k: 0 for k in _SEGMENT_KINDS}
    metadata_counters: dict[str, int] = {}
    budget = _MetadataBudget()
    session_zone_evidence: list[_SessionZoneEvidence] = []
    workout_contexts: dict[int, _WorkoutFileContext] = {}
    _check_deadline(deadline_monotonic)

    with fitdecode.FitReader(io.BytesIO(data) if isinstance(data, bytes) else data) as fit:
        for frame_index, frame in enumerate(fit):
            if frame_index % 1000 == 0:
                _check_deadline(deadline_monotonic)
            if not isinstance(frame, fitdecode.FitDataMessage):
                continue

            if frame.name == "record":
                ts = _timestamp(frame)
                if ts is None:
                    continue
                for f in frame.fields:
                    if f.field is None and f.name not in (None, "unknown"):
                        name = str(f.name)
                        if name not in dev_fields_seen:
                            budget.reserve(name)
                            dev_fields_seen.add(name)
                for mapping in _RECORD_FIELD_MAP:
                    if (value := _extract(frame, mapping)) is not None:
                        if mapping.series_type == SeriesType.cadence and _field_val(frame, "cadence256") is None:
                            # FIT cadence counts cycles/minute. Fractional cadence
                            # extends it; running steps/minute is a display concern.
                            fraction = _field_val(frame, "fractional_cadence")
                            if fraction is not None:
                                value += Decimal(str(fraction))
                        sample = TimeSeriesSampleCreate(
                            id=uuid4(),
                            user_id=user_id,
                            data_source_id=data_source_id,
                            source=source,
                            recorded_at=ts,
                            zone_offset=None,
                            value=value,
                            series_type=mapping.series_type,
                        )
                        result.sample_count += 1
                        if sample_sink is None:
                            result.samples.append(sample)
                        else:
                            batch.append(sample)
                            if len(batch) >= sample_batch_size:
                                sample_sink(batch)
                                batch = []

            elif frame.name == "time_in_zone":
                if _field_val(frame, "reference_mesg") == "session":
                    metadata = _extract_metadata(frame, len(session_zone_evidence))
                    budget.reserve(metadata)
                    session_zone_evidence.append(
                        _SessionZoneEvidence(metadata, _parse_hr_zones(frame), _parse_power_zones(frame))
                    )

            elif frame.name in _SEGMENT_KINDS:
                numeric, enums = _SEGMENT_KINDS[frame.name]
                idx = seg_counters[frame.name]
                seg = _extract_segment(frame, frame.name, idx, numeric, enums)
                # Summary identity is useful even if timing is unavailable.
                if frame.name == "session" or seg.get("elapsed_seconds") is not None:
                    budget.reserve(seg)
                    result.segments.append(seg)
                seg_counters[frame.name] = idx + 1

            elif frame.name in {"event", "workout", "workout_step", "device_info"}:
                if frame.name == "event" and _field_val(frame, "event") != "timer":
                    continue
                idx = metadata_counters.get(frame.name, 0)
                metadata_counters[frame.name] = idx + 1
                metadata = _extract_metadata(frame, idx)
                budget.reserve(metadata)
                if frame.name in {"workout", "workout_step"}:
                    file_index = fit.fit_file_index
                    if file_index is None:
                        raise UnsupportedFitStructureError("FIT workout file context is unavailable")
                    context = workout_contexts.setdefault(file_index, _WorkoutFileContext())
                    if frame.name == "workout":
                        if context.workout is not None:
                            raise UnsupportedFitStructureError("FIT file contains ambiguous workout definitions")
                        context.workout = metadata
                    else:
                        context.steps.append(metadata)
                if frame.name == "event":
                    result.timer_events.append(metadata)
                elif frame.name == "workout":
                    result.workouts.append(metadata)
                elif frame.name == "workout_step":
                    result.workout_steps.append(metadata)
                else:
                    result.devices.append(metadata)

    _check_deadline(deadline_monotonic)
    if sample_sink is not None and batch:
        sample_sink(batch)
    result.sessions = [segment for segment in result.segments if segment["kind"] == "session"]
    _link_workout_contexts(workout_contexts, budget, deadline_monotonic)
    _link_segments(result, deadline_monotonic)
    _link_session_zones(result, session_zone_evidence, budget, deadline_monotonic)
    _check_deadline(deadline_monotonic)
    # Preserve file order for simultaneous events; never collapse stop/start pairs.
    result.timer_events.sort(key=lambda event: (event.get("timestamp", ""), event["index"]))
    if seg_counters["session"] < 2:
        result.segments = [segment for segment in result.segments if segment["kind"] != "session"]
    result.developer_fields_found = sorted(dev_fields_seen)
    return result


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
            if index % 256 == 0:
                _check_deadline(deadline_monotonic)
            native_index = step.get("message_index", step["index"])
            identity = (workout_index, native_index)
            if identity in seen:
                raise UnsupportedFitStructureError("FIT workout step identity is ambiguous")
            seen.add(identity)
            if workout_index is not None:
                step["workout_index"] = workout_index
                budget.reserve({"workout_index": workout_index}, count_entry=False)


def _link_session_zones(
    result: FitParseResult,
    evidence: list[_SessionZoneEvidence],
    budget: _MetadataBudget,
    deadline_monotonic: float | None,
) -> None:
    by_index: dict[int, list[FitSegment]] = {}
    for session in result.sessions:
        by_index.setdefault(_native_index(session), []).append(session)
    for index, item in enumerate(evidence):
        if index % 256 == 0:
            _check_deadline(deadline_monotonic)
        reference = item.metadata.get("reference_index")
        if isinstance(reference, int):
            reference &= 0x0FFF
            matching = by_index.get(reference, [])
        else:
            # Missing references cannot safely be assigned across sport legs.
            matching = result.sessions if len(result.sessions) == 1 else []
        if len(matching) == 1:
            session = matching[0]
            session.setdefault("time_in_zones", []).append(item.metadata)
            if item.hr_zones is not None:
                summary = cast(FitZoneSummary, item.hr_zones.model_dump(mode="json"))
                budget.reserve(summary, count_entry=False)
                session["hr_zones"] = summary
            if item.power_zones is not None:
                summary = cast(FitZoneSummary, item.power_zones.model_dump(mode="json"))
                budget.reserve(summary, count_entry=False)
                session["power_zones"] = summary
        # The legacy global API is valid only for an unambiguous single session
        # (or old zone-only fixtures with no declared reference index).
        if (len(result.sessions) == 1 and len(matching) == 1) or (
            not result.sessions and reference is None and len(evidence) == 1
        ):
            if item.hr_zones is not None:
                result.hr_zones = item.hr_zones
            if item.power_zones is not None:
                result.power_zones = item.power_zones


def _check_deadline(deadline_monotonic: float | None) -> None:
    if deadline_monotonic is not None and monotonic() >= deadline_monotonic:
        raise TimeoutError("FIT parsing exceeded its processing deadline")


def _fit_value(value: Any) -> FitValue:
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


def _link_segments(result: FitParseResult, deadline_monotonic: float | None) -> None:
    laps = [segment for segment in result.segments if segment["kind"] == "lap"]
    for index, lap in enumerate(laps):
        if index % 256 == 0:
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
        if index % 256 == 0:
            _check_deadline(deadline_monotonic)
        if length["kind"] != "length":
            continue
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
            if length.get("length_type") == "active" and session.get("pool_length_meters", 0) > 0:
                length["distance_meters"] = session["pool_length_meters"]
        if length.get("length_type") == "idle":
            length["distance_meters"] = 0.0


# ---------------------------------------------------------------------------
# Segment extraction helpers
# ---------------------------------------------------------------------------

# Field specs for each segment kind:
#   numeric: (fit_field_name, output_key, scale) — scale applied before rounding
#   enums:   (fit_field_name, output_key)        — stored as str()

_LAP_NUMERIC: tuple[tuple[str, str, float], ...] = (
    ("total_distance", "distance_meters", 1.0),
    ("avg_heart_rate", "avg_heart_rate", 1.0),
    ("max_heart_rate", "max_heart_rate", 1.0),
    ("enhanced_avg_speed", "avg_speed", 1.0),
    ("avg_speed", "avg_speed", 1.0),
    ("enhanced_max_speed", "max_speed", 1.0),
    ("max_speed", "max_speed", 1.0),
    ("avg_power", "avg_power", 1.0),
    ("max_power", "max_power", 1.0),
    ("normalized_power", "normalized_power", 1.0),
    ("avg_cadence", "avg_cadence", 1.0),
    ("max_cadence", "max_cadence", 1.0),
    ("total_strides", "total_strides", 1.0),
    ("total_ascent", "total_ascent", 1.0),
    ("total_descent", "total_descent", 1.0),
    # FIT stores in mm; output in cm
    ("avg_vertical_oscillation", "avg_vertical_oscillation", 0.1),
    ("avg_step_length", "avg_step_length", 0.1),
    # fitdecode auto-applies scale=100; value already in %
    ("avg_vertical_ratio", "avg_vertical_ratio", 1.0),
    ("avg_stance_time", "avg_stance_time", 1.0),
    ("avg_stance_time_balance", "avg_stance_time_balance", 1.0),
)

_SPLIT_NUMERIC: tuple[tuple[str, str, float], ...] = (
    ("total_distance", "distance_meters", 1.0),
    ("enhanced_avg_speed", "avg_speed", 1.0),
    ("avg_speed", "avg_speed", 1.0),
)
_SPLIT_ENUMS: tuple[tuple[str, str], ...] = (("split_type", "split_type"),)

_LENGTH_NUMERIC: tuple[tuple[str, str, float], ...] = (
    ("total_strokes", "total_strokes", 1.0),
    ("enhanced_avg_speed", "avg_speed", 1.0),
    ("avg_speed", "avg_speed", 1.0),
)
_LENGTH_ENUMS: tuple[tuple[str, str], ...] = (
    ("swim_stroke", "swim_stroke"),
    ("length_type", "length_type"),
)

_SET_NUMERIC: tuple[tuple[str, str, float], ...] = (
    ("repetitions", "repetitions", 1.0),
    # fitdecode applies the FIT scale=16, so this is already kilograms.
    ("weight", "weight_kg", 1.0),
    ("wkt_step_index", "workout_step_index", 1.0),
)
_SET_ENUMS: tuple[tuple[str, str], ...] = (("set_type", "set_type"),)
_SESSION_ENUMS: tuple[tuple[str, str], ...] = (("sport", "sport"), ("sub_sport", "sub_sport"))

# Dispatch map: frame.name → (numeric_fields, enum_fields)
_SEGMENT_KINDS: dict[str, tuple] = {
    "lap": (_LAP_NUMERIC, ()),
    "split": (_SPLIT_NUMERIC, _SPLIT_ENUMS),
    "length": (_LENGTH_NUMERIC, _LENGTH_ENUMS),
    "set": (_SET_NUMERIC, _SET_ENUMS),
    "session": (_LAP_NUMERIC + (("pool_length", "pool_length_meters", 1.0),), _SESSION_ENUMS),
}


def _field_val(frame: fitdecode.FitDataMessage, name: str) -> Any:
    try:
        return frame.get_value(name)
    except KeyError:
        return None


def _r2(v: Any) -> float | None:
    if v is None:
        return None
    try:
        return round(float(v), 2)
    except (TypeError, ValueError):
        return None


def _iso(v: Any) -> str | None:
    if not isinstance(v, datetime):
        return None
    ts = v if v.tzinfo else v.replace(tzinfo=timezone.utc)
    return ts.isoformat()


def _extract_segment(
    frame: fitdecode.FitDataMessage,
    kind: str,
    index: int,
    numeric: tuple[tuple[str, str, float], ...],
    enums: tuple[tuple[str, str], ...] = (),
) -> FitSegment:
    seg = {
        "kind": kind,
        "index": index,
        "fields": _extract_metadata(frame, index)["fields"],
        "start_time": _iso(_field_val(frame, "start_time")),
        "end_time": _iso(_field_val(frame, "timestamp")),
        "timer_seconds": _r2(_field_val(frame, "total_timer_time")),
        "moving_seconds": _r2(_field_val(frame, "total_moving_time")),
        "elapsed_seconds": _r2(_field_val(frame, "duration" if kind == "set" else "total_elapsed_time")),
    }
    for fit_name, out_name, scale in numeric:
        v = _field_val(frame, fit_name)
        if v is not None and out_name not in seg:
            seg[out_name] = _r2(v * scale)
    for name in (
        "message_index",
        "first_lap_index",
        "num_laps",
        "first_length_index",
        "num_lengths",
        "num_active_lengths",
    ):
        value = _field_val(frame, name)
        if isinstance(value, int):
            # FIT message_index reserves high bits for selected/reserved flags.
            seg[name] = value & 0x0FFF if name == "message_index" else value
    for name in ("avg_cadence", "max_cadence"):
        fractional = _field_val(frame, name.replace("cadence", "fractional_cadence"))
        if fractional is not None and name in seg:
            seg[name] = round(seg[name] + float(fractional), 6)
    for fit_name, out_name in enums:
        v = _field_val(frame, fit_name)
        if v is not None:
            seg[out_name] = str(v)
    if kind == "set":
        for fit_name, out_name in (("category", "exercise_categories"), ("category_subtype", "exercise_subtypes")):
            value = _field_val(frame, fit_name)
            if value is not None:
                seg[out_name] = [str(entry) for entry in value] if isinstance(value, (tuple, list)) else [str(value)]
    return cast(FitSegment, {k: v for k, v in seg.items() if v is not None})


# ---------------------------------------------------------------------------
# Record message helpers
# ---------------------------------------------------------------------------


def _timestamp(frame: fitdecode.FitDataMessage) -> datetime | None:
    try:
        ts = frame.get_value("timestamp")
    except KeyError:
        return None
    if not isinstance(ts, datetime):
        return None
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


type FitZoneValues = int | float | tuple[int | float | None, ...] | list[int | float | None] | None


def _zone_values(value: FitZoneValues) -> tuple[int | float | None, ...]:
    # FIT array fields decode as scalars when their on-disk array has one item.
    if value is None:
        return ()
    if isinstance(value, (tuple, list)):
        return tuple(value)
    return (value,)


def _build_zone_entries(
    seconds_tuple: FitZoneValues,
    boundaries: FitZoneValues,
) -> list[tuple[float | None, int | None]]:
    """Pair scalar/array zone fields without dropping zero or missing positions.

    N boundaries describe N+1 zones. Missing boundaries remain unavailable in
    their original positions; recorded durations beyond them remain evidence.
    """
    seconds = _zone_values(seconds_tuple)
    bounds = _zone_values(boundaries)
    entries: list[tuple[float | None, int | None]] = []
    for index in range(max(len(bounds) + 1, len(seconds))):
        raw_seconds = seconds[index] if index < len(seconds) else None
        raw_boundary = bounds[index] if index < len(bounds) else None
        # FIT invalid sentinels decode to None; missing time is not measured zero.
        duration = round(float(raw_seconds), 1) if raw_seconds is not None else None
        boundary = int(raw_boundary) if raw_boundary is not None else None
        entries.append((duration, boundary))
    while entries and entries[-1] in {(0.0, None), (None, None)}:
        entries.pop()
    return entries if any(duration is not None for duration, _ in entries) else []


def _parse_hr_zones(frame: fitdecode.FitDataMessage) -> HRZones | None:
    entries = _build_zone_entries(
        _field_val(frame, "time_in_hr_zone"),
        _field_val(frame, "hr_zone_high_boundary"),
    )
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
        _field_val(frame, "time_in_power_zone"),
        _field_val(frame, "power_zone_high_boundary"),
    )
    if not entries:
        return None
    raw_ftp = _field_val(frame, "functional_threshold_power")
    return PowerZones(
        zones=[PowerZone(zone=i, seconds=s, max_watts=b) for i, (s, b) in enumerate(entries) if s is not None],
        ftp_watts=int(raw_ftp) if raw_ftp else None,
    )


def _extract(frame: fitdecode.FitDataMessage, mapping: _FieldMapping) -> Decimal | None:
    for field_name in mapping.fit_fields:
        try:
            raw = frame.get_value(field_name)
            if raw is None:
                continue
            v = float(raw)
        except (KeyError, TypeError, ValueError):
            continue
        return mapping.transform(v) if mapping.transform else Decimal(str(v))
    return None
