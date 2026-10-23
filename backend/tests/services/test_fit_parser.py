import io
import struct
from decimal import Decimal
from uuid import uuid4

import fitdecode
import pytest

from app.schemas.enums.series_types import SeriesType
from app.schemas.model_crud.activities.data_point_series import TimeSeriesSampleCreate
from app.services import fit_parser
from app.services.fit_parser import FitParseResult, UnsupportedFitStructureError, parse_fit_file
from tests.fixtures.fit_builder import (
    _data_msg,
    _definition_msg,
    _Field,
    _fit_file,
    make_cycling_fit,
    make_running_fit,
    make_swimming_fit,
)

USER_ID = uuid4()
DS_ID = uuid4()


@pytest.fixture(scope="module")
def running() -> FitParseResult:
    return parse_fit_file(make_running_fit(), USER_ID, DS_ID, source="garmin")


@pytest.fixture(scope="module")
def cycling() -> FitParseResult:
    return parse_fit_file(make_cycling_fit(), USER_ID, DS_ID, source="garmin")


@pytest.fixture(scope="module")
def swimming() -> FitParseResult:
    return parse_fit_file(make_swimming_fit(), USER_ID, DS_ID, source="garmin")


class TestRunning:
    def test_sample_count(self, running: FitParseResult) -> None:
        assert len(running.samples) > 0

    def test_expected_series_types(self, running: FitParseResult) -> None:
        types = {s.series_type for s in running.samples}
        assert SeriesType.heart_rate in types
        assert SeriesType.speed in types
        assert SeriesType.cadence in types
        assert SeriesType.power in types
        assert SeriesType.running_vertical_oscillation in types
        assert SeriesType.running_ground_contact_time in types
        assert SeriesType.latitude in types
        assert SeriesType.longitude in types
        assert SeriesType.elevation in types
        assert SeriesType.air_temperature in types
        assert SeriesType.running_vertical_ratio in types
        assert SeriesType.running_stance_time_balance in types

    def test_granularity_one_second(self, running: FitParseResult) -> None:
        hr = sorted(s.recorded_at for s in running.samples if s.series_type == SeriesType.heart_rate)
        gaps = [(hr[i + 1] - hr[i]).seconds for i in range(len(hr) - 1)]
        assert all(g == 1 for g in gaps)

    def test_heart_rate_values_in_range(self, running: FitParseResult) -> None:
        vals = [s.value for s in running.samples if s.series_type == SeriesType.heart_rate]
        assert all(Decimal(40) <= v <= Decimal(220) for v in vals)

    def test_speed_non_negative(self, running: FitParseResult) -> None:
        vals = [s.value for s in running.samples if s.series_type == SeriesType.speed]
        assert all(v >= Decimal(0) for v in vals)

    def test_vertical_oscillation_in_cm_range(self, running: FitParseResult) -> None:
        # FIT raw mm/10 → parser _scale(0.1) → cm; synthetic value 8.5 cm
        vals = [s.value for s in running.samples if s.series_type == SeriesType.running_vertical_oscillation]
        assert all(Decimal("0.1") <= v <= Decimal("30") for v in vals)

    def test_sample_metadata(self, running: FitParseResult) -> None:
        s = running.samples[0]
        assert s.user_id == USER_ID
        assert s.data_source_id == DS_ID
        assert s.source == "garmin"
        assert s.recorded_at is not None
        assert s.recorded_at.tzinfo is not None

    def test_gps_values_in_degree_range(self, running: FitParseResult) -> None:
        lats = [s.value for s in running.samples if s.series_type == SeriesType.latitude]
        lons = [s.value for s in running.samples if s.series_type == SeriesType.longitude]
        assert all(Decimal(-90) <= v <= Decimal(90) for v in lats)
        assert all(Decimal(-180) <= v <= Decimal(180) for v in lons)

    def test_elevation_in_meters(self, running: FitParseResult) -> None:
        vals = [s.value for s in running.samples if s.series_type == SeriesType.elevation]
        # synthetic: 200 m
        assert all(Decimal(0) <= v <= Decimal(9000) for v in vals)

    def test_temperature_in_celsius_range(self, running: FitParseResult) -> None:
        vals = [s.value for s in running.samples if s.series_type == SeriesType.air_temperature]
        # synthetic: 18°C
        assert all(Decimal(-50) <= v <= Decimal(60) for v in vals)

    def test_running_dynamics_in_range(self, running: FitParseResult) -> None:
        vr = [s.value for s in running.samples if s.series_type == SeriesType.running_vertical_ratio]
        stb = [s.value for s in running.samples if s.series_type == SeriesType.running_stance_time_balance]
        # synthetic: vertical_ratio=8.5%, stance_time_balance=49.5%
        assert all(Decimal(0) <= v <= Decimal(100) for v in vr)
        assert all(Decimal(0) <= v <= Decimal(100) for v in stb)


class TestCycling:
    def test_only_heart_rate(self, cycling: FitParseResult) -> None:
        assert {s.series_type for s in cycling.samples} == {SeriesType.heart_rate}

    def test_has_samples(self, cycling: FitParseResult) -> None:
        assert len(cycling.samples) > 0


class TestSwimming:
    def test_only_heart_rate(self, swimming: FitParseResult) -> None:
        assert {s.series_type for s in swimming.samples} == {SeriesType.heart_rate}


class TestSegments:
    def test_running_has_two_laps(self, running: FitParseResult) -> None:
        laps = [s for s in running.segments if s["kind"] == "lap"]
        assert len(laps) == 2

    def test_lap_required_fields(self, running: FitParseResult) -> None:
        for lap in running.segments:
            assert lap["kind"] == "lap"
            assert isinstance(lap["index"], int)
            assert lap["elapsed_seconds"] > 0
            assert lap["start_time"] is not None

    def test_lap_has_distance_and_hr(self, running: FitParseResult) -> None:
        lap = running.segments[0]
        assert "distance_meters" in lap
        assert lap["distance_meters"] > 0
        assert "avg_heart_rate" in lap
        assert 40 <= lap["avg_heart_rate"] <= 220
        assert "max_heart_rate" in lap
        assert lap["max_heart_rate"] >= lap["avg_heart_rate"]

    def test_lap_indices_sequential(self, running: FitParseResult) -> None:
        laps = [s for s in running.segments if s["kind"] == "lap"]
        indices = [lap["index"] for lap in laps]
        assert indices == list(range(len(laps)))

    def test_cycling_no_segments(self, cycling: FitParseResult) -> None:
        assert cycling.segments == []

    def test_swimming_no_segments(self, swimming: FitParseResult) -> None:
        assert swimming.segments == []


class TestInvalidInput:
    def test_empty_bytes_returns_no_samples(self) -> None:
        assert parse_fit_file(b"", uuid4(), uuid4()).samples == []

    def test_garbage_bytes_raises(self) -> None:
        with pytest.raises(fitdecode.FitError):
            parse_fit_file(b"not a fit file at all", uuid4(), uuid4())


class TestStrengthAndMultisport:
    """Exercise sets and sport sessions use FIT protocol units and enums."""

    def test_strength_set_decodes_duration_repetitions_and_kilograms(self) -> None:

        fields = [
            _Field(0, 0x86, 4),  # duration, scale 1000 seconds
            _Field(3, 0x84, 2),  # repetitions
            _Field(4, 0x84, 2),  # weight, scale 16 kilograms
            _Field(5, 0x00, 1),  # set_type (enum)
            _Field(6, 0x86, 4),  # start_time (FIT epoch)
        ]
        messages = _definition_msg(fields, global_num=225) + _data_msg(fields, [30000, 12, 20 * 16, 1, 1100000000])
        result = parse_fit_file(_fit_file(messages), USER_ID, source="garmin")
        assert len(result.segments) == 1
        segment = result.segments[0]
        assert segment["kind"] == "set"
        assert segment["elapsed_seconds"] == 30
        assert segment["repetitions"] == 12
        assert segment["weight_kg"] == 20
        assert segment["set_type"] == "active"
        assert "+00:00" in segment["start_time"]

    def test_multisport_sessions_preserve_sport_legs_without_single_session_duplication(self) -> None:

        fields = [
            _Field(2, 0x86, 4),  # start_time
            _Field(5, 0x00, 1),  # sport (enum)
            _Field(7, 0x86, 4),  # total_elapsed_time, scale 1000
            _Field(9, 0x86, 4),  # total_distance, scale 100
        ]
        definition = _definition_msg(fields, global_num=18)
        first = _data_msg(fields, [1100000000, 2, 600000, 500000])  # cycling
        second = _data_msg(fields, [1100000600, 1, 300000, 100000])  # running
        single = parse_fit_file(_fit_file(definition + first), USER_ID, source="garmin")
        assert single.segments == []
        multisport = parse_fit_file(_fit_file(definition + first + second), USER_ID, source="garmin")
        assert [segment["sport"] for segment in multisport.segments] == ["cycling", "running"]
        assert [segment["kind"] for segment in multisport.segments] == ["session", "session"]
        assert multisport.segments[0]["distance_meters"] == 5000


def test_pool_lengths_use_recorded_metric_pool_length_even_with_yard_display_units() -> None:
    session_fields = [
        _Field(2, 0x86, 4),
        _Field(5, 0x00, 1),
        _Field(7, 0x86, 4),
        _Field(44, 0x84, 2),
        _Field(46, 0x00, 1),
    ]
    length_fields = [_Field(2, 0x86, 4), _Field(3, 0x86, 4), _Field(12, 0x00, 1)]
    messages = _definition_msg(session_fields, global_num=18)
    messages += _data_msg(session_fields, [1100000000, 5, 120000, 2286, 1])
    messages += _definition_msg(length_fields, local_type=1, global_num=101)
    messages += _data_msg(length_fields, [1100000000, 30000, 1], local_type=1)
    messages += _data_msg(length_fields, [1100000030, 30000, 0], local_type=1)
    messages += _data_msg(length_fields, [1100000060, 30000, 1], local_type=1)
    result = parse_fit_file(_fit_file(messages), USER_ID, source="garmin")
    assert [segment["distance_meters"] for segment in result.segments] == [22.86, 0, 22.86]
    assert all(segment["kind"] == "length" for segment in result.segments)


def test_active_pool_length_without_recorded_session_size_remains_unknown() -> None:
    fields = [_Field(2, 0x86, 4), _Field(3, 0x86, 4), _Field(12, 0x00, 1)]
    messages = _definition_msg(fields, global_num=101)
    messages += _data_msg(fields, [1100000000, 30000, 1])
    result = parse_fit_file(_fit_file(messages), USER_ID, source="garmin")
    assert "distance_meters" not in result.segments[0]


class TestInvalidZoneSentinels:
    """FIT's missing zone values must not reject otherwise valid activity data."""

    @staticmethod
    def file_with_zones(first_hr_seconds: int = 10_000) -> bytes:
        fields = [
            _Field(0, 0x84, 2),  # reference_mesg: session
            _Field(2, 0x86, 8),  # time_in_hr_zone: two uint32, scale=1000
            _Field(5, 0x86, 8),  # time_in_power_zone: two invalid uint32
            _Field(6, 0x02, 2),  # hr_zone_high_boundary: two uint8
            _Field(9, 0x84, 4),  # power_zone_high_boundary: two invalid uint16
        ]
        body = bytes([0]) + struct.pack(
            "<HIIIIBBHH", 18, first_hr_seconds, 20_000, 0xFFFFFFFF, 0xFFFFFFFF, 150, 180, 0xFFFF, 0xFFFF
        )
        return _fit_file(_definition_msg(fields, global_num=216) + body)

    def test_missing_power_zone_array_keeps_valid_heart_rate_zones(self) -> None:
        parsed = parse_fit_file(self.file_with_zones(), USER_ID, source="garmin")
        assert parsed.power_zones is None
        assert parsed.hr_zones is not None
        assert [(zone.zone, zone.seconds, zone.max_bpm) for zone in parsed.hr_zones.zones] == [
            (0, 10.0, 150),
            (1, 20.0, 180),
        ]

    def test_missing_zone_duration_preserves_other_zone_number(self) -> None:
        parsed = parse_fit_file(self.file_with_zones(first_hr_seconds=0xFFFFFFFF), USER_ID, source="garmin")
        assert parsed.hr_zones is not None
        assert [(zone.zone, zone.seconds, zone.max_bpm) for zone in parsed.hr_zones.zones] == [(1, 20.0, 180)]


class TestBoundedFitParsing:
    def test_sink_receives_bounded_owned_batches_without_retaining_samples(self) -> None:
        batches: list[list[TimeSeriesSampleCreate]] = []
        stream = io.BytesIO(make_running_fit(n_records=23))
        result = parse_fit_file(stream, USER_ID, sample_sink=batches.append, sample_batch_size=7)
        assert result.samples == []
        assert result.sample_count == sum(len(batch) for batch in batches)
        assert result.sample_count > 7
        assert all(0 < len(batch) <= 7 for batch in batches)
        assert len({id(batch) for batch in batches}) == len(batches)
        assert len(result.segments) == 2
        assert not stream.closed

    def test_sink_failure_propagates(self) -> None:
        def fail_batch(batch: list[TimeSeriesSampleCreate]) -> None:
            raise RuntimeError("synthetic sink failure")

        with pytest.raises(RuntimeError, match="synthetic sink failure"):
            parse_fit_file(make_running_fit(), USER_ID, sample_sink=fail_batch, sample_batch_size=1)

    def test_nonpositive_batch_size_rejected(self) -> None:
        with pytest.raises(ValueError, match="batch size"):
            parse_fit_file(b"", USER_ID, sample_batch_size=0)


def test_recorded_distance_and_fractional_cadence_preserve_native_semantics() -> None:
    fields = [
        _Field(253, 0x86, 4),
        _Field(4, 0x02, 1),
        _Field(53, 0x02, 1),
        _Field(5, 0x86, 4),
        _Field(85, 0x84, 2),
    ]
    messages = _definition_msg(fields) + _data_msg(fields, [1100000000, 90, 1, 12345, 12000])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    values = {sample.series_type: sample.value for sample in parsed.samples}
    assert values[SeriesType.distance] == Decimal("123.45")
    # FIT cycles/minute + 1/128 rpm, without rounding or doubling to steps/minute.
    assert values[SeriesType.cadence] == Decimal("90.0078125")
    # Historical series name retains actual FIT STEP length, in centimetres.
    assert values[SeriesType.running_stride_length] == Decimal("120.0")


def test_cadence256_is_preferred_without_adding_fraction_twice() -> None:
    fields = [_Field(253, 0x86, 4), _Field(4, 0x02, 1), _Field(52, 0x84, 2), _Field(53, 0x02, 1)]
    messages = _definition_msg(fields) + _data_msg(fields, [1100000000, 90, 90 * 256 + 128, 64])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    assert parsed.samples[0].value == Decimal("90.5")


def test_session_times_are_independent_and_native_pool_indices_link_rest() -> None:
    session_fields = [
        _Field(254, 0x84, 2),
        _Field(2, 0x86, 4),
        _Field(7, 0x86, 4),
        _Field(8, 0x86, 4),
        _Field(59, 0x86, 4),
        _Field(25, 0x84, 2),
        _Field(26, 0x84, 2),
        _Field(44, 0x84, 2),
    ]
    lap_fields = [
        _Field(254, 0x84, 2),
        _Field(2, 0x86, 4),
        _Field(7, 0x86, 4),
        _Field(35, 0x84, 2),
        _Field(32, 0x84, 2),
        _Field(40, 0x84, 2),
    ]
    length_fields = [
        _Field(254, 0x84, 2),
        _Field(2, 0x86, 4),
        _Field(3, 0x86, 4),
        _Field(4, 0x86, 4),
        _Field(12, 0x00, 1),
    ]
    # Deliberately inconsistent timestamps: native FIT relationships take priority.
    messages = _definition_msg(session_fields, global_num=18)
    messages += _data_msg(session_fields, [7, 1100000000, 120000, 100000, 90000, 10, 1, 2500])
    messages += _definition_msg(lap_fields, global_num=19)
    messages += _data_msg(lap_fields, [10, 1100000300, 60000, 20, 2, 1])
    messages += _definition_msg(length_fields, global_num=101)
    messages += _data_msg(length_fields, [20, 1100000400, 30000, 28000, 1])
    messages += _data_msg(length_fields, [21, 1100000430, 30000, 25000, 0])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    assert parsed.sessions[0]["elapsed_seconds"] == 120
    assert parsed.sessions[0]["timer_seconds"] == 100
    assert parsed.sessions[0]["moving_seconds"] == 90
    assert next(item for item in parsed.sessions[0]["fields"] if item["name"] == "total_timer_time")["value"] == 100
    lap, active, rest = parsed.segments
    assert lap["index"] == 0
    assert lap["message_index"] == 10
    assert lap["session_index"] == 7
    assert lap["num_lengths"] == 2
    assert lap["num_active_lengths"] == 1
    assert active["message_index"] == 20
    assert active["lap_index"] == 10
    assert active["session_index"] == 7
    assert active["distance_meters"] == 25
    assert active["elapsed_seconds"] == 30
    assert active["timer_seconds"] == 28
    assert rest["distance_meters"] == 0
    assert rest["length_type"] == "idle"


def test_timer_events_sort_chronologically_and_keep_simultaneous_stop_start_order() -> None:
    fields = [_Field(253, 0x86, 4), _Field(0, 0x00, 1), _Field(1, 0x00, 1), _Field(4, 0x02, 1)]
    messages = _definition_msg(fields, global_num=21)
    messages += _data_msg(fields, [1100000030, 0, 1, 2])
    messages += _data_msg(fields, [1100000000, 0, 0, 2])
    messages += _data_msg(fields, [1100000030, 0, 0, 2])
    messages += _data_msg(fields, [1100000040, 9, 1, 2])  # lap event is not a timer event
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    assert [event["event_type"] for event in parsed.timer_events] == ["start", "stop", "start"]
    assert [event["index"] for event in parsed.timer_events] == [1, 0, 2]
    assert all(event["event_group"] == 2 for event in parsed.timer_events)


def test_workout_targets_and_repeats_retain_decoded_subfields_and_units() -> None:
    workout_fields = [_Field(4, 0x00, 1), _Field(6, 0x84, 2)]
    step_fields = [
        _Field(254, 0x84, 2),
        _Field(1, 0x00, 1),
        _Field(2, 0x86, 4),
        _Field(3, 0x00, 1),
        _Field(4, 0x86, 4),
        _Field(5, 0x86, 4),
        _Field(6, 0x86, 4),
    ]
    messages = _definition_msg(workout_fields, global_num=26) + _data_msg(workout_fields, [1, 2])
    messages += _definition_msg(step_fields, global_num=27)
    messages += _data_msg(step_fields, [4, 0, 60000, 0, 0, 3000, 4000])
    messages += _data_msg(step_fields, [5, 6, 4, 2, 3, 0, 0])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    assert parsed.workouts[0]["num_valid_steps"] == 2
    step, repeat = parsed.workout_steps
    assert step["message_index"] == 4
    assert step["duration_time"] == 60
    assert step["custom_target_speed_low"] == 3
    assert step["custom_target_speed_high"] == 4
    assert next(item for item in step["fields"] if item["name"] == "custom_target_speed_low")["units"] == "m/s"
    assert repeat["duration_step"] == 4
    assert repeat["repeat_steps"] == 3


def test_device_inventory_retains_identity_without_claiming_metric_source() -> None:
    fields = [
        _Field(0, 0x02, 1),
        _Field(1, 0x02, 1),
        _Field(2, 0x84, 2),
        _Field(3, 0x8C, 4),
        _Field(25, 0x00, 1),
    ]
    messages = _definition_msg(fields, global_num=23) + _data_msg(fields, [1, 120, 1, 123456, 1])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    device = parsed.devices[0]
    assert device["device_index"] == 1
    assert device["source_type"] == "antplus"
    assert device["manufacturer"] == "garmin"
    assert device["antplus_device_type"] == "heart_rate"
    assert device["serial_number"] == 123456
    assert "metric_source" not in device
    assert "series_type" not in device


def test_processing_deadline_applies_to_metadata_only_files(monkeypatch: pytest.MonkeyPatch) -> None:
    fields = [_Field(0, 0x02, 1)]
    messages = _definition_msg(fields, global_num=23) + _data_msg(fields, [1]) * 1001
    clock = iter([0.0, 0.0, 2.0])
    monkeypatch.setattr(fit_parser, "monotonic", lambda: next(clock))
    with pytest.raises(TimeoutError, match="processing deadline"):
        parse_fit_file(_fit_file(messages), USER_ID, deadline_monotonic=1.0)


def test_multisport_time_in_zone_is_assigned_only_to_referenced_native_session() -> None:
    session_fields = [_Field(254, 0x84, 2), _Field(2, 0x86, 4), _Field(7, 0x86, 4)]
    zone_fields = [_Field(0, 0x84, 2), _Field(1, 0x84, 2), _Field(2, 0x86, 4), _Field(6, 0x02, 1)]
    messages = _definition_msg(session_fields, global_num=18)
    messages += _data_msg(session_fields, [5, 1100000000, 60000])
    messages += _data_msg(session_fields, [9, 1100000060, 60000])
    messages += _definition_msg(zone_fields, global_num=216)
    messages += _data_msg(zone_fields, [18, 9, 10000, 150])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    assert parsed.hr_zones is None
    assert parsed.power_zones is None
    assert "hr_zones" not in parsed.sessions[0]
    assert parsed.sessions[1]["hr_zones"]["zones"][0]["seconds"] == 10
    assert parsed.sessions[1]["time_in_zones"][0]["reference_index"] == 9


def test_unreferenced_multisport_zones_do_not_claim_any_session() -> None:
    session_fields = [_Field(254, 0x84, 2), _Field(2, 0x86, 4), _Field(7, 0x86, 4)]
    zone_fields = [_Field(0, 0x84, 2), _Field(2, 0x86, 4), _Field(6, 0x02, 1)]
    messages = _definition_msg(session_fields, global_num=18)
    messages += _data_msg(session_fields, [5, 1100000000, 60000])
    messages += _data_msg(session_fields, [9, 1100000060, 60000])
    messages += _definition_msg(zone_fields, global_num=216)
    messages += _data_msg(zone_fields, [18, 10000, 150])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    assert parsed.hr_zones is None
    assert all("hr_zones" not in session for session in parsed.sessions)


def test_metadata_entry_budget_rejects_without_silent_truncation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fit_parser, "MAX_FIT_METADATA_ENTRIES", 2)
    fields = [_Field(0, 0x02, 1)]
    messages = _definition_msg(fields, global_num=23) + _data_msg(fields, [1]) * 3
    with pytest.raises(ValueError, match="metadata exceeds"):
        parse_fit_file(_fit_file(messages), USER_ID)


def test_metadata_byte_budget_rejects_without_silent_truncation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fit_parser, "MAX_FIT_METADATA_BYTES", 10)
    fields = [_Field(0, 0x02, 1)]
    messages = _definition_msg(fields, global_num=23) + _data_msg(fields, [1])
    with pytest.raises(ValueError, match="metadata exceeds"):
        parse_fit_file(_fit_file(messages), USER_ID)


def test_scalar_fit_zone_fields_preserve_zero_duration_and_power_boundary() -> None:
    fields = [
        _Field(0, 0x84, 2),
        _Field(2, 0x86, 4),
        _Field(5, 0x86, 4),
        _Field(6, 0x02, 1),
        _Field(9, 0x84, 2),
    ]
    messages = _definition_msg(fields, global_num=216)
    messages += _data_msg(fields, [18, 0, 12500, 150, 250])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    assert parsed.hr_zones is not None
    assert [(zone.zone, zone.seconds, zone.max_bpm) for zone in parsed.hr_zones.zones] == [(0, 0.0, 150)]
    assert parsed.power_zones is not None
    assert [(zone.zone, zone.seconds, zone.max_watts) for zone in parsed.power_zones.zones] == [(0, 12.5, 250)]


def test_workout_context_uses_singleton_file_header_even_when_header_follows_steps() -> None:
    step_fields = [_Field(254, 0x84, 2), _Field(1, 0x00, 1), _Field(2, 0x86, 4)]
    workout_fields = [_Field(6, 0x84, 2), _Field(254, 0x84, 2)]
    messages = _definition_msg(step_fields, global_num=27) + _data_msg(step_fields, [0, 0, 60000])
    messages += _definition_msg(workout_fields, global_num=26) + _data_msg(workout_fields, [1, 7])
    parsed = parse_fit_file(_fit_file(messages), USER_ID)
    assert parsed.workout_steps[0]["workout_index"] == 0
    assert parsed.workout_steps[0]["message_index"] == 0
    assert parsed.workouts[0]["message_index"] == 7
    assert parsed.workouts[0]["workout_index"] == 0


def test_concatenated_fit_files_keep_distinct_workout_step_contexts() -> None:
    workout_fields = [_Field(6, 0x84, 2)]
    step_fields = [_Field(254, 0x84, 2), _Field(1, 0x00, 1), _Field(2, 0x86, 4)]
    messages = _definition_msg(workout_fields, global_num=26) + _data_msg(workout_fields, [1])
    messages += _definition_msg(step_fields, global_num=27) + _data_msg(step_fields, [0, 0, 60000])
    parsed = parse_fit_file(_fit_file(messages) + _fit_file(messages), USER_ID)
    assert [step["workout_index"] for step in parsed.workout_steps] == [0, 1]
    assert [step["message_index"] for step in parsed.workout_steps] == [0, 0]


def test_multiple_workout_headers_within_one_fit_file_are_explicitly_unsupported() -> None:
    fields = [_Field(6, 0x84, 2)]
    messages = _definition_msg(fields, global_num=26) + _data_msg(fields, [1]) * 2
    with pytest.raises(UnsupportedFitStructureError, match="ambiguous workout definitions"):
        parse_fit_file(_fit_file(messages), USER_ID)


def test_duplicate_native_workout_step_indices_in_same_context_are_unsupported() -> None:
    workout_fields = [_Field(6, 0x84, 2)]
    step_fields = [_Field(254, 0x84, 2), _Field(1, 0x00, 1), _Field(2, 0x86, 4)]
    messages = _definition_msg(workout_fields, global_num=26) + _data_msg(workout_fields, [2])
    messages += _definition_msg(step_fields, global_num=27) + _data_msg(step_fields, [0, 0, 60000]) * 2
    with pytest.raises(UnsupportedFitStructureError, match="step identity is ambiguous"):
        parse_fit_file(_fit_file(messages), USER_ID)
