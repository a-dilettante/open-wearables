"""Circle fork: FIT strength sets, multisport session legs and pool lengths (``app.services.fit_parser_fork``)."""

from uuid import uuid4

from app.services.fit_parser import parse_fit_file
from tests.fixtures.fit_builder import _data_msg, _definition_msg, _Field, _fit_file

USER_ID = uuid4()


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
