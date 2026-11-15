"""Circle fork: FIT fixtures for the Garmin Personal recorder path, built with upstream's ``fit_builder``."""

from datetime import datetime, timezone

from tests.fixtures.fit_builder import (
    _DEG_TO_SEMICIRCLES,
    _SINT32,
    _UINT8,
    _UINT16,
    _UINT32,
    _data_msg,
    _definition_msg,
    _Field,
    _fit_file,
    _fit_ts,
)

_ENUM = 0x00


def make_multisport_fit(*, duplicate_cycling_session: bool = False) -> bytes:
    """Five native sessions returned by a child activity's original download.

    Session offsets/durations are swim 0/10, T1 10/2, cycle 12/20,
    T2 32/2, run 34/10. Samples include the final boundary at second 44.
    Native session/lap references and timer groups distinguish each leg.
    """
    start = _fit_ts(datetime(2025, 6, 1, 8, tzinfo=timezone.utc))
    record_fields = [_Field(253, _UINT32, 4), _Field(3, _UINT8, 1), _Field(0, _SINT32, 4), _Field(1, _SINT32, 4)]
    messages = _definition_msg(record_fields)
    for second in range(45):
        messages += _data_msg(
            record_fields, [start + second, 100 + second, int(51 * _DEG_TO_SEMICIRCLES), int(-1 * _DEG_TO_SEMICIRCLES)]
        )
    session_fields = [
        _Field(254, _UINT16, 2),
        _Field(2, _UINT32, 4),
        _Field(5, _ENUM, 1),
        _Field(7, _UINT32, 4),
        _Field(25, _UINT16, 2),
        _Field(26, _UINT16, 2),
        _Field(27, _UINT8, 1),
    ]
    sessions = [(5, 0, 10), (3, 10, 2), (2, 12, 20), (3, 32, 2), (1, 34, 10)]
    if duplicate_cycling_session:
        sessions.append((2, 12, 20))
    messages += _definition_msg(session_fields, local_type=1, global_num=18)
    for index, (sport, offset, elapsed) in enumerate(sessions):
        messages += _data_msg(
            session_fields, [index, start + offset, sport, elapsed * 1000, index, 1, index], local_type=1
        )
    lap_fields = [_Field(254, _UINT16, 2), _Field(2, _UINT32, 4), _Field(7, _UINT32, 4)]
    messages += _definition_msg(lap_fields, local_type=2, global_num=19)
    for index, (_, offset, elapsed) in enumerate(sessions):
        messages += _data_msg(lap_fields, [index, start + offset, elapsed * 1000], local_type=2)
    # Unassigned lap crosses two session boundaries and must never enter a leg.
    messages += _data_msg(lap_fields, [99, start + 9, 5000], local_type=2)
    event_fields = [_Field(253, _UINT32, 4), _Field(0, _ENUM, 1), _Field(1, _ENUM, 1), _Field(4, _UINT8, 1)]
    messages += _definition_msg(event_fields, local_type=3, global_num=21)
    events = []
    for index, (_, offset, elapsed) in enumerate(sessions):
        events.extend([(offset, 0, index), (offset + elapsed, 1, index)])
        if elapsed > 5:
            events.extend([(offset + 4, 1, index), (offset + 5, 0, index)])
    for offset, kind, group in sorted(events):
        messages += _data_msg(event_fields, [start + offset, 0, kind, group], local_type=3)
    return _fit_file(messages)


DISTANCE_FIT_START = datetime(2025, 6, 1, 8, tzinfo=timezone.utc)


def make_distance_fit(n_records: int = 20, *, start_at: datetime = DISTANCE_FIT_START) -> bytes:
    """A run whose records carry FIT's cumulative ``distance`` (field 5, uint32, scale 100), 3 m per second."""
    start = _fit_ts(start_at)
    fields = [_Field(253, _UINT32, 4), _Field(3, _UINT8, 1), _Field(5, _UINT32, 4)]
    messages = _definition_msg(fields)
    for second in range(n_records):
        messages += _data_msg(fields, [start + second, 140 + second % 10, second * 300])
    return _fit_file(messages)
