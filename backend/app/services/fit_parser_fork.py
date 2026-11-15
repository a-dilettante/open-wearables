"""Circle fork: the FIT segments the Garmin Personal path keeps beyond upstream's laps, splits and lengths.

Strength ``set`` messages, multisport ``session`` legs and the pool length of a swim's lengths. Called from
upstream's ``fit_parser``: these are the segment tables it dispatches on, the list fields of a set, and the pass
that finishes the segments once every frame is read. The fork's recording parser (``fit_recording``) uses the
same tables, so a set or a session is read one way on both paths.
"""

from datetime import datetime, timedelta
from typing import TYPE_CHECKING

import fitdecode

if TYPE_CHECKING:
    from app.services.fit_parser import FitParseResult

NumericFields = tuple[tuple[str, str, float], ...]
EnumFields = tuple[tuple[str, str], ...]

SET_NUMERIC: NumericFields = (
    ("repetitions", "repetitions", 1.0),
    # fitdecode applies the FIT scale=16, so this is already kilograms.
    ("weight", "weight_kg", 1.0),
    ("wkt_step_index", "workout_step_index", 1.0),
)
SET_ENUMS: EnumFields = (("set_type", "set_type"),)
SESSION_ENUMS: EnumFields = (("sport", "sport"), ("sub_sport", "sub_sport"))
# A set reports its own duration; every other segment its total elapsed time.
SET_ELAPSED_FIELD = "duration"
_SET_LIST_FIELDS = (("category", "exercise_categories"), ("category_subtype", "exercise_subtypes"))
# One session repeats the whole activity; only a multisport file's sessions are its legs.
MIN_SESSIONS_FOR_LEGS = 2


def segment_kinds(lap_numeric: NumericFields) -> dict[str, tuple[NumericFields, EnumFields]]:
    """The fork's segment kinds: a session carries a lap's fields plus the pool length."""
    return {
        "set": (SET_NUMERIC, SET_ENUMS),
        "session": ((*lap_numeric, ("pool_length", "pool_length_meters", 1.0)), SESSION_ENUMS),
    }


def set_list_fields(frame: fitdecode.FitDataMessage, kind: str) -> dict[str, list[str]]:
    """A set's exercise categories and subtypes, which FIT sends as arrays."""
    if kind != "set":
        return {}
    fields: dict[str, list[str]] = {}
    for fit_name, out_name in _SET_LIST_FIELDS:
        try:
            value = frame.get_value(fit_name)
        except KeyError:
            continue
        if value is not None:
            fields[out_name] = [str(entry) for entry in value] if isinstance(value, (tuple, list)) else [str(value)]
    return fields


def finish_segments(result: "FitParseResult", session_count: int) -> None:
    """Record the sessions, give each pool length its distance, and drop a lone session that repeats the file.

    Pool length is stored in meters by FIT regardless of the display-unit preference (fitdecode has already
    applied the scale). A length gets it only from the one recorded session whose window contains it.
    """
    sessions = [segment for segment in result.segments if segment["kind"] == "session"]
    result.sessions = sessions
    for segment in result.segments:
        if segment["kind"] != "length":
            continue
        if segment.get("length_type") == "idle":
            segment["distance_meters"] = 0.0
            continue
        if segment.get("length_type") != "active" or not segment.get("start_time"):
            continue
        length_start = datetime.fromisoformat(segment["start_time"])
        matching = [
            session
            for session in sessions
            if session.get("start_time")
            and (session_start := datetime.fromisoformat(session["start_time"]))
            <= length_start
            < session_start + timedelta(seconds=session["elapsed_seconds"])
            and session.get("pool_length_meters", 0) > 0
        ]
        if len(matching) == 1:
            segment["distance_meters"] = matching[0]["pool_length_meters"]
    if session_count < MIN_SESSIONS_FOR_LEGS:
        result.segments = [segment for segment in result.segments if segment["kind"] != "session"]
