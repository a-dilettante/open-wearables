from app.schemas.enums import SeriesType
from app.schemas.enums.health_score_category import HealthScoreCategory

# (/api/v3/activities/{id}/streams)
# time not included since it only defines offset
# Scalar streams: one numeric value per time offset.
STREAM_KEY_SERIES_TYPE: dict[str, SeriesType] = {
    "heartrate": SeriesType.heart_rate,
    "velocity_smooth": SeriesType.speed,
    "cadence": SeriesType.cadence,
    "watts": SeriesType.power,
    "altitude": SeriesType.elevation,  # metres above sea level, may be negative
    # Cumulative metres covered so far (an odometer): the fork's distance_cumulative, not
    # upstream's distance, which is a whole-workout total.
    "distance": SeriesType.distance_cumulative,
    "grade_smooth": SeriesType.grade,  # terrain gradient in percent, may be negative
}

# Pair streams: one ``[a, b]`` pair per time offset that fans out into two series,
# in the order Strava serves the pair. ``latlng`` is the only one Strava defines.
STREAM_KEY_SERIES_TYPE_PAIR: dict[str, tuple[SeriesType, SeriesType]] = {
    "latlng": (SeriesType.latitude, SeriesType.longitude),  # degrees
}

# Value for the Strava streams `keys` query param: time axis first, then every metric.
# Strava returns only the keys an activity actually has; a missing key is not an error.
STREAM_KEYS_PARAM: str = ",".join(["time", *STREAM_KEY_SERIES_TYPE, *STREAM_KEY_SERIES_TYPE_PAIR])

# Workout-context only: requested with STREAM_KEYS_PARAM and served as workout-owned detail.
# The fork never writes these to series_sample at ingest (workouts.py::_ingest_workout_streams).
TIMESERIES: frozenset[SeriesType] = frozenset(
    # /api/v3/activities/{id}/streams
    [
        *STREAM_KEY_SERIES_TYPE.values(),
        *(series_type for pair in STREAM_KEY_SERIES_TYPE_PAIR.values() for series_type in pair),
    ]
)

# EventRecordDetail fields populated by workouts.py from workout records
# (/api/v3/athlete/activities + /api/v3/activities/{id}).
WORKOUT_FIELDS: frozenset[str] = frozenset(
    {
        "heart_rate_avg",
        "heart_rate_max",
        "distance",
        "average_speed",
        "max_speed",
        "average_watts",
        "max_watts",
        "total_elevation_gain",
        "elev_high",
        "elev_low",
        "energy_burned",
        "moving_time_seconds",
        "entry_source",
        "label",
    }
)

SLEEP_FIELDS: frozenset[str] = frozenset()

HEALTH_SCORES: frozenset[HealthScoreCategory] = frozenset()
