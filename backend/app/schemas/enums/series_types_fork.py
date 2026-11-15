"""Circle fork: metadata of the fork-only series types.

Fork-only series live at ids >= 9000, a range upstream never uses, so a new upstream release cannot
collide with them (0.11.0 took id 185 for ``distance``, the fork's old ``grade`` id). Their enum members
and ``(id, member, unit)`` rows sit in one fork block in ``series_types.py``, because an Enum cannot be
extended from outside; everything else upstream derives per series is here, merged in by one-line hooks:

- ``grade`` (9001, percent): terrain gradient along an activity track. A level, so it averages.
- ``distance_cumulative`` (9002, meters): distance covered so far within one activity, one sample per
  stream point (Strava's ``distance`` stream, Garmin FIT ``distance``). An odometer: the largest sample
  is the distance so far, and summing samples is meaningless. Upstream's ``distance`` (185) is a
  different thing, the whole-workout total, and sums.

Imported at the end of ``series_types.py`` and ``aggregation_method.py``; it may only import names
those modules define before their hooks. ``fork_aggregation_methods`` is a function so that
``AggregationMethod`` is imported when ``aggregation_method.py`` calls it, not when ``series_types.py``
first loads this module.
"""

from typing import TYPE_CHECKING

from app.schemas.enums.series_types import SeriesType

if TYPE_CHECKING:
    from app.schemas.enums.aggregation_method import AggregationMethod

FORK_SERIES_TYPE_MIN_ID = 9000

FORK_SERIES_TYPE_CATEGORY_BY_ENUM: dict[SeriesType, str] = {
    SeriesType.grade: "Activity - Generic",
    SeriesType.distance_cumulative: "Activity - Distance",
}

FORK_SERIES_TYPE_DESCRIPTION_BY_ENUM: dict[SeriesType, str] = {
    SeriesType.grade: "Terrain gradient along an activity track, in percent; negative downhill",
    SeriesType.distance_cumulative: (
        "Distance covered so far within one activity, one sample per stream point; distance holds the "
        "whole-workout total"
    ),
}


def fork_aggregation_methods() -> "dict[SeriesType, AggregationMethod]":
    """Aggregation method of each fork-only series, appended to ``AGGREGATION_METHOD_BY_TYPE``."""
    from app.schemas.enums.aggregation_method import AggregationMethod

    return {
        SeriesType.grade: AggregationMethod.AVG,
        SeriesType.distance_cumulative: AggregationMethod.MAX,
    }
