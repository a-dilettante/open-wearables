"""Circle fork: history rules for rows only the fork wrote before the aggregate tables.

The fork stored SDK workout statistics with ``sample_kind = 'summary'``, the workout's HealthKit id in
``parent_external_id`` and ``"<id>:<statistic>"`` as ``external_id``, so upstream's SDK workout-statistics rule
(``external_id IS NULL``) does not match them. This rule moves them the same way: onto the workout ending at
``recorded_at``, as that workout's session value.

Built by a function rather than at import: ``history_rules`` appends these at its end, and the deferred import
keeps either module importable first.
"""

from typing import TYPE_CHECKING

from app.schemas.enums import SeriesType

if TYPE_CHECKING:
    from app.constants.series_types.history_rules import HistoryRule

# Upstream's SDK workout-statistics series. The fork's averageMETs rows were average_met (87); the 0.11 startup
# script merge_average_met_into_physical_effort relabels them physical_effort, so that entry covers them.
_SDK_WORKOUT_STATISTIC_SERIES = (
    SeriesType.cadence,
    SeriesType.physical_effort,
    SeriesType.running_ground_contact_time,
    SeriesType.running_stride_length,
    SeriesType.running_vertical_oscillation,
    SeriesType.steps,
    SeriesType.swimming_stroke_count,
    SeriesType.vo2_max,
    SeriesType.weather_humidity,
    SeriesType.weather_temperature,
)

# The fork's statistic rows; the Apple Health XML export has no ids, as upstream's rule also excludes it.
_FORK_WORKOUT_STATISTIC = """s.sample_kind = 'summary' AND s.parent_external_id IS NOT NULL
    AND position(':' in s.external_id) > 0 AND NOT EXISTS (
        SELECT 1 FROM data_source d WHERE d.id = s.data_source_id AND d.source = 'apple_health_xml')"""


def fork_history_rules() -> tuple["HistoryRule", ...]:
    from app.constants.series_types.history_rules import _SDK, HistoryRule, SessionMatch

    return (
        HistoryRule(
            _SDK,
            tuple((series_type, None) for series_type in _SDK_WORKOUT_STATISTIC_SERIES),
            where=_FORK_WORKOUT_STATISTIC,
            session=SessionMatch.WORKOUT_ENDING,
        ),
    )
