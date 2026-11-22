"""Circle fork: history rules for rows only the fork wrote before the aggregate tables.

The fork stored SDK workout statistics with ``sample_kind = 'summary'``, the workout's HealthKit id in
``parent_external_id`` and ``"<id>:<statistic>"`` as ``external_id``, so upstream's SDK workout-statistics rule
(``external_id IS NULL``) does not match them. This rule moves them the same way: onto the workout ending at
``recorded_at``, as that workout's session value.

The fork's Garmin Personal path wrote each day value as a ``sample_kind = 'summary'`` row at noon UTC of
Garmin's ``calendarDate`` (fitness age at the ``lastUpdated`` instant Garmin reports — 00:00 UTC in every live
row on 15 Nov 2026, but a real instant, so its UTC date could differ from Garmin's own date), ``zone_offset`` NULL and
``external_id = 'personal:<series>:<instant>'``. Upstream's Garmin rules already move its dailies,
``resting_heart_rate`` and ``garmin_fitness_age`` to the right day; its nightly-HRV rule wants an id without
``:``, and it has no Garmin rule for hydration, respiratory rate or the daily SpO2 average. The Personal rule
moves those to the UTC date of the stamp (the noon row's own date), at ``+00:00``, as the Personal path now writes
them. Its per-reading HRV and SpO2 rows are ``continuous`` and stay samples.

Built by a function rather than at import: ``history_rules`` appends these at its end, and the deferred import
keeps either module importable first.
"""

from typing import TYPE_CHECKING

from app.schemas.enums import ProviderName, SeriesType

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


# Garmin Personal day values no upstream Garmin rule matches.
_GARMIN_PERSONAL_DAY_SERIES = (
    SeriesType.heart_rate_variability_rmssd,
    SeriesType.hydration,
    SeriesType.respiratory_rate,
    SeriesType.oxygen_saturation,
)
_GARMIN_PERSONAL_DAY_VALUE = "s.sample_kind = 'summary' AND s.external_id LIKE 'personal:%'"


def fork_history_rules() -> tuple["HistoryRule", ...]:
    from app.constants.series_types.history_rules import _SDK, DayAnchor, HistoryRule, SessionMatch

    return (
        HistoryRule(
            _SDK,
            tuple((series_type, None) for series_type in _SDK_WORKOUT_STATISTIC_SERIES),
            where=_FORK_WORKOUT_STATISTIC,
            session=SessionMatch.WORKOUT_ENDING,
        ),
        HistoryRule(
            frozenset({ProviderName.GARMIN}),
            tuple((series_type, None) for series_type in _GARMIN_PERSONAL_DAY_SERIES),
            where=_GARMIN_PERSONAL_DAY_VALUE,
            day=DayAnchor.UTC_DATE,
        ),
    )
