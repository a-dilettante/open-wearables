"""Strava streams beyond the original four: altitude, GPS, distance and grade.

Covers the request contract (which keys OW asks Strava for when it fetches an activity's
streams), what OW declares as covered, and how the route series aggregate.
"""

import pytest

from app.schemas.enums import SeriesType
from app.schemas.enums.aggregation_method import AggregationMethod, get_aggregation_method
from app.services.providers.strava.coverage import (
    STREAM_KEY_SERIES_TYPE,
    STREAM_KEY_SERIES_TYPE_PAIR,
    STREAM_KEYS_PARAM,
    TIMESERIES,
)


class TestStreamRequestContract:
    """What OW asks Strava for, and what it declares as covered."""

    def test_keys_param_requests_every_modelled_stream(self) -> None:
        # Arrange / Act
        requested = STREAM_KEYS_PARAM.split(",")

        # Assert — time leads (it is the clock), then every scalar and pair key.
        assert requested[0] == "time"
        assert set(requested[1:]) == set(STREAM_KEY_SERIES_TYPE) | set(STREAM_KEY_SERIES_TYPE_PAIR)
        assert set(requested) == {
            "time",
            "heartrate",
            "velocity_smooth",
            "cadence",
            "watts",
            "altitude",
            "latlng",
            "distance",
            "grade_smooth",
        }

    def test_distance_stream_maps_to_the_cumulative_series(self) -> None:
        """Strava's ``distance`` stream is an odometer; upstream's ``distance`` is a whole-workout total."""
        assert STREAM_KEY_SERIES_TYPE["distance"] is SeriesType.distance_cumulative
        assert STREAM_KEY_SERIES_TYPE["grade_smooth"] is SeriesType.grade

    def test_timeseries_coverage_includes_route_series(self) -> None:
        # Assert — the fanned-out pair series count as covered too.
        assert {
            SeriesType.elevation,
            SeriesType.latitude,
            SeriesType.longitude,
            SeriesType.distance_cumulative,
            SeriesType.grade,
        } <= TIMESERIES
        assert SeriesType.distance not in TIMESERIES

    @pytest.mark.parametrize(
        "series_type",
        [
            SeriesType.elevation,
            SeriesType.latitude,
            SeriesType.longitude,
            SeriesType.distance_cumulative,
            SeriesType.grade,
        ],
    )
    def test_route_series_are_never_summed_into_buckets(self, series_type: SeriesType) -> None:
        """Resolution buckets and the daily rollup aggregate per type; summing would corrupt them.

        Coordinates, altitude and grade are levels, and Strava's ``distance`` stream is a cumulative
        odometer, so adding samples together inside a bucket is meaningless for all of them.
        """
        assert get_aggregation_method(series_type) is not AggregationMethod.SUM
