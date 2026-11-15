"""Circle fork: fork-only series types live at ids >= 9000 and leave upstream's table untouched."""

import pytest

from app.api.routes.v1.meta import _build_coverage
from app.schemas.enums import AGGREGATION_METHOD_BY_TYPE, SERIES_TYPE_DEFINITIONS, AggregationMethod, SeriesType
from app.schemas.enums.aggregation_method import get_aggregation_method
from app.schemas.enums.series_types import (
    SERIES_TYPE_CATEGORY_BY_ENUM,
    SERIES_TYPE_DESCRIPTION_BY_ENUM,
    get_series_type_from_id,
    get_series_type_id,
    get_series_type_unit,
)
from app.schemas.enums.series_types_fork import FORK_SERIES_TYPE_MIN_ID

FORK_SERIES_TYPES = (SeriesType.grade, SeriesType.distance_cumulative)


class TestForkSeriesIds:
    @pytest.mark.parametrize(
        ("series_type", "type_id", "unit", "method"),
        [
            (SeriesType.grade, 9001, "percent", AggregationMethod.AVG),
            (SeriesType.distance_cumulative, 9002, "meters", AggregationMethod.MAX),
        ],
    )
    def test_fork_series_have_their_reserved_id_unit_and_method(
        self, series_type: SeriesType, type_id: int, unit: str, method: AggregationMethod
    ) -> None:
        assert get_series_type_id(series_type) == type_id
        assert get_series_type_from_id(type_id) is series_type
        assert get_series_type_unit(series_type) == unit
        assert get_aggregation_method(series_type) is method
        assert AGGREGATION_METHOD_BY_TYPE[series_type] is method

    def test_every_fork_series_sits_at_or_above_the_reserved_floor(self) -> None:
        fork_rows = [(type_id, series_type) for type_id, series_type, _ in SERIES_TYPE_DEFINITIONS if type_id >= 9000]
        assert FORK_SERIES_TYPE_MIN_ID == 9000
        assert {series_type for _, series_type in fork_rows} == set(FORK_SERIES_TYPES)
        assert all(get_series_type_id(series_type) >= FORK_SERIES_TYPE_MIN_ID for series_type in FORK_SERIES_TYPES)

    def test_upstream_totals_keep_their_ids_and_sum(self) -> None:
        """0.11.0 owns 185 distance and 186 elevation_gain: whole-workout totals that sum."""
        assert get_series_type_from_id(185) is SeriesType.distance
        assert get_series_type_from_id(186) is SeriesType.elevation_gain
        assert get_aggregation_method(SeriesType.distance) is AggregationMethod.SUM
        assert get_aggregation_method(SeriesType.elevation_gain) is AggregationMethod.SUM

    def test_ids_and_codes_are_unique(self) -> None:
        """series_type_definition.code is unique and the seed upserts by id; a clash fails startup."""
        ids = [type_id for type_id, _, _ in SERIES_TYPE_DEFINITIONS]
        codes = [series_type.value for _, series_type, _ in SERIES_TYPE_DEFINITIONS]
        assert len(ids) == len(set(ids))
        assert len(codes) == len(set(codes))
        assert {series_type for _, series_type, _ in SERIES_TYPE_DEFINITIONS} == set(SeriesType)


class TestForkSeriesMetadata:
    @pytest.mark.parametrize("series_type", FORK_SERIES_TYPES)
    def test_fork_series_have_a_category_and_description(self, series_type: SeriesType) -> None:
        assert SERIES_TYPE_CATEGORY_BY_ENUM[series_type].startswith("Activity - ")
        assert SERIES_TYPE_DESCRIPTION_BY_ENUM[series_type]

    def test_upstream_descriptions_survive_the_fork_merge(self) -> None:
        assert SeriesType.distance in SERIES_TYPE_DESCRIPTION_BY_ENUM
        assert SeriesType.elevation_gain in SERIES_TYPE_DESCRIPTION_BY_ENUM

    def test_coverage_lists_strava_route_series_under_their_categories(self) -> None:
        # Act
        coverage = _build_coverage()
        category_by_code = {
            metric.code: (category.name, metric) for category in coverage.timeseries for metric in category.metrics
        }

        # Assert
        assert category_by_code["distance_cumulative"][0] == "Activity - Distance"
        assert category_by_code["grade"][0] == "Activity - Generic"
        assert "strava" in category_by_code["distance_cumulative"][1].providers
        assert "strava" in category_by_code["grade"][1].providers
