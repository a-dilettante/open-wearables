"""Circle fork: GPS coordinates keep their six decimals through the sample value column.

The 0.10 fork widened ``value`` from NUMERIC(10, 3) to NUMERIC(13, 6) (revision
``sample_value_gps_precision``); 0.11 made it unbounded NUMERIC. This guards the property either way.
"""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from sqlalchemy.orm import Session

from app.models import SeriesSample
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.schemas.enums import SeriesType, get_series_type_id
from app.schemas.model_crud.activities import TimeSeriesSampleCreate
from tests.factories import UserFactory


class TestSampleValuePrecision:
    """``value`` is unbounded NUMERIC: GPS coordinates keep all six decimals through a round trip."""

    @pytest.fixture
    def series_repo(self) -> DataPointSeriesRepository:
        return DataPointSeriesRepository(SeriesSample)

    @staticmethod
    def _coordinate(user_id: UUID, series_type: SeriesType, value: Decimal) -> TimeSeriesSampleCreate:
        return TimeSeriesSampleCreate(
            id=uuid4(),
            user_id=user_id,
            source="strava",
            device_model="Forerunner 965",
            recorded_at=datetime(2026, 9, 10, 6, 30, tzinfo=timezone.utc),
            value=value,
            series_type=series_type,
        )

    def test_six_decimal_coordinates_round_trip_unchanged(
        self, db: Session, series_repo: DataPointSeriesRepository
    ) -> None:
        """A NUMERIC(10, 3) column quantized these to ~100 m, flattening every GPS route."""
        # Arrange
        user = UserFactory()
        latitude = Decimal("51.507412")
        longitude = Decimal("-0.127765")
        samples = [
            self._coordinate(user.id, SeriesType.latitude, latitude),
            self._coordinate(user.id, SeriesType.longitude, longitude),
        ]

        # Act
        series_repo.bulk_create(db, samples)
        db.commit()
        db.expire_all()
        stored = {row.series_type_definition_id: row.value for row in db.query(SeriesSample).all()}

        # Assert
        assert stored[get_series_type_id(SeriesType.latitude)] == latitude
        assert stored[get_series_type_id(SeriesType.longitude)] == longitude

    def test_neighbouring_coordinates_stay_distinct(self, db: Session, series_repo: DataPointSeriesRepository) -> None:
        """Consecutive GPS fixes are metres apart; at 3 decimals they collapsed onto one point."""
        # Arrange
        user = UserFactory()
        first = self._coordinate(user.id, SeriesType.latitude, Decimal("51.507412"))
        second = self._coordinate(user.id, SeriesType.latitude, Decimal("51.507498"))
        second.recorded_at = first.recorded_at + timedelta(seconds=1)

        # Act
        series_repo.bulk_create(db, [first, second])
        db.commit()
        db.expire_all()
        values = [row.value for row in db.query(SeriesSample).order_by(SeriesSample.recorded_at).all()]

        # Assert
        assert values == [Decimal("51.507412"), Decimal("51.507498")]
