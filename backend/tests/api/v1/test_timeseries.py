"""Tests for the time-series endpoint."""

from datetime import datetime, timezone

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.schemas.enums import ProviderName
from tests.factories import (
    ApiKeyFactory,
    DataPointSeriesFactory,
    DataSourceFactory,
    SeriesTypeDefinitionFactory,
    UserFactory,
)
from tests.utils import api_key_headers


def test_get_timeseries_returns_every_source_lineage(client: TestClient, db: Session) -> None:
    user = UserFactory()
    sensorbio = DataSourceFactory(
        user=user,
        provider=ProviderName.SENSORBIO,
        source="sensorbio",
        writer_id="sensorbio",
        source_key="ow-source-v1:sensorbio",
        device_id="ring-2-serial",
        device_model="Ring 2",
        device_type="ring",
    )
    apple = DataSourceFactory(
        user=user,
        provider=ProviderName.APPLE,
        source="apple_health_sdk",
        writer_id="com.apple.health",
        source_key="ow-source-v1:apple-watch",
        device_id="watch-serial-1",
        original_source_name="Apple Health",
        device_model="Watch7,1",
        device_type="watch",
    )
    heart_rate = SeriesTypeDefinitionFactory.get_or_create_heart_rate()
    recorded_at = datetime(2025, 12, 26, 8, 0, tzinfo=timezone.utc)
    DataPointSeriesFactory(mapping=sensorbio, series_type=heart_rate, value=55, recorded_at=recorded_at)
    DataPointSeriesFactory(mapping=apple, series_type=heart_rate, value=75, recorded_at=recorded_at)
    api_key = ApiKeyFactory()

    response = client.get(
        f"/api/v1/users/{user.id}/timeseries",
        headers=api_key_headers(api_key.id),
        params={
            "start_time": "2025-12-26T00:00:00Z",
            "end_time": "2025-12-27T00:00:00Z",
        },
    )

    assert response.status_code == 200
    assert {
        (
            item["value"],
            item["source"]["provider"],
            item["source"]["source"],
            item["source"]["device"],
            item["source"]["device_type"],
            item["measurement_definition"],
            item["measurement_context"],
        )
        for item in response.json()["data"]
    } == {
        (55.0, "sensorbio", "sensorbio", "ring-2-serial", "ring", "heart_rate", "unknown"),
        (75.0, "apple", "com.apple.health", "watch-serial-1", "watch", "heart_rate", "unknown"),
    }
