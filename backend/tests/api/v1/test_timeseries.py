"""Bounded full-recording pages preserve cursor completeness and owner scope."""

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from tests.factories import ApiKeyFactory, DataPointSeriesFactory, DataSourceFactory, UserFactory
from tests.utils import api_key_headers


def test_thousand_sample_pages_keep_every_sample(client: TestClient, db: Session) -> None:
    """Read 1,001 ordered samples in two pages without mixing another owner."""
    user = UserFactory()
    source = DataSourceFactory(user=user)
    start = datetime(2026, 9, 1, tzinfo=timezone.utc)
    for index in range(1001):
        DataPointSeriesFactory(mapping=source, recorded_at=start + timedelta(seconds=index), value=100 + index % 50)
    other_source = DataSourceFactory(user=UserFactory())
    DataPointSeriesFactory(mapping=other_source, recorded_at=start, value=999)
    db.flush()
    key = ApiKeyFactory()
    params = {
        "start_time": start.isoformat(),
        "end_time": (start + timedelta(hours=1)).isoformat(),
        "limit": 1000,
        "resolution": "raw",
    }
    path = f"/api/v1/users/{user.id}/timeseries"
    first = client.get(path, params=params, headers=api_key_headers(key.plain_key))
    assert first.status_code == 200, first.text
    first_page = first.json()
    assert len(first_page["data"]) == 1000
    assert first_page["pagination"]["has_more"] is True
    second = client.get(
        path,
        params={**params, "cursor": first_page["pagination"]["next_cursor"]},
        headers=api_key_headers(key.plain_key),
    )
    assert second.status_code == 200, second.text
    second_page = second.json()
    assert len(second_page["data"]) == 1
    assert second_page["pagination"]["has_more"] is False
    samples = first_page["data"] + second_page["data"]
    assert len({sample["timestamp"] for sample in samples}) == 1001
    assert all(sample["value"] != 999 for sample in samples)


@pytest.mark.parametrize("limit", [0, 1001])
def test_timeseries_page_bounds(client: TestClient, limit: int) -> None:
    """Reject empty and unbounded page sizes at the public route."""
    user = UserFactory()
    key = ApiKeyFactory()
    response = client.get(
        f"/api/v1/users/{user.id}/timeseries",
        params={
            "start_time": "2026-09-01T00:00:00Z",
            "end_time": "2026-09-02T00:00:00Z",
            "limit": limit,
        },
        headers=api_key_headers(key.plain_key),
    )
    assert response.status_code == 400
