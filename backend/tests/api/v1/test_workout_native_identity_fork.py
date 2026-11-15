"""Circle fork: ``/events/workouts`` exposes the provider-native workout id, masked for legacy Strava rows."""

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.schemas.enums import ProviderName
from tests.factories import ApiKeyFactory, DataSourceFactory, EventRecordFactory, UserFactory
from tests.utils import api_key_headers

NATIVE_ID = "123456789"


def _fetch_one(client: TestClient, user_id: object) -> dict:
    now = datetime.now(timezone.utc)
    response = client.get(
        f"/api/v1/users/{user_id}/events/workouts",
        headers=api_key_headers(ApiKeyFactory().plain_key),
        params={
            "start_date": (now - timedelta(days=30)).isoformat(),
            "end_date": (now + timedelta(days=1)).isoformat(),
        },
    )
    assert response.status_code == 200, response.text
    data = response.json()["data"]
    assert len(data) == 1
    return data[0]


@pytest.mark.parametrize(
    ("provider", "expected_native_id"),
    [(ProviderName.GARMIN, NATIVE_ID), (ProviderName.STRAVA, None)],
)
def test_workout_native_identity_respects_provider_masking(
    client: TestClient, db: Session, provider: ProviderName, expected_native_id: str | None
) -> None:
    """Exact native ids survive Garmin replay while legacy Strava ids stay masked."""
    user = UserFactory()
    mapping = DataSourceFactory(user=user, provider=provider)
    workout = EventRecordFactory(mapping=mapping, category="workout", type_="running", external_id=NATIVE_ID)

    response = _fetch_one(client, user.id)

    assert response["id"] == str(workout.id)
    assert response["external_id"] == expected_native_id
    if provider == ProviderName.STRAVA:
        assert response["type"] == "unknown"
        assert response["duration_seconds"] is None
