"""Circle fork test helpers: Apple SDK workout payloads and the read endpoints the fork tests query."""

import logging
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import EventRecord
from app.services.sdk.import_service import ImportService
from app.soft_delete import INCLUDE_DELETED
from tests.factories import ApiKeyFactory
from tests.utils import api_key_headers

SOURCE = {
    "name": "Test Apple Watch",
    "bundleIdentifier": "com.apple.health",
    "deviceManufacturer": "Apple Inc.",
    "deviceModel": "Watch",
    "productType": "Watch7,5",
    "deviceHardwareVersion": "Watch7,5",
    "deviceSoftwareVersion": "10.3.1",
}

WINDOW = {"start_date": "2025-03-01T00:00:00Z", "end_date": "2025-04-30T00:00:00Z"}


def sdk_workout(
    workout_uuid: str,
    *,
    start: str = "2025-03-25T17:27:00Z",
    end: str = "2025-03-25T18:51:24Z",
    distance_m: float = 5000.0,
    active_kcal: float = 400.0,
    max_hr: float = 180.0,
    elevation_m: float = 42.0,
    extra: list[dict[str, Any]] | None = None,
    omit: frozenset[str] = frozenset(),
) -> dict[str, Any]:
    """One HealthKit workout as the iOS SDK sends it, with the statistics the summary fields come from.

    ``omit`` names statistic types to leave out, as a rewrite that no longer reports them does.
    """
    values = [
        {"type": "duration", "unit": "s", "value": 5064},
        {"type": "activeEnergyBurned", "unit": "kcal", "value": active_kcal},
        {"type": "distance", "unit": "m", "value": distance_m},
        {"type": "maxHeartRate", "unit": "count/min", "value": max_hr},
        {"type": "elevationAscended", "unit": "m", "value": elevation_m},
        *(extra or []),
    ]
    return {
        "id": workout_uuid,
        "type": "running",
        "startDate": start,
        "endDate": end,
        "source": SOURCE,
        "values": [value for value in values if value["type"] not in omit],
    }


def sdk_payload(*workouts: dict[str, Any]) -> dict[str, Any]:
    return {
        "provider": "apple",
        "sdkVersion": "0.17.0+circle.1",
        "syncTimestamp": "2025-04-10T12:00:00Z",
        "data": {"records": [], "sleep": [], "workouts": list(workouts)},
    }


@contextmanager
def patched_sleep_redis() -> Iterator[MagicMock]:
    """The SDK sleep path's Redis and its stale-sleep task, out of the way of a workout test."""
    mock_redis = MagicMock()
    mock_redis.get.return_value = None
    with (
        patch("app.services.sdk.sleep_service.get_redis_client") as mock_get_redis,
        patch("app.integrations.celery.tasks.finalize_stale_sleep_task.finalize_stale_sleeps"),
    ):
        mock_get_redis.return_value = mock_redis
        yield mock_redis


def new_import_service() -> ImportService:
    return ImportService(log=logging.getLogger("test"))


def workout_by_external_id(db: Session, external_id: str) -> EventRecord:
    return (
        db.query(EventRecord)
        .filter(EventRecord.external_id == external_id)
        .execution_options(**{INCLUDE_DELETED: True})
        .one()
    )


def get_json(client: TestClient, path: str, **params: object) -> Any:
    response = client.get(path, headers=api_key_headers(ApiKeyFactory().plain_key), params={**WINDOW, **params})
    assert response.status_code == 200, response.text
    return response.json()


def listed_workouts(client: TestClient, user_id: UUID) -> dict[str, dict[str, Any]]:
    """``GET /events/workouts`` keyed by workout id."""
    body = get_json(client, f"/api/v1/users/{user_id}/events/workouts", limit=100)
    return {row["id"]: row for row in body["data"]}


@contextmanager
def captured_workout_webhooks() -> Iterator[tuple[MagicMock, MagicMock]]:
    """``on_workout_created`` / ``on_workout_updated`` as the ingest path calls them, with webhooks enabled."""
    with (
        patch("app.services.outgoing_webhooks.svix.is_enabled", return_value=True),
        patch("app.services.event_record_service.on_workout_created") as created,
        patch("app.services.event_record_service.on_workout_updated") as updated,
    ):
        yield created, updated
