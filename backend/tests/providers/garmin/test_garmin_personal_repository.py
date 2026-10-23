"""Archive resource identity must survive pagination and overlapping sync windows."""

from datetime import date
from unittest.mock import MagicMock
from uuid import uuid4

from app.repositories.garmin_personal_repository import GarminPersonalRepository
from app.schemas.auth import ConnectionStatus


def test_activity_identity_survives_changed_positions_and_payloads() -> None:
    repo = GarminPersonalRepository()
    original = {"activityId": 42, "activityName": "Morning", "distance": 1000}
    corrected = {"activityId": 42, "activityName": "Renamed", "distance": 1200}
    assert repo.resource_key("activities", original, date(2025, 1, 1)) == repo.resource_key(
        "activities", corrected, date(2026, 10, 23)
    )
    assert repo.resource_key("activities", original, date(2025, 1, 1)) != repo.resource_key(
        "activities", {"activityId": 43}, date(2025, 1, 1)
    )


def test_overlapping_summary_windows_identify_same_daily_resource() -> None:
    repo = GarminPersonalRepository()
    original = {"data": [{"calendarDate": {"localDate": "2026-10-20"}, "steps": 100}]}
    overlap = {"data": [{"calendarDate": {"localDate": "2026-10-20"}, "steps": 200}]}
    assert repo.resource_key("daily_summaries", original, date(2026, 10, 1)) == repo.resource_key(
        "daily_summaries", overlap, date(2026, 10, 20)
    )
    assert repo.observed_date(original, date(2026, 10, 1)) == date(2026, 10, 20)


def test_empty_reads_do_not_create_phantom_data_records() -> None:
    assert GarminPersonalRepository.archive_items("hrv", []) == []
    assert GarminPersonalRepository.archive_items("daily_summaries", [{"data": []}]) == []


def test_range_envelope_preserves_fields_and_splits_resources() -> None:
    repo = GarminPersonalRepository()
    items = repo.archive_items(
        "hrv_summaries",
        [
            {
                "extra": "keep",
                "hrvSummaries": [
                    {"calendarDate": "2026-10-20", "lastNightAvg": 40},
                    {"calendarDate": "2026-10-21", "lastNightAvg": 41},
                ],
            }
        ],
    )
    assert len(items) == 2
    assert all(item["extra"] == "keep" for item in items)
    assert repo.resource_key("hrv_summaries", items[0], date(2026, 10, 1)) != repo.resource_key(
        "hrv_summaries", items[1], date(2026, 10, 1)
    )


def test_expiry_clears_tokens_and_stops_queued_work() -> None:
    repo = GarminPersonalRepository()
    connection = MagicMock(authorization_version=3)
    repo.connection_for_update = MagicMock(return_value=connection)
    repo.stop = MagicMock()
    db = MagicMock()
    owner = uuid4()
    repo.expire(db, owner)
    assert connection.status == ConnectionStatus.EXPIRED
    assert connection.access_token is None
    assert connection.refresh_token is None
    assert connection.token_expires_at is None
    assert connection.authorization_version == 4
    repo.stop.assert_called_once_with(db, owner, error_code="credential_expired")
