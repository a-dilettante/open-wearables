"""Archive resource identity must survive pagination and overlapping sync windows."""

from datetime import date, datetime, timezone
from hashlib import sha256
from io import BytesIO
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4
from zipfile import ZipFile

import pytest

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


def test_maxmet_day_is_identified_and_dated_by_its_per_sport_calendar_date() -> None:
    repo = GarminPersonalRepository()
    original = {"generic": {"calendarDate": "2026-10-20", "vo2MaxValue": 55}}
    revised = {
        "generic": {"calendarDate": "2026-10-20", "vo2MaxValue": 56},
        "cycling": {"calendarDate": "2026-10-20", "vo2MaxValue": 51},
    }
    cycling_only = {"cycling": {"calendarDate": "2026-10-21", "vo2MaxValue": 51}}

    assert repo.resource_key("maxmet", original, date(2026, 10, 1)) == repo.resource_key(
        "maxmet", revised, date(2026, 10, 15)
    )
    assert repo.observed_date(original, date(2026, 10, 1)) == date(2026, 10, 20)
    assert repo.observed_date(cycling_only, date(2026, 10, 1)) == date(2026, 10, 21)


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


def test_periodic_prepare_does_not_retry_known_failed_endpoint() -> None:
    repo = GarminPersonalRepository()
    row = SimpleNamespace(status="failed", error_code="http_400")
    db = MagicMock()
    db.get.return_value = row
    result = repo.ensure_checkpoint(
        db, uuid4(), "weight_all", "live", date(2026, 10, 20), date(2026, 10, 23), reset=True
    )
    assert result.status == "failed"
    assert result.error_code == "http_400"


@pytest.mark.parametrize(
    "error_code",
    [
        "http_429",
        "http_500",
        "http_503",
        "TimeoutError",
        "ConnectionError",
        "dependency_activities",
        "database_unavailable",
        "credential_expired",
    ],
)
def test_periodic_prepare_rearms_transient_live_failure_on_new_window(error_code: str) -> None:
    repo = GarminPersonalRepository()
    row = SimpleNamespace(
        status="failed",
        error_code=error_code,
        next_date=date(2026, 10, 29),
        end_date=date(2026, 11, 1),
        cursor=None,
    )
    db = MagicMock()
    db.get.return_value = row
    result = repo.ensure_checkpoint(db, uuid4(), "nutrition", "live", date(2026, 10, 31), date(2026, 11, 3), reset=True)
    assert result.status == "pending"
    assert (result.next_date, result.end_date) == (date(2026, 10, 31), date(2026, 11, 3))
    assert result.error_code is None


def test_activity_original_inherits_source_activity_date_instead_of_download_date() -> None:
    repo = GarminPersonalRepository()
    db = MagicMock()
    db.query.return_value.filter_by.return_value.first.return_value = (date(2025, 2, 3),)
    result = repo.activity_observed_date(
        db, uuid4(), 123, {"activityId": "123", "format": "original_zip"}, date(2026, 10, 23)
    )
    assert result == date(2025, 2, 3)


def test_explicit_nested_activity_date_takes_precedence_over_parent_fallback() -> None:
    repo = GarminPersonalRepository()
    db = MagicMock()
    payload = {"summaryDTO": {"startTimeGMT": "2025-04-05T10:00:00Z"}}
    result = repo.activity_observed_date(db, uuid4(), 123, payload, date(2026, 10, 23))
    assert result == date(2025, 4, 5)
    db.query.assert_not_called()


def projection_metadata(raw_hash: str, version: str = "3") -> dict[str, str | list[str]]:
    return {
        "normalized_hash": raw_hash,
        "normalizer_version": version,
        "normalized_at": datetime.now(timezone.utc).isoformat(),
        "source_activity_ids": ["42"],
    }


def test_matching_hash_and_version_required_for_projection_skip() -> None:
    repo = GarminPersonalRepository()
    row = SimpleNamespace(endpoint="activity_files", content_hash="a" * 64, payload={"data": {}})
    assert repo.needs_projection(row, "3")
    row.payload["projection"] = projection_metadata(row.content_hash, "2")
    assert repo.needs_projection(row, "3")
    row.payload["projection"] = projection_metadata("b" * 64)
    assert repo.needs_projection(row, "3")
    row.payload["projection"] = projection_metadata(row.content_hash)
    assert not repo.needs_projection(row, "3")


def test_unchanged_original_retains_receipt_but_changed_bytes_clear_it() -> None:
    repo = GarminPersonalRepository()
    raw_hash = sha256(b"first-original").hexdigest()
    payload = {"activityId": 42, "calendarDate": "2025-01-01"}
    row = SimpleNamespace(
        endpoint="activity_files",
        binary_payload=b"first-original",
        content_hash=raw_hash,
        payload={"data": payload, "projection": projection_metadata(raw_hash)},
    )
    db = MagicMock()
    db.query.return_value.filter_by.return_value.one_or_none.return_value = row
    repo.archive(db, uuid4(), "activity_files", "42", [payload], date(2025, 1, 1), b"first-original")
    assert not repo.needs_projection(row, "3")
    repo.archive(db, uuid4(), "activity_files", "42", [payload], date(2025, 1, 1), b"changed-original")
    assert "projection" not in row.payload
    assert repo.needs_projection(row, "3")


def test_unreadable_original_is_archived_as_changed_bytes() -> None:
    repo = GarminPersonalRepository()
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr("one.fit", b"fit")
        archive.writestr("two.fit", b"fit")
    ambiguous = buffer.getvalue()
    payload = {"activityId": 42}
    row = SimpleNamespace(
        endpoint="activity_files", binary_payload=ambiguous, content_hash="a" * 64, payload={"data": payload}
    )
    db = MagicMock()
    db.query.return_value.filter_by.return_value.one_or_none.return_value = row

    repo.archive(db, uuid4(), "activity_files", "42", [payload], date(2025, 1, 1), ambiguous)

    assert row.content_hash == sha256(ambiguous).hexdigest()


def test_failed_canonical_commit_cannot_create_projection_receipt() -> None:
    repo = GarminPersonalRepository()
    row = SimpleNamespace(endpoint="hrv", content_hash="a" * 64, payload={"data": {}})
    db = MagicMock()
    db.commit.side_effect = RuntimeError("canonical commit failed")
    with pytest.raises(RuntimeError):
        repo.mark_projected(db, [row], "3")
    assert "projection" not in row.payload


def test_original_projection_requires_nonempty_exact_targets_before_commit() -> None:
    repo = GarminPersonalRepository()
    row = SimpleNamespace(endpoint="activity_files", content_hash="a" * 64, payload={"data": {}})
    db = MagicMock()
    with pytest.raises(ValueError, match="exact workout targets"):
        repo.mark_projected(db, [row], "4", source_activity_ids=[])
    db.commit.assert_not_called()
    assert "projection" not in row.payload


def test_old_empty_target_original_receipt_is_not_projection_authority() -> None:
    repo = GarminPersonalRepository()
    metadata = projection_metadata("a" * 64, "4")
    metadata["source_activity_ids"] = []
    row = SimpleNamespace(endpoint="activity_files", content_hash="a" * 64, payload={"projection": metadata})
    assert repo.projection_receipt(row) is None
    assert repo.needs_projection(row, "4")


@pytest.mark.parametrize("status", [ConnectionStatus.REVOKED, ConnectionStatus.EXPIRED])
def test_personal_activation_clears_inactive_oauth_webhook_identity(status: ConnectionStatus) -> None:
    repo = GarminPersonalRepository()
    connection = SimpleNamespace(
        auth_mode="oauth",
        status=status,
        authorization_version=7,
        provider_user_id="former-business-account",
        provider_username="former-business-name",
        scope="ACTIVITY_EXPORT HEALTH_EXPORT",
    )
    repo.connection = MagicMock(return_value=connection)
    db = MagicMock()
    expiry = datetime.now(timezone.utc)
    result, newly_connected = repo.connect(db, uuid4(), "personal-test-bearer", expiry)
    assert newly_connected
    assert result.auth_mode == "personal_api"
    assert result.provider_user_id is None
    assert result.provider_username is None
    assert result.scope is None
    assert result.refresh_token is None
    assert result.authorization_version == 8
    db.commit.assert_called_once()


def test_existing_personal_reconnect_preserves_its_identity_semantics() -> None:
    repo = GarminPersonalRepository()
    connection = SimpleNamespace(
        auth_mode="personal_api",
        status=ConnectionStatus.ACTIVE,
        authorization_version=2,
        provider_user_id="personal-owner-identity",
        provider_username="personal-owner",
        scope="personal",
    )
    repo.connection = MagicMock(return_value=connection)
    result, newly_connected = repo.connect(MagicMock(), uuid4(), "renewed-test-bearer", datetime.now(timezone.utc))
    assert not newly_connected
    assert result.provider_user_id == "personal-owner-identity"
    assert result.provider_username == "personal-owner"
    assert result.scope == "personal"
    assert result.authorization_version == 3


@pytest.mark.parametrize("retry_failed", [False, True])
def test_preparing_history_leaves_finished_checkpoints_untouched(retry_failed: bool) -> None:
    repo = GarminPersonalRepository()
    finished = datetime(2026, 10, 23, 4, 44, tzinfo=timezone.utc)
    row = SimpleNamespace(
        status="complete",
        error_code=None,
        next_date=date(2026, 10, 24),
        end_date=date(2026, 10, 23),
        cursor=None,
        updated_at=finished,
    )
    db = MagicMock()
    db.get.return_value = row
    repo.ensure_checkpoint(
        db, uuid4(), "hrv", "historical", date(2025, 1, 1), date(2026, 12, 10), retry_failed=retry_failed
    )
    assert (row.status, row.next_date, row.end_date, row.updated_at) == (
        "complete",
        date(2026, 10, 24),
        date(2026, 10, 23),
        finished,
    )
