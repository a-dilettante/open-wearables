"""Personal authorization, complete-history progression and durable failure semantics."""

from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException
from pydantic import SecretStr

from app.config import settings
from app.integrations.celery.tasks import garmin_personal_task as task_module
from app.schemas.auth import ConnectionStatus
from app.services.providers.garmin import personal_auth
from app.services.providers.garmin import personal_service as service_module
from app.services.providers.garmin.personal_client import GarminPersonalError, PersonalPage, PersonalToken


@pytest.fixture
def owner(monkeypatch: pytest.MonkeyPatch) -> UUID:
    user_id = uuid4()
    monkeypatch.setattr(settings, "garmin_personal_owner_id", user_id)
    monkeypatch.setattr(settings, "garmin_personal_api_key", SecretStr("test-personal-key"))
    return user_id


@pytest.fixture
def service(monkeypatch: pytest.MonkeyPatch) -> service_module.GarminPersonalService:
    service = service_module.GarminPersonalService()
    monkeypatch.setattr(service_module, "get_redis_client", MagicMock())
    monkeypatch.setattr(service_module, "personal_repository", MagicMock())
    monkeypatch.setattr(service, "_connected", MagicMock())
    monkeypatch.setattr(service, "_fence", MagicMock())
    monkeypatch.setattr(service_module, "personal_access_token", MagicMock(return_value="test-bearer"))
    monkeypatch.setattr(service_module, "normalize_personal_page", MagicMock())
    monkeypatch.setattr(service_module, "normalize_personal_fit", MagicMock())
    return service


def checkpoint(endpoint: str = "hrv", **changes: Any) -> SimpleNamespace:
    values = dict(
        endpoint=endpoint,
        lane="historical",
        status="pending",
        next_date=date(2025, 1, 1),
        end_date=date(2025, 1, 3),
        cursor=None,
        error_code=None,
        updated_at=datetime.now(timezone.utc),
    )
    values.update(changes)
    return SimpleNamespace(**values)


def test_owner_binding_rejects_another_user_before_authentication(owner: UUID) -> None:
    with pytest.raises(HTTPException) as caught:
        personal_auth.require_personal_owner(uuid4())
    assert caught.value.status_code == 404


def test_expired_personal_bearer_is_reissued_without_refresh_token(
    owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = MagicMock()
    connection = SimpleNamespace(
        auth_mode="personal_api",
        status=ConnectionStatus.ACTIVE,
        access_token="expired-bearer",
        refresh_token=None,
        token_expires_at=datetime.now(timezone.utc) - timedelta(minutes=1),
        updated_at=None,
    )
    repo = MagicMock()
    repo.connection.return_value = connection
    monkeypatch.setattr(personal_auth, "personal_repository", repo)
    monkeypatch.setattr(personal_auth, "get_redis_client", MagicMock())
    client = MagicMock()
    client.obtain_token.return_value = PersonalToken("new-bearer", datetime.now(timezone.utc) + timedelta(hours=24))
    monkeypatch.setattr(personal_auth, "personal_client", MagicMock(return_value=client))
    assert personal_auth.personal_access_token(db, owner) == "new-bearer"
    assert connection.refresh_token is None
    db.commit.assert_called_once()


def test_missing_day_does_not_stop_all_remaining_history(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = checkpoint()
    service_module.personal_repository.checkpoints.return_value = [row]
    monkeypatch.setattr(service, "_step", MagicMock(side_effect=GarminPersonalError(404)))
    result = service.run_batch(MagicMock(), owner, True)
    assert row.next_date == date(2025, 1, 2)
    assert row.status == "pending"
    assert result.pending


def test_activity_pagination_is_not_limited_to_dated_history_floor(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = checkpoint("activities")
    client = MagicMock()
    client.fetch_page.return_value = PersonalPage([{"activityId": 123}], "99")
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    service._step(MagicMock(), owner, row)
    assert client.fetch_page.call_args.args[1:4] == (None, None, None)
    assert row.cursor == "99"
    assert row.status == "pending"


def test_archive_precedes_projection_and_failure_keeps_window_retryable(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = checkpoint()
    client = MagicMock()
    client.fetch_page.return_value = PersonalPage([{"calendarDate": "2025-01-01"}])
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    service_module.personal_repository.checkpoints.return_value = [row]
    service_module.normalize_personal_page.side_effect = ValueError("invalid projection")
    result = service.run_batch(MagicMock(), owner, True)
    service_module.personal_repository.archive.assert_called_once()
    assert row.next_date == date(2025, 1, 1)
    assert row.status == "failed"
    assert row.error_code == "ValueError"
    assert not result.pending


def test_throttle_retains_checkpoint_and_obeys_retry_after(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = checkpoint()
    service_module.personal_repository.checkpoints.return_value = [row]
    monkeypatch.setattr(service, "_step", MagicMock(side_effect=GarminPersonalError(429, "120")))
    result = service.run_batch(MagicMock(), owner, True)
    assert result.retry_after == 120
    assert result.pending
    assert row.next_date == date(2025, 1, 1)
    assert row.error_code == "http_429"


def test_domain_pagination_filters_all_related_endpoints_in_repository(
    service: service_module.GarminPersonalService, owner: UUID
) -> None:
    service_module.personal_repository.records.return_value = ([], 0)
    result = service.records(MagicMock(), owner, domain="sleep", limit=10, offset=20)
    assert result.total == 0
    assert service_module.personal_repository.records.call_args.args[-1] == ["sleep", "sleep_summaries"]
    assert service_module.personal_repository.records.call_args.args[-3:-1] == (10, 20)


def test_original_activity_bytes_are_archived_before_fit_projection(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = checkpoint("activity_files")
    client = MagicMock()
    original = b"original-archive-for-test"
    client.download_activity.return_value = original
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    service_module.personal_repository.next_activity_id.return_value = "123"
    service._step(MagicMock(), owner, row)
    assert service_module.personal_repository.archive.call_args.args[-1] == original
    assert service_module.normalize_personal_fit.call_args.args[-1] == original
    assert row.cursor == "123"


def test_live_activity_list_is_bounded_to_recent_window(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = checkpoint("activities", lane="live", next_date=date(2026, 10, 20), end_date=date(2026, 10, 23))
    client = MagicMock()
    client.fetch_page.return_value = PersonalPage([])
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    service._step(MagicMock(), owner, row)
    assert client.fetch_page.call_args.args[1:3] == (date(2026, 10, 20), date(2026, 10, 23))


def test_repeated_unauthorized_response_expires_connection_and_stops_chain(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = checkpoint(error_code="token_renewed")
    service_module.personal_repository.checkpoints.return_value = [row]
    monkeypatch.setattr(service, "_step", MagicMock(side_effect=GarminPersonalError(401)))
    result = service.run_batch(MagicMock(), owner, True)
    service_module.personal_repository.expire.assert_called_once()
    assert row.status == "failed"
    assert not result.pending


def test_failed_activity_listing_does_not_leave_dependents_pending_forever(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    activities = checkpoint("activities", status="failed")
    detail = checkpoint("activity")
    service_module.personal_repository.checkpoints.return_value = [activities, detail]
    result = service.run_batch(MagicMock(), owner, True)
    assert detail.status == "failed"
    assert detail.error_code == "dependency_activities"
    assert not result.pending


def test_invalid_key_on_token_renewal_expires_owned_connection(
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db = MagicMock()
    connection = SimpleNamespace(
        auth_mode="personal_api",
        status=ConnectionStatus.ACTIVE,
        access_token="expired-bearer",
        token_expires_at=datetime.now(timezone.utc) - timedelta(minutes=1),
    )
    repo = MagicMock()
    repo.connection.return_value = connection
    monkeypatch.setattr(personal_auth, "personal_repository", repo)
    monkeypatch.setattr(personal_auth, "get_redis_client", MagicMock())
    client = MagicMock()
    client.obtain_token.side_effect = GarminPersonalError(401)
    monkeypatch.setattr(personal_auth, "personal_client", MagicMock(return_value=client))
    with pytest.raises(GarminPersonalError):
        personal_auth.personal_access_token(db, owner)
    repo.expire.assert_called_once_with(db, owner)


def test_queued_chain_is_reused_without_resetting_live_checkpoints(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis = MagicMock()
    redis.set.return_value = False
    redis.get.return_value = b"existing-job-id"
    monkeypatch.setattr(service_module, "get_redis_client", MagicMock(return_value=redis))
    prepare = MagicMock()
    monkeypatch.setattr(service, "prepare", prepare)
    result = service.enqueue(MagicMock(), owner, historical=False)
    assert result.task_id == "existing-job-id"
    prepare.assert_not_called()


def test_live_activity_details_are_date_bounded_in_indexed_lookup(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = checkpoint("activity", lane="live", next_date=date(2026, 10, 20), end_date=date(2026, 10, 23))
    service_module.personal_repository.next_activity_id.return_value = None
    service._step(MagicMock(), owner, row)
    assert service_module.personal_repository.next_activity_id.call_args.args[-2:] == (
        date(2026, 10, 20),
        date(2026, 10, 23),
    )
    assert row.status == "complete"


def test_selected_failed_retry_preserves_other_endpoint_failures(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    enqueue = MagicMock(return_value=SimpleNamespace(task_id="resumed"))
    monkeypatch.setattr(service, "enqueue", enqueue)
    db = MagicMock()
    result = service.retry_failed(db, owner, True, ["steps", "stress"])
    service_module.personal_repository.retry_failed.assert_called_once_with(
        db, owner, "historical", ["steps", "stress"]
    )
    assert result.task_id == "resumed"
    assert "weight_all" not in service_module.personal_repository.retry_failed.call_args.args[-1]


def test_resume_rejects_unknown_endpoint_keys(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    with pytest.raises(HTTPException) as error:
        service.retry_failed(MagicMock(), owner, True, ["typo_endpoint"])
    assert error.value.status_code == 422


def test_periodic_poll_recovers_pending_historical_chain_without_retrying_failed_endpoints(
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "garmin_personal_sync_enabled", True)
    client = MagicMock()
    client.status.return_value = SimpleNamespace(connected=True)
    monkeypatch.setattr(task_module, "personal_service", client)
    monkeypatch.setattr(task_module, "SessionLocal", MagicMock())
    repo = MagicMock()
    repo.checkpoints.return_value = [SimpleNamespace(status="pending"), SimpleNamespace(status="failed")]
    monkeypatch.setattr(task_module, "personal_repository", repo)
    task_module.poll_garmin_personal.run()
    assert [call.kwargs["historical"] for call in client.enqueue.call_args_list] == [False, True]


def test_periodic_poll_does_not_restart_terminal_failed_history(
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(settings, "garmin_personal_sync_enabled", True)
    client = MagicMock()
    client.status.return_value = SimpleNamespace(connected=True)
    monkeypatch.setattr(task_module, "personal_service", client)
    monkeypatch.setattr(task_module, "SessionLocal", MagicMock())
    repo = MagicMock()
    repo.checkpoints.return_value = [SimpleNamespace(status="complete"), SimpleNamespace(status="failed")]
    monkeypatch.setattr(task_module, "personal_repository", repo)
    task_module.poll_garmin_personal.run()
    assert [call.kwargs["historical"] for call in client.enqueue.call_args_list] == [False]
