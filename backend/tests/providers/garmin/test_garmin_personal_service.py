"""Personal authorization, complete-history progression and durable failure semantics."""

from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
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
from app.schemas.providers.garmin.personal import PersonalProjectionReceipt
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
    redis = MagicMock()
    redis.exists.return_value = False
    monkeypatch.setattr(service_module, "get_redis_client", MagicMock(return_value=redis))
    repository = MagicMock()

    def archived(*args: Any, **kwargs: Any) -> list[SimpleNamespace]:
        del kwargs
        return [
            SimpleNamespace(
                id=uuid4(),
                endpoint=args[2],
                payload={"data": item},
                activity_id=int(item["activityId"]) if isinstance(item, dict) and item.get("activityId") else None,
                content_hash=sha256(repr(item).encode()).hexdigest(),
                binary_payload=args[6] if len(args) > 6 else None,
            )
            for item in args[4]
        ]

    repository.archive.side_effect = archived
    repository.needs_projection.return_value = True
    repository.replay_outcome.return_value = None
    repository.replay_key.side_effect = lambda row, version, fingerprint: (
        f"{row.id}:{row.content_hash}:{fingerprint}:{version}"
    )
    monkeypatch.setattr(service_module, "personal_repository", repository)
    monkeypatch.setattr(service, "_connected", MagicMock())
    monkeypatch.setattr(service, "_fence", MagicMock())
    monkeypatch.setattr(service_module, "personal_access_token", MagicMock(return_value="test-bearer"))
    monkeypatch.setattr(service_module, "normalize_personal_page", MagicMock())

    def projected(*args: Any, **kwargs: Any) -> None:
        kwargs["projected_activity_ids"].append(args[2])

    monkeypatch.setattr(service_module, "normalize_personal_fit", MagicMock(side_effect=projected))
    monkeypatch.setattr(service_module, "refresh_personal_activity_generations", MagicMock())
    monkeypatch.setattr(service_module, "personal_original_input_fingerprint", MagicMock(return_value="b" * 64))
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


def test_outage_on_superseded_live_window_ends_chain_so_other_endpoints_roll_forward(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    stuck = checkpoint("nutrition", lane="live", next_date=yesterday, end_date=yesterday)
    sleep = checkpoint("sleep", lane="live", status="complete", end_date=yesterday)
    service_module.personal_repository.checkpoints.return_value = [stuck, sleep]
    monkeypatch.setattr(service, "_step", MagicMock(side_effect=GarminPersonalError(500)))
    result = service.run_batch(MagicMock(), owner, False)
    assert stuck.status == "failed"
    assert stuck.error_code == "http_500"
    assert not result.pending


def test_server_error_on_current_live_window_skips_endpoint_so_the_next_poll_refetches(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    # One endpoint failing all day must not hold the live chain open, or new
    # activities wait behind it until the window rolls over at midnight UTC.
    today = datetime.now(timezone.utc).date()
    stuck = checkpoint("nutrition", lane="live", next_date=today, end_date=today)
    sleep = checkpoint("sleep", lane="live", next_date=today, end_date=today)
    service_module.personal_repository.checkpoints.return_value = [stuck, sleep]

    def step(_db: Any, _user_id: UUID, row: SimpleNamespace) -> None:
        if row.endpoint == "nutrition":
            raise GarminPersonalError(500)
        row.status = "complete"

    monkeypatch.setattr(service, "_step", MagicMock(side_effect=step))
    result = service.run_batch(MagicMock(), owner, False)
    assert stuck.status == "failed"
    assert stuck.error_code == "http_500"
    assert sleep.status == "complete"
    assert not result.pending


def test_throttle_on_current_live_window_keeps_retrying(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    today = datetime.now(timezone.utc).date()
    row = checkpoint("nutrition", lane="live", next_date=today, end_date=today)
    service_module.personal_repository.checkpoints.return_value = [row]
    monkeypatch.setattr(service, "_step", MagicMock(side_effect=GarminPersonalError(429)))
    result = service.run_batch(MagicMock(), owner, False)
    assert row.status == "pending"
    assert result.pending
    assert result.retry_after == 60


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


def archived_file(**changes: Any) -> SimpleNamespace:
    values = dict(
        id=uuid4(),
        endpoint="activity_files",
        activity_id=123,
        content_hash="a" * 64,
        binary_payload=b"private-original",
        payload={"data": {"activityId": "123"}},
        observed_date=date(2024, 1, 2),
    )
    values.update(changes)
    return SimpleNamespace(**values)


def test_current_projection_receipt_skips_unchanged_normalization(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.personal_repository.needs_projection.return_value = False
    service_module.personal_repository.projection_receipt.return_value = SimpleNamespace(
        input_fingerprint="b" * 64, source_activity_ids=["123"]
    )
    assert service._project_rows(MagicMock(), owner, "activity_files", [archived_file()]) == 0
    service_module.normalize_personal_fit.assert_not_called()
    service_module.personal_repository.mark_projected.assert_not_called()


def test_projection_failure_does_not_record_success_receipt(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.normalize_personal_fit.side_effect = ValueError("unsupported private file")
    with pytest.raises(ValueError, match="unsupported private file"):
        service._project_rows(MagicMock(), owner, "activity_files", [archived_file()])
    service_module.personal_repository.mark_projected.assert_not_called()


def test_json_projection_only_receives_changed_unreceipted_resources(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    unchanged = archived_file(endpoint="hrv", payload={"data": {"calendarDate": "2025-01-01"}})
    changed = archived_file(endpoint="hrv", payload={"data": {"calendarDate": "2025-01-02"}})
    service_module.personal_repository.needs_projection.side_effect = [False, True]
    db = MagicMock()
    service._project_rows(db, owner, "hrv", [unchanged, changed])
    assert service_module.normalize_personal_page.call_args.args[3] == [{"calendarDate": "2025-01-02"}]
    service_module.personal_repository.mark_projected.assert_called_once_with(
        db, [changed], service_module.NORMALIZER_VERSION
    )


def test_activity_metadata_rebuilds_original_before_receipting_json(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    db = MagicMock()
    row = archived_file(endpoint="activity_workouts")
    service._project_rows(db, owner, "activity_workouts", [row])
    service_module.refresh_personal_activity_generations.assert_called_once_with(db, owner, ["123"])
    service_module.personal_repository.mark_projected.assert_called_once()


def test_failed_metadata_rebuild_leaves_json_unreceipted_for_retry(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.refresh_personal_activity_generations.side_effect = TimeoutError("Garmin parse deadline exceeded")
    with pytest.raises(TimeoutError):
        service._project_rows(MagicMock(), owner, "activity", [archived_file(endpoint="activity")])
    service_module.personal_repository.mark_projected.assert_not_called()


def test_saved_file_replay_uses_private_bytes_and_only_actual_projected_child_ids(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = archived_file()
    service_module.personal_repository.saved_files.return_value = [row]
    client = MagicMock()
    monkeypatch.setattr(service_module, "personal_client", client)

    def normalize(*args: Any, **kwargs: Any) -> None:
        assert args[3] == b"private-original"
        kwargs["projected_activity_ids"].append("456")

    service_module.normalize_personal_fit.side_effect = normalize
    result = service.replay_saved_files(MagicMock(), owner)
    assert result.processed == 1
    assert not result.has_more
    assert result.next_cursor == row.id
    assert service_module.personal_repository.mark_projected.call_args.kwargs["source_activity_ids"] == ["456"]
    client.assert_not_called()


def test_saved_file_replay_is_bounded_and_resumable(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    first, second = archived_file(), archived_file()
    service_module.personal_repository.saved_files.return_value = [first, second]
    service_module.personal_repository.needs_projection.return_value = False
    service_module.personal_repository.projection_receipt.return_value = SimpleNamespace(
        input_fingerprint="b" * 64, source_activity_ids=["123"]
    )
    result = service.replay_saved_files(MagicMock(), owner, limit=1)
    assert result.skipped == 1
    assert result.has_more
    assert result.next_cursor == first.id


def test_replay_persists_terminal_fingerprint_and_continues_after_bad_original(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    bad, good = archived_file(), archived_file()
    repo = service_module.personal_repository
    repo.saved_files.return_value = [bad, good]

    def normalize(*args: Any, **kwargs: Any) -> None:
        if args[3] == bad.binary_payload:
            raise ValueError("Malformed Garmin FIT")
        kwargs["projected_activity_ids"].append(args[2])

    good.binary_payload = b"good-original"
    service_module.normalize_personal_fit.side_effect = normalize
    db = MagicMock()
    result = service.replay_saved_files(db, owner)
    assert result.failed == result.processed == 1
    assert result.oldest_processed_date == date(2024, 1, 2)
    assert not result.has_more
    outcomes = repo.outcome.call_args_list
    assert outcomes[0].args[3:6] == (
        "replay",
        f"{bad.id}:{bad.content_hash}:{'b' * 64}:{service_module.NORMALIZER_VERSION}",
        "malformed",
    )
    assert outcomes[1].args[5] == "processed"
    assert repo.mark_projected.call_count == 1
    assert db.expire.call_count == 2


def test_replay_reports_timeout_separately_and_never_receipts_failed_projection(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.personal_repository.saved_files.return_value = [archived_file()]
    service_module.normalize_personal_fit.side_effect = TimeoutError("Garmin FIT parse deadline exceeded")
    result = service.replay_saved_files(MagicMock(), owner)
    assert result.failed == 1
    assert service_module.personal_repository.outcome.call_args.args[5] == "timed_out"
    service_module.personal_repository.mark_projected.assert_not_called()


def test_no_exact_publication_target_is_terminal_unsupported_without_success_receipt(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.personal_repository.saved_files.return_value = [archived_file()]
    service_module.normalize_personal_fit.side_effect = None
    result = service.replay_saved_files(MagicMock(), owner)
    assert result.unsupported == 1
    assert result.processed == 0
    assert result.skipped == 0
    assert result.failed == 0
    assert not result.has_more
    outcome = service_module.personal_repository.outcome.call_args
    assert outcome.args[5] == "unsupported"
    assert outcome.kwargs["record_count"] == 0
    service_module.personal_repository.mark_projected.assert_not_called()


def test_unsupported_fingerprint_requires_explicit_retry_and_can_then_publish(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.personal_repository.saved_files.return_value = [archived_file()]
    service_module.personal_repository.replay_outcome.return_value = SimpleNamespace(
        status="unsupported", error_code="UnsupportedPersonalOriginalError"
    )
    terminal = service.replay_saved_files(MagicMock(), owner)
    assert terminal.unsupported == 1
    assert terminal.processed == 0
    service_module.normalize_personal_fit.assert_not_called()
    service_module.personal_repository.outcome.assert_not_called()
    retried = service.replay_saved_files(MagicMock(), owner, retry_failed=True)
    assert retried.processed == 1
    assert retried.unsupported == 0
    assert service_module.personal_repository.outcome.call_args.args[5] == "processed"


def test_empty_target_projection_receipt_cannot_skip_current_input(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.personal_repository.projection_receipt.return_value = SimpleNamespace(
        input_fingerprint="b" * 64, source_activity_ids=[]
    )
    service_module.personal_repository.needs_projection.return_value = False
    service_module.normalize_personal_fit.side_effect = None
    with pytest.raises(service_module.UnsupportedPersonalOriginalError):
        service._project_rows(MagicMock(), owner, "activity_files", [archived_file()])
    service_module.personal_repository.mark_projected.assert_not_called()


def test_unsupported_original_advances_live_history_without_reporting_success(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = checkpoint("activity_files")
    service_module.personal_repository.next_activity_id.return_value = "123"
    service_module.normalize_personal_fit.side_effect = None
    client = MagicMock()
    client.download_activity.return_value = b"valid-but-unmatched-original"
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    service._step(MagicMock(), owner, row)
    assert row.cursor == "123"
    assert row.status == "pending"
    assert service_module.personal_repository.outcome.call_count == 1
    assert service_module.personal_repository.outcome.call_args.args[5] == "unsupported"
    service_module.personal_repository.mark_projected.assert_not_called()


def test_replay_yields_to_live_sync_without_loading_originals(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.get_redis_client.return_value.exists.return_value = True
    result = service.replay_saved_files(MagicMock(), owner)
    assert result.deferred
    assert result.has_more
    service_module.personal_repository.saved_files.assert_not_called()
    service_module.normalize_personal_fit.assert_not_called()


def test_replay_resume_does_not_require_client_cursor(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    service_module.personal_repository.saved_files.return_value = []
    db = MagicMock()
    service.replay_saved_files(db, owner)
    service_module.personal_repository.saved_files.assert_called_once_with(db, owner, 101, None)


def test_completed_composite_fingerprint_never_loads_or_rewrites_original(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    row = archived_file()
    service_module.personal_repository.saved_files.return_value = [row]
    service_module.personal_repository.replay_outcome.return_value = SimpleNamespace(status="processed")
    result = service.replay_saved_files(MagicMock(), owner)
    assert result.skipped == 1
    service_module.normalize_personal_fit.assert_not_called()
    service_module.personal_repository.outcome.assert_not_called()


def test_changed_composite_input_reopens_original_with_unchanged_fit_bytes(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    row = archived_file()
    service_module.personal_repository.saved_files.return_value = [row]
    service_module.personal_original_input_fingerprint.return_value = "c" * 64
    service_module.personal_repository.projection_receipt.return_value = SimpleNamespace(
        input_fingerprint="b" * 64, source_activity_ids=["123"]
    )
    service_module.personal_repository.needs_projection.return_value = False
    result = service.replay_saved_files(MagicMock(), owner)
    assert result.processed == 1
    assert service_module.personal_repository.replay_outcome.call_args.args[2] == (
        f"{row.id}:{row.content_hash}:{'c' * 64}:{service_module.NORMALIZER_VERSION}"
    )
    assert service_module.personal_repository.mark_projected.call_args.kwargs["input_fingerprint"] == "c" * 64


def test_missing_originals_fetch_all_history_and_archive_without_projection(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    old = archived_file(endpoint="activities", observed_date=date(2019, 1, 1))
    repo = service_module.personal_repository
    repo.missing_originals.return_value = [old]
    client = MagicMock()
    client.download_activity.return_value = b"original"
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    result = service.fetch_missing_originals(MagicMock(), owner)
    assert result.downloaded == 1
    assert not result.has_more
    assert repo.archive.call_args.args[5] == date(2019, 1, 1)
    client.download_activity.assert_called_once_with("123", "test-bearer")
    service_module.normalize_personal_fit.assert_not_called()


def test_unavailable_original_does_not_end_older_history(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = service_module.personal_repository
    repo.missing_originals.return_value = [archived_file(), archived_file(activity_id=122)]
    client = MagicMock()
    client.download_activity.side_effect = [GarminPersonalError(404), b"older-original"]
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    result = service.fetch_missing_originals(MagicMock(), owner)
    assert result.unavailable == result.downloaded == 1
    assert not result.has_more
    assert repo.outcome.call_args_list[0].args[3:6] == (
        "originals",
        f"123:{service_module.NORMALIZER_VERSION}",
        "unavailable",
    )


def test_missing_original_throttle_leaves_file_pending_and_preserves_retry_after(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    service_module.personal_repository.missing_originals.return_value = [archived_file()]
    client = MagicMock()
    client.download_activity.side_effect = GarminPersonalError(429, retry_after="90")
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    result = service.fetch_missing_originals(MagicMock(), owner)
    assert result.has_more
    assert result.retry_after == 90
    service_module.personal_repository.outcome.assert_not_called()


def test_successful_private_file_receipt_exposes_pull_revision_and_exact_targets(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    del owner
    now = datetime.now(timezone.utc)
    row = archived_file(request_key="123", observed_date=date(2025, 1, 1), fetched_at=now)
    service_module.personal_repository.projection_receipt.return_value = PersonalProjectionReceipt(
        normalized_hash=row.content_hash,
        normalizer_version=service_module.NORMALIZER_VERSION,
        normalized_at=now,
        source_activity_ids=["456"],
    )
    result = service._record(row)
    assert result.source_revision == f"garmin-personal:{service_module.NORMALIZER_VERSION}:{'a' * 64}"
    assert result.source_revision_at == now
    assert result.source_activity_ids == ["456"]


def test_malformed_activity_detail_is_quarantined_without_latching_endpoint(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pydantic import BaseModel, ValidationError

    class InvalidDetail(BaseModel):
        required_count: int

    try:
        InvalidDetail.model_validate({"required_count": "invalid"})
    except ValidationError as error:
        validation_error = error
    row = checkpoint("activity")
    service_module.personal_repository.next_activity_id.return_value = "123"
    client = MagicMock()
    client.fetch_page.return_value = PersonalPage([{"activityId": "123"}])
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    monkeypatch.setattr(service, "_project_rows", MagicMock(side_effect=validation_error))
    service._step(MagicMock(), owner, row)
    assert row.cursor == "123"
    assert row.status == "pending"
    outcome = service_module.personal_repository.outcome.call_args
    assert outcome.args[4:6] == ("123", "failed")
    assert outcome.kwargs["error_code"] == "ValidationError"


def test_live_batch_emits_sync_completed_only_when_records_project(
    service: service_module.GarminPersonalService, owner: UUID, monkeypatch: pytest.MonkeyPatch
) -> None:
    emit = MagicMock()
    monkeypatch.setattr(service_module, "emit_sync_completed", emit)
    row = checkpoint("sleep", lane="live")
    service_module.personal_repository.checkpoints.return_value = [row]

    monkeypatch.setattr(service, "_step", MagicMock(return_value=0))
    service.run_batch(MagicMock(), owner, False)
    emit.assert_not_called()

    monkeypatch.setattr(service, "_step", MagicMock(return_value=2))
    service.run_batch(MagicMock(), owner, True)
    emit.assert_not_called()

    service.run_batch(MagicMock(), owner, False)
    emit.assert_called_once()
    assert emit.call_args.args[:2] == (owner, "garmin")
    assert emit.call_args.kwargs["items_processed"] == 2


def test_reproject_archived_weight_reads_only_stale_archive_rows(
    owner: UUID, service: service_module.GarminPersonalService, monkeypatch: pytest.MonkeyPatch
) -> None:
    stale, fresh = (
        SimpleNamespace(id=uuid4(), endpoint="weight", payload={"data": {"dailyWeightSummaries": []}}) for _ in range(2)
    )
    db = MagicMock()
    db.query.return_value.filter_by.return_value.order_by.return_value.all.return_value = [stale, fresh]
    repository = service_module.personal_repository
    repository.needs_projection.side_effect = lambda row, version: row is stale
    client = MagicMock()
    monkeypatch.setattr(service_module, "personal_client", client)

    assert service.reproject_archived(db, owner, "weight", dry_run=True) == 1
    service_module.normalize_personal_page.assert_not_called()

    assert service.reproject_archived(db, owner, "weight") == 1
    db.query.return_value.filter_by.assert_called_with(user_id=owner, endpoint="weight")
    service_module.normalize_personal_page.assert_called_once_with(db, owner, "weight", [stale.payload["data"]])
    repository.mark_projected.assert_called_once_with(db, [stale], service_module.personal_projection_version("weight"))
    client.assert_not_called()


def test_reproject_archived_refuses_binary_originals(
    owner: UUID, service: service_module.GarminPersonalService
) -> None:
    with pytest.raises(ValueError, match="not a re-projectable"):
        service.reproject_archived(MagicMock(), owner, "activity_files")


def test_retired_weight_all_is_never_scheduled_and_its_checkpoints_are_dropped(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    db = MagicMock()
    service.prepare(db, owner, historical=True, retry_failed=True)
    ensured = [call.args[2] for call in service_module.personal_repository.ensure_checkpoint.call_args_list]
    assert "weight" in ensured
    assert "weight_all" not in ensured
    service_module.personal_repository.drop_checkpoints.assert_called_once_with(db, owner, "historical", ["weight_all"])


def test_retry_rejects_retired_weight_all(service: service_module.GarminPersonalService, owner: UUID) -> None:
    with pytest.raises(HTTPException) as error:
        service.retry_failed(MagicMock(), owner, True, ["weight_all"])
    assert error.value.status_code == 422


def test_batch_skips_a_leftover_retired_checkpoint_without_calling_garmin(
    service: service_module.GarminPersonalService,
    owner: UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = MagicMock()
    monkeypatch.setattr(service_module, "personal_client", MagicMock(return_value=client))
    service_module.personal_repository.checkpoints.return_value = [checkpoint("weight_all")]
    result = service.run_batch(MagicMock(), owner, historical=True)
    client.fetch_page.assert_not_called()
    assert result.processed == 0


def test_live_pass_does_not_make_finished_history_look_active(
    service: service_module.GarminPersonalService,
    owner: UUID,
) -> None:
    repository = service_module.personal_repository
    repository.aggregates.return_value = {}
    repository.outcome_counts.return_value = {}
    repository.checkpoints.return_value = [
        checkpoint("hrv", status="complete"),
        checkpoint("hrv", lane="live", status="running"),
    ]
    coverage = service.coverage(MagicMock(), owner)
    assert coverage.active is False
    assert coverage.live_active is True

    repository.checkpoints.return_value = [checkpoint("hrv", status="pending")]
    coverage = service.coverage(MagicMock(), owner)
    assert coverage.active is True
    assert coverage.live_active is False
