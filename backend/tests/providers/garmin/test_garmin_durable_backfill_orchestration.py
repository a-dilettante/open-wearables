"""Focused durability regressions for Garmin historical request dispatch."""

from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

from sqlalchemy.orm import Session

from app.integrations.celery.tasks.garmin.backfill_task import (
    _queue_durable_type_request,
)
from app.integrations.celery.tasks.garmin.backfill_trigger import trigger_backfill_for_type
from app.schemas.enums import ProviderName
from app.schemas.historical_cloud_sync import HistoricalProviderRequestState
from app.schemas.historical_sync import HistoricalSyncSessionCreate, HistoricalSyncSessionState
from app.services.historical_cloud_sync_service import historical_cloud_sync_service
from app.services.historical_sync_service import historical_sync_service
from app.services.providers.garmin.historical_orchestration import (
    create_or_resume_cloud_session,
    create_window_request,
    replace_rejected_range_with_retry,
)
from tests.factories import UserFactory

TASK = "app.integrations.celery.tasks.garmin.backfill_task"
TRIGGER = "app.integrations.celery.tasks.garmin.backfill_trigger"
TIMEOUT = "app.integrations.celery.tasks.garmin.backfill_timeout"


def test_request_is_committed_before_provider_task_is_dispatched() -> None:
    user_id = str(uuid4())
    request_id = uuid4()
    now = datetime.now(timezone.utc)
    order: list[str] = []
    db = MagicMock()
    connection = SimpleNamespace(provider_user_id="garmin-user", id=uuid4())
    session = SimpleNamespace(
        id=uuid4(), user_id=uuid4(), requested_from=now - timedelta(days=30), requested_to=now
    )

    with (
        patch(f"{TASK}.SessionLocal", return_value=nullcontext(db)),
        patch(f"{TASK}.UserConnectionRepository") as connection_repo,
        patch(f"{TASK}.create_or_resume_cloud_session", return_value=session),
        patch(f"{TASK}.create_window_request") as create_request,
        patch(f"{TASK}.trigger_backfill_for_type") as trigger,
    ):
        connection_repo.return_value.get_by_user_and_provider.return_value = connection
        create_request.side_effect = lambda _db, **_: (
            order.append("request"),
            SimpleNamespace(id=request_id),
        )[1]
        trigger.apply_async.side_effect = lambda **_: order.append("dispatch")

        assert (
            _queue_durable_type_request(user_id, "sleeps", window_index=0, countdown=1)
            == str(request_id)
        )

    assert order == ["request", "dispatch"]
    trigger.apply_async.assert_called_once_with(args=[str(request_id)], countdown=1)


def _run_durable_trigger(result: dict[str, object]) -> tuple[dict[str, object], MagicMock, MagicMock]:
    request_id = uuid4()
    user_id = uuid4()
    session_id = uuid4()
    now = datetime.now(timezone.utc)
    request = SimpleNamespace(
        id=request_id,
        session_id=session_id,
        user_id=user_id,
        request_type="sleeps",
        requested_from=now - timedelta(days=30),
        requested_to=now,
        state="pending",
    )
    session = SimpleNamespace(id=session_id, requested_to=now, request_id="durable-correlation")
    db = MagicMock()
    accepted = MagicMock()
    failed = MagicMock()
    redis = MagicMock()
    redis.get.return_value = None  # Simulates a complete Redis flush.

    with (
        patch(f"{TRIGGER}.SessionLocal", return_value=nullcontext(db)),
        patch(f"{TRIGGER}.load_request", return_value=request),
        patch(f"{TRIGGER}.historical_cloud_sync_service") as cloud_service,
        patch(f"{TRIGGER}.UserConnectionRepository") as connection_repo,
        patch(f"{TRIGGER}.GarminOAuth"),
        patch(f"{TRIGGER}.GarminBackfillService") as backfill_service,
        patch(f"{TRIGGER}.get_redis_client", return_value=redis),
        patch(f"{TRIGGER}.set_type_trace_id", return_value="type-trace"),
        patch(f"{TRIGGER}.mark_type_triggered"),
        patch(f"{TRIGGER}.mark_type_failed"),
        patch(f"{TRIGGER}.fail_request", failed),
        patch(f"{TIMEOUT}.check_triggered_timeout"),
        patch(f"{TASK}.trigger_next_pending_type"),
    ):
        cloud_service.sessions.get.return_value = session
        cloud_service.mark_provider_accepted = accepted
        connection_repo.return_value.get_by_user_and_provider.return_value = SimpleNamespace()
        backfill_service.return_value.trigger_backfill.return_value = result
        response = trigger_backfill_for_type(str(request_id))

    backfill_service.return_value.trigger_backfill.assert_called_once_with(
        db=db,
        user_id=user_id,
        data_types=["sleeps"],
        start_time=request.requested_from,
        end_time=request.requested_to,
        trace_id="durable-correlation",
    )
    return response, accepted, failed


def test_redis_flush_does_not_change_authoritative_window_or_type_and_202_only_accepts() -> None:
    response, accepted, failed = _run_durable_trigger(
        {"triggered": ["sleeps"], "duplicate": [], "failed": {}, "failed_status_codes": {}}
    )

    assert response["status"] == "triggered"
    accepted.assert_called_once()
    failed.assert_not_called()


def test_409_is_failed_evidence_never_provider_acceptance_or_coverage() -> None:
    response, accepted, failed = _run_durable_trigger(
        {"triggered": [], "duplicate": ["sleeps"], "failed": {}, "failed_status_codes": {}}
    )

    assert response == {
        "status": "failed",
        "data_type": "sleeps",
        "error": "provider_duplicate_conflict",
        "start_date": response["start_date"],
        "end_date": response["end_date"],
    }
    accepted.assert_not_called()
    failed.assert_called_once()


def test_min_start_fallback_persists_exact_narrower_request_before_second_provider_call() -> None:
    request_id = uuid4()
    retry_request_id = uuid4()
    user_id = uuid4()
    session_id = uuid4()
    end_time = datetime(2026, 8, 10, tzinfo=timezone.utc)
    initial = SimpleNamespace(
        id=request_id,
        session_id=session_id,
        user_id=user_id,
        request_type="activities",
        provider_user_id="garmin-user",
        requested_from=end_time - timedelta(days=30),
        requested_to=end_time,
        state="pending",
    )
    retry = SimpleNamespace(id=retry_request_id)
    session = SimpleNamespace(id=session_id, requested_to=end_time, request_id="durable-correlation")
    db = MagicMock()
    events: list[str] = []
    provider_calls: list[dict[str, object]] = []
    accepted = MagicMock()
    attempted = MagicMock()

    def provider_call(**kwargs: object) -> dict[str, object]:
        provider_calls.append(kwargs)
        events.append("provider_call")
        if len(provider_calls) == 1:
            return {
                "triggered": [],
                "duplicate": [],
                "failed": {"activities": "min start time"},
                "failed_status_codes": {"activities": 400},
            }
        return {"triggered": ["activities"], "duplicate": [], "failed": {}, "failed_status_codes": {}}

    def persist_retry(_db: object, **kwargs: object) -> SimpleNamespace:
        events.append("retry_persisted")
        assert kwargs["request"] is initial
        assert kwargs["requested_from"] == end_time - timedelta(days=14)
        assert kwargs["requested_to"] == end_time
        return retry

    with (
        patch(f"{TRIGGER}.SessionLocal", return_value=nullcontext(db)),
        patch(f"{TRIGGER}.load_request", return_value=initial),
        patch(f"{TRIGGER}.historical_cloud_sync_service") as cloud_service,
        patch(f"{TRIGGER}.UserConnectionRepository") as connection_repo,
        patch(f"{TRIGGER}.GarminOAuth"),
        patch(f"{TRIGGER}.GarminBackfillService") as backfill_service,
        patch(f"{TRIGGER}.set_type_trace_id", return_value="type-trace"),
        patch(f"{TRIGGER}.mark_type_triggered"),
        patch(f"{TRIGGER}.mark_type_failed"),
        patch(f"{TRIGGER}.replace_rejected_range_with_retry", side_effect=persist_retry),
        patch(f"{TIMEOUT}.check_triggered_timeout") as timeout,
        patch(f"{TASK}.trigger_next_pending_type"),
    ):
        cloud_service.sessions.get.return_value = session
        cloud_service.mark_provider_accepted = accepted
        cloud_service.mark_provider_attempted = attempted
        attempted.side_effect = lambda _db, request_id: events.append(f"attempt:{request_id}")
        connection_repo.return_value.get_by_user_and_provider.return_value = SimpleNamespace()
        backfill_service.return_value.trigger_backfill.side_effect = provider_call

        response = trigger_backfill_for_type(str(request_id))

    assert response["status"] == "triggered"
    assert events == [
        f"attempt:{request_id}",
        "provider_call",
        "retry_persisted",
        f"attempt:{retry_request_id}",
        "provider_call",
    ]
    assert provider_calls[1]["start_time"] == end_time - timedelta(days=14)
    assert provider_calls[1]["end_time"] == end_time
    accepted.assert_called_once_with(db, retry_request_id)
    timeout.apply_async.assert_called_once_with(args=[str(retry_request_id)], countdown=300)


def test_fresh_start_does_not_resume_a_paused_garmin_session(db: Session) -> None:
    user = UserFactory()
    old_end = datetime(2026, 8, 10, tzinfo=timezone.utc)
    paused = historical_sync_service.create_or_resume(
        db,
        user.id,
        HistoricalSyncSessionCreate(
            provider=ProviderName.GARMIN,
            source_installation_id="garmin-user",
            request_id="old-run",
            idempotency_key="old-run",
            requested_from=old_end - timedelta(days=30),
            requested_to=old_end,
        ),
    )
    historical_sync_service.transition_session(db, paused.id, HistoricalSyncSessionState.PAUSED)

    fresh_end = old_end + timedelta(minutes=1)
    fresh = create_or_resume_cloud_session(
        db,
        user_id=user.id,
        provider_user_id="garmin-user",
        requested_to=fresh_end,
    )

    assert fresh.id != paused.id
    assert fresh.requested_to == fresh_end


def test_range_fallback_terminalizes_original_and_persists_exact_retry(db: Session) -> None:
    user = UserFactory()
    end_time = datetime(2026, 8, 10, tzinfo=timezone.utc)
    session = historical_sync_service.create_or_resume(
        db,
        user.id,
        HistoricalSyncSessionCreate(
            provider=ProviderName.GARMIN,
            source_installation_id="garmin-user",
            request_id="fallback-run",
            idempotency_key="fallback-run",
            requested_from=end_time - timedelta(days=30),
            requested_to=end_time,
        ),
    )
    original = create_window_request(
        db,
        session=session,
        provider_user_id="garmin-user",
        data_type="activities",
        requested_from=end_time - timedelta(days=30),
        requested_to=end_time,
        window_index=0,
    )

    retry = replace_rejected_range_with_retry(
        db,
        request=original,
        requested_from=end_time - timedelta(days=14),
        requested_to=end_time,
        window_index=0,
    )

    db.refresh(original)
    assert original.state == HistoricalProviderRequestState.FAILED.value
    assert original.error_code == "provider_range_rejected"
    assert retry.id != original.id
    assert retry.requested_from == end_time - timedelta(days=14)
    assert retry.requested_to == end_time
    active = historical_cloud_sync_service.requests.get_active(
        db,
        user_id=user.id,
        provider="garmin",
        provider_user_id="garmin-user",
        request_type="activities",
    )
    assert active is not None
    assert active.id == retry.id
