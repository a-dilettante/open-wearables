"""Focused durability tests for the cloud historical request/callback ledger."""

from datetime import datetime, timedelta, timezone
from typing import cast
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.orm import Session

from app.integrations.redis_client import get_redis_client
from app.models import HistoricalCallbackItem, HistoricalSyncSession
from app.schemas.enums import ProviderName
from app.schemas.historical_cloud_sync import (
    HistoricalCallbackDisposition,
    HistoricalCallbackDropReason,
    HistoricalCallbackItemDispositionUpdate,
    HistoricalCallbackReceiptCreate,
    HistoricalProviderCorrelationMode,
    HistoricalProviderRequestCreate,
    HistoricalProviderRequestState,
)
from app.schemas.historical_sync import HistoricalSyncSessionCreate
from app.services.historical_cloud_sync_service import (
    HistoricalCloudSyncConflictError,
    HistoricalCloudSyncNotFoundError,
    HistoricalCloudSyncTransitionError,
    historical_cloud_sync_service,
)
from app.services.historical_sync_service import historical_sync_service
from tests.factories import UserFactory

START = datetime(2026, 7, 11, tzinfo=timezone.utc)
END = datetime(2026, 8, 10, tzinfo=timezone.utc)
DEADLINE = END + timedelta(minutes=10)


def _user_id() -> UUID:
    return cast(UUID, UserFactory().id)


def _session(db: Session, user_id: UUID, *, key: str = "cloud-session") -> HistoricalSyncSession:
    return historical_sync_service.create_or_resume(
        db,
        user_id,
        HistoricalSyncSessionCreate(
            provider=ProviderName.GARMIN,
            source_installation_id="garmin-cloud",
            request_id=key,
            idempotency_key=key,
            requested_from=START,
            requested_to=END,
        ),
    )


def _request(session_id: UUID, **updates: object) -> HistoricalProviderRequestCreate:
    values: dict[str, object] = {
        "session_id": session_id,
        "provider": "garmin",
        "provider_user_id": "garmin-user-1",
        "request_type": "sleeps",
        "idempotency_key": "garmin-request-1",
        "correlation_mode": HistoricalProviderCorrelationMode.ACTIVE_REQUEST,
        "requested_from": START,
        "requested_to": END,
        "deadline_at": DEADLINE,
    }
    values.update(updates)
    return HistoricalProviderRequestCreate.model_validate(values)


def _callback(**updates: object) -> HistoricalCallbackReceiptCreate:
    values: dict[str, object] = {
        "provider": "garmin",
        "provider_user_id": "garmin-user-1",
        "request_type": "sleeps",
        "callback_identity": "sleeps-delivery-1",
        "raw_body": b'{"sleeps":[{"summaryId":"sleep-1"}]}',
        "payload": {"sleeps": [{"summaryId": "sleep-1"}]},
        "items": [
            {
                "original_index": 0,
                "provider_item_id": "sleep-1",
                "original_payload": {"summaryId": "sleep-1"},
            }
        ],
    }
    values.update(updates)
    return HistoricalCallbackReceiptCreate.model_validate(values)


def test_request_creation_is_idempotent_and_active_type_is_unique(db: Session) -> None:
    user_id = _user_id()
    session = _session(db, user_id)
    creator = _request(session.id)

    first = historical_cloud_sync_service.create_request(db, user_id, creator)
    replay = historical_cloud_sync_service.create_request(db, user_id, creator)

    assert replay.id == first.id
    with pytest.raises(HistoricalCloudSyncConflictError):
        historical_cloud_sync_service.create_request(
            db,
            user_id,
            _request(session.id, idempotency_key="another-request"),
        )

    historical_cloud_sync_service.transition_request(
        db, first.id, HistoricalProviderRequestState.FAILED, error_code="provider_rejected"
    )
    replacement = historical_cloud_sync_service.create_request(
        db,
        user_id,
        _request(session.id, idempotency_key="another-request"),
    )
    assert replacement.id != first.id


def test_provider_attempt_is_durable_before_acceptance(db: Session) -> None:
    user_id = _user_id()
    session = _session(db, user_id)
    request = historical_cloud_sync_service.create_request(db, user_id, _request(session.id))

    first = historical_cloud_sync_service.mark_provider_attempted(db, request.id)
    assert first.attempt_count == 1
    assert first.last_attempt_at is not None
    second = historical_cloud_sync_service.mark_provider_attempted(db, request.id)
    assert second.attempt_count == 2
    accepted = historical_cloud_sync_service.mark_provider_accepted(db, request.id)

    assert accepted.attempt_count == 2
    with pytest.raises(HistoricalCloudSyncTransitionError):
        historical_cloud_sync_service.mark_provider_attempted(db, request.id)


def test_callback_correlates_after_redis_flush_and_exact_replay_is_idempotent(
    db: Session,
) -> None:
    user_id = _user_id()
    session = _session(db, user_id)
    request = historical_cloud_sync_service.create_request(db, user_id, _request(session.id))
    historical_cloud_sync_service.mark_provider_accepted(db, request.id)
    get_redis_client().flushdb()

    first = historical_cloud_sync_service.record_callback(db, user_id, _callback())
    db.expire_all()
    replay = historical_cloud_sync_service.record_callback(db, user_id, _callback())

    assert first.replayed is False
    assert replay.replayed is True
    assert replay.receipt.id == first.receipt.id
    assert replay.receipt.provider_request_id == request.id
    with pytest.raises(HistoricalCloudSyncConflictError):
        historical_cloud_sync_service.record_callback(
            db,
            user_id,
            _callback(raw_body=b'{"sleeps":[{"summaryId":"changed"}]}'),
        )


def test_callback_identity_is_scoped_to_one_provider_request(db: Session) -> None:
    user_id = _user_id()
    first_session = _session(db, user_id)
    first_request = historical_cloud_sync_service.create_request(db, user_id, _request(first_session.id))
    historical_cloud_sync_service.mark_provider_accepted(db, first_request.id)
    first_receipt = historical_cloud_sync_service.record_callback(db, user_id, _callback()).receipt
    historical_cloud_sync_service.record_item_disposition(
        db,
        first_receipt.id,
        "sleeps:0",
        HistoricalCallbackItemDispositionUpdate(
            disposition=HistoricalCallbackDisposition.DROPPED,
            drop_reason=HistoricalCallbackDropReason.NOT_MATERIALIZED,
        ),
    )
    historical_cloud_sync_service.mark_callback_materialized(db, first_receipt.id)
    historical_cloud_sync_service.transition_request(db, first_request.id, HistoricalProviderRequestState.COMPLETED)

    second_request = historical_cloud_sync_service.create_request(
        db,
        user_id,
        _request(first_session.id, idempotency_key="garmin-request-2"),
    )
    historical_cloud_sync_service.mark_provider_accepted(db, second_request.id)
    second = historical_cloud_sync_service.record_callback(db, user_id, _callback())

    assert second.replayed is False
    assert second.receipt.id != first_receipt.id
    assert second.receipt.provider_request_id == second_request.id


def test_callback_claim_honors_retry_delay_and_recovers_expired_lease(db: Session) -> None:
    user_id = _user_id()
    session = _session(db, user_id)
    request = historical_cloud_sync_service.create_request(db, user_id, _request(session.id))
    historical_cloud_sync_service.mark_provider_accepted(db, request.id)
    receipt = historical_cloud_sync_service.record_callback(db, user_id, _callback()).receipt
    now = datetime.now(timezone.utc)
    stored = historical_cloud_sync_service.receipts.get(db, receipt.id, for_update=True)
    assert stored is not None
    stored.available_at = now + timedelta(minutes=1)
    db.commit()

    assert historical_cloud_sync_service.claim_callback(db, receipt.id, now=now) is None
    first_claim = historical_cloud_sync_service.claim_callback(
        db, receipt.id, now=now + timedelta(minutes=2), lease_seconds=30
    )
    assert first_claim is not None
    assert (
        historical_cloud_sync_service.claim_callback(db, receipt.id, now=now + timedelta(minutes=2, seconds=10)) is None
    )
    recovered = historical_cloud_sync_service.claim_callback(db, receipt.id, now=now + timedelta(minutes=3))
    assert recovered is not None
    assert recovered.attempt_count == 2


def test_provider_request_identity_correlation_is_exact(db: Session) -> None:
    user_id = _user_id()
    session = _session(db, user_id)
    request = historical_cloud_sync_service.create_request(
        db,
        user_id,
        _request(
            session.id,
            correlation_mode=HistoricalProviderCorrelationMode.PROVIDER_REQUEST_ID,
        ),
    )
    historical_cloud_sync_service.mark_provider_accepted(db, request.id, provider_request_id="provider-request-7")

    result = historical_cloud_sync_service.record_callback(
        db, user_id, _callback(provider_request_id="provider-request-7")
    )
    assert result.receipt.provider_request_id == request.id
    with pytest.raises(HistoricalCloudSyncNotFoundError):
        historical_cloud_sync_service.record_callback(
            db,
            user_id,
            _callback(callback_identity="other", provider_request_id="wrong-provider-request"),
        )


def test_original_indexes_and_canonical_or_dropped_dispositions_are_immutable(db: Session) -> None:
    user_id = _user_id()
    session = _session(db, user_id)
    request = historical_cloud_sync_service.create_request(db, user_id, _request(session.id))
    historical_cloud_sync_service.mark_provider_accepted(db, request.id)
    callback = _callback(
        items=[
            {"original_index": 0, "provider_item_id": "good", "original_payload": {"value": 1}},
            {"original_index": 2, "provider_item_id": "bad", "original_payload": {"value": "bad"}},
        ]
    )
    receipt = historical_cloud_sync_service.record_callback(db, user_id, callback).receipt

    items = (
        db.query(HistoricalCallbackItem)
        .filter(HistoricalCallbackItem.callback_receipt_id == receipt.id)
        .order_by(HistoricalCallbackItem.original_index)
        .all()
    )
    assert [(item.item_key, item.original_index) for item in items] == [("sleeps:0", 0), ("sleeps:2", 2)]

    canonical_id = uuid4()
    historical_cloud_sync_service.record_item_disposition(
        db,
        receipt.id,
        "sleeps:0",
        HistoricalCallbackItemDispositionUpdate(
            disposition=HistoricalCallbackDisposition.CANONICALIZED,
            canonical_sleep_ids=[canonical_id],
            normalized_values={"duration_seconds": 3600},
        ),
    )
    dropped_update = HistoricalCallbackItemDispositionUpdate(
        disposition=HistoricalCallbackDisposition.DROPPED,
        drop_reason=HistoricalCallbackDropReason.VALIDATION_ERROR,
        drop_detail="duration is invalid",
    )
    historical_cloud_sync_service.record_item_disposition(db, receipt.id, "sleeps:2", dropped_update)
    replay = historical_cloud_sync_service.record_item_disposition(db, receipt.id, "sleeps:2", dropped_update)
    assert replay.drop_reason == HistoricalCallbackDropReason.VALIDATION_ERROR.value

    with pytest.raises(HistoricalCloudSyncConflictError):
        historical_cloud_sync_service.record_item_disposition(
            db,
            receipt.id,
            "sleeps:2",
            HistoricalCallbackItemDispositionUpdate(
                disposition=HistoricalCallbackDisposition.DROPPED,
                drop_reason=HistoricalCallbackDropReason.UNSUPPORTED_TYPE,
            ),
        )

    historical_cloud_sync_service.mark_callback_materialized(db, receipt.id)
    completed = historical_cloud_sync_service.transition_request(
        db, request.id, HistoricalProviderRequestState.COMPLETED
    )
    assert completed.state == HistoricalProviderRequestState.COMPLETED.value


def test_callback_cannot_materialize_with_pending_items(db: Session) -> None:
    user_id = _user_id()
    session = _session(db, user_id)
    request = historical_cloud_sync_service.create_request(db, user_id, _request(session.id))
    historical_cloud_sync_service.mark_provider_accepted(db, request.id)
    receipt = historical_cloud_sync_service.record_callback(db, user_id, _callback()).receipt

    with pytest.raises(HistoricalCloudSyncTransitionError):
        historical_cloud_sync_service.mark_callback_materialized(db, receipt.id)
    with pytest.raises(HistoricalCloudSyncTransitionError):
        historical_cloud_sync_service.transition_request(db, request.id, HistoricalProviderRequestState.COMPLETED)


def test_materialization_updates_support_a_caller_owned_transaction(db: Session) -> None:
    user_id = _user_id()
    session = _session(db, user_id)
    request = historical_cloud_sync_service.create_request(db, user_id, _request(session.id))
    historical_cloud_sync_service.mark_provider_accepted(db, request.id)
    receipt = historical_cloud_sync_service.record_callback(db, user_id, _callback()).receipt

    historical_cloud_sync_service.record_item_disposition(
        db,
        receipt.id,
        "sleeps:0",
        HistoricalCallbackItemDispositionUpdate(
            disposition=HistoricalCallbackDisposition.DROPPED,
            drop_reason=HistoricalCallbackDropReason.NOT_MATERIALIZED,
        ),
        commit=False,
    )
    materialized = historical_cloud_sync_service.mark_callback_materialized(db, receipt.id, commit=False)

    assert materialized.state == "materialized"
    assert db.in_transaction()


def test_disposition_schema_rejects_unbounded_or_incoherent_outcomes() -> None:
    with pytest.raises(ValidationError):
        HistoricalCallbackItemDispositionUpdate.model_validate(
            {"disposition": "dropped", "drop_reason": "made_up_reason"}
        )
    with pytest.raises(ValidationError):
        HistoricalCallbackItemDispositionUpdate(disposition=HistoricalCallbackDisposition.CANONICALIZED)
    with pytest.raises(ValidationError):
        HistoricalCallbackReceiptCreate.model_validate(
            {
                **_callback().model_dump(),
                "items": [
                    {"original_index": 0, "original_payload": {}},
                    {"original_index": 0, "original_payload": {}},
                ],
            }
        )
