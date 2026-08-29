"""Atomic worker-boundary tests for durable Garmin historical receipts."""

import base64
import hashlib
import json
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from typing import Never, cast
from uuid import UUID

import pytest
from sqlalchemy import delete
from sqlalchemy.orm import Session

from app.database import DbSession
from app.integrations.celery.tasks.garmin import historical_callback_task
from app.models import (
    HistoricalCallbackItem,
    HistoricalCallbackReceipt,
    HistoricalProviderRequest,
    HistoricalSyncBatch,
    HistoricalSyncOutbox,
    HistoricalSyncSession,
    User,
)
from app.schemas.enums import ProviderName
from app.schemas.historical_cloud_sync import (
    HistoricalCallbackItemCreate,
    HistoricalCallbackReceiptCreate,
    HistoricalCallbackReceiptProjection,
    HistoricalProviderCorrelationMode,
    HistoricalProviderRequestCreate,
)
from app.schemas.historical_sync import (
    HistoricalSyncMaterializationEnvelope,
    HistoricalSyncSessionCreate,
)
from app.services.historical_cloud_materialization_service import (
    GarminHistoricalImporter,
    HistoricalCloudMaterializationService,
)
from app.services.historical_cloud_sync_service import (
    HistoricalCloudSyncConflictError,
    historical_cloud_sync_service,
)
from app.services.historical_sync_service import historical_sync_service
from app.services.providers.materialization import (
    BatchMaterializationResult,
    IndexedProviderItem,
    ItemMaterializationResult,
    dropped_item,
)
from tests.factories import (
    DataSourceFactory,
    EventRecordFactory,
    UserFactory,
    WorkoutDetailsFactory,
)

START = datetime(2026, 7, 11, tzinfo=timezone.utc)
END = datetime(2026, 8, 10, tzinfo=timezone.utc)
RAW_BODY = b'{"activities":[{"activityId":"run-1"},{"activityId":"bad"}]}'


def _create_claimed_receipt(
    db: Session,
) -> tuple[User, UUID, HistoricalSyncSession, HistoricalCallbackReceiptProjection]:
    user = cast(User, UserFactory())
    user_id = user.id
    session = historical_sync_service.create_or_resume(
        db,
        user_id,
        HistoricalSyncSessionCreate(
            provider=ProviderName.GARMIN,
            source_installation_id="garmin-user-1",
            request_id="garmin-cloud-session",
            idempotency_key="garmin-cloud-session",
            requested_from=START,
            requested_to=END,
        ),
    )
    request = historical_cloud_sync_service.create_request(
        db,
        user_id,
        HistoricalProviderRequestCreate(
            session_id=session.id,
            provider="garmin",
            provider_user_id="garmin-user-1",
            request_type="activities",
            idempotency_key="garmin-activities-window",
            correlation_mode=HistoricalProviderCorrelationMode.ACTIVE_REQUEST,
            requested_from=START,
            requested_to=END,
            deadline_at=END + timedelta(minutes=5),
        ),
    )
    historical_cloud_sync_service.mark_provider_accepted(db, request.id)
    receipt = historical_cloud_sync_service.record_callback(
        db,
        user_id,
        HistoricalCallbackReceiptCreate(
            provider="garmin",
            provider_user_id="garmin-user-1",
            request_type="activities",
            callback_identity="garmin-callback-1",
            raw_body=RAW_BODY,
            payload={
                "activities": [{"activityId": "run-1"}, {"activityId": "bad"}],
                "__ow_ingress": {"raw_body_base64": base64.b64encode(RAW_BODY).decode("ascii")},
            },
            items=[
                HistoricalCallbackItemCreate(
                    original_index=2,
                    provider_item_id="run-1",
                    original_payload={"activityId": "run-1"},
                ),
                HistoricalCallbackItemCreate(
                    original_index=5,
                    provider_item_id="bad",
                    original_payload={"activityId": "bad"},
                ),
            ],
        ),
    ).receipt
    claimed = historical_cloud_sync_service.claim_callback(db, receipt.id)
    assert claimed is not None
    return user, user_id, session, receipt


def test_materialization_is_atomic_uses_local_envelope_keys_and_never_proves_coverage(db: Session) -> None:
    user, user_id, session, receipt = _create_claimed_receipt(db)
    data_source = DataSourceFactory(
        user=user,
        provider=ProviderName.GARMIN,
        source="garmin_connect_api",
        device_model="Forerunner",
    )
    workout = EventRecordFactory(
        data_source=data_source,
        category="workout",
        type="running",
        external_id="run-1",
        source_name="Forerunner",
        start_datetime=START + timedelta(days=10),
        end_datetime=START + timedelta(days=10, hours=1),
    )
    WorkoutDetailsFactory(event_record=workout, distance=10000, energy_burned=600)

    def importer(
        db_session: DbSession,
        imported_user_id: UUID,
        request_type: str,
        items: Sequence[IndexedProviderItem],
    ) -> BatchMaterializationResult:
        assert db_session is db
        assert imported_user_id == user_id
        assert request_type == "activities"
        assert [item.item_key for item in items] == ["workouts:2", "workouts:5"]
        return BatchMaterializationResult(
            items=(
                ItemMaterializationResult(
                    original_index=2,
                    item_key="workouts:2",
                    provider_item_id="run-1",
                    disposition="canonicalized",
                    canonical_workout_ids=(cast(UUID, workout.id),),
                    normalized_values={"workout": {"type": "running"}},
                ),
                dropped_item(items[1], "validation_error", "invalid activity"),
            )
        )

    service = HistoricalCloudMaterializationService()
    batch = service.materialize_claimed_receipt(db, receipt.id, importer)
    db.commit()
    db.refresh(session)
    db.refresh(batch)

    outbox = db.query(HistoricalSyncOutbox).filter_by(batch_id=batch.id).one()
    envelope = HistoricalSyncMaterializationEnvelope.model_validate(outbox.payload)
    ledger_items = historical_cloud_sync_service.items.list_for_receipt(db, receipt.id)

    assert batch.state == "persisted"
    assert batch.coverage_proven is False
    expected_payload_checksum = hashlib.sha256(
        json.dumps(
            {
                "ordinal": batch.ordinal,
                "source_from": batch.source_from.isoformat(),
                "source_to": batch.source_to.isoformat(),
                "data": envelope.data.model_dump(mode="json"),
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    assert receipt.payload_checksum == hashlib.sha256(RAW_BODY).hexdigest()
    assert batch.payload_checksum == expected_payload_checksum
    assert envelope.payload_checksum == expected_payload_checksum
    assert batch.payload_checksum != receipt.payload_checksum
    assert envelope.coverage_proven is False
    assert envelope.data.workouts == [{"activityId": "run-1"}, {"activityId": "bad"}]
    assert envelope.canonical.workouts[0].input_item_keys == ["workouts:0"]
    assert envelope.dropped_items[0].item_key == "workouts:1"
    assert [(item.item_key, item.disposition) for item in ledger_items] == [
        ("activities:2", "canonicalized"),
        ("activities:5", "dropped"),
    ]
    assert session.covered_from is None
    assert session.covered_through is None
    assert session.state != "complete"


def test_materialized_receipt_replay_returns_the_same_batch_without_reimport(db: Session) -> None:
    _, _, _, receipt = _create_claimed_receipt(db)

    def all_dropped(
        _db: DbSession,
        _user_id: UUID,
        _request_type: str,
        items: Sequence[IndexedProviderItem],
    ) -> BatchMaterializationResult:
        return BatchMaterializationResult(items=tuple(dropped_item(item, "not_materialized") for item in items))

    service = HistoricalCloudMaterializationService()
    first = service.materialize_claimed_receipt(db, receipt.id, all_dropped)
    db.commit()

    replay_claim = historical_cloud_sync_service.claim_callback(db, receipt.id)
    assert replay_claim is not None
    assert replay_claim.state == "materialized"

    def must_not_run(
        _db: DbSession,
        _user_id: UUID,
        _request_type: str,
        _items: Sequence[IndexedProviderItem],
    ) -> Never:
        raise AssertionError("committed callback replay invoked the importer")

    replay = service.materialize_claimed_receipt(db, receipt.id, must_not_run)
    assert replay.id == first.id
    assert db.query(HistoricalSyncOutbox).filter_by(batch_id=first.id).count() == 1


def test_items_outside_the_durable_request_window_are_not_imported(db: Session) -> None:
    user = cast(User, UserFactory())
    session = historical_sync_service.create_or_resume(
        db,
        user.id,
        HistoricalSyncSessionCreate(
            provider=ProviderName.GARMIN,
            source_installation_id="garmin-user-window",
            request_id="garmin-window-session",
            idempotency_key="garmin-window-session",
            requested_from=START,
            requested_to=END,
        ),
    )
    request = historical_cloud_sync_service.create_request(
        db,
        user.id,
        HistoricalProviderRequestCreate(
            session_id=session.id,
            provider="garmin",
            provider_user_id="garmin-user-window",
            request_type="activityDetails",
            idempotency_key="garmin-window-request",
            correlation_mode=HistoricalProviderCorrelationMode.ACTIVE_REQUEST,
            requested_from=START,
            requested_to=END,
            deadline_at=END + timedelta(minutes=5),
        ),
    )
    historical_cloud_sync_service.mark_provider_accepted(db, request.id)
    payloads = [
        {
            "summary": {
                "activityId": "outside",
                "startTimeInSeconds": int((START - timedelta(seconds=1)).timestamp()),
            }
        },
        {
            "summary": {
                "activityId": "inside",
                "startTimeInSeconds": int((START + timedelta(days=1)).timestamp()),
            }
        },
    ]
    raw_body = json.dumps({"activityDetails": payloads}, separators=(",", ":")).encode()
    receipt = historical_cloud_sync_service.record_callback(
        db,
        user.id,
        HistoricalCallbackReceiptCreate(
            provider="garmin",
            provider_user_id="garmin-user-window",
            request_type="activityDetails",
            callback_identity="garmin-window-callback",
            raw_body=raw_body,
            payload={
                "activityDetails": payloads,
                "__ow_ingress": {"raw_body_base64": base64.b64encode(raw_body).decode("ascii")},
            },
            items=[
                HistoricalCallbackItemCreate(
                    original_index=index,
                    provider_item_id=cast(str, cast(dict[str, object], payload["summary"])["activityId"]),
                    original_payload=payload,
                )
                for index, payload in enumerate(payloads)
            ],
        ),
    ).receipt
    assert historical_cloud_sync_service.claim_callback(db, receipt.id) is not None

    def importer(
        _db: DbSession,
        _user_id: UUID,
        _request_type: str,
        items: Sequence[IndexedProviderItem],
    ) -> BatchMaterializationResult:
        assert [item.provider_item_id for item in items] == ["inside"]
        return BatchMaterializationResult(items=(dropped_item(items[0], "not_materialized"),))

    batch = HistoricalCloudMaterializationService().materialize_claimed_receipt(db, receipt.id, importer)
    db.commit()
    ledger_items = historical_cloud_sync_service.items.list_for_receipt(db, receipt.id)
    envelope = HistoricalSyncMaterializationEnvelope.model_validate(
        db.query(HistoricalSyncOutbox).filter_by(batch_id=batch.id).one().payload
    )

    assert [item.drop_reason for item in ledger_items] == ["outside_window", "not_materialized"]
    assert [item.item_key for item in envelope.dropped_items] == ["workouts:0", "workouts:1"]


def test_exact_raw_bytes_are_required_before_import_or_batch_creation(db: Session) -> None:
    _, _, session, receipt = _create_claimed_receipt(db)
    stored = historical_cloud_sync_service.receipts.get(db, receipt.id, for_update=True)
    assert stored is not None
    stored.payload = {
        **stored.payload,
        "__ow_ingress": {"raw_body_base64": base64.b64encode(b"changed").decode("ascii")},
    }
    db.commit()
    called = False

    def importer(
        _db: DbSession,
        _user_id: UUID,
        _request_type: str,
        _items: Sequence[IndexedProviderItem],
    ) -> BatchMaterializationResult:
        nonlocal called
        called = True
        return BatchMaterializationResult()

    with pytest.raises(HistoricalCloudSyncConflictError, match="raw provider bytes conflict"):
        HistoricalCloudMaterializationService().materialize_claimed_receipt(
            db, receipt.id, cast(GarminHistoricalImporter, importer)
        )
    db.rollback()

    assert called is False
    assert historical_sync_service.batches.list_for_session(db, session.id) == []
    assert db.query(HistoricalSyncOutbox).filter_by(session_id=session.id).count() == 0


def test_account_deletion_after_claim_cascades_and_is_a_clean_worker_result(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    user, _, session, receipt = _create_claimed_receipt(db)
    session_id = session.id
    stored = historical_cloud_sync_service.receipts.get(db, receipt.id, for_update=True)
    assert stored is not None
    stored.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    db.commit()
    original_materialize = historical_callback_task.historical_cloud_materialization_service.materialize_claimed_receipt

    class SessionContext:
        def __enter__(self) -> Session:
            return db

        def __exit__(self, *_args: object) -> None:
            return None

    def delete_account_then_materialize(
        db_session: DbSession,
        receipt_id: UUID,
        importer: GarminHistoricalImporter,
    ) -> HistoricalSyncBatch:
        db_session.execute(delete(User).where(User.id == user.id))
        db_session.commit()
        return original_materialize(db_session, receipt_id, importer)

    monkeypatch.setattr(historical_callback_task, "SessionLocal", SessionContext)
    monkeypatch.setattr(
        historical_callback_task.historical_cloud_materialization_service,
        "materialize_claimed_receipt",
        delete_account_then_materialize,
    )

    result = historical_callback_task.process_historical_callback_receipt.run(str(receipt.id))

    assert result == {"status": "account_deleted", "receipt_id": str(receipt.id)}
    assert db.get(HistoricalSyncSession, session_id) is None
    assert db.query(HistoricalProviderRequest).filter_by(session_id=session_id).count() == 0
    assert db.query(HistoricalCallbackReceipt).filter_by(id=receipt.id).count() == 0
    assert db.query(HistoricalCallbackItem).filter_by(callback_receipt_id=receipt.id).count() == 0
