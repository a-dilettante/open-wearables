"""Focused durability tests for provider-resource invalidation delivery."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch
from uuid import uuid4

import httpx
import pytest
from sqlalchemy.orm import Session
from svix.api.errors.http_error import HttpError

from app.integrations.celery.tasks import drain_wellness_source_invalidation_outbox
from app.integrations.celery.tasks.wellness_source_invalidation_delivery_task import (
    _deliver_claimed_invalidation,
)
from app.models import (
    WellnessSourceInvalidationOutbox,
    WellnessSourceInvalidationReceipt,
)
from app.schemas.enums import ProviderName
from app.services.outgoing_webhooks import svix as svix_service
from app.services.wellness_source_invalidation_delivery_service import (
    WellnessSourceInvalidationDeliveryService,
)
from app.services.wellness_source_invalidation_service import (
    WellnessSourceInvalidationService,
)
from tests.factories import UserFactory

_TASK_NAME = (
    "app.integrations.celery.tasks.wellness_source_invalidation_delivery_task.drain_wellness_source_invalidation_outbox"
)


def _delivery(
    db: Session,
    *,
    event_type: str | None = "series.resting_heart_rate.created",
    resolution_error: str | None = None,
    attempt_count: int = 0,
) -> WellnessSourceInvalidationOutbox:
    now = datetime(2026, 8, 30, 12, tzinfo=timezone.utc)
    user = UserFactory()
    receipt = WellnessSourceInvalidationReceipt(
        id=uuid4(),
        user_id=user.id,
        provider=ProviderName.WHOOP,
        resource_type="recovery",
        provider_resource_id="cycle-42",
        invalidated_at=now,
        affected_start=None,
        affected_end=None,
        deleted_event_records=0,
        deleted_data_points=0,
        deleted_health_scores=0,
        revision=1,
    )
    db.add(receipt)
    db.flush()
    data = {
        "change_kind": "invalidated",
        "user_id": str(user.id),
        "provider": "whoop",
        "series_type": "resting_heart_rate",
        "invalidation": {
            "schema_version": 1,
            "receipt_id": str(receipt.id),
            "revision": 1,
            "resource_type": "recovery",
            "provider_resource_id": "cycle-42",
            "invalidated_at": now.isoformat(),
            "affected_start": None,
            "affected_end": None,
            "deleted": {"event_records": 0, "data_points": 0, "health_scores": 0},
        },
    }
    row = WellnessSourceInvalidationOutbox(
        id=uuid4(),
        receipt_id=receipt.id,
        revision=1,
        event_type=event_type,
        target_discriminator=(
            "series:resting_heart_rate:series.resting_heart_rate.created"
            if event_type is not None
            else "unresolved:resource"
        ),
        delivery_idempotency_key=f"wellness-invalidation.{receipt.id}.1.abc123",
        destination_application_id=None,
        payload={"type": event_type, "data": data} if event_type is not None else {"data": data},
        state="pending",
        attempt_count=attempt_count,
        available_at=now,
        lease_expires_at=None,
        lease_token=None,
        delivered_at=None,
        error_code=None,
        resolution_error=resolution_error,
    )
    db.add(row)
    db.flush()
    return row


def test_task_is_registered_from_tasks_package() -> None:
    assert drain_wellness_source_invalidation_outbox.name == _TASK_NAME


def test_unresolved_target_is_persisted_but_never_claimed(db: Session) -> None:
    row = _delivery(
        db,
        event_type=None,
        resolution_error="unsupported_resource_type",
    )

    claims = WellnessSourceInvalidationDeliveryService().claim_available(
        db,
        destination_application_id="app_circle",
        now=row.available_at,
    )

    assert claims == []
    db.refresh(row)
    assert row.state == "pending"
    assert row.resolution_error == "unsupported_resource_type"
    assert row.destination_application_id is None


def test_unset_destination_leaves_due_delivery_pending(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = _delivery(db)
    db.commit()
    monkeypatch.setattr(
        "app.integrations.celery.tasks.wellness_source_invalidation_delivery_task."
        "settings.wellness_source_invalidation_svix_application_id",
        None,
    )
    with patch(
        "app.integrations.celery.tasks.wellness_source_invalidation_delivery_task.svix_service.is_enabled",
        return_value=True,
    ):
        result = drain_wellness_source_invalidation_outbox.run(limit=10)

    db.refresh(row)
    assert result == {"claimed": 0, "delivered": 0, "retry_scheduled": 0}
    assert row.state == "pending"
    assert row.destination_application_id is None


def test_connect_error_stays_pending_then_retry_delivers_same_event_id(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 8, 30, 12, tzinfo=timezone.utc)
    row = _delivery(db)
    service = WellnessSourceInvalidationDeliveryService()
    first = service.claim_available(
        db,
        destination_application_id="app_circle",
        now=now,
    )[0]
    fake_client = MagicMock()
    fake_client.message.create.side_effect = httpx.ConnectError("svix unavailable")
    monkeypatch.setattr(svix_service, "_client", fake_client)
    monkeypatch.setattr(
        "app.integrations.celery.tasks.wellness_source_invalidation_delivery_task."
        "settings.wellness_source_invalidation_svix_application_id",
        "app_circle",
    )

    first_outcome = _deliver_claimed_invalidation(first, db_session=db)
    first_event_id = fake_client.message.create.call_args.args[1].event_id

    db.refresh(row)
    assert first_outcome == "retry_scheduled"
    assert row.state == "pending"
    assert row.error_code == "svix_delivery_exception"

    fake_client.message.create.side_effect = None
    fake_client.message.create.return_value = MagicMock(id="msg_accepted")
    second = service.claim_available(
        db,
        destination_application_id="different_app_must_not_rebind",
        now=now + timedelta(seconds=31),
    )[0]
    second_outcome = _deliver_claimed_invalidation(second, db_session=db)
    second_event_id = fake_client.message.create.call_args.args[1].event_id

    db.refresh(row)
    assert second_outcome == "delivered"
    assert row.state == "delivered"
    assert row.destination_application_id == "app_circle"
    assert first_event_id == second_event_id == row.delivery_idempotency_key


def test_broker_wake_loss_keeps_transactional_rows_for_later_drain(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    user = UserFactory()
    service = WellnessSourceInvalidationService()
    with patch(
        "app.services.wellness_source_invalidation_service.wake_wellness_source_invalidation_delivery",
        return_value=False,
    ):
        result = service.invalidate(
            db,
            user_id=user.id,
            provider=ProviderName.OURA,
            resource_type="daily_spo2",
            provider_resource_id="spo2-deleted-before-broker-outage",
        )

    rows = db.query(WellnessSourceInvalidationOutbox).filter_by(receipt_id=result.receipt.receipt_id).all()
    assert len(rows) == 4
    assert {row.state for row in rows} == {"pending"}

    fake_client = MagicMock()
    fake_client.message.create.return_value = MagicMock(id="accepted")
    monkeypatch.setattr(svix_service, "_client", fake_client)
    monkeypatch.setattr(
        "app.integrations.celery.tasks.wellness_source_invalidation_delivery_task."
        "settings.wellness_source_invalidation_svix_application_id",
        "app_circle",
    )
    delivery_service = WellnessSourceInvalidationDeliveryService()
    claims = delivery_service.claim_available(
        db,
        destination_application_id="app_circle",
        limit=10,
        now=datetime.now(timezone.utc) + timedelta(seconds=1),
    )
    outcomes = [_deliver_claimed_invalidation(claim, db_session=db) for claim in claims]

    db.expire_all()
    rows = db.query(WellnessSourceInvalidationOutbox).filter_by(receipt_id=result.receipt.receipt_id).all()
    assert len(claims) == 4
    assert outcomes == ["delivered"] * 4
    assert {row.state for row in rows} == {"delivered"}


def test_svix_409_is_idempotent_success(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_client = MagicMock()
    fake_client.message.create.side_effect = HttpError("conflict", "duplicate", 409)
    monkeypatch.setattr(svix_service, "_client", fake_client)

    delivered = svix_service.send_durable(
        "sleep.created",
        "app_circle",
        {"type": "sleep.created", "data": {}},
        idempotency_key="wellness-invalidation.receipt.1.target",
    )

    assert delivered is True


def test_stale_failure_is_fenced_but_earlier_success_wins(db: Session) -> None:
    first_at = datetime(2026, 8, 30, 12, tzinfo=timezone.utc)
    row = _delivery(db)
    service = WellnessSourceInvalidationDeliveryService()
    first = service.claim_available(
        db,
        destination_application_id="app_circle",
        now=first_at,
        lease_seconds=30,
    )[0]
    second = service.claim_available(
        db,
        destination_application_id="app_circle",
        now=first_at + timedelta(seconds=31),
    )[0]

    assert (
        service.retry(
            db,
            delivery_id=row.id,
            lease_token=first.lease_token,
            error_code="stale_failure",
            now=first_at + timedelta(seconds=31),
        )
        == "stale"
    )
    assert (
        service.complete(
            db,
            delivery_id=row.id,
            lease_token=first.lease_token,
            claimed_attempt_count=first.attempt_count,
            delivered_at=first_at + timedelta(seconds=32),
        )
        == "delivered"
    )
    db.refresh(row)
    assert second.attempt_count == 2
    assert row.state == "delivered"


def test_high_attempt_retry_uses_capped_backoff(db: Session) -> None:
    now = datetime(2026, 8, 30, 12, tzinfo=timezone.utc)
    row = _delivery(db, attempt_count=100_000)
    service = WellnessSourceInvalidationDeliveryService()
    claim = service.claim_available(
        db,
        destination_application_id="app_circle",
        now=now,
    )[0]

    assert (
        service.retry(
            db,
            delivery_id=row.id,
            lease_token=claim.lease_token,
            error_code="long_outage",
            now=now,
        )
        == "retry_scheduled"
    )
    db.refresh(row)
    assert row.available_at == now + timedelta(hours=1)
