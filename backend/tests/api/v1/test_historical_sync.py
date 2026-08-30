"""API contract tests for durable SDK historical synchronization."""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.integrations.celery.core import create_celery
from app.models import UserConnection
from app.schemas.auth import ConnectionStatus
from app.schemas.historical_sync import APPLE_COACHING_V1_TYPE_MANIFEST
from app.schemas.webhooks import ConnectionTransport
from app.services.sdk_token_service import create_sdk_user_token
from tests.factories import UserFactory


@patch("app.api.routes.v1.historical_sync.Thread")
def test_sdk_session_and_batch_receipt_are_idempotent(thread_mock: MagicMock, client: TestClient, db: Session) -> None:
    user = UserFactory()
    token = create_sdk_user_token("app-1", str(user.id))
    headers = {"Authorization": f"Bearer {token}"}
    session_payload = {
        "provider": "google",
        "source_installation_id": "android-installation",
        "request_id": "request-1",
        "idempotency_key": "session-key",
        "requested_from": "2026-05-12T00:00:00Z",
        "requested_to": "2026-08-10T00:00:00Z",
        "discovered_items": 0,
    }

    created = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions", headers=headers, json=session_payload
    )
    replay = client.post(f"/api/v1/sdk/users/{user.id}/historical-sync-sessions", headers=headers, json=session_payload)
    assert created.status_code == 200
    assert replay.json()["id"] == created.json()["id"]

    session_id = created.json()["id"]
    batch_payload = {
        "idempotency_key": "batch-key",
        "ordinal": 0,
        "source_from": "2026-05-12T00:00:00Z",
        "source_to": "2026-08-10T00:00:00Z",
        "data": {},
    }
    first = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions/{session_id}/batches",
        headers=headers,
        json=batch_payload,
    )
    second = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions/{session_id}/batches",
        headers=headers,
        json=batch_payload,
    )
    assert first.status_code == 202
    assert second.json() == first.json()
    assert first.json()["task_id"].startswith("historical-batch-")
    assert thread_mock.return_value.start.call_count == 2

    ordinal_two = {
        **batch_payload,
        "idempotency_key": "batch-key-2",
        "ordinal": 2,
    }
    third = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions/{session_id}/batches",
        headers=headers,
        json=ordinal_two,
    )
    assert third.status_code == 202
    resume = client.get(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions/{session_id}/batches",
        headers=headers,
    )
    assert resume.status_code == 200
    assert [item["ordinal"] for item in resume.json()] == [0, 2]
    assert resume.json()[0] == {
        "id": first.json()["batch_id"],
        "session_id": session_id,
        "ordinal": 0,
        "idempotency_key": "batch-key",
        "payload_checksum": resume.json()[0]["payload_checksum"],
        "task_id": first.json()["task_id"],
        "receipt_session_revision": first.json()["session_revision"],
        "state": "accepted",
        "accepted_items": 0,
        "persisted_items": 0,
        "materialized_items": 0,
        "rejected_items": 0,
        "source_from": "2026-05-12T00:00:00Z",
        "source_to": "2026-08-10T00:00:00Z",
    }

    batch_payload["source_from"] = datetime(2026, 5, 13, tzinfo=timezone.utc).isoformat()
    conflict = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions/{session_id}/batches",
        headers=headers,
        json=batch_payload,
    )
    assert conflict.status_code == 409


def test_sdk_token_cannot_access_another_users_session(client: TestClient, db: Session) -> None:
    user = UserFactory()
    other = UserFactory()
    token = create_sdk_user_token("app-1", str(other.id))
    response = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "provider": "apple",
            "source_installation_id": "ios",
            "request_id": "request",
            "idempotency_key": "key",
            "requested_from": "2026-05-12T00:00:00Z",
            "requested_to": "2026-08-10T00:00:00Z",
            "scope_id": "apple_coaching_v1",
            "requested_type_manifest": list(APPLE_COACHING_V1_TYPE_MANIFEST),
            "sdk_version": "1.0.0",
            "platform_version": "ios-26.0",
        },
    )
    assert response.status_code == 403


@patch("app.services.user_connection_service.on_connection_created")
def test_apple_session_creates_connection_once_without_a_batch(
    connection_created: MagicMock,
    client: TestClient,
    db: Session,
) -> None:
    user = UserFactory()
    token = create_sdk_user_token("app-1", str(user.id))
    headers = {"Authorization": f"Bearer {token}"}
    payload = {
        "provider": "apple",
        "source_installation_id": "ios-installation",
        "request_id": "request-empty-history",
        "idempotency_key": "session-empty-history",
        "requested_from": "2026-08-03T00:00:00Z",
        "requested_to": "2026-08-10T00:00:00Z",
        "scope_id": "apple_coaching_v1",
        "requested_type_manifest": list(APPLE_COACHING_V1_TYPE_MANIFEST),
        "sdk_version": "0.15.0",
        "platform_version": "iOS 26.0",
    }

    first = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions",
        headers=headers,
        json=payload,
    )
    replay = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions",
        headers=headers,
        json=payload,
    )

    assert first.status_code == 200
    assert replay.status_code == 200
    connection = (
        db.query(UserConnection).filter(UserConnection.user_id == user.id, UserConnection.provider == "apple").one()
    )
    assert connection.status == ConnectionStatus.ACTIVE
    connection_created.assert_called_once_with(
        user_id=user.id,
        provider="apple",
        connection_id=connection.id,
        connected_at=connection.updated_at,
        transport=ConnectionTransport.SDK,
    )


@patch("app.services.user_connection_service.on_connection_created")
def test_apple_session_replay_reactivates_revoked_connection_once(
    connection_created: MagicMock,
    client: TestClient,
    db: Session,
) -> None:
    user = UserFactory()
    token = create_sdk_user_token("app-1", str(user.id))
    headers = {"Authorization": f"Bearer {token}"}
    payload = {
        "provider": "apple",
        "source_installation_id": "ios-installation",
        "request_id": "request-reactivate",
        "idempotency_key": "session-reactivate",
        "requested_from": "2026-08-03T00:00:00Z",
        "requested_to": "2026-08-10T00:00:00Z",
        "scope_id": "apple_coaching_v1",
        "requested_type_manifest": list(APPLE_COACHING_V1_TYPE_MANIFEST),
        "sdk_version": "0.15.0",
        "platform_version": "iOS 26.0",
    }
    created = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions",
        headers=headers,
        json=payload,
    )
    assert created.status_code == 200
    connection_created.reset_mock()
    connection = (
        db.query(UserConnection).filter(UserConnection.user_id == user.id, UserConnection.provider == "apple").one()
    )
    connection.status = ConnectionStatus.REVOKED
    db.commit()

    replay = client.post(
        f"/api/v1/sdk/users/{user.id}/historical-sync-sessions",
        headers=headers,
        json=payload,
    )

    assert replay.status_code == 200
    db.refresh(connection)
    assert connection.status == ConnectionStatus.ACTIVE
    connection_created.assert_called_once_with(
        user_id=user.id,
        provider="apple",
        connection_id=connection.id,
        connected_at=connection.updated_at,
        transport=ConnectionTransport.SDK,
    )


def test_durable_drainer_has_periodic_sweep_and_sdk_queue_route() -> None:
    celery_app = create_celery()
    task_name = "app.integrations.celery.tasks.historical_sync_task.drain_historical_sync_batches"

    assert celery_app.conf.task_routes[task_name] == {"queue": "sdk_sync"}
    assert celery_app.conf.beat_schedule["drain-durable-historical-sync"]["task"] == task_name
