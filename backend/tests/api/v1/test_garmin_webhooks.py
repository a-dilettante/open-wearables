"""Tests for Garmin webhook HTTP contract layer.

The /api/v1/providers/garmin/webhooks endpoint immediately returns
{"status": "accepted"} and enqueues all processing to the process_push
Celery task. Processing logic is tested in tests/tasks/test_garmin_webhook_task.py.
"""

import base64
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.services.historical_cloud_sync_service import (
    HistoricalCloudSyncConflictError,
    HistoricalCloudSyncNotFoundError,
)

PUSH_ENDPOINT = "/api/v1/providers/garmin/webhooks"
LEGACY_PUSH_ENDPOINT = "/api/v1/garmin/webhooks/push"
LEGACY_PING_ENDPOINT = "/api/v1/garmin/webhooks/ping"
WEBHOOK_HANDLER = "app.services.providers.garmin.webhook_handler"
PROCESS_PUSH_TASK = "app.integrations.celery.tasks.webhook_push_task.process_webhook_push"
PROCESS_HISTORICAL_RECEIPT_TASK = (
    "app.integrations.celery.tasks.garmin.historical_callback_task.process_historical_callback_receipt"
)


class TestGarminWebhookAuth:
    """Authentication checks for the webhook endpoint."""

    def test_missing_client_id_returns_401(self, client: TestClient, db: Session) -> None:
        """Requests without garmin-client-id header must be rejected."""
        response = client.post(PUSH_ENDPOINT, json={"activities": []})
        assert response.status_code == 401

    def test_valid_client_id_returns_accepted(
        self,
        client: TestClient,
        db: Session,
        mock_external_apis: dict[str, MagicMock],
    ) -> None:
        """Valid request returns 200 with {"status": "accepted"} immediately."""
        headers = {"garmin-client-id": "test-client-id"}
        response = client.post(PUSH_ENDPOINT, headers=headers, json={"activities": []})

        assert response.status_code == 200
        assert response.json() == {"status": "accepted"}

    def test_invalid_json_returns_400(self, client: TestClient, db: Session) -> None:
        """Malformed JSON body returns 400."""
        response = client.post(
            PUSH_ENDPOINT,
            content=b"not json",
            headers={"garmin-client-id": "test-client-id", "Content-Type": "application/json"},
        )
        assert response.status_code == 400


class TestGarminWebhookTaskEnqueue:
    """Verify that dispatch() enqueues the process_push Celery task."""

    def test_enqueues_process_push_task(
        self,
        client: TestClient,
        db: Session,
    ) -> None:
        """POST enqueues process_push with the raw payload."""
        payload = {
            "activities": [
                {
                    "userId": "garmin_user_123",
                    "activityId": 12345,
                    "activityType": "RUNNING",
                    "startTimeInSeconds": 1763597760,
                    "durationInSeconds": 3600,
                },
            ],
        }
        headers = {"garmin-client-id": "test-client-id"}

        with patch(f"{WEBHOOK_HANDLER}.celery_app") as mock_celery:
            mock_celery.send_task.return_value = MagicMock(id="test-task-id")
            response = client.post(PUSH_ENDPOINT, headers=headers, json=payload)

        assert response.status_code == 200
        assert response.json() == {"status": "accepted"}
        mock_celery.send_task.assert_called_once()
        task_name, _ = mock_celery.send_task.call_args[0][0], mock_celery.send_task.call_args
        assert task_name == PROCESS_PUSH_TASK

    def test_enqueues_task_with_correct_payload(
        self,
        client: TestClient,
        db: Session,
    ) -> None:
        """The payload passed to send_task matches the incoming webhook body."""
        payload = {"hrv": [{"userId": "u1", "summaryId": "s1"}]}
        headers = {"garmin-client-id": "test-client-id"}

        with patch(f"{WEBHOOK_HANDLER}.celery_app") as mock_celery:
            mock_celery.send_task.return_value = MagicMock(id="task-xyz")
            client.post(PUSH_ENDPOINT, headers=headers, json=payload)

        # send_task(_PROCESS_PUSH_TASK, args=["garmin", payload, trace_id])
        sent_args = mock_celery.send_task.call_args[1]["args"]
        assert sent_args[0] == "garmin"
        assert sent_args[1] == payload


class TestGarminHistoricalWebhookIngress:
    """Historical callbacks become durable before either worker path is scheduled."""

    def test_correlates_durably_and_preserves_raw_body_and_original_indexes(
        self,
        client: TestClient,
        db: Session,
    ) -> None:
        user_id = uuid4()
        receipt_id = uuid4()
        raw_body = (
            b'{ "hrv" : ['
            b'{"userId":"historical","summaryId":"first","value":1},'
            b'{"userId":"live","summaryId":"second","value":2},'
            b'{"userId":"historical","summaryId":"third","value":3}'
            b'] }'
        )

        def connections(
            _db: Session,
            _provider: str,
            provider_user_id: str,
        ) -> list[SimpleNamespace]:
            return [SimpleNamespace(user_id=user_id)] if provider_user_id == "historical" else []

        with (
            patch(f"{WEBHOOK_HANDLER}.celery_app") as mock_celery,
            patch(
                f"{WEBHOOK_HANDLER}.UserConnectionRepository.get_all_by_provider_user_id",
                side_effect=connections,
            ),
            patch(f"{WEBHOOK_HANDLER}.historical_cloud_sync_service.record_callback") as record_callback,
        ):
            mock_celery.send_task.return_value.id = "task-id"
            record_callback.return_value = SimpleNamespace(
                receipt=SimpleNamespace(id=receipt_id),
                replayed=False,
            )
            response = client.post(
                PUSH_ENDPOINT,
                content=raw_body,
                headers={"garmin-client-id": "test-client-id", "content-type": "application/json"},
            )

        assert response.status_code == 200
        callback = record_callback.call_args.args[2]
        assert callback.raw_body == raw_body
        assert callback.payload["__ow_ingress"]["raw_body_base64"] == base64.b64encode(raw_body).decode("ascii")
        assert [item.original_index for item in callback.items] == [0, 2]
        assert [item.provider_item_id for item in callback.items] == ["first", "third"]
        assert mock_celery.send_task.call_count == 2
        historical_call, live_call = mock_celery.send_task.call_args_list
        assert historical_call.args[0] == PROCESS_HISTORICAL_RECEIPT_TASK
        assert historical_call.kwargs == {"args": [str(receipt_id)], "queue": "garmin_sync"}
        assert live_call.args[0] == PROCESS_PUSH_TASK
        assert live_call.kwargs["args"][1] == {
            "hrv": [{"userId": "live", "summaryId": "second", "value": 2}]
        }

    def test_no_active_ledger_request_remains_an_ordinary_live_delivery(
        self,
        client: TestClient,
        db: Session,
    ) -> None:
        payload = {"sleeps": [{"userId": "garmin-user", "summaryId": "sleep-1"}]}
        with (
            patch(f"{WEBHOOK_HANDLER}.celery_app") as mock_celery,
            patch(
                f"{WEBHOOK_HANDLER}.UserConnectionRepository.get_all_by_provider_user_id",
                return_value=[SimpleNamespace(user_id=uuid4())],
            ),
            patch(
                f"{WEBHOOK_HANDLER}.historical_cloud_sync_service.record_callback",
                side_effect=HistoricalCloudSyncNotFoundError("no active request"),
            ),
        ):
            mock_celery.send_task.return_value.id = "task-id"
            response = client.post(
                PUSH_ENDPOINT,
                headers={"garmin-client-id": "test-client-id"},
                json=payload,
            )

        assert response.status_code == 200
        mock_celery.send_task.assert_called_once()
        assert mock_celery.send_task.call_args.args[0] == PROCESS_PUSH_TASK
        assert mock_celery.send_task.call_args.kwargs["args"][1] == payload

    def test_replay_conflict_is_rejected_before_any_worker_is_scheduled(
        self,
        client: TestClient,
        db: Session,
    ) -> None:
        with (
            patch(f"{WEBHOOK_HANDLER}.celery_app") as mock_celery,
            patch(
                f"{WEBHOOK_HANDLER}.UserConnectionRepository.get_all_by_provider_user_id",
                return_value=[SimpleNamespace(user_id=uuid4())],
            ),
            patch(
                f"{WEBHOOK_HANDLER}.historical_cloud_sync_service.record_callback",
                side_effect=HistoricalCloudSyncConflictError(
                    "Callback identity was replayed with different bytes"
                ),
            ),
        ):
            response = client.post(
                PUSH_ENDPOINT,
                headers={"garmin-client-id": "test-client-id"},
                json={"hrv": [{"userId": "garmin-user", "summaryId": "same-id", "value": 2}]},
            )

        assert response.status_code == 409
        mock_celery.send_task.assert_not_called()


class TestGarminWebhookRouting:
    """Routing and method checks for the unified provider webhook router."""

    def test_get_challenge_returns_501(self, client: TestClient, db: Session) -> None:
        """Garmin does not support GET subscription challenges — expect 501."""
        response = client.get(PUSH_ENDPOINT)
        assert response.status_code == 501

    def test_unknown_provider_returns_404(self, client: TestClient, db: Session) -> None:
        """Unknown provider names return 404."""
        response = client.post(
            "/api/v1/providers/unknown_provider/webhooks",
            headers={"garmin-client-id": "x"},
            json={},
        )
        assert response.status_code == 404


class TestGarminDeprecatedRoutes:
    """Legacy /garmin/webhooks/* routes must still return {"status": "accepted"}."""

    def test_legacy_push_route_returns_accepted(
        self,
        client: TestClient,
        db: Session,
        mock_external_apis: dict[str, MagicMock],
    ) -> None:
        """Deprecated /api/v1/garmin/webhooks/push delegates to the same handler."""
        headers = {"garmin-client-id": "test-client-id"}
        response = client.post(LEGACY_PUSH_ENDPOINT, headers=headers, json={"activities": []})

        assert response.status_code == 200
        assert response.json() == {"status": "accepted"}

    def test_legacy_ping_route_returns_accepted(
        self,
        client: TestClient,
        db: Session,
        mock_external_apis: dict[str, MagicMock],
    ) -> None:
        """Deprecated /api/v1/garmin/webhooks/ping also delegates to the handler."""
        headers = {"garmin-client-id": "test-client-id"}
        response = client.post(LEGACY_PING_ENDPOINT, headers=headers, json={"activities": []})

        assert response.status_code == 200
        assert response.json() == {"status": "accepted"}
