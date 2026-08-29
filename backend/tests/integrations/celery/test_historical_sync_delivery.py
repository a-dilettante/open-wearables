"""Mocked-network tests for OW's leased Circle delivery worker."""

from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
from pydantic import SecretStr

from app.integrations.celery.tasks import historical_sync_task
from app.utils.config_utils import EnvironmentType


class _SessionContext:
    def __init__(self) -> None:
        self.db = object()

    def __enter__(self) -> object:
        return self.db

    def __exit__(self, *_args: object) -> None:
        return None


def test_batch_delivery_uses_internal_secret_and_commits_only_after_valid_2xx(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delivery_id = uuid4()
    session_id = uuid4()
    batch_id = uuid4()
    delivery = SimpleNamespace(
        id=delivery_id,
        state="delivering",
        delivery_kind="batch_materialization",
        payload={"delivery_checksum": "a" * 64},
    )
    completed: list[dict[str, object]] = []
    monkeypatch.setattr(historical_sync_task.settings, "circle_api_base_url", "http://circle.test")
    monkeypatch.setattr(historical_sync_task.settings, "circle_internal_api_key", SecretStr("internal-test"))
    monkeypatch.setattr(historical_sync_task, "SessionLocal", _SessionContext)
    monkeypatch.setattr(
        historical_sync_task.historical_sync_service.outbox,
        "get_by_id",
        lambda _db, _id: delivery,
    )
    monkeypatch.setattr(
        historical_sync_task.historical_sync_service,
        "complete_materialization_delivery",
        lambda _db, _id, **kwargs: completed.append(kwargs),
    )
    monkeypatch.setattr(
        historical_sync_task.historical_sync_service.sessions,
        "get",
        lambda _db, _id: None,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-Internal-Secret"] == "internal-test"
        assert request.url.path == "/api/v1/internal/ow/historical-materializations"
        return httpx.Response(
            200,
            json={
                "sync_session_id": str(session_id),
                "batch_id": str(batch_id),
                "materialized_items": 1,
                "covered_from": "2026-08-09T00:00:00Z",
                "covered_through": "2026-08-10T00:00:00Z",
                "readiness_revision": 4,
                "replayed": False,
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    assert historical_sync_task._deliver_claimed_outbox(delivery_id, client=client) == "delivered"
    assert completed == [
        {
            "sync_session_id": session_id,
            "batch_id": batch_id,
            "materialized_items": 1,
            "covered_from": datetime(2026, 8, 9, tzinfo=timezone.utc),
            "covered_through": datetime(2026, 8, 10, tzinfo=timezone.utc),
        }
    ]


def test_retryable_http_failure_never_applies_circle_ack(monkeypatch: pytest.MonkeyPatch) -> None:
    delivery_id = uuid4()
    delivery = SimpleNamespace(
        id=delivery_id,
        state="delivering",
        delivery_kind="session_outcome",
        payload={"delivery_checksum": "b" * 64},
    )
    failed: list[dict[str, object]] = []
    monkeypatch.setattr(historical_sync_task.settings, "circle_api_base_url", "http://circle.test")
    monkeypatch.setattr(historical_sync_task.settings, "circle_internal_api_key", SecretStr("internal-test"))
    monkeypatch.setattr(historical_sync_task, "SessionLocal", _SessionContext)
    monkeypatch.setattr(
        historical_sync_task.historical_sync_service.outbox,
        "get_by_id",
        lambda _db, _id: delivery,
    )
    monkeypatch.setattr(
        historical_sync_task.historical_sync_service,
        "fail_materialization_delivery",
        lambda _db, _id, **kwargs: failed.append(kwargs),
    )
    client = httpx.Client(transport=httpx.MockTransport(lambda _request: httpx.Response(503)))
    assert historical_sync_task._deliver_claimed_outbox(delivery_id, client=client) == "retry_scheduled"
    assert failed == [{"error_code": "circle_http_503", "retryable": True}]


def test_plaintext_circle_delivery_is_rejected_outside_local_and_test(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(historical_sync_task.settings, "circle_api_base_url", "http://circle.internal")
    monkeypatch.setattr(historical_sync_task.settings, "circle_internal_api_key", SecretStr("internal-test"))
    monkeypatch.setattr(historical_sync_task.settings, "environment", EnvironmentType.PRODUCTION)
    with pytest.raises(RuntimeError, match="requires HTTPS"):
        historical_sync_task._circle_delivery_configuration()
