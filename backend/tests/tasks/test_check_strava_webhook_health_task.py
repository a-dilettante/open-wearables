"""
Tests for the periodic Strava webhook health-check task.

Covers:
- Skip paths (Strava not configured, API_BASE_URL missing)
- Healthy subscription (callback URL matches) — regression for the
  AttributeError raised when the task treated the Pydantic
  StravaWebhookSubscription response as a dict (`.get(...)`)
- Repair paths (subscription missing or drifted to a stale URL)
- Retry on unexpected error
"""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from celery.exceptions import Retry

from app.integrations.celery.tasks.check_strava_webhook_health_task import (
    check_strava_webhook_health,
)
from app.schemas.responses.incoming_webhooks import StravaWebhookSubscription

MODULE = "app.integrations.celery.tasks.check_strava_webhook_health_task"

_EXPECTED_URL = "https://example.com/api/v1/strava/webhooks"


def _settings(
    *,
    strava_client_id: str | None = "73814",
    strava_client_secret: str | None = "secret",
    api_base_url: str = "https://example.com",
) -> SimpleNamespace:
    """Build a minimal settings stub for the task."""
    return SimpleNamespace(
        strava_client_id=strava_client_id,
        strava_client_secret=strava_client_secret,
        api_base_url=api_base_url,
    )


def _subscription(callback_url: str, sub_id: int = 999) -> StravaWebhookSubscription:
    """Build a StravaWebhookSubscription as returned by list_subscriptions()."""
    return StravaWebhookSubscription(
        id=sub_id,
        application_id=73814,
        callback_url=callback_url,
        created_at="2026-06-19T00:00:00Z",
        updated_at="2026-06-19T00:00:00Z",
        resource_state=2,
    )


@pytest.fixture
def mock_service() -> MagicMock:
    """Patch the module-level strava_webhook_service with async mocks."""
    service = MagicMock()
    service.list_subscriptions = AsyncMock()
    service.register_subscriptions = AsyncMock()
    with patch(f"{MODULE}.strava_webhook_service", service):
        yield service


class TestSkipPaths:
    def test_skipped_when_strava_not_configured(self, mock_service: MagicMock) -> None:
        with patch(f"{MODULE}.settings", _settings(strava_client_id=None)):
            result = check_strava_webhook_health.run()

        assert result == {"status": "skipped", "reason": "strava_not_configured"}
        mock_service.list_subscriptions.assert_not_called()

    def test_skipped_when_api_base_url_missing(self, mock_service: MagicMock) -> None:
        with patch(f"{MODULE}.settings", _settings(api_base_url="")):
            result = check_strava_webhook_health.run()

        assert result == {"status": "skipped", "reason": "api_base_url_missing"}
        mock_service.list_subscriptions.assert_not_called()


class TestHealthy:
    def test_healthy_when_subscription_matches(self, mock_service: MagicMock) -> None:
        """Regression: subscription is a Pydantic model, not a dict.

        Previously the task called subs[0].get("callback_url"), raising
        AttributeError on the StravaWebhookSubscription model.
        """
        mock_service.list_subscriptions.return_value = [_subscription(_EXPECTED_URL, sub_id=42)]

        with patch(f"{MODULE}.settings", _settings()):
            result = check_strava_webhook_health.run()

        assert result == {"status": "healthy", "subscription_id": 42}
        mock_service.register_subscriptions.assert_not_called()


class TestRepair:
    def test_repairs_when_subscription_missing(self, mock_service: MagicMock) -> None:
        mock_service.list_subscriptions.return_value = []
        mock_service.register_subscriptions.return_value = [{"status": "created"}]

        with patch(f"{MODULE}.settings", _settings()):
            result = check_strava_webhook_health.run()

        assert result["status"] == "repaired"
        assert result["reason"] == "missing"
        mock_service.register_subscriptions.assert_awaited_once_with(_EXPECTED_URL)

    def test_repairs_when_callback_url_drifted(self, mock_service: MagicMock) -> None:
        mock_service.list_subscriptions.return_value = [
            _subscription("https://stale.example.com/api/v1/strava/webhooks")
        ]
        mock_service.register_subscriptions.return_value = [{"status": "created"}]

        with patch(f"{MODULE}.settings", _settings()):
            result = check_strava_webhook_health.run()

        assert result["status"] == "repaired"
        assert result["reason"] == "drifted"
        mock_service.register_subscriptions.assert_awaited_once_with(_EXPECTED_URL)


class TestRetry:
    def test_retries_on_unexpected_error(self, mock_service: MagicMock) -> None:
        mock_service.list_subscriptions.side_effect = RuntimeError("strava down")
        retry_exc = Retry("will retry", RuntimeError("strava down"))

        with (
            patch(f"{MODULE}.settings", _settings()),
            patch.object(check_strava_webhook_health, "retry", return_value=retry_exc) as mock_retry,
            pytest.raises(Retry),
        ):
            check_strava_webhook_health.run()

        mock_retry.assert_called_once()
