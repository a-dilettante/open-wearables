"""Tests for Strava webhook handling."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException

from app.services.providers.strava.webhook_handler import StravaWebhookHandler


def _activity_webhook_payload() -> dict:
    return {
        "object_type": "activity",
        "object_id": 987654321,
        "aspect_type": "create",
        "updates": {},
        "owner_id": 12345,
        "subscription_id": 67890,
        "event_time": 1710000000,
    }


def test_process_payload_surfaces_application_inactive_with_user_attribution() -> None:
    """A Strava app-inactive 403 should become a clear failed webhook result, not a generic retry/skip."""
    user_id = uuid4()
    db = MagicMock()
    workouts = MagicMock()
    workouts.get_workout_detail_from_api.side_effect = HTTPException(
        status_code=403,
        detail=(
            'Strava API error: {"message":"Authorization Error","errors":'
            '[{"resource":"Application","field":"Status","code":"Inactive"}]}'
        ),
    )
    handler = StravaWebhookHandler(workouts=workouts)
    handler.connection_repo = MagicMock()
    handler.connection_repo.get_by_provider_user_id.return_value = SimpleNamespace(user_id=user_id)

    with patch("app.services.providers.strava.webhook_handler.log_structured") as mock_log:
        result = handler.process_payload(db, _activity_webhook_payload(), "trace123")

    assert result == {
        "status": "error",
        "reason": "strava_application_inactive",
        "error": (
            "Strava Application.Status=Inactive: activate the Strava app before webhook activity fetches can succeed."
        ),
        "upstream_status": 403,
        "retryable": False,
        "event_type": "activity_create",
        "activity_id": 987654321,
        "user_id": str(user_id),
    }
    workouts.get_workout_detail_from_api.assert_called_once_with(db, user_id, "987654321")
    assert any(call.kwargs.get("action") == "webhook_application_inactive" for call in mock_log.call_args_list)


def test_process_payload_does_not_swallow_other_upstream_403s() -> None:
    """Only the app-inactive 403 gets converted; other 403s keep the shared task behavior."""
    user_id = uuid4()
    db = MagicMock()
    workouts = MagicMock()
    upstream_error = HTTPException(status_code=403, detail="Strava API error: activity private")
    workouts.get_workout_detail_from_api.side_effect = upstream_error
    handler = StravaWebhookHandler(workouts=workouts)
    handler.connection_repo = MagicMock()
    handler.connection_repo.get_by_provider_user_id.return_value = SimpleNamespace(user_id=user_id)

    with pytest.raises(HTTPException) as exc_info:
        handler.process_payload(db, _activity_webhook_payload(), "trace123")
    assert exc_info.value is upstream_error
