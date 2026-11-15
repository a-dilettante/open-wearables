"""Circle fork: Strava never signs webhook event deliveries, so an unsigned event must be accepted."""

from unittest.mock import MagicMock

from starlette.requests import Request

from app.services.providers.strava.webhook_handler import StravaWebhookHandler


def _request(headers: dict[str, str]) -> Request:
    raw_headers = [(name.lower().encode(), value.encode()) for name, value in headers.items()]
    return Request({"type": "http", "method": "POST", "path": "/", "headers": raw_headers})


def test_an_event_without_a_signature_header_is_accepted() -> None:
    # Arrange
    handler = StravaWebhookHandler(workouts=MagicMock())
    body = b'{"aspect_type":"create","object_type":"activity","object_id":1,"owner_id":2}'

    # Act
    accepted = handler.verify_signature(_request({"Content-Type": "application/json"}), body)

    # Assert
    assert accepted is True


def test_a_stripe_style_header_with_a_stale_timestamp_is_not_rejected() -> None:
    """The old check only parsed a timestamp; it never verified an HMAC, so it is gone entirely."""
    # Arrange
    handler = StravaWebhookHandler(workouts=MagicMock())

    # Act
    accepted = handler.verify_signature(_request({"X-Strava-Signature": "t=1,v1=deadbeef"}), b"{}")

    # Assert
    assert accepted is True
