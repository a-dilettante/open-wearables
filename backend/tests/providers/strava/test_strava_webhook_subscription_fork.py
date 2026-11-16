"""Circle fork: a Strava webhook POST is dropped unless it carries our push subscription id.

Driven through the real HTTP routes; Celery, raw-payload storage and every downstream call
(connection lookup, activity fetch, delete, deauthorize, authenticated request) are mocked so a
rejected delivery can be shown to touch none of them.
"""

import json
from collections.abc import Generator, Iterator
from dataclasses import dataclass
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app.config import Settings, settings
from app.repositories import UserConnectionRepository
from app.services.event_record_service import event_record_service
from app.services.providers.strava import webhook_authenticity
from app.services.providers.strava.workouts import StravaWorkouts

PROVIDERS_ROUTE = "/api/v1/providers/strava/webhooks"
LEGACY_ROUTE = "/api/v1/strava/webhooks"
DEPRECATED_ROUTE = "/api/v1/strava/webhook"
OUR_SUBSCRIPTION_ID = 731_904
OTHER_SUBSCRIPTION_ID = 731_905
OWNER_ID = 58_213_377
OBJECT_ID = 99_887_766_554

EVENTS: dict[str, tuple[str, str]] = {
    "create": ("activity", "create"),
    "update": ("activity", "update"),
    "delete": ("activity", "delete"),
    "deauthorize": ("athlete", "delete"),
}
MISSING = object()
BAD_SUBSCRIPTION_IDS: dict[str, object] = {
    "wrong_id": OTHER_SUBSCRIPTION_ID,
    "missing_key": MISSING,
    "null": None,
    "numeric_string": str(OUR_SUBSCRIPTION_ID),
    "float": float(OUR_SUBSCRIPTION_ID),
    "bool": True,
}


@dataclass(frozen=True)
class Downstream:
    send_task: MagicMock
    store_raw_payload: MagicMock
    lookup: MagicMock
    fetch: MagicMock
    delete: MagicMock
    disconnect: MagicMock
    authenticated_request: MagicMock

    def assert_untouched(self) -> None:
        for mock in (
            self.send_task,
            self.store_raw_payload,
            self.lookup,
            self.fetch,
            self.delete,
            self.disconnect,
            self.authenticated_request,
        ):
            mock.assert_not_called()


@pytest.fixture
def downstream() -> Iterator[Downstream]:
    celery = MagicMock()
    celery.send_task.return_value.id = "task-1"
    with (
        patch("app.services.providers.strava.webhook_handler.celery_app", celery),
        patch("app.services.providers.strava.webhook_handler.store_raw_payload") as store,
        patch.object(UserConnectionRepository, "get_by_provider_user_id") as lookup,
        patch.object(UserConnectionRepository, "disconnect") as disconnect,
        patch.object(StravaWorkouts, "get_workout_detail_from_api") as fetch,
        patch.object(event_record_service.crud, "delete_by_external_id") as delete,
        patch("app.services.providers.templates.base_workouts.make_authenticated_request") as request,
    ):
        yield Downstream(celery.send_task, store, lookup, fetch, delete, disconnect, request)


@pytest.fixture(autouse=True)
def _fresh_unconfigured_warning() -> Generator[None, None, None]:
    webhook_authenticity.warn_unconfigured_once.cache_clear()
    yield
    webhook_authenticity.warn_unconfigured_once.cache_clear()


@pytest.fixture
def configured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "strava_webhook_subscription_id", OUR_SUBSCRIPTION_ID)


@pytest.fixture
def unconfigured(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "strava_webhook_subscription_id", None)


def _event(event: str, subscription_id: object = OUR_SUBSCRIPTION_ID) -> dict[str, Any]:
    object_type, aspect_type = EVENTS[event]
    payload: dict[str, Any] = {
        "object_type": object_type,
        "object_id": OWNER_ID if object_type == "athlete" else OBJECT_ID,
        "aspect_type": aspect_type,
        "updates": {},
        "owner_id": OWNER_ID,
        "event_time": 1_763_000_000,
    }
    if subscription_id is not MISSING:
        payload["subscription_id"] = subscription_id
    return payload


def _post(client: TestClient, payload: dict[str, Any], route: str = PROVIDERS_ROUTE) -> Any:
    return client.post(route, content=json.dumps(payload), headers={"Content-Type": "application/json"})


@pytest.mark.parametrize("event", EVENTS)
@pytest.mark.usefixtures("configured")
def test_matching_subscription_id_is_enqueued(client: TestClient, downstream: Downstream, event: str) -> None:
    # Arrange
    payload = _event(event)

    # Act
    response = _post(client, payload)

    # Assert
    assert response.status_code == 200
    assert response.json() == {"status": "accepted"}
    downstream.send_task.assert_called_once()
    assert downstream.send_task.call_args.kwargs["args"][:2] == ["strava", payload]


@pytest.mark.parametrize("bad_id", BAD_SUBSCRIPTION_IDS)
@pytest.mark.parametrize("event", EVENTS)
@pytest.mark.usefixtures("configured")
def test_any_other_subscription_id_is_answered_200_and_goes_nowhere(
    client: TestClient, downstream: Downstream, event: str, bad_id: str
) -> None:
    # Arrange
    payload = _event(event, BAD_SUBSCRIPTION_IDS[bad_id])

    # Act
    response = _post(client, payload)

    # Assert
    assert response.status_code == 200
    assert response.json() == {"status": "accepted"}
    downstream.assert_untouched()


@pytest.mark.parametrize("route", [LEGACY_ROUTE, DEPRECATED_ROUTE])
@pytest.mark.usefixtures("configured")
def test_legacy_and_deprecated_routes_are_screened_too(client: TestClient, downstream: Downstream, route: str) -> None:
    # Act
    rejected = _post(client, _event("delete", OTHER_SUBSCRIPTION_ID), route=route)
    accepted = _post(client, _event("delete"), route=route)

    # Assert
    assert (rejected.status_code, accepted.status_code) == (200, 200)
    downstream.send_task.assert_called_once()


@pytest.mark.parametrize("event", ["delete", "deauthorize"])
@pytest.mark.usefixtures("unconfigured")
def test_unconfigured_drops_destructive_events(client: TestClient, downstream: Downstream, event: str) -> None:
    # Act
    response = _post(client, _event(event))

    # Assert
    assert response.status_code == 200
    assert response.json() == {"status": "accepted"}
    downstream.assert_untouched()


@pytest.mark.usefixtures("unconfigured")
def test_unconfigured_accepts_create_and_update_and_warns_once(
    client: TestClient, downstream: Downstream, capsys: pytest.CaptureFixture[str]
) -> None:
    # Act
    responses = [_post(client, _event(event, OTHER_SUBSCRIPTION_ID)) for event in ("create", "update", "create")]

    # Assert
    assert [response.status_code for response in responses] == [200, 200, 200]
    assert downstream.send_task.call_count == 3
    warnings = [line for line in capsys.readouterr().out.splitlines() if "webhook_subscription_unconfigured" in line]
    assert len(warnings) == 1


@pytest.mark.parametrize(("object_type", "aspect_type"), [("athlete", "update"), ("athlete", "create")])
@pytest.mark.usefixtures("unconfigured")
def test_unconfigured_accepts_other_events(
    client: TestClient, downstream: Downstream, object_type: str, aspect_type: str
) -> None:
    # Arrange
    payload = {**_event("create"), "object_type": object_type, "aspect_type": aspect_type, "object_id": OWNER_ID}

    # Act
    response = _post(client, payload)

    # Assert
    assert response.status_code == 200
    assert webhook_authenticity.classify_event(payload) == "other"
    downstream.send_task.assert_called_once()


@pytest.mark.usefixtures("configured")
def test_rejection_log_names_kind_and_reason_but_no_payload_values(
    client: TestClient, downstream: Downstream, capsys: pytest.CaptureFixture[str]
) -> None:
    # Act
    _post(client, _event("delete", OTHER_SUBSCRIPTION_ID))

    # Assert
    out = capsys.readouterr().out
    rejections = [json.loads(line) for line in out.splitlines() if "webhook_delivery_rejected" in line]
    assert len(rejections) == 1
    entry = rejections[0]
    assert entry["event_kind"] == "activity_delete"
    assert entry["reason"] == "subscription_mismatch"
    assert entry["subscription_configured"] is True
    for value in (OUR_SUBSCRIPTION_ID, OTHER_SUBSCRIPTION_ID, OWNER_ID, OBJECT_ID):
        assert str(value) not in out


@pytest.mark.parametrize(
    ("subscription_id", "expected_reason"),
    [
        (OTHER_SUBSCRIPTION_ID, "subscription_mismatch"),
        (MISSING, "subscription_missing"),
        (None, "subscription_missing"),
        (str(OUR_SUBSCRIPTION_ID), "subscription_not_integer"),
        (True, "subscription_not_integer"),
    ],
)
def test_reject_reasons(subscription_id: object, expected_reason: str) -> None:
    # Act
    decision = webhook_authenticity.decide_delivery(_event("create", subscription_id), OUR_SUBSCRIPTION_ID)

    # Assert
    assert decision.reject_reason == expected_reason


def test_unconfigured_destructive_reason() -> None:
    # Act
    decision = webhook_authenticity.decide_delivery(_event("deauthorize"), None)

    # Assert
    assert decision.kind == "athlete_deauthorize"
    assert decision.reject_reason == "subscription_unconfigured_destructive"


@pytest.mark.usefixtures("configured")
def test_malformed_body_still_gets_upstreams_400(client: TestClient, downstream: Downstream) -> None:
    # Act
    response = client.post(PROVIDERS_ROUTE, content=b"not json", headers={"Content-Type": "application/json"})

    # Assert
    assert response.status_code == 400
    downstream.assert_untouched()


@pytest.mark.usefixtures("configured")
def test_get_challenge_is_unchanged(client: TestClient) -> None:
    # Arrange
    token = settings.strava_webhook_verify_token
    assert token is not None
    params = {"hub.mode": "subscribe", "hub.challenge": "abc123", "hub.verify_token": token.get_secret_value()}

    # Act
    ok = client.get(PROVIDERS_ROUTE, params=params)
    bad = client.get(PROVIDERS_ROUTE, params={**params, "hub.verify_token": "wrong"})

    # Assert
    assert ok.status_code == 200
    assert ok.json() == {"hub.challenge": "abc123"}
    assert bad.status_code == 403


@pytest.mark.parametrize(("raw", "expected"), [("", None), ("   ", None), (" 731904 ", 731_904), ("731904", 731_904)])
def test_setting_treats_blank_as_unset_and_parses_digits(
    monkeypatch: pytest.MonkeyPatch, raw: str, expected: int | None
) -> None:
    # Arrange
    monkeypatch.setenv("STRAVA_WEBHOOK_SUBSCRIPTION_ID", raw)

    # Act
    parsed = Settings().strava_webhook_subscription_id

    # Assert
    assert parsed == expected


@pytest.mark.parametrize("raw", ["0", "-5", "abc", "42.0", "4 2", "\u0664\u0662"])
def test_setting_rejects_zero_negative_and_non_integers(monkeypatch: pytest.MonkeyPatch, raw: str) -> None:
    # Arrange
    monkeypatch.setenv("STRAVA_WEBHOOK_SUBSCRIPTION_ID", raw)

    # Act / Assert
    with pytest.raises(ValidationError):
        Settings()


def test_setting_rejects_a_float_value() -> None:
    # Act / Assert
    with pytest.raises(ValidationError):
        Settings(strava_webhook_subscription_id=42.0)
