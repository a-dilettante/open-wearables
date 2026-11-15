"""Circle fork: upstream's provider client never revokes a Garmin Personal connection (plan §4.5 H4).

A Personal connection has an access token, no refresh token and a real expiry - what upstream's
``no_refresh_token`` revocation looks for - and one of its endpoints can refuse requests for days, which is what
upstream's ``auth_failing`` revocation looks for. Each is driven through upstream's real code here, with
upstream's real ``revoke_connection``, so a false revoke would emit ``connection.revoked``.
"""

from collections.abc import Iterator
from datetime import date, datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID

import httpx
import pytest
from fastapi import HTTPException
from freezegun import freeze_time
from pydantic import SecretStr
from sqlalchemy.orm import Session

from app.config import settings
from app.integrations.redis_client import get_redis_client
from app.models import User, UserConnection
from app.repositories import UserConnectionRepository, UserRepository
from app.repositories.garmin_personal_repository import personal_repository
from app.schemas.auth import ConnectionStatus
from app.services.providers import api_client, api_client_fork
from app.services.providers.api_client import DEAD_GRANT_AFTER, get_valid_token, make_authenticated_request
from app.services.providers.garmin import personal_auth
from app.services.providers.garmin.handlers import lifecycle
from app.services.providers.garmin.oauth import GarminOAuth
from app.services.providers.garmin.personal_client import PersonalToken
from app.services.user_connection_service import user_connection_service
from app.utils.exceptions import ReauthRequiredError
from tests.factories import UserConnectionFactory

API_BASE_URL = "https://apis.garmin.com"
RENEWED_BEARER = "renewed-personal-bearer"
PAST_A_DEAD_GRANT = DEAD_GRANT_AFTER + timedelta(hours=1)


@pytest.fixture
def oauth() -> GarminOAuth:
    """Upstream's real Garmin OAuth, so a revoke would mark the connection and emit the webhook."""
    return GarminOAuth(
        user_repo=UserRepository(User),
        connection_repo=UserConnectionRepository(),
        provider_name="garmin",
        api_base_url=API_BASE_URL,
    )


@pytest.fixture
def revoked_webhook() -> Iterator[MagicMock]:
    with patch("app.services.providers.templates.base_oauth.on_connection_revoked") as emitted:
        yield emitted


@pytest.fixture
def renewals(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """The owner's key renews the bearer; no request leaves the test."""
    client = MagicMock()
    client.obtain_token.side_effect = lambda: PersonalToken(
        RENEWED_BEARER, datetime.now(timezone.utc) + timedelta(hours=1)
    )
    monkeypatch.setattr(personal_auth, "personal_client", lambda user_id: client)
    return client.obtain_token


def _personal(monkeypatch: pytest.MonkeyPatch, token_expires_at: datetime) -> UserConnection:
    connection = UserConnectionFactory(
        provider="garmin",
        auth_mode="personal_api",
        provider_user_id=None,
        refresh_token=None,
        token_expires_at=token_expires_at,
    )
    monkeypatch.setattr(settings, "garmin_personal_owner_id", connection.user_id)
    monkeypatch.setattr(settings, "garmin_personal_api_key", SecretStr("test-personal-key"))
    return connection


def _status(db: Session, user_id: UUID) -> ConnectionStatus:
    connection = UserConnectionRepository().get_by_user_and_provider(db, user_id, "garmin")
    assert connection is not None
    db.refresh(connection)
    return connection.status


def _response(status_code: int) -> httpx.Response:
    return httpx.Response(status_code, request=httpx.Request("GET", f"{API_BASE_URL}/wellness"))


def _client_answering(status_code: int) -> MagicMock:
    client = MagicMock()
    client.__enter__.return_value = client
    client.request.side_effect = lambda **kwargs: _response(status_code)
    return client


def _failing_since(user_id: UUID) -> bytes | None:
    return get_redis_client().get(f"provider_auth_failing_since:garmin:{user_id}")


# --- (a) an expired Personal bearer with no refresh token ------------------------------------------------------


@pytest.mark.parametrize(
    "expires_in", [timedelta(days=-3), timedelta(minutes=-1), timedelta(minutes=2)], ids=["days", "just", "buffer"]
)
def test_an_expired_personal_bearer_is_renewed_not_revoked(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
    oauth: GarminOAuth,
    revoked_webhook: MagicMock,
    renewals: MagicMock,
    expires_in: timedelta,
) -> None:
    connection = _personal(monkeypatch, datetime.now(timezone.utc) + expires_in)

    token = get_valid_token(db, connection.user_id, "garmin", UserConnectionRepository(), oauth)

    assert token == RENEWED_BEARER
    renewals.assert_called_once()
    assert _status(db, connection.user_id) == ConnectionStatus.ACTIVE
    revoked_webhook.assert_not_called()
    # Upstream's session cache never holds the Personal bearer: the Personal path renews it under its own rules.
    assert (connection.user_id, "garmin") not in db.info.get("provider_access_tokens", {})


def test_a_fresh_personal_bearer_is_used_as_stored(
    db: Session, monkeypatch: pytest.MonkeyPatch, oauth: GarminOAuth, revoked_webhook: MagicMock, renewals: MagicMock
) -> None:
    connection = _personal(monkeypatch, datetime.now(timezone.utc) + timedelta(hours=1))

    token = get_valid_token(db, connection.user_id, "garmin", UserConnectionRepository(), oauth)

    assert token == connection.access_token
    renewals.assert_not_called()
    revoked_webhook.assert_not_called()


def test_the_personal_bearer_is_renewed_outside_upstreams_refresh_lock(
    db: Session, monkeypatch: pytest.MonkeyPatch, oauth: GarminOAuth, renewals: MagicMock
) -> None:
    """personal_access_token takes token_refresh_lock:garmin:{user}; inside upstream's lock it would never get it."""
    connection = _personal(monkeypatch, datetime.now(timezone.utc) - timedelta(days=1))
    upstream_lock = MagicMock(side_effect=AssertionError("upstream's refresh lock taken for a Personal connection"))
    monkeypatch.setattr(api_client, "_refresh_lock", upstream_lock)

    assert get_valid_token(db, connection.user_id, "garmin", UserConnectionRepository(), oauth) == RENEWED_BEARER
    upstream_lock.assert_not_called()


def test_an_expired_oauth_garmin_grant_without_refresh_token_is_still_revoked(
    db: Session, oauth: GarminOAuth, revoked_webhook: MagicMock
) -> None:
    """Positive control: upstream's no_refresh_token rule still holds for a business Garmin connection."""
    connection = UserConnectionFactory(
        provider="garmin", refresh_token=None, token_expires_at=datetime.now(timezone.utc) - timedelta(days=1)
    )

    with pytest.raises(ReauthRequiredError):
        get_valid_token(db, connection.user_id, "garmin", UserConnectionRepository(), oauth)

    assert _status(db, connection.user_id) == ConnectionStatus.REVOKED
    assert revoked_webhook.call_args.kwargs["reason"] == "no_refresh_token"


# --- (b) a Personal endpoint refusing every request for over a day ---------------------------------------------


def _request(db: Session, user_id: UUID, oauth: GarminOAuth) -> Any:
    return make_authenticated_request(
        db=db,
        user_id=user_id,
        connection_repo=UserConnectionRepository(),
        oauth=oauth,
        api_base_url=API_BASE_URL,
        provider_name="garmin",
        endpoint="/wellness",
    )


def _download(db: Session, user_id: UUID, oauth: GarminOAuth) -> Any:
    return api_client.download_binary_content(
        db, user_id, UserConnectionRepository(), oauth, "garmin", f"{API_BASE_URL}/activityFile"
    )


def _bounded(db: Session, user_id: UUID, oauth: GarminOAuth) -> Any:
    return api_client_fork.make_bounded_authenticated_request(
        db,
        user_id,
        UserConnectionRepository(),
        oauth,
        API_BASE_URL,
        "garmin",
        "/wellness",
        max_response_bytes=1024,
        timeout_seconds=1.0,
    )


def _refusing(monkeypatch: pytest.MonkeyPatch, status_code: int) -> None:
    """Every transport upstream's client and the fork's bounded client use answers ``status_code``."""
    monkeypatch.setattr(api_client.httpx, "Client", lambda **kwargs: _client_answering(status_code))
    monkeypatch.setattr(api_client.httpx, "get", lambda *args, **kwargs: _response(status_code))
    monkeypatch.setattr(api_client_fork, "request_bounded_response", lambda *args, **kwargs: _response(status_code))


@pytest.mark.parametrize("call", [_request, _download, _bounded], ids=["request", "download", "bounded"])
@pytest.mark.parametrize("status_code", [401, 403])
def test_a_personal_connection_refused_for_over_a_day_is_not_revoked(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
    oauth: GarminOAuth,
    revoked_webhook: MagicMock,
    renewals: MagicMock,
    call: Any,
    status_code: int,
) -> None:
    connection = _personal(monkeypatch, datetime.now(timezone.utc) + timedelta(hours=1))
    _refusing(monkeypatch, status_code)
    start = datetime.now(timezone.utc)

    for elapsed in (timedelta(0), DEAD_GRANT_AFTER / 2, PAST_A_DEAD_GRANT, 2 * PAST_A_DEAD_GRANT):
        # Upstream's download raises the provider's HTTP error itself; the requests raise HTTPException.
        with freeze_time(start + elapsed), pytest.raises((HTTPException, httpx.HTTPStatusError)) as refused:
            call(db, connection.user_id, oauth)
        assert not isinstance(refused.value, ReauthRequiredError)

    assert _status(db, connection.user_id) == ConnectionStatus.ACTIVE
    revoked_webhook.assert_not_called()
    assert _failing_since(connection.user_id) is None


def test_an_oauth_garmin_grant_refused_for_over_a_day_is_still_revoked(
    db: Session, monkeypatch: pytest.MonkeyPatch, oauth: GarminOAuth, revoked_webhook: MagicMock
) -> None:
    """Positive control: upstream's auth_failing rule still holds for a business Garmin connection."""
    connection = UserConnectionFactory(
        provider="garmin", token_expires_at=datetime.now(timezone.utc) + 3 * PAST_A_DEAD_GRANT
    )
    _refusing(monkeypatch, 403)
    start = datetime.now(timezone.utc)

    with freeze_time(start), pytest.raises(HTTPException):
        _request(db, connection.user_id, oauth)
    assert _failing_since(connection.user_id) is not None
    with freeze_time(start + PAST_A_DEAD_GRANT), pytest.raises(ReauthRequiredError):
        _request(db, connection.user_id, oauth)

    assert _status(db, connection.user_id) == ConnectionStatus.REVOKED
    assert revoked_webhook.call_args.kwargs["reason"] == "auth_failing"


# --- the user's own disconnect -----------------------------------------------------------------------------------


def test_a_personal_disconnect_revokes_once_and_stops_the_scan(
    db: Session, monkeypatch: pytest.MonkeyPatch, oauth: GarminOAuth
) -> None:
    """The only revocation a Personal connection gets is the user's, behind the sync and bearer locks."""
    connection = _personal(monkeypatch, datetime.now(timezone.utc) + timedelta(hours=1))
    checkpoint = personal_repository.ensure_checkpoint(
        db, connection.user_id, "hrv", "historical", date(2025, 1, 1), date(2025, 1, 31)
    )
    redis = get_redis_client()
    redis.set(f"garmin_personal_queued:{connection.user_id}:live", "job")

    with patch("app.services.user_connection_service.on_connection_revoked") as emitted:
        user_connection_service.disconnect(db, connection.user_id, "garmin", oauth=oauth)

    assert _status(db, connection.user_id) == ConnectionStatus.REVOKED
    assert emitted.call_args.kwargs["reason"] == "user_disconnected"
    db.refresh(checkpoint)
    assert (checkpoint.status, checkpoint.error_code) == ("failed", "disconnected")
    assert redis.get(f"garmin_personal_queued:{connection.user_id}:live") is None


# --- Garmin's business lifecycle pings ---------------------------------------------------------------------------


def _with_business_identity(connection: UserConnection, db: Session, provider_user_id: str) -> None:
    """A Personal connection still carrying a business Garmin id: activation clears it, code must not rely on that."""
    connection.provider_user_id = provider_user_id
    db.commit()


def test_a_deregistration_ping_never_revokes_a_personal_connection(
    db: Session, monkeypatch: pytest.MonkeyPatch, oauth: GarminOAuth
) -> None:
    connection = _personal(monkeypatch, datetime.now(timezone.utc) + timedelta(hours=1))
    _with_business_identity(connection, db, "garmin-personal-1")
    # Garmin would not confirm the Personal bearer as a business grant.
    monkeypatch.setattr(oauth, "get_user_id", MagicMock(side_effect=httpx.HTTPError("not a business grant")))

    with patch.object(lifecycle, "on_connection_revoked") as emitted:
        result = lifecycle.process_deregistrations(
            db, UserConnectionRepository(), oauth, [{"userId": "garmin-personal-1"}], "trace"
        )

    assert result["revoked"] == 0
    assert _status(db, connection.user_id) == ConnectionStatus.ACTIVE
    emitted.assert_not_called()


def test_a_permissions_ping_never_touches_a_personal_connection(db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _personal(monkeypatch, datetime.now(timezone.utc) + timedelta(hours=1))
    _with_business_identity(connection, db, "garmin-personal-2")
    before = (connection.scope, connection.authorization_version)

    result = lifecycle.process_user_permissions(
        db, UserConnectionRepository(), [{"userId": "garmin-personal-2", "permissions": ["ACTIVITY_EXPORT"]}], "trace"
    )

    db.refresh(connection)
    assert result["updated"] == 0
    assert (connection.scope, connection.authorization_version) == before


def test_a_deregistration_ping_still_revokes_an_oauth_garmin_connection(
    db: Session, monkeypatch: pytest.MonkeyPatch, oauth: GarminOAuth
) -> None:
    """Positive control: upstream's deregistration still revokes a business grant Garmin does not confirm."""
    connection = UserConnectionFactory(provider="garmin", provider_user_id="garmin-business-1")
    monkeypatch.setattr(oauth, "get_user_id", MagicMock(side_effect=httpx.HTTPError("grant gone")))

    with patch.object(lifecycle, "on_connection_revoked") as emitted:
        result = lifecycle.process_deregistrations(
            db, UserConnectionRepository(), oauth, [{"userId": "garmin-business-1"}], "trace"
        )

    assert result["revoked"] == 1
    assert _status(db, connection.user_id) == ConnectionStatus.REVOKED
    assert emitted.call_args.kwargs["reason"] == "deregistration"
