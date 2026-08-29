from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.integrations.celery.tasks.sync_vendor_data_task import _include_connection_in_rest_pull
from app.models import User
from app.repositories.user_connection_repository import UserConnectionRepository
from app.repositories.user_repository import UserRepository
from app.schemas.auth import LiveSyncMode
from app.schemas.enums import ProviderName
from app.schemas.model_crud.credentials import OAuthState, OAuthTokenResponse
from app.schemas.webhooks import ConnectionTransport
from app.services.providers.google.health_api.oauth import GoogleOAuth
from app.services.providers.historical_pull_orchestration import create_or_join_historical_pull
from tests.factories import UserConnectionFactory, UserFactory


@patch("app.services.providers.templates.base_oauth.on_connection_created")
def test_oauth_upgrade_emits_cloud_transition_once(connection_created: MagicMock, db: Session) -> None:
    user = UserFactory()
    connection = UserConnectionFactory(
        user=user,
        provider="google",
        provider_user_id=None,
        provider_username=None,
        access_token=None,
        refresh_token=None,
        token_expires_at=None,
        scope=None,
    )
    oauth = GoogleOAuth(
        user_repo=UserRepository(User),
        connection_repo=UserConnectionRepository(),
        provider_name="google",
        api_base_url="https://health.googleapis.com",
    )
    token = OAuthTokenResponse(
        access_token="cloud-access-token",
        refresh_token="cloud-refresh-token",
        expires_in=3600,
        token_type="Bearer",
    )
    state = OAuthState(user_id=user.id, provider="google")

    oauth._save_connection(db, user.id, token, {"user_id": "health-user", "username": None}, state)
    oauth._save_connection(db, user.id, token, {"user_id": "health-user", "username": None}, state)

    db.refresh(connection)
    assert connection.access_token == "cloud-access-token"
    assert connection.provider_user_id == "health-user"
    connection_created.assert_called_once()
    assert connection_created.call_args.kwargs["transport"] == ConnectionTransport.CLOUD


def test_rest_pull_requires_cloud_credentials_for_live_and_historical() -> None:
    capabilities = SimpleNamespace(rest_pull=True)
    sdk_only = SimpleNamespace(access_token=None)
    cloud = SimpleNamespace(access_token="token")

    assert not _include_connection_in_rest_pull(sdk_only, capabilities, LiveSyncMode.PULL, False)
    assert not _include_connection_in_rest_pull(sdk_only, capabilities, LiveSyncMode.PULL, True)
    assert _include_connection_in_rest_pull(cloud, capabilities, LiveSyncMode.PULL, False)
    assert _include_connection_in_rest_pull(cloud, capabilities, LiveSyncMode.WEBHOOK, True)


@patch("app.services.providers.historical_pull_orchestration.celery_app")
def test_historical_rest_pull_rejects_sdk_only_google_connection(celery_app: MagicMock, db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(
        user=user,
        provider="google",
        provider_user_id=None,
        access_token=None,
        refresh_token=None,
        token_expires_at=None,
    )

    with pytest.raises(ValueError, match="No cloud credentials"):
        create_or_join_historical_pull(
            db,
            user_id=user.id,
            provider=ProviderName.GOOGLE,
            circle_request_id=uuid4(),
            days=30,
        )

    celery_app.send_task.assert_not_called()
