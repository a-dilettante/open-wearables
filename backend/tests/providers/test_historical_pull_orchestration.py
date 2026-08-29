from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy.orm import Session

from app.models.historical_sync_session import HistoricalSyncSession
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName
from app.services.historical_cloud_sync_service import HistoricalCloudSyncConflictError, historical_cloud_sync_service
from app.services.providers.historical_pull_orchestration import create_or_join_historical_pull
from tests.factories import UserConnectionFactory, UserFactory


@patch("app.services.providers.historical_pull_orchestration.celery_app")
def test_request_replay_and_different_active_request_conflicts(mock_celery: MagicMock, db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="strava")
    circle_request_id = uuid4()

    first = create_or_join_historical_pull(
        db,
        user_id=user.id,
        provider=ProviderName.STRAVA,
        circle_request_id=circle_request_id,
        days=365,
    )
    replay = create_or_join_historical_pull(
        db,
        user_id=user.id,
        provider=ProviderName.STRAVA,
        circle_request_id=circle_request_id,
        days=365,
    )
    with pytest.raises(HistoricalCloudSyncConflictError, match="already active"):
        create_or_join_historical_pull(
            db,
            user_id=user.id,
            provider=ProviderName.STRAVA,
            circle_request_id=uuid4(),
            days=7,
        )

    assert replay.request.id == first.request.id
    assert replay.replayed is True
    mock_celery.send_task.assert_called_once()


@patch("app.services.providers.historical_pull_orchestration.celery_app")
def test_same_circle_request_rejects_changed_window(mock_celery: MagicMock, db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="strava")
    circle_request_id = uuid4()
    create_or_join_historical_pull(
        db,
        user_id=user.id,
        provider=ProviderName.STRAVA,
        circle_request_id=circle_request_id,
        days=365,
    )

    with pytest.raises(HistoricalCloudSyncConflictError, match="different historical window"):
        create_or_join_historical_pull(
            db,
            user_id=user.id,
            provider=ProviderName.STRAVA,
            circle_request_id=circle_request_id,
            days=7,
        )


@patch("app.services.providers.historical_pull_orchestration.celery_app")
def test_active_identity_is_scoped_to_user_and_provider(mock_celery: MagicMock, db: Session) -> None:
    first_user = UserFactory()
    second_user = UserFactory()
    UserConnectionFactory(user=first_user, provider="strava")
    UserConnectionFactory(user=first_user, provider="whoop")
    UserConnectionFactory(user=second_user, provider="strava")

    dispatches = [
        create_or_join_historical_pull(
            db,
            user_id=first_user.id,
            provider=ProviderName.STRAVA,
            circle_request_id=uuid4(),
            days=7,
        ),
        create_or_join_historical_pull(
            db,
            user_id=first_user.id,
            provider=ProviderName.WHOOP,
            circle_request_id=uuid4(),
            days=7,
        ),
        create_or_join_historical_pull(
            db,
            user_id=second_user.id,
            provider=ProviderName.STRAVA,
            circle_request_id=uuid4(),
            days=7,
        ),
    ]

    assert len({dispatch.request.id for dispatch in dispatches}) == 3
    assert mock_celery.send_task.call_count == 3


@patch("app.services.providers.historical_pull_orchestration.celery_app")
def test_only_one_duplicate_delivery_claims_request(mock_celery: MagicMock, db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="strava")
    dispatch = create_or_join_historical_pull(
        db,
        user_id=user.id,
        provider=ProviderName.STRAVA,
        circle_request_id=uuid4(),
        days=7,
    )

    assert historical_cloud_sync_service.claim_pull_request(db, dispatch.request.id) is True
    assert historical_cloud_sync_service.claim_pull_request(db, dispatch.request.id) is False


@patch("app.services.providers.historical_pull_orchestration.celery_app")
def test_replay_recovers_pending_request_after_publish_failure(mock_celery: MagicMock, db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="strava")
    circle_request_id = uuid4()
    mock_celery.send_task.side_effect = [RuntimeError("broker unavailable"), MagicMock()]

    with pytest.raises(RuntimeError, match="broker unavailable"):
        create_or_join_historical_pull(
            db,
            user_id=user.id,
            provider=ProviderName.STRAVA,
            circle_request_id=circle_request_id,
            days=7,
        )
    replay = create_or_join_historical_pull(
        db,
        user_id=user.id,
        provider=ProviderName.STRAVA,
        circle_request_id=circle_request_id,
        days=7,
    )

    assert replay.replayed is True
    assert mock_celery.send_task.call_count == 2


@patch("app.services.providers.historical_pull_orchestration.celery_app")
def test_inactive_connection_cannot_queue_history(mock_celery: MagicMock, db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="strava", status=ConnectionStatus.REVOKED)

    with pytest.raises(ValueError, match="No strava connection"):
        create_or_join_historical_pull(
            db,
            user_id=user.id,
            provider=ProviderName.STRAVA,
            circle_request_id=uuid4(),
            days=7,
        )
    mock_celery.send_task.assert_not_called()


@patch("app.services.providers.historical_pull_orchestration.historical_cloud_sync_service.create_request")
@patch("app.services.providers.historical_pull_orchestration.celery_app")
def test_request_conflict_cancels_orphan_session(
    mock_celery: MagicMock, mock_create_request: MagicMock, db: Session
) -> None:
    user = UserFactory()
    connection = UserConnectionFactory(user=user, provider="strava")
    mock_create_request.side_effect = HistoricalCloudSyncConflictError("race")

    with pytest.raises(HistoricalCloudSyncConflictError, match="race"):
        create_or_join_historical_pull(
            db,
            user_id=user.id,
            provider=ProviderName.STRAVA,
            circle_request_id=uuid4(),
            days=7,
        )

    session = (
        db.query(HistoricalSyncSession)
        .filter(
            HistoricalSyncSession.user_id == user.id,
            HistoricalSyncSession.source_installation_id == connection.provider_user_id,
        )
        .one()
    )
    assert session.state == "cancelled"
    mock_celery.send_task.assert_not_called()
