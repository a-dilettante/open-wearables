"""Live pull syncs ask the provider to back-fill missing workout streams."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

from sqlalchemy.orm import Session

from app.integrations.celery.tasks.sync_vendor_data_task import sync_vendor_data
from app.schemas.auth import ConnectionStatus
from tests.factories import UserConnectionFactory, UserFactory


class TestSyncVendorDataHook:
    """The live pull sync asks the provider to back-fill; historical pulls do not."""

    @patch("app.integrations.celery.tasks.sync_vendor_data_task.SessionLocal")
    @patch("app.services.providers.factory.ProviderFactory.get_provider")
    def test_live_sync_calls_backfill(
        self,
        mock_get_provider: MagicMock,
        mock_session_local: MagicMock,
        db: Session,
        mock_celery_app: MagicMock,
    ) -> None:
        # Arrange
        user = UserFactory()
        UserConnectionFactory(user=user, provider="strava", status=ConnectionStatus.ACTIVE)
        mock_session_local.return_value.__enter__.return_value = db
        mock_session_local.return_value.__exit__.return_value = None
        mock_workouts = MagicMock()
        mock_workouts.load_data.return_value = 0
        mock_workouts.backfill_missing_streams.return_value = 1
        mock_strategy = MagicMock()
        mock_strategy.capabilities.rest_pull = True
        mock_strategy.workouts = mock_workouts
        mock_strategy.data_247 = None
        mock_get_provider.return_value = mock_strategy

        # Act
        with patch(
            "app.integrations.celery.tasks.sync_vendor_data_task.settings",
            ingest_workout_samples=True,
            workout_stream_backfill_hours=48,
            pull_sync_lookback=None,
        ):
            result = sync_vendor_data(str(user.id))

        # Assert
        assert result["providers_synced"]["strava"]["success"] is True
        mock_workouts.backfill_missing_streams.assert_called_once()
        since = mock_workouts.backfill_missing_streams.call_args.kwargs["since"]
        assert timedelta(hours=47) < datetime.now(timezone.utc) - since < timedelta(hours=49)

    @patch("app.integrations.celery.tasks.sync_vendor_data_task.SessionLocal")
    @patch("app.services.providers.factory.ProviderFactory.get_provider")
    def test_historical_sync_skips_backfill(
        self,
        mock_get_provider: MagicMock,
        mock_session_local: MagicMock,
        db: Session,
        mock_celery_app: MagicMock,
    ) -> None:
        # Arrange
        user = UserFactory()
        UserConnectionFactory(user=user, provider="strava", status=ConnectionStatus.ACTIVE)
        mock_session_local.return_value.__enter__.return_value = db
        mock_session_local.return_value.__exit__.return_value = None
        mock_workouts = MagicMock()
        mock_workouts.load_data.return_value = 0
        mock_strategy = MagicMock()
        mock_strategy.capabilities.rest_pull = True
        mock_strategy.workouts = mock_workouts
        mock_strategy.data_247 = None
        mock_get_provider.return_value = mock_strategy

        # Act
        with patch(
            "app.integrations.celery.tasks.sync_vendor_data_task.settings",
            ingest_workout_samples=True,
            workout_stream_backfill_hours=48,
            pull_sync_lookback=None,
        ):
            sync_vendor_data(str(user.id), start_date="2024-01-01T00:00:00Z", is_historical=True)

        # Assert
        mock_workouts.backfill_missing_streams.assert_not_called()
