"""Oura and Whoop delete webhooks produce complete provider-resource tombstones."""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.orm import Session

from app.models import (
    DataPointSeries,
    HealthScore,
    WellnessSourceInvalidationReceipt,
    WhoopRecoveryResourceAlias,
)
from app.repositories.whoop_recovery_resource_alias_repository import (
    WhoopRecoveryResourceAliasConflictError,
    WhoopRecoveryResourceAliasRepository,
)
from app.schemas.enums import HealthScoreCategory, ProviderName
from app.services.providers.oura.webhook_handler import OuraWebhookHandler
from app.services.providers.whoop.data_247 import Whoop247Data
from app.services.providers.whoop.webhook_handler import WhoopWebhookHandler
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    HealthScoreFactory,
    UserConnectionFactory,
    UserFactory,
)


def test_oura_delete_invalidates_linked_daily_spo2_facts(db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="oura", provider_user_id="oura-user-1")
    source = DataSourceFactory(user=user, provider=ProviderName.OURA, source="oura", device_model=None)
    resource_id = "oura-spo2-1"
    DataPointSeriesFactory(
        data_source=source,
        provider_resource_id=resource_id,
        measurement_definition="oxygen_saturation_average",
        measurement_context="overnight",
        recorded_at=datetime(2026, 8, 20, tzinfo=timezone.utc),
    )

    handler = OuraWebhookHandler(data_247=MagicMock(), workouts=MagicMock())
    with patch("app.services.wellness_source_invalidation_service.wake_wellness_source_invalidation_delivery") as wake:
        result = handler.process_payload(
            db,
            {
                "event_type": "delete",
                "data_type": "daily_spo2",
                "user_id": "oura-user-1",
                "object_id": resource_id,
                "event_time": "2026-08-21T08:00:00Z",
            },
            "trace-oura-delete",
        )

    assert result["status"] == "deleted"
    assert result["records_saved"] == 1
    assert db.query(DataPointSeries).count() == 0
    receipt = db.query(WellnessSourceInvalidationReceipt).one()
    assert receipt.provider == ProviderName.OURA
    assert receipt.resource_type == "daily_spo2"
    assert receipt.provider_resource_id == resource_id
    assert receipt.invalidated_at == datetime(2026, 8, 21, 8, 0, tzinfo=timezone.utc)
    wake.assert_called_once()


def test_whoop_recovery_deleted_uses_durable_cycle_alias_after_provider_404(db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="whoop", provider_user_id="42")
    webhook_sleep_id = "whoop-sleep-42"
    resource_id = "whoop-cycle-42"
    recorded_at = datetime(2026, 8, 20, 6, 0, tzinfo=timezone.utc)
    ingester = Whoop247Data("whoop", "https://api.prod.whoop.com/developer", MagicMock())
    assert (
        ingester.save_recovery_data(
            db,
            user.id,
            {
                "timestamp": recorded_at,
                "cycle_id": resource_id,
                "sleep_id": webhook_sleep_id,
                "resting_heart_rate": 57,
                "hrv_rmssd_milli": 42,
                "spo2_percentage": 97,
            },
        )
        == 3
    )
    HealthScoreFactory(
        data_source_id=None,
        user_id=user.id,
        provider=ProviderName.WHOOP,
        provider_resource_id=resource_id,
        category=HealthScoreCategory.RECOVERY,
        recorded_at=recorded_at,
    )
    alias = db.query(WhoopRecoveryResourceAlias).one()
    assert alias.recovery_webhook_resource_id == webhook_sleep_id
    assert alias.cycle_id == resource_id

    data_247 = MagicMock()
    data_247.get_sleep_record.side_effect = RuntimeError("provider returned 404")
    handler = WhoopWebhookHandler(data_247=data_247, workouts=MagicMock())
    with patch("app.services.wellness_source_invalidation_service.wake_wellness_source_invalidation_delivery") as wake:
        result = handler.process_payload(
            db,
            {"user_id": 42, "id": webhook_sleep_id, "type": "recovery.deleted"},
            "trace-whoop-delete",
        )

    assert result["status"] == "deleted"
    assert result["records_saved"] == 4
    assert result["resource_id"] == resource_id
    data_247.get_sleep_record.assert_not_called()
    assert db.query(DataPointSeries).count() == 0
    assert db.query(HealthScore).count() == 0
    receipt = db.query(WellnessSourceInvalidationReceipt).one()
    assert receipt.provider == ProviderName.WHOOP
    assert receipt.resource_type == "recovery"
    assert receipt.provider_resource_id == resource_id
    assert receipt.deleted_data_points == 3
    assert receipt.deleted_health_scores == 1
    assert db.query(WhoopRecoveryResourceAlias).one().cycle_id == resource_id
    wake.assert_called_once()

    late_writer = Whoop247Data("whoop", "https://api.prod.whoop.com/developer", MagicMock())
    assert (
        late_writer.save_recovery_data(
            db,
            user.id,
            {
                "timestamp": recorded_at,
                "cycle_id": resource_id,
                "sleep_id": webhook_sleep_id,
                "resting_heart_rate": 57,
                "hrv_rmssd_milli": 42,
                "spo2_percentage": 97,
            },
        )
        == 0
    )
    assert db.query(DataPointSeries).count() == 0


def test_whoop_recovery_delete_without_alias_fails_closed(db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="whoop", provider_user_id="43")
    data_247 = MagicMock()
    handler = WhoopWebhookHandler(data_247=data_247, workouts=MagicMock())

    with pytest.raises(LookupError, match="cannot be resolved"):
        handler.process_payload(
            db,
            {"user_id": 43, "id": "missing-sleep", "type": "recovery.deleted"},
            "trace-whoop-delete-missing-alias",
        )

    data_247.get_sleep_record.assert_not_called()
    assert db.query(WellnessSourceInvalidationReceipt).count() == 0


def test_whoop_recovery_alias_rejects_conflicting_cycle_remap(db: Session) -> None:
    user = UserFactory()
    repository = WhoopRecoveryResourceAliasRepository()
    repository.ensure(
        db,
        user_id=user.id,
        recovery_webhook_resource_id="sleep-44",
        cycle_id="cycle-44",
    )

    with pytest.raises(WhoopRecoveryResourceAliasConflictError):
        repository.ensure(
            db,
            user_id=user.id,
            recovery_webhook_resource_id="sleep-44",
            cycle_id="different-cycle",
        )
