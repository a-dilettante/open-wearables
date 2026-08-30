"""Oura and Whoop delete webhooks produce complete provider-resource tombstones."""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from sqlalchemy.orm import Session

from app.models import DataPointSeries, HealthScore, WellnessSourceInvalidationReceipt
from app.schemas.enums import HealthScoreCategory, ProviderName
from app.services.providers.oura.webhook_handler import OuraWebhookHandler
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
    with patch("app.services.wellness_source_invalidation_service.on_wellness_source_invalidated") as emit:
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
    emit.assert_called_once()


def test_whoop_recovery_deleted_removes_physiology_and_context_score(db: Session) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="whoop", provider_user_id="42")
    source = DataSourceFactory(user=user, provider=ProviderName.WHOOP, source="whoop", device_model=None)
    webhook_sleep_id = "whoop-sleep-42"
    resource_id = "whoop-cycle-42"
    recorded_at = datetime(2026, 8, 20, 6, 0, tzinfo=timezone.utc)
    DataPointSeriesFactory(
        data_source=source,
        provider_resource_id=resource_id,
        measurement_definition="hrv_rmssd",
        measurement_context="overnight",
        recorded_at=recorded_at,
    )
    HealthScoreFactory(
        data_source=source,
        provider=ProviderName.WHOOP,
        provider_resource_id=resource_id,
        category=HealthScoreCategory.RECOVERY,
        recorded_at=recorded_at,
    )

    data_247 = MagicMock()
    data_247.get_sleep_record.return_value = {"id": webhook_sleep_id, "cycle_id": resource_id}
    handler = WhoopWebhookHandler(data_247=data_247, workouts=MagicMock())
    with patch("app.services.wellness_source_invalidation_service.on_wellness_source_invalidated") as emit:
        result = handler.process_payload(
            db,
            {"user_id": 42, "id": webhook_sleep_id, "type": "recovery.deleted"},
            "trace-whoop-delete",
        )

    assert result["status"] == "deleted"
    assert result["records_saved"] == 2
    assert result["resource_id"] == resource_id
    data_247.get_sleep_record.assert_called_once_with(db, user.id, webhook_sleep_id)
    assert db.query(DataPointSeries).count() == 0
    assert db.query(HealthScore).count() == 0
    receipt = db.query(WellnessSourceInvalidationReceipt).one()
    assert receipt.provider == ProviderName.WHOOP
    assert receipt.resource_type == "recovery"
    assert receipt.provider_resource_id == resource_id
    assert receipt.deleted_data_points == 1
    assert receipt.deleted_health_scores == 1
    emit.assert_called_once()
