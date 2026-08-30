"""Provider-resource deletion receipts and complete fact fan-out cleanup."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch

from sqlalchemy.orm import Session

from app.models import DataPointSeries, EventRecord, HealthScore, WellnessSourceInvalidationReceipt
from app.schemas.enums import HealthScoreCategory, ProviderName
from app.services.providers.oura.strategy import OuraStrategy
from app.services.wellness_source_invalidation_service import WellnessSourceInvalidationService
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    HealthScoreFactory,
    UserFactory,
)


def test_invalidation_deletes_complete_fact_fanout_and_emits_after_commit(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, provider=ProviderName.OURA, source="oura", device_model=None)
    unrelated_source = DataSourceFactory(user=user, provider=ProviderName.WHOOP, source="whoop", device_model=None)
    resource_id = "oura-sleep-123"
    start = datetime(2026, 8, 20, 22, 0, tzinfo=timezone.utc)
    end = datetime(2026, 8, 21, 6, 30, tzinfo=timezone.utc)

    event = EventRecordFactory(
        data_source=source,
        category="sleep",
        external_id=resource_id,
        start_datetime=start,
        end_datetime=end,
    )
    DataPointSeriesFactory(
        data_source=source,
        provider_resource_id=resource_id,
        recorded_at=start + timedelta(hours=1),
        measurement_definition="heart_rate_variability_rmssd",
        measurement_context="overnight",
    )
    DataPointSeriesFactory(
        data_source=source,
        provider_resource_id=resource_id,
        recorded_at=start + timedelta(hours=2),
        measurement_definition="heart_rate",
        measurement_context="overnight",
    )
    HealthScoreFactory(
        data_source=source,
        provider=ProviderName.OURA,
        provider_resource_id=resource_id,
        category=HealthScoreCategory.SLEEP,
        recorded_at=end,
    )
    # Internal facts derived from the deleted event are resource-linked through
    # event_record_id and must be removed even though their provider is internal.
    HealthScoreFactory(
        data_source_id=None,
        user_id=user.id,
        provider=ProviderName.INTERNAL,
        event_record_id=event.id,
        category=HealthScoreCategory.SLEEP,
        recorded_at=end + timedelta(microseconds=1),
    )

    EventRecordFactory(
        data_source=unrelated_source,
        category="sleep",
        external_id=resource_id,
        start_datetime=start,
        end_datetime=end,
    )
    DataPointSeriesFactory(
        data_source=unrelated_source,
        provider_resource_id=resource_id,
        recorded_at=start + timedelta(hours=1),
        measurement_definition="heart_rate_variability_rmssd",
        measurement_context="overnight",
    )

    def assert_committed(receipt: object) -> None:
        assert db.query(EventRecord).filter(EventRecord.data_source_id == source.id).count() == 0
        assert db.query(DataPointSeries).filter(DataPointSeries.data_source_id == source.id).count() == 0
        assert db.query(HealthScore).filter(HealthScore.user_id == user.id).count() == 0
        assert db.query(WellnessSourceInvalidationReceipt).count() == 1
        assert getattr(receipt, "affected_start") == start
        assert getattr(receipt, "affected_end") == end + timedelta(microseconds=2)

    with patch(
        "app.services.wellness_source_invalidation_service.on_wellness_source_invalidated",
        side_effect=assert_committed,
    ) as emit:
        result = WellnessSourceInvalidationService().invalidate(
            db,
            user_id=user.id,
            provider=ProviderName.OURA,
            resource_type="sleep",
            provider_resource_id=resource_id,
            invalidated_at=datetime(2026, 8, 21, 8, 0, tzinfo=timezone.utc),
        )

    assert result.changed is True
    assert result.deleted_event_records == 1
    assert result.deleted_data_points == 2
    assert result.deleted_health_scores == 2
    assert result.receipt.revision == 1
    emit.assert_called_once()
    assert db.query(EventRecord).filter(EventRecord.data_source_id == unrelated_source.id).count() == 1
    assert db.query(DataPointSeries).filter(DataPointSeries.data_source_id == unrelated_source.id).count() == 1


def test_invalidation_is_idempotent_and_tombstone_blocks_late_oura_poll(db: Session) -> None:
    user = UserFactory()
    service = WellnessSourceInvalidationService()
    resource_id = "oura-spo2-123"

    with patch("app.services.wellness_source_invalidation_service.on_wellness_source_invalidated") as emit:
        first = service.invalidate(
            db,
            user_id=user.id,
            provider=ProviderName.OURA,
            resource_type="daily_spo2",
            provider_resource_id=resource_id,
        )
        second = service.invalidate(
            db,
            user_id=user.id,
            provider=ProviderName.OURA,
            resource_type="daily_spo2",
            provider_resource_id=resource_id,
        )

    assert first.receipt.receipt_id == second.receipt.receipt_id
    assert second.receipt.revision == 1
    assert second.changed is False
    assert emit.call_count == 1

    saved = OuraStrategy().data_247.save_spo2_data(
        db,
        user.id,
        [
            {
                "id": resource_id,
                "day": "2026-08-20",
                "spo2_percentage": {"average": 97.5},
                "breathing_disturbance_index": 1.2,
            }
        ],
    )

    assert int(saved) == 0
    assert db.query(DataPointSeries).count() == 0


def test_repeated_invalidation_repairs_a_reintroduced_fact_and_advances_revision(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, provider=ProviderName.WHOOP, source="whoop", device_model=None)
    service = WellnessSourceInvalidationService()
    resource_id = "whoop-cycle-123"

    with patch("app.services.wellness_source_invalidation_service.on_wellness_source_invalidated") as emit:
        first = service.invalidate(
            db,
            user_id=user.id,
            provider=ProviderName.WHOOP,
            resource_type="recovery",
            provider_resource_id=resource_id,
        )
        # Simulate an old writer that did not yet consult the tombstone.
        DataPointSeriesFactory(
            data_source=source,
            provider_resource_id=resource_id,
            value=Decimal("62"),
            measurement_definition="resting_heart_rate",
            measurement_context="provider_recovery",
        )
        second = service.invalidate(
            db,
            user_id=user.id,
            provider=ProviderName.WHOOP,
            resource_type="recovery",
            provider_resource_id=resource_id,
        )

    assert first.receipt.receipt_id == second.receipt.receipt_id
    assert second.receipt.revision == 2
    assert second.deleted_data_points == 1
    assert second.receipt.deleted.data_points == 1
    assert emit.call_count == 2
    assert db.query(DataPointSeries).count() == 0
