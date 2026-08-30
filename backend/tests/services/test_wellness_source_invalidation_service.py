"""Provider-resource deletion receipts and complete fact fan-out cleanup."""

import re
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch

import pytest
from sqlalchemy.orm import Session

from app.models import (
    DataPointSeries,
    EventRecord,
    HealthScore,
    WellnessSourceInvalidationOutbox,
    WellnessSourceInvalidationReceipt,
)
from app.schemas.enums import HealthScoreCategory, ProviderName
from app.services.providers.oura.strategy import OuraStrategy
from app.services.wellness_source_invalidation_service import WellnessSourceInvalidationService
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    HealthScoreFactory,
    SeriesTypeDefinitionFactory,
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
        series_type=SeriesTypeDefinitionFactory.get_or_create_heart_rate_variability_rmssd(),
        provider_resource_id=resource_id,
        recorded_at=start + timedelta(hours=1),
        measurement_definition="heart_rate_variability_rmssd",
        measurement_context="overnight",
    )
    DataPointSeriesFactory(
        data_source=source,
        series_type=SeriesTypeDefinitionFactory.get_or_create_heart_rate(),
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

    def assert_committed() -> None:
        assert db.query(EventRecord).filter(EventRecord.data_source_id == source.id).count() == 0
        assert db.query(DataPointSeries).filter(DataPointSeries.data_source_id == source.id).count() == 0
        assert db.query(HealthScore).filter(HealthScore.user_id == user.id).count() == 0
        assert db.query(WellnessSourceInvalidationReceipt).count() == 1
        deliveries = db.query(WellnessSourceInvalidationOutbox).all()
        assert {delivery.event_type for delivery in deliveries} == {
            "heart_rate.created",
            "heart_rate_variability.created",
            "respiratory_rate.created",
            "recovery_score.created",
            "series.heart_rate.created",
            "series.heart_rate_variability_rmssd.created",
            "series.respiratory_rate.created",
            "series.resting_heart_rate.created",
            "sleep.created",
        }
        assert len(deliveries) == 10
        assert len({delivery.delivery_idempotency_key for delivery in deliveries}) == len(deliveries)
        for delivery in deliveries:
            assert len(delivery.delivery_idempotency_key) <= 255
            assert re.fullmatch(r"[a-zA-Z0-9._-]+", delivery.delivery_idempotency_key)
            nested = delivery.payload["data"]["invalidation"]
            assert nested["affected_start"] == start.isoformat().replace("+00:00", "Z")
            assert nested["affected_end"] == (end + timedelta(microseconds=2)).isoformat().replace("+00:00", "Z")

    with patch(
        "app.services.wellness_source_invalidation_service.wake_wellness_source_invalidation_delivery",
        side_effect=assert_committed,
    ) as wake:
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
    wake.assert_called_once()
    assert db.query(EventRecord).filter(EventRecord.data_source_id == unrelated_source.id).count() == 1
    assert db.query(DataPointSeries).filter(DataPointSeries.data_source_id == unrelated_source.id).count() == 1


def test_invalidation_is_idempotent_and_tombstone_blocks_late_oura_poll(db: Session) -> None:
    user = UserFactory()
    service = WellnessSourceInvalidationService()
    resource_id = "oura-spo2-123"

    with patch("app.services.wellness_source_invalidation_service.wake_wellness_source_invalidation_delivery") as wake:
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
    assert wake.call_count == 1
    deliveries = db.query(WellnessSourceInvalidationOutbox).all()
    assert len(deliveries) == 4
    assert {delivery.event_type for delivery in deliveries} == {
        "respiratory_rate.created",
        "series.breathing_disturbance_index.created",
        "series.oxygen_saturation.created",
        "spo2.created",
    }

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


def test_delivery_staging_failure_rolls_back_delete_and_tombstone(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, provider=ProviderName.OURA, source="oura")
    resource_id = "oura-atomic-spo2"
    DataPointSeriesFactory(
        data_source=source,
        provider_resource_id=resource_id,
        recorded_at=datetime(2026, 8, 20, tzinfo=timezone.utc),
    )
    db.commit()
    service = WellnessSourceInvalidationService()

    with (
        patch.object(service.delivery_repository, "enqueue", side_effect=RuntimeError("outbox unavailable")),
        pytest.raises(RuntimeError, match="outbox unavailable"),
    ):
        service.invalidate(
            db,
            user_id=user.id,
            provider=ProviderName.OURA,
            resource_type="daily_spo2",
            provider_resource_id=resource_id,
        )

    db.rollback()
    assert db.query(DataPointSeries).filter_by(provider_resource_id=resource_id).count() == 1
    assert db.query(WellnessSourceInvalidationReceipt).count() == 0
    assert db.query(WellnessSourceInvalidationOutbox).count() == 0


def test_health_score_family_snapshot_has_exact_half_open_range(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, provider=ProviderName.OURA, source="oura")
    resource_id = "oura-readiness-family-range"
    first_at = datetime(2026, 8, 20, 6, tzinfo=timezone.utc)
    last_at = first_at + timedelta(days=1)
    for recorded_at in (first_at, last_at):
        HealthScoreFactory(
            data_source=source,
            provider=ProviderName.OURA,
            provider_resource_id=resource_id,
            category=HealthScoreCategory.READINESS,
            recorded_at=recorded_at,
        )

    mutation = WellnessSourceInvalidationService().repository.invalidate_resource(
        db,
        user_id=user.id,
        provider=ProviderName.OURA,
        resource_type="daily_readiness",
        provider_resource_id=resource_id,
        invalidated_at=last_at + timedelta(hours=1),
    )

    assert len(mutation.health_score_families) == 1
    family = mutation.health_score_families[0]
    assert family.category == "readiness"
    assert family.affected_start == first_at
    assert family.affected_end == last_at + timedelta(microseconds=1)


def test_repeated_invalidation_repairs_a_reintroduced_fact_and_advances_revision(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(user=user, provider=ProviderName.WHOOP, source="whoop", device_model=None)
    service = WellnessSourceInvalidationService()
    resource_id = "whoop-cycle-123"

    with patch("app.services.wellness_source_invalidation_service.wake_wellness_source_invalidation_delivery") as wake:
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
            series_type=SeriesTypeDefinitionFactory.get_or_create_resting_heart_rate(),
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
    assert wake.call_count == 2
    deliveries = db.query(WellnessSourceInvalidationOutbox).all()
    deliveries_by_revision = {
        revision: [delivery for delivery in deliveries if delivery.revision == revision] for revision in (1, 2)
    }
    assert len(deliveries_by_revision[1]) == 9
    assert len(deliveries_by_revision[2]) == 9
    assert {
        delivery.payload["data"]["invalidation"]["deleted"]["data_points"] for delivery in deliveries_by_revision[1]
    } == {0}
    assert {
        delivery.payload["data"]["invalidation"]["deleted"]["data_points"] for delivery in deliveries_by_revision[2]
    } == {1}
    assert db.query(DataPointSeries).count() == 0
