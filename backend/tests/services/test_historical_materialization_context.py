# ruff: noqa: D103

"""Source and local-time parity for historical materialization projections."""

from datetime import datetime, timedelta, timezone
from logging import getLogger

from sqlalchemy.orm import Session

from app.schemas.enums import ProviderName
from app.schemas.providers.mobile_sdk import SleepRecord
from app.services.apple.healthkit.import_service import ImportService
from app.services.historical_cloud_materialization_service import HistoricalCloudMaterializationService
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    SleepDetailsFactory,
    UserFactory,
)

RECORDED_AT = datetime(2026, 8, 28, 6, 30, tzinfo=timezone.utc)


def test_apple_metric_projection_preserves_device_type_and_zone_offset(db: Session) -> None:
    user = UserFactory()
    payload = {
        "provider": "apple",
        "sdkVersion": "1.0.0",
        "syncTimestamp": "2026-08-28T07:00:00Z",
        "data": {
            "records": [
                {
                    "id": "resting-heart-rate-1",
                    "type": "HKQuantityTypeIdentifierRestingHeartRate",
                    "unit": "bpm",
                    "value": 51,
                    "startDate": RECORDED_AT.isoformat(),
                    "endDate": RECORDED_AT.isoformat(),
                    "zoneOffset": "+02:00",
                    "source": {
                        "name": "Apple Watch",
                        "bundleIdentifier": "com.apple.health",
                        "productType": "Watch7,5",
                    },
                }
            ]
        },
    }

    result = ImportService(log=getLogger("test")).load_data(db, payload, str(user.id))

    metric = result["canonical_metrics"][0]
    assert metric.zone_offset == "+02:00"
    assert metric.source.source_name == "Apple Watch"
    assert metric.source.device_model == "Watch7,5"
    assert metric.source.device_type == "watch"


def test_apple_sleep_projection_preserves_nap_and_local_offset(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(
        user=user,
        provider=ProviderName.APPLE,
        source="com.apple.health",
        writer_id="com.apple.health",
        original_source_name="Apple Watch",
        device_model="Watch7,5",
        device_type="watch",
    )
    record = EventRecordFactory(
        data_source=source,
        category="sleep",
        type="sleep",
        source_name="Apple Watch",
        start_datetime=RECORDED_AT,
        end_datetime=RECORDED_AT + timedelta(minutes=40),
        zone_offset="-05:00",
    )
    SleepDetailsFactory(event_record=record, is_nap=True)
    db.flush()
    sleep_input = SleepRecord(
        id="nap-1",
        stage="light",
        startDate=record.start_datetime,
        endDate=record.end_datetime,
        zoneOffset=record.zone_offset,
        source={
            "name": "Apple Watch",
            "bundleIdentifier": "com.apple.health",
            "productType": "Watch7,5",
        },
    )

    projected = ImportService(log=getLogger("test"))._resolve_canonical_sleep(
        db,
        [record.id],
        [(sleep_input, "sleep:0")],
    )[0]

    assert projected.zone_offset == "-05:00"
    assert projected.is_nap is True
    assert projected.source.device_type == "watch"


def test_garmin_metric_and_sleep_projections_preserve_context(db: Session) -> None:
    user = UserFactory()
    source = DataSourceFactory(
        user=user,
        provider=ProviderName.GARMIN,
        source="garmin_connect_api",
        original_source_name="Garmin Connect",
        device_model="Forerunner 965",
        device_type="watch",
    )
    sample = DataPointSeriesFactory(
        data_source=source,
        recorded_at=RECORDED_AT,
        zone_offset="+01:00",
    )
    record = EventRecordFactory(
        data_source=source,
        category="sleep",
        type="sleep",
        source_name="Forerunner 965",
        start_datetime=RECORDED_AT,
        end_datetime=RECORDED_AT + timedelta(hours=7),
        zone_offset="+01:00",
    )
    SleepDetailsFactory(event_record=record, is_nap=False)
    db.flush()
    service = HistoricalCloudMaterializationService()

    metric = service._canonical_metrics(db, user.id, {sample.id: ["records:0"]})[0]
    sleep = service._canonical_sleep(db, user.id, {record.id: ["sleep:0"]})[0]

    assert metric.zone_offset == "+01:00"
    assert metric.source.device_type == "watch"
    assert sleep.zone_offset == "+01:00"
    assert sleep.is_nap is False
    assert sleep.source.device_type == "watch"
