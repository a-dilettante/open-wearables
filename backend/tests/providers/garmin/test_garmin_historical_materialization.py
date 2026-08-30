"""Historical-only Garmin 24/7 materialization evidence."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import MeasurementContext
from app.schemas.model_crud.activities import EventRecordCreate, TimeSeriesSampleCreate
from app.services.providers.garmin.data_247 import Garmin247Data
from app.services.providers.garmin.oauth import GarminOAuth
from app.services.providers.materialization import IndexedProviderItem


@pytest.fixture
def garmin_247() -> Garmin247Data:
    connection_repo = UserConnectionRepository()
    oauth = GarminOAuth(
        user_repo=MagicMock(),
        connection_repo=connection_repo,
        provider_name="garmin",
        api_base_url="https://apis.garmin.com",
    )
    return Garmin247Data("garmin", "https://apis.garmin.com", oauth)


def test_preserves_original_indexes_and_bounded_drops(garmin_247: Garmin247Data) -> None:
    db = MagicMock()
    items = [
        IndexedProviderItem.garmin("hrv", 2, {"summaryId": "invalid"}),
        IndexedProviderItem.garmin(
            "hrv",
            7,
            {"summaryId": "duplicate", "startTimeInSeconds": 1_705_276_800, "lastNightAvg": 42},
        ),
        IndexedProviderItem.garmin(
            "hrv",
            11,
            {"summaryId": "duplicate", "startTimeInSeconds": 1_705_276_800, "lastNightAvg": 42},
        ),
    ]
    canonical_id = uuid4()

    with (
        patch.object(garmin_247.data_point_repo, "bulk_create"),
        patch.object(garmin_247, "_resolve_persisted_metric_ids", return_value=(canonical_id,)),
    ):
        result = garmin_247.process_historical_items(db, uuid4(), "hrv", items)

    assert [item.original_index for item in result.items] == [2, 7, 11]
    assert [item.disposition for item in result.items] == ["dropped", "canonicalized", "dropped"]
    assert result.items[0].drop_reason == "validation_error"
    assert result.items[1].canonical_metric_ids == (canonical_id,)
    assert result.items[2].drop_reason == "duplicate"
    assert result.accepted_items == 3
    assert result.persisted_items == 1
    db.commit.assert_not_called()


def test_dailies_returns_resolved_database_ids_without_commit(garmin_247: Garmin247Data) -> None:
    db = MagicMock()
    canonical_ids = (uuid4(), uuid4(), uuid4())
    item = IndexedProviderItem.garmin(
        "dailies",
        5,
        {
            "summaryId": "daily-5",
            "startTimeInSeconds": 1_705_276_800,
            "steps": 12_345,
            "restingHeartRateInBeatsPerMinute": 54,
        },
    )

    with (
        patch.object(garmin_247.data_point_repo, "bulk_create") as bulk_create,
        patch.object(garmin_247, "_resolve_persisted_metric_ids", return_value=canonical_ids) as resolve,
    ):
        result = garmin_247.process_historical_items(db, uuid4(), "dailies", [item])

    bulk_create.assert_called_once()
    resolve.assert_called_once()
    assert result.items[0].canonical_metric_ids == canonical_ids
    assert result.items[0].normalized_values["metrics"]
    assert result.accepted_items == 1
    assert result.persisted_items == 1
    assert result.canonical_row_count == 3
    db.flush.assert_called_once()
    db.commit.assert_not_called()


def test_sleep_returns_actual_record_ids_and_never_commits(garmin_247: Garmin247Data) -> None:
    db = MagicMock()
    item = IndexedProviderItem.garmin(
        "sleeps",
        9,
        {
            "summaryId": "sleep-9",
            "startTimeInSeconds": 1_705_273_200,
            "durationInSeconds": 28_800,
            "deepSleepDurationInSeconds": 7_200,
            "lightSleepDurationInSeconds": 14_400,
            "remSleepInSeconds": 5_400,
            "naps": [{"napStartTimeInSeconds": 1_705_240_000, "napDurationInSeconds": 1_200}],
        },
    )

    def persist(_db: MagicMock, record: EventRecordCreate) -> SimpleNamespace:
        return SimpleNamespace(id=record.id)

    with (
        patch(
            "app.services.providers.garmin.data_247.event_record_service.create_and_flush", side_effect=persist
        ) as create,
        patch("app.services.providers.garmin.data_247.event_record_service.create_detail_and_flush") as create_detail,
    ):
        result = garmin_247.process_historical_items(db, uuid4(), "sleeps", [item])

    assert result.items[0].disposition == "canonicalized"
    assert len(result.items[0].canonical_sleep_ids) == 2
    assert result.canonical_row_count == 2
    assert create.call_count == 2
    assert create_detail.call_count == 2
    db.commit.assert_not_called()


def test_historical_sleep_materializes_the_same_source_specific_physiology_as_live(
    garmin_247: Garmin247Data,
) -> None:
    db = MagicMock()
    payload = {
        "summaryId": "sleep-physiology",
        "startTimeInSeconds": 1_705_273_200,
        "durationInSeconds": 28_800,
        "deepSleepDurationInSeconds": 7_200,
        "lightSleepDurationInSeconds": 14_400,
        "remSleepInSeconds": 5_400,
        "averageHeartRate": 52,
        "respirationAvg": 13.4,
        "avgOxygenSaturation": 96,
        "sleepHRV": {"lastNightAvg": 47},
    }
    item = IndexedProviderItem.garmin("sleeps", 4, payload)
    canonical_metric_ids = tuple(uuid4() for _ in range(4))
    captured_samples: list[TimeSeriesSampleCreate] = []

    def persist(_db: MagicMock, record: EventRecordCreate) -> SimpleNamespace:
        return SimpleNamespace(id=record.id)

    def persist_samples(_db: MagicMock, samples: list[TimeSeriesSampleCreate]) -> None:
        captured_samples.extend(samples)

    with (
        patch(
            "app.services.providers.garmin.data_247.event_record_service.create_and_flush",
            side_effect=persist,
        ),
        patch("app.services.providers.garmin.data_247.event_record_service.create_detail_and_flush"),
        patch.object(garmin_247.data_point_repo, "bulk_create", side_effect=persist_samples),
        patch.object(
            garmin_247,
            "_resolve_persisted_metric_ids",
            return_value=canonical_metric_ids,
        ),
    ):
        result = garmin_247.process_historical_items(db, uuid4(), "sleeps", [item])

    assert result.items[0].disposition == "canonicalized"
    assert len(result.items[0].canonical_sleep_ids) == 1
    assert result.items[0].canonical_metric_ids == canonical_metric_ids
    assert {sample.measurement_definition for sample in captured_samples} == {
        "sleep_heart_rate_average",
        "respiratory_rate_average",
        "oxygen_saturation_average",
        "hrv_rmssd",
    }
    assert all(sample.measurement_context == MeasurementContext.OVERNIGHT for sample in captured_samples)
    assert all(sample.provider_resource_id == "sleep-physiology" for sample in captured_samples)
    assert {metric["measurement_definition"] for metric in result.items[0].normalized_values["metrics"]} == {
        sample.measurement_definition for sample in captured_samples
    }
    db.commit.assert_not_called()


@pytest.mark.parametrize(
    ("summary_type", "payload", "expected_definitions", "expected_contexts"),
    [
        (
            "allDayRespiration",
            {
                "summaryId": "respiration-1",
                "startTimeInSeconds": 1_705_276_800,
                "avgWakingRespirationValue": 14.2,
                "timeOffsetRespirationValues": {"60": 13.8},
            },
            {"respiratory_rate_average", "respiratory_rate"},
            {MeasurementContext.WAKING, MeasurementContext.RAW},
        ),
        (
            "pulseox",
            {
                "summaryId": "pulseox-1",
                "startTimeInSeconds": 1_705_276_800,
                "avgSpo2": 96,
                "timeOffsetSpo2Values": {"60": 97},
            },
            {"oxygen_saturation_average", "oxygen_saturation"},
            {MeasurementContext.RAW},
        ),
    ],
)
def test_historical_respiration_and_pulseox_are_canonicalized_with_context(
    garmin_247: Garmin247Data,
    summary_type: str,
    payload: dict[str, object],
    expected_definitions: set[str],
    expected_contexts: set[MeasurementContext],
) -> None:
    db = MagicMock()
    item = IndexedProviderItem.garmin(summary_type, 3, payload)
    captured_samples: list[TimeSeriesSampleCreate] = []

    def persist_samples(_db: MagicMock, samples: list[TimeSeriesSampleCreate]) -> None:
        captured_samples.extend(samples)

    with (
        patch.object(garmin_247.data_point_repo, "bulk_create", side_effect=persist_samples),
        patch.object(
            garmin_247,
            "_resolve_persisted_metric_ids",
            return_value=tuple(uuid4() for _ in range(2)),
        ),
    ):
        result = garmin_247.process_historical_items(db, uuid4(), summary_type, [item])

    assert result.items[0].disposition == "canonicalized"
    assert len(result.items[0].canonical_metric_ids) == 2
    assert {sample.measurement_definition for sample in captured_samples} == expected_definitions
    assert {sample.measurement_context for sample in captured_samples} == expected_contexts
    assert all(sample.provider_resource_id == payload["summaryId"] for sample in captured_samples)
    db.commit.assert_not_called()


def test_infrastructure_failures_propagate_for_transaction_retry(garmin_247: Garmin247Data) -> None:
    db = MagicMock()
    item = IndexedProviderItem.garmin(
        "hrv",
        3,
        {"summaryId": "hrv-3", "startTimeInSeconds": 1_705_276_800, "lastNightAvg": 42},
    )

    with (
        patch.object(garmin_247.data_point_repo, "bulk_create", side_effect=RuntimeError("database unavailable")),
        pytest.raises(RuntimeError, match="database unavailable"),
    ):
        garmin_247.process_historical_items(db, uuid4(), "hrv", [item])

    db.commit.assert_not_called()


def test_unsupported_types_are_explicit_drops(garmin_247: Garmin247Data) -> None:
    db = MagicMock()
    item = IndexedProviderItem.garmin("epochs", 4, {"summaryId": "epoch-4"})

    result = garmin_247.process_historical_items(db, uuid4(), "epochs", [item])

    assert result.items[0].drop_reason == "unsupported_type"
    db.flush.assert_not_called()
    db.commit.assert_not_called()
