"""Historical-only Garmin 24/7 materialization evidence."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest

from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.model_crud.activities import EventRecordCreate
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
