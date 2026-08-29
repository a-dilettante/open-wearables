"""Typed historical Garmin workout materialization regressions."""

from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

from app.services.providers.garmin.workouts import GarminWorkouts
from app.services.providers.materialization import IndexedProviderItem


def test_activity_details_unwraps_summary_without_losing_original_evidence() -> None:
    workouts = GarminWorkouts(
        workout_repo=MagicMock(),
        connection_repo=MagicMock(),
        provider_name="garmin",
        api_base_url="https://apis.garmin.com",
        oauth=MagicMock(),
    )
    db = MagicMock()
    user_id = uuid4()
    canonical_id = uuid4()
    item = IndexedProviderItem.garmin(
        "activityDetails",
        17,
        {
            "summary": {
                "userId": "garmin-user",
                "activityId": "activity-17",
                "summaryId": "summary-17",
                "activityType": "RUNNING",
                "startTimeInSeconds": 1_705_309_200,
                "durationInSeconds": 3_600,
                "deviceName": "Garmin Forerunner",
                "distanceInMeters": 10_000,
                "activeKilocalories": 650,
            },
            "samples": [{"startTimeInSeconds": 1_705_309_200, "heartRate": 145}],
        },
    )

    with (
        patch(
            "app.services.providers.garmin.workouts.event_record_service.create_and_flush",
            return_value=SimpleNamespace(id=canonical_id),
        ) as create,
        patch("app.services.providers.garmin.workouts.event_record_service.bulk_create_details") as create_details,
    ):
        result = workouts.process_push_activities(db, user_id, [item])

    assert result.accepted_items == 1
    assert result.persisted_items == 1
    assert result.items[0].original_index == 17
    assert result.items[0].item_key == "workouts:17"
    assert result.items[0].provider_item_id == "activity-17"
    assert result.items[0].canonical_workout_ids == (canonical_id,)
    assert result.items[0].normalized_values["workout"]["external_id"] == "activity-17"
    create.assert_called_once()
    create_details.assert_called_once()
    db.commit.assert_not_called()
