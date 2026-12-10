"""Offline transport and projection invariants for Garmin Personal API."""

import base64
import io
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock
from uuid import uuid4
from zipfile import ZipFile

import httpx
import pytest
from pydantic import JsonValue
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord
from app.repositories.data_point_series_repository import WriteCounts
from app.schemas.enums import SeriesType
from app.schemas.model_crud.activities import TimeSeriesSampleCreate
from app.services.fit_recording import FitRecording
from app.services.providers.garmin import personal_normalizer
from app.services.providers.garmin.personal_client import (
    PAGE_SIZE,
    PERSONAL_ENDPOINT_BY_KEY,
    PERSONAL_ENDPOINTS,
    GarminPersonalClient,
    GarminPersonalError,
)
from app.services.providers.garmin.personal_normalizer import (
    NORMALIZER_VERSION,
    build_personal_projection,
    extract_personal_fit_files,
    normalize_personal_page,
    personal_fit_legs,
    personal_projection_version,
)
from tests.factories import UserFactory


def test_catalogue_covers_every_published_get_once() -> None:
    assert len(PERSONAL_ENDPOINTS) == len({item.path for item in PERSONAL_ENDPOINTS}) == 27
    assert PERSONAL_ENDPOINT_BY_KEY["daily_summary"].window_days == 1
    assert PERSONAL_ENDPOINT_BY_KEY["weight_all"].domain == "weight"
    assert PERSONAL_ENDPOINT_BY_KEY["maxmet"].domain == "vo2_max"


def test_plain_text_token_uses_exp_claim_without_exposing_key() -> None:
    expiry = datetime.now(timezone.utc) + timedelta(days=1)
    payload = base64.urlsafe_b64encode(json.dumps({"exp": int(expiry.timestamp())}).encode()).decode().rstrip("=")
    token = f"header.{payload}.signature"

    def respond(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.headers["Accept"] == "*/*"
        assert request.headers["Authorization"] == "ApiKey test-secret"
        return httpx.Response(200, text=token)

    result = GarminPersonalClient("test-secret", transport=httpx.MockTransport(respond)).obtain_token()
    assert result.access_token == token
    assert result.expires_at.tzinfo == timezone.utc
    assert token not in repr(result)


def test_activity_pagination_includes_children_and_only_stops_after_short_page() -> None:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=[{"activityId": n} for n in range(PAGE_SIZE)])

    client = GarminPersonalClient("test", transport=httpx.MockTransport(respond))
    page = client.fetch_page(PERSONAL_ENDPOINT_BY_KEY["activities"], None, None, "99", "bearer")
    assert page.next_cursor == str(99 + PAGE_SIZE)
    assert requests[0].url.params["excludeChildren"] == "false"
    assert requests[0].url.params["start"] == "99"
    assert "startDate" not in requests[0].url.params


def test_date_query_and_envelope_preserve_unmatched_fields() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.url.params["startDate"] == "2025-01-01"
        assert request.url.params["endDate"] == "2025-01-30"
        return httpx.Response(200, json={"data": [{"calendarDate": "2025-01-01"}], "newField": 42})

    client = GarminPersonalClient("test", transport=httpx.MockTransport(respond))
    page = client.fetch_page(
        PERSONAL_ENDPOINT_BY_KEY["daily_summaries"], date(2025, 1, 1), date(2025, 1, 30), None, "bearer"
    )
    assert page.records == [{"data": [{"calendarDate": "2025-01-01"}], "newField": 42}]
    with pytest.raises(ValueError, match="range exceeds"):
        client.fetch_page(
            PERSONAL_ENDPOINT_BY_KEY["daily_summaries"], date(2025, 1, 1), date(2026, 1, 1), None, "bearer"
        )


def test_provider_error_keeps_status_retry_after_but_excludes_body_and_credentials() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "120"}, text="secret provider body")

    client = GarminPersonalClient("private-key", transport=httpx.MockTransport(respond))
    with pytest.raises(GarminPersonalError) as error:
        client.fetch_page(PERSONAL_ENDPOINT_BY_KEY["profile"], None, None, None, "private-token")
    assert error.value.status_code == 429
    assert error.value.retry_after == "120"
    assert "secret" not in str(error.value)
    assert "private" not in str(error.value)


def test_activity_detail_preserves_metric_values_and_utc_without_double_counting_parent() -> None:
    payload = {
        "activityId": 123,
        "activityName": "Morning run",
        "activityTypeDTO": {"typeKey": "running"},
        "summaryDTO": {
            "startTimeGMT": "2025-01-02T08:00:00",
            "distance": 12345.67,
            "duration": 3600,
            "averageHR": 145,
            "averagePower": 220,
        },
    }
    projection = build_personal_projection(uuid4(), "activity", [payload])
    assert projection.records[0].external_id == "123"
    assert projection.records[0].start_datetime == datetime(2025, 1, 2, 8, tzinfo=timezone.utc)
    assert float(projection.workout_details[0].distance) == 12345.67
    assert projection.workout_details[0].average_watts == 220
    payload["isMultiSportParent"] = True
    assert not build_personal_projection(uuid4(), "activity", [payload]).records


@pytest.mark.parametrize("endpoint", ["activities", "activity"])
@pytest.mark.parametrize(
    ("local", "offset"),
    [
        ("2025-01-02T01:30:00", "+00:00"),
        ("2025-01-01T20:30:00", "-05:00"),
        ("2025-01-02T07:00:00", "+05:30"),
        ("2025-01-02T01:30:00+03:00", None),
        ("2025-01-02", None),
        ("2025-01-03T01:30:00", None),
        (None, None),
    ],
)
def test_activity_pairs_garmin_local_and_utc_clocks(endpoint: str, local: str | None, offset: str | None) -> None:
    summary = {
        "startTimeGMT": "2025-01-02T01:30:00",
        "startTimeLocal": local,
        "duration": 3600,
    }
    payload: dict[str, JsonValue] = {"activityId": 123}
    if endpoint == "activity":
        payload["summaryDTO"] = summary
    else:
        payload.update(summary)
    record = build_personal_projection(uuid4(), endpoint, [payload]).records[0]
    assert record.start_datetime == datetime(2025, 1, 2, 1, 30, tzinfo=timezone.utc)
    assert record.zone_offset == offset


def test_activity_replay_repairs_offset_in_place_and_keeps_it_on_sparse_update(db: Session) -> None:
    user = UserFactory()
    payload: dict[str, JsonValue] = {
        "activityId": 123,
        "startTimeGMT": "2025-01-02T01:30:00",
        "duration": 3600,
    }
    recordings = (
        select(EventRecord).join(DataSource).where(DataSource.user_id == user.id, EventRecord.external_id == "123")
    )

    normalize_personal_page(db, user.id, "activities", [payload])
    original = db.scalars(recordings).one()
    original_id = original.id
    assert original.zone_offset is None

    with_local_start = {**payload, "startTimeLocal": "2025-01-02T01:30:00"}
    normalize_personal_page(db, user.id, "activities", [with_local_start])
    normalize_personal_page(db, user.id, "activities", [with_local_start])
    normalize_personal_page(db, user.id, "activities", [payload])

    repaired = db.scalars(recordings.execution_options(populate_existing=True)).one()
    assert repaired.id == original_id
    assert repaired.zone_offset == "+00:00"


def test_weight_grams_become_kg_and_negative_missing_sensor_values() -> None:
    projection = build_personal_projection(
        uuid4(), "weight_all", [{"weight": 72500.0, "bodyFat": 0, "timestampGMT": "2025-01-02T08:00:00Z"}]
    )
    by_type = {sample.series_type: sample.value for sample in projection.samples}
    assert by_type[SeriesType.weight] == Decimal("72.5")
    assert by_type[SeriesType.body_fat_percentage] == 0
    heart = build_personal_projection(
        uuid4(), "heart_rate", [{"heartRateValues": [[1735804800000, -1], [1735804860000, 70]]}]
    )
    assert len(heart.samples) == 1
    assert heart.samples[0].value == 70


def test_weight_range_page_reports_grams_and_stores_kg() -> None:
    # Shape and magnitude of an archived Personal ``weight`` page: weight-service sends grams.
    measurement: dict[str, JsonValue] = {
        "bmi": None,
        "date": 1756199171000,
        "weight": 74099.0,
        "bodyFat": None,
        "sourceType": "MANUAL",
        "calendarDate": "2025-08-26",
        "timestampGMT": 1756195571000,
    }
    page: dict[str, JsonValue] = {
        "totalAverage": {"weight": 75299.5},
        "dailyWeightSummaries": [
            {"summaryDate": "2025-08-26", "latestWeight": measurement, "allWeightMetrics": [measurement]}
        ],
    }
    projection = build_personal_projection(uuid4(), "weight", [page])
    [sample] = projection.samples
    assert sample.series_type == SeriesType.weight
    assert sample.value == Decimal("74.099")
    assert sample.recorded_at == datetime(2025, 8, 26, 8, 6, 11, tzinfo=timezone.utc)


def test_weight_fix_reprojects_weight_pages_without_replaying_originals() -> None:
    assert personal_projection_version("weight") == personal_projection_version("weight_all")
    assert personal_projection_version("weight") != NORMALIZER_VERSION
    assert personal_projection_version("activity_files") == NORMALIZER_VERSION
    assert personal_projection_version("hrv") == NORMALIZER_VERSION


def test_v2_nested_daily_fields_and_reading_descriptor_order() -> None:
    projection = build_personal_projection(
        uuid4(),
        "daily_summaries",
        [
            {
                "data": [
                    {
                        "calendarDate": "2025-01-02",
                        "movement": {"steps": {"value": 10000, "distanceInMeters": 8000}},
                        "heartRate": {"restingValue": 44},
                        "calories": {"burnedActive": 500},
                        "bodyBattery": {"maxValue": 95},
                    }
                ]
            }
        ],
    )
    assert {s.series_type: s.value for s in projection.samples}[SeriesType.resting_heart_rate] == 44
    assert all(s.recorded_at.tzinfo == timezone.utc for s in projection.samples)
    assert projection.scores[0].value == 95
    heart = build_personal_projection(
        uuid4(),
        "heart_rate",
        [
            {
                "heartRateValueDescriptors": [{"index": 1, "key": "timestamp"}, {"index": 0, "key": "heartrate"}],
                "heartRateValues": [[70, 1735804860000]],
            }
        ],
    )
    assert heart.samples[0].value == 70
    assert heart.samples[0].recorded_at.year == 2025


def test_sleep_utc_milliseconds_and_naps() -> None:
    projection = build_personal_projection(
        uuid4(),
        "sleep",
        [
            {
                "id": 123,
                "calendarDate": "2025-01-02",
                "sleepStartTimestampGMT": 1735776000000,
                "sleepEndTimestampGMT": 1735804800000,
                "sleepTimeSeconds": 27000,
                "deepSleepSeconds": 3600,
                "sleepScores": {"overall": {"value": 91}},
                "dailyNapDTOS": [
                    {
                        "napStartTimestampGMT": "2025-01-02T13:00:00Z",
                        "napEndTimestampGMT": "2025-01-02T13:30:00Z",
                        "napTimeSec": 1800,
                    }
                ],
            }
        ],
    )
    assert len(projection.records) == 2
    assert projection.sleep_details[0].sleep_total_duration_minutes == 450
    assert projection.sleep_details[1].is_nap
    assert projection.scores[0].value == 91


def test_zip_extraction_filters_non_fit_and_rejects_traversal() -> None:
    stream = io.BytesIO()
    with ZipFile(stream, "w") as archive:
        archive.writestr("activity.fit", b"fit bytes")
        archive.writestr("notes.txt", b"ignored")
    assert extract_personal_fit_files(stream.getvalue()) == [b"fit bytes"]
    stream = io.BytesIO()
    with ZipFile(stream, "w") as archive:
        archive.writestr("../activity.fit", b"unsafe")
    with pytest.raises(ValueError, match="unsafe"):
        extract_personal_fit_files(stream.getvalue())


def test_nutrition_meal_totals_and_signed_food_events_preserve_metric_nutrients() -> None:
    projection = build_personal_projection(
        uuid4(),
        "nutrition",
        [
            {
                "mealDate": "2025-01-02",
                "mealDetails": [
                    {
                        "meal": {"mealId": 2, "mealName": "Breakfast", "defaultMealName": "BREAKFAST"},
                        "mealNutritionContent": {"calories": 450, "carbs": 55, "protein": 25, "fat": 12},
                        "loggedFoods": [
                            {"servingQty": 2, "nutritionContent": {"calories": 200, "sodium": 100, "vitaminD": 2}},
                            {"servingQty": -1, "nutritionContent": {"calories": 200, "sodium": 100, "vitaminD": 2}},
                        ],
                    }
                ],
            }
        ],
    )
    assert len(projection.meals) == 1
    record, detail = projection.meals[0]
    assert record.external_id == "nutrition:2025-01-02:2"
    assert detail.nutrients[SeriesType.dietary_energy_consumed] == 450
    assert detail.nutrients[SeriesType.dietary_sodium] == 100  # mg stays mg
    assert detail.nutrients[SeriesType.dietary_vitamin_d] == 2  # mcg stays mcg
    assert not projection.samples  # No duplicate dietary time series beside the meal.


def test_hydration_fitness_age_and_reproductive_records_are_distinct() -> None:
    owner = uuid4()
    hydration = build_personal_projection(owner, "hydration", [{"calendarDate": "2025-01-02", "valueInML": 2250}])
    assert hydration.samples[0].series_type == SeriesType.hydration
    assert hydration.samples[0].value == 2250
    age = build_personal_projection(owner, "fitness_age", [{"fitnessAge": 28.5, "lastUpdated": "2025-01-02T12:00:00Z"}])
    assert age.samples[0].series_type == SeriesType.garmin_fitness_age
    assert float(age.samples[0].value) == 28.5
    cycle = build_personal_projection(
        owner,
        "menstrual_cycle_day",
        [
            {
                "daySummary": {
                    "startDate": {"date": "2025-01-01T00:00:00Z"},
                    "predictedCycleLength": 28,
                    "currentPhase": 2,
                    "dayInCycle": 5,
                    "cycleType": "REGULAR",
                    "pregnancyCycle": False,
                }
            }
        ],
    )
    assert cycle.records[0].category == "menstrual_cycle"
    assert cycle.cycle_details[0].day_in_cycle == 5
    assert cycle.cycle_details[0].current_phase == 2
    assert cycle.cycle_details[0].pregnancy_snapshot is None


def test_activity_records_and_configured_zones_do_not_invent_historical_zone_bounds() -> None:
    projection = build_personal_projection(
        uuid4(),
        "activities",
        [
            {
                "activityId": 123,
                "activityType": {"typeKey": "running"},
                "startTimeGMT": "2025-01-02T08:00:00",
                "duration": 3600,
                "vO2MaxValue": 55,
                "hrTimeInZone_1": 600,
                "hrTimeInZone_2": 1200,
                "powerTimeInZone_1": 300,
            }
        ],
    )
    assert projection.samples[0].series_type == SeriesType.vo2_max
    assert projection.workout_details[0].hr_zones.zones[0].seconds == 600
    assert projection.workout_details[0].hr_zones.zones[0].max_bpm is None
    assert projection.workout_details[0].power_zones.zones[0].seconds == 300
    configured = build_personal_projection(uuid4(), "heart_rate_zones", [{"zone1Floor": 100, "maxHeartRateUsed": 190}])
    assert not configured.records
    assert not configured.samples


def test_activity_download_accepts_provider_binary_content_type() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        assert request.headers["Accept"] == "*/*"
        assert request.url.path == "/download-service/files/activity/123"
        return httpx.Response(200, content=b"archive", headers={"Content-Type": "application/octet-stream"})

    client = GarminPersonalClient("test", transport=httpx.MockTransport(respond))
    assert client.download_activity("123", "bearer") == b"archive"


def test_spo2_uses_hourly_averages_when_individual_readings_are_null() -> None:
    result = build_personal_projection(
        uuid4(),
        "spo2",
        [
            {
                "spO2SingleValues": None,
                "spO2HourlyAveragesDescriptorList": [
                    {"spo2ValueDescIndex": 0, "spo2ValueDescKey": "timestamp"},
                    {"spo2ValueDescIndex": 1, "spo2ValueDescKey": "spo2Level"},
                ],
                "spO2HourlyAverages": [[1735804860000, 97], [1735808460000, -1]],
            }
        ],
    )
    assert len(result.samples) == 1
    assert result.samples[0].series_type == SeriesType.oxygen_saturation
    assert result.samples[0].value == 97


def test_parent_fit_associates_explicit_child_sport_and_time_without_sample_duplication() -> None:
    owner = uuid4()
    start = datetime(2025, 1, 2, 8, tzinfo=timezone.utc)
    boundary = start + timedelta(minutes=10)
    parsed = FitRecording(
        samples=[
            TimeSeriesSampleCreate(
                id=uuid4(), user_id=owner, source="garmin", recorded_at=at, series_type=SeriesType.heart_rate, value=120
            )
            for at in (start, boundary, boundary + timedelta(minutes=1))
        ],
        segments=[
            {"kind": "session", "start_time": start.isoformat(), "elapsed_seconds": 600, "sport": "cycling"},
            {"kind": "session", "start_time": boundary.isoformat(), "elapsed_seconds": 300, "sport": "running"},
            {"kind": "lap", "start_time": start.isoformat(), "elapsed_seconds": 600, "distance_meters": 5000},
            {"kind": "lap", "start_time": boundary.isoformat(), "elapsed_seconds": 300, "distance_meters": 1000},
        ],
    )
    children = [
        {
            "activityId": 101,
            "parentId": 99,
            "startTimeGMT": start.isoformat(),
            "activityType": {"typeKey": "road_biking"},
        },
        {
            "activityId": 102,
            "parentId": 99,
            "startTimeGMT": boundary.isoformat(),
            "activityType": {"typeKey": "running"},
        },
        {
            "activityId": 103,
            "parentId": 98,
            "startTimeGMT": boundary.isoformat(),
            "activityType": {"typeKey": "running"},
        },
    ]
    legs = personal_fit_legs(parsed, "99", children)
    assert [leg.activity_id for leg in legs] == ["101", "102"]
    assert [len(leg.samples) for leg in legs] == [1, 2]
    assert all(sample.parent_external_id == "102" for sample in legs[1].samples)
    assert legs[1].segments[0]["parent_activity_id"] == "99"
    assert legs[1].segments[1]["distance_meters"] == 1000
    ambiguous = children + [{**children[1], "activityId": 104}]
    assert [leg.activity_id for leg in personal_fit_legs(parsed, "99", ambiguous)] == ["101"]
    assert personal_fit_legs(parsed, "99", [{**children[0], "activityType": {"typeKey": "swimming"}}]) == []


@pytest.mark.parametrize(
    ("endpoint", "window"),
    [
        ("steps", 28),
        ("stress", 28),
        ("sleep_summaries", 31),
        ("hydration", 31),
        ("body_battery", 31),
        ("daily_summaries", 365),
    ],
)
def test_published_date_window_limits_reject_oversized_requests(endpoint: str, window: int) -> None:
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json=[])

    client = GarminPersonalClient("test", transport=httpx.MockTransport(respond))
    start = date(2025, 1, 1)
    spec = PERSONAL_ENDPOINT_BY_KEY[endpoint]
    assert spec.window_days == window
    client.fetch_page(spec, start, start + timedelta(days=window - 1), None, "bearer")
    with pytest.raises(ValueError, match="range exceeds"):
        client.fetch_page(spec, start, start + timedelta(days=window), None, "bearer")
    assert len(requests) == 1


def test_fit_receipt_collects_successful_writes_and_excludes_failure_or_missing_children(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    repository = MagicMock()
    record = MagicMock(external_id="10")
    repository.get_by_external_id.return_value = record
    monkeypatch.setattr(personal_normalizer, "EventRecordRepository", MagicMock(return_value=repository))
    monkeypatch.setattr(personal_normalizer, "iter_personal_fit_files", MagicMock(return_value=[b"fit", b"fit"]))
    session = {"kind": "session", "index": 0, "elapsed_seconds": 30}
    monkeypatch.setattr(
        personal_normalizer, "parse_fit_recording", MagicMock(return_value=FitRecording(sessions=[session]))
    )
    publish = MagicMock()
    monkeypatch.setattr(personal_normalizer, "publish_garmin_generation", publish)
    save = MagicMock(return_value=WriteCounts(0, 0))
    monkeypatch.setattr(personal_normalizer, "_save_personal_fit_leg", save)
    collector = []
    personal_normalizer.normalize_personal_fit(MagicMock(), uuid4(), "10", b"archive", projected_activity_ids=collector)
    assert collector == ["10"]
    assert publish.call_count == 2
    save.side_effect = ValueError("projection failed")
    collector.clear()
    with pytest.raises(ValueError, match="projection failed"):
        personal_normalizer.normalize_personal_fit(
            MagicMock(), uuid4(), "10", b"archive", projected_activity_ids=collector
        )
    assert collector == []
    save.side_effect = None
    record.external_id = "11"
    repository.get_by_external_id.side_effect = [None, record, None]
    monkeypatch.setattr(personal_normalizer, "iter_personal_fit_files", MagicMock(return_value=[b"fit"]))
    monkeypatch.setattr(personal_normalizer.personal_repository, "activity_children", MagicMock(return_value=[]))
    monkeypatch.setattr(
        personal_normalizer,
        "personal_fit_legs",
        MagicMock(
            return_value=[
                personal_normalizer.PersonalFitLeg("11", [], []),
                personal_normalizer.PersonalFitLeg("12", [], []),
            ]
        ),
    )
    personal_normalizer.normalize_personal_fit(MagicMock(), uuid4(), "10", b"archive", projected_activity_ids=collector)
    assert collector == ["11"]


def test_fit_without_exact_targets_is_unsupported_and_never_published(monkeypatch: pytest.MonkeyPatch) -> None:
    repository = MagicMock()
    repository.get_by_external_id.return_value = None
    monkeypatch.setattr(personal_normalizer, "EventRecordRepository", MagicMock(return_value=repository))
    monkeypatch.setattr(personal_normalizer, "iter_personal_fit_files", MagicMock(return_value=[b"fit"]))
    monkeypatch.setattr(
        personal_normalizer,
        "parse_fit_recording",
        MagicMock(return_value=FitRecording(sessions=[{"kind": "session", "index": 0, "elapsed_seconds": 30}])),
    )
    monkeypatch.setattr(personal_normalizer.personal_repository, "activity_children", MagicMock(return_value=[]))
    publish = MagicMock()
    monkeypatch.setattr(personal_normalizer, "publish_garmin_generation", publish)
    collector = []
    with pytest.raises(personal_normalizer.UnsupportedPersonalOriginalError):
        personal_normalizer.normalize_personal_fit(
            MagicMock(), uuid4(), "10", b"archive", projected_activity_ids=collector
        )
    assert collector == []
    publish.assert_not_called()


def test_retired_weight_all_is_refused_before_any_request() -> None:
    def respond(request: httpx.Request) -> httpx.Response:
        raise AssertionError("weight_all must not reach Garmin")

    client = GarminPersonalClient("test", transport=httpx.MockTransport(respond))
    with pytest.raises(ValueError, match="not synced"):
        client.fetch_page(
            PERSONAL_ENDPOINT_BY_KEY["weight_all"], date(2026, 10, 20), date(2026, 10, 23), None, "bearer"
        )
