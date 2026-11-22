"""Circle fork H5: every fork ingest path's workout reaches 0.11's summary fields.

0.11 serves ``distance_meters``, ``max_heart_rate_bpm``, ``elevation_gain_meters`` and the energy
behind ``calories_kcal`` from ``event_record_aggregate`` only, so a fork writer that bypasses the
aggregates returns nulls. Each case writes one workout through a real ingest path and reads it back
through ``GET /events/workouts``.

Cases are rows of ``INGEST_PATHS``: a path is a function that writes the workout for a user and
returns the values it wrote.

Strava is not a row of ``INGEST_PATHS``: under Strava's retention terms ``/events/workouts`` serves a
Strava workout masked, and its summary fields are served from a live demand-refresh receipt through
``GET /events/workouts/{id}/detail`` instead (see ``test_strava_summary_fields_...`` below).
"""

import hashlib
import json
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from typing import NamedTuple
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.config import settings
from app.models import EventRecord, GarminPersonalRecord, User
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName
from app.schemas.providers.strava import ActivityJSON as StravaActivityJSON
from app.services.event_record_service import event_record_service
from app.services.providers.api_client_fork import AuthenticatedJsonResponse
from app.services.providers.garmin.personal_normalizer import (
    normalize_personal_fit,
    normalize_personal_page,
    refresh_personal_activity_generations,
)
from app.services.sdk.import_service import ImportService
from app.services.strava_activity_refresh_service import strava_activity_refresh_service
from tests.factories import ApiKeyFactory, UserConnectionFactory, UserFactory
from tests.fixtures.fit_builder_fork import make_distance_fit
from tests.integrations.fork_sdk_workouts import (
    captured_workout_webhooks,
    listed_workouts,
    new_import_service,
    patched_sleep_redis,
    sdk_payload,
    sdk_workout,
)
from tests.utils import api_key_headers

WORKOUT_UUID = "3C8E1F20-5D44-4B19-A6E2-7F0B1C2D3E04"


@pytest.fixture(autouse=True)
def _sleep_redis() -> Iterator[MagicMock]:
    with patched_sleep_redis() as mock_redis:
        yield mock_redis


@pytest.fixture
def import_service() -> ImportService:
    return new_import_service()


class WrittenSummary(NamedTuple):
    """The summary values an ingest path wrote, as ``/events/workouts`` must serve them."""

    distance_meters: float
    max_heart_rate_bpm: int
    elevation_gain_meters: float
    calories_kcal: float


class IngestContext(NamedTuple):
    db: Session
    user: User
    import_service: ImportService


type IngestPath = Callable[[IngestContext], WrittenSummary]


def apple_sdk_create(ctx: IngestContext) -> WrittenSummary:
    written = WrittenSummary(10012.5, 183, 57.0, 612.25)
    workout = sdk_workout(
        WORKOUT_UUID,
        distance_m=written.distance_meters,
        max_hr=written.max_heart_rate_bpm,
        elevation_m=written.elevation_gain_meters,
        active_kcal=written.calories_kcal,
    )
    ctx.import_service.load_data(ctx.db, sdk_payload(workout), user_id=str(ctx.user.id))
    return written


def apple_sdk_rewrite(ctx: IngestContext) -> WrittenSummary:
    """The same HealthKit UUID sent again with different statistics: the rewrite's values are served."""
    apple_sdk_create(ctx)
    written = WrittenSummary(9876.0, 171, 49.5, 598.0)
    workout = sdk_workout(
        WORKOUT_UUID,
        distance_m=written.distance_meters,
        max_hr=written.max_heart_rate_bpm,
        elevation_m=written.elevation_gain_meters,
        active_kcal=written.calories_kcal,
    )
    ctx.import_service.load_data(ctx.db, sdk_payload(workout), user_id=str(ctx.user.id))
    return written


GARMIN_ACTIVITY_ID = 22446688
GARMIN_START = datetime(2025, 3, 11, 6, 30, tzinfo=timezone.utc)


def _garmin_personal_activity(written: WrittenSummary) -> dict[str, object]:
    """One activity as the Personal API's activity endpoints send it (metric SummaryDTO names)."""
    return {
        "activityId": GARMIN_ACTIVITY_ID,
        "activityName": "H5 Personal run",
        "activityType": {"typeKey": "running"},
        "startTimeGMT": GARMIN_START.strftime("%Y-%m-%dT%H:%M:%S"),
        "startTimeLocal": "2025-03-11T07:30:00",
        "duration": 3000,
        "distance": written.distance_meters,
        "maxHR": written.max_heart_rate_bpm,
        "averageHR": 148,
        "elevationGain": written.elevation_gain_meters,
        "calories": written.calories_kcal,
    }


def garmin_personal(ctx: IngestContext) -> WrittenSummary:
    written = WrittenSummary(8042.5, 177, 61.0, 702.0)
    normalize_personal_page(ctx.db, ctx.user.id, "activities", [_garmin_personal_activity(written)])
    ctx.db.commit()
    return written


def garmin_personal_correction(ctx: IngestContext) -> WrittenSummary:
    """The same activity polled again with Garmin's corrected values: the correction is served."""
    garmin_personal(ctx)
    written = WrittenSummary(8100.0, 179, 63.5, 715.5)
    normalize_personal_page(ctx.db, ctx.user.id, "activities", [_garmin_personal_activity(written)])
    ctx.db.commit()
    return written


def garmin_personal_fit_original(ctx: IngestContext) -> WrittenSummary:
    """The activity, then its FIT original published as a recorder generation: the summary is still served.

    The original's record distance is a cumulative stream (series 9002); none of it may become a workout total.
    """
    written = garmin_personal(ctx)
    UserConnectionFactory(user=ctx.user, provider="garmin", auth_mode="personal_api", status=ConnectionStatus.ACTIVE)
    original = make_distance_fit(start_at=GARMIN_START)
    normalize_personal_fit(ctx.db, ctx.user.id, str(GARMIN_ACTIVITY_ID), original)
    ctx.db.commit()
    return written


INGEST_PATHS: dict[str, IngestPath] = {
    "apple_sdk_create": apple_sdk_create,
    "apple_sdk_rewrite": apple_sdk_rewrite,
    "garmin_personal": garmin_personal,
    "garmin_personal_correction": garmin_personal_correction,
    "garmin_personal_fit_original": garmin_personal_fit_original,
}


@pytest.mark.parametrize("path", list(INGEST_PATHS.values()), ids=list(INGEST_PATHS))
def test_workout_summary_fields_are_served_as_written(
    path: IngestPath, db: Session, client: TestClient, import_service: ImportService
) -> None:
    user: User = UserFactory()

    written = path(IngestContext(db=db, user=user, import_service=import_service))
    (row,) = listed_workouts(client, user.id).values()

    served = WrittenSummary(
        distance_meters=row["distance_meters"],
        max_heart_rate_bpm=row["max_heart_rate_bpm"],
        elevation_gain_meters=row["elevation_gain_meters"],
        calories_kcal=row["calories_kcal"],
    )
    assert served == written


# Every extreme a Garmin Personal activity carries, each corrected the way the aggregate upsert would otherwise
# refuse (a max downward, a min upward), and elevation gain that Garmin stops reporting.
PERSONAL_EXTREMES_FIRST = {
    "maxHR": 188,
    "minHR": 92,
    "maxSpeed": 6.4,
    "maxPower": 610,
    "maxElevation": 240.0,
    "minElevation": 12.0,
    "elevationGain": 61.0,
}
PERSONAL_EXTREMES_CORRECTED = {
    "maxHR": 170,
    "minHR": 101,
    "maxSpeed": 5.1,
    "maxPower": 420,
    "maxElevation": 201.0,
    "minElevation": 19.5,
}
SERVED_EXTREMES = {
    "max_heart_rate_bpm": "maxHR",
    "heart_rate_min": "minHR",
    "max_speed": "maxSpeed",
    "max_watts": "maxPower",
    "elev_high": "maxElevation",
    "elev_low": "minElevation",
    "elevation_gain_meters": "elevationGain",
}


def _served_extremes(row: dict) -> dict[str, float | None]:
    return {field: row[field] for field in SERVED_EXTREMES}


def _archive_personal(db: Session, user_id: UUID, endpoint: str, payload: object, original: bytes | None) -> None:
    """A Personal response as the service archives it before projecting it; a re-fetch revises the same row."""
    content = original if original is not None else json.dumps(payload, sort_keys=True).encode()
    key = str(GARMIN_ACTIVITY_ID)
    row = db.query(GarminPersonalRecord).filter_by(user_id=user_id, endpoint=endpoint, resource_key=key).one_or_none()
    if row is None:
        row = GarminPersonalRecord(
            id=uuid4(),
            user_id=user_id,
            endpoint=endpoint,
            request_key=key,
            resource_key=key,
            activity_id=GARMIN_ACTIVITY_ID,
            item_index=0,
            observed_date=GARMIN_START.date(),
            fetched_at=GARMIN_START,
        )
        db.add(row)
    row.payload = {"data": payload}
    row.binary_payload = original
    row.content_hash = hashlib.sha256(content).hexdigest()
    db.flush()


def _poll_personal_activity(db: Session, user_id: UUID, payload: dict[str, object]) -> None:
    """The activity's detail poll, as the Personal service projects it: archive, page, then saved originals."""
    _archive_personal(db, user_id, "activity", payload, None)
    normalize_personal_page(db, user_id, "activity", [payload])
    refresh_personal_activity_generations(db, user_id, [str(GARMIN_ACTIVITY_ID)])
    db.commit()


def test_a_garmin_personal_correction_downward_and_a_dropped_statistic_are_served(
    db: Session, client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A re-poll is the whole workout: it replaces the stored statistics instead of merging with them."""
    monkeypatch.setattr(settings, "workout_owned_detail_read_enabled", True)
    user: User = UserFactory()
    activity = _garmin_personal_activity(WrittenSummary(8042.5, 177, 61.0, 702.0))
    UserConnectionFactory(user=user, provider="garmin", auth_mode="personal_api", status=ConnectionStatus.ACTIVE)
    _poll_personal_activity(db, user.id, {**activity, **PERSONAL_EXTREMES_FIRST})
    # Its archived FIT original, published, so the workout has the owned detail ``/detail`` serves.
    original = make_distance_fit(start_at=GARMIN_START)
    _archive_personal(db, user.id, "activity_files", {"activityId": GARMIN_ACTIVITY_ID}, original)
    normalize_personal_fit(db, user.id, str(GARMIN_ACTIVITY_ID), original)
    db.commit()
    corrected = {key: value for key, value in activity.items() if key != "elevationGain"}
    _poll_personal_activity(db, user.id, {**corrected, **PERSONAL_EXTREMES_CORRECTED})

    expected = {field: PERSONAL_EXTREMES_CORRECTED.get(source) for field, source in SERVED_EXTREMES.items()}
    ((record_id, row),) = listed_workouts(client, user.id).items()
    assert _served_extremes(row) == pytest.approx(expected)
    headers = api_key_headers(ApiKeyFactory().plain_key)
    detail = client.get(f"/api/v1/users/{user.id}/events/workouts/{record_id}/detail", headers=headers)
    assert detail.status_code == 200, detail.text
    # /detail serves a Garmin workout from its generation's recorder snapshot, rebuilt by the poll; that summary
    # carries the 0.10 field subset, without the minima and elevation bounds.
    snapshot_fields = ("max_heart_rate_bpm", "max_speed", "max_watts", "elevation_gain_meters")
    aggregates = detail.json()["aggregates"]
    assert {field: aggregates[field] for field in snapshot_fields} == pytest.approx(
        {field: expected[field] for field in snapshot_fields}
    )
    # The dropped statistic is gone from the detail row too, so nothing falls back to it.
    assert db.get(EventRecord, UUID(record_id)).workout_detail.total_elevation_gain is None


def _personal_list_item(max_hr: int) -> dict[str, object]:
    """The activity as the search list sends it: no minHR, the list's own cadence keys."""
    item = _garmin_personal_activity(WrittenSummary(8042.5, max_hr, 61.0, 702.0))
    return {**item, "averageRunningCadenceInStepsPerMinute": 172.0}


def _personal_detail_item(max_hr: int, min_hr: int) -> dict[str, object]:
    """The activity as its detail endpoint sends it: the whole summary, minHR and the detail cadence key included."""
    item = _garmin_personal_activity(WrittenSummary(8042.5, max_hr, 61.0, 702.0))
    return {**item, "minHR": min_hr, "averageRunCadence": 172.0}


def _served_heart_rate(client: TestClient, user_id: UUID) -> tuple[int | None, int | None]:
    (row,) = listed_workouts(client, user_id).values()
    return row["heart_rate_min"], row["max_heart_rate_bpm"]


def test_a_list_poll_merges_and_a_detail_poll_replaces(db: Session, client: TestClient) -> None:
    """List, then detail, then the list again: the list never drops what only the detail carries."""
    user: User = UserFactory()
    normalize_personal_page(db, user.id, "activities", [_personal_list_item(max_hr=188)])
    db.commit()
    normalize_personal_page(db, user.id, "activity", [_personal_detail_item(max_hr=181, min_hr=96)])
    db.commit()
    assert _served_heart_rate(client, user.id) == (96, 181)

    with captured_workout_webhooks() as (created, updated):
        normalize_personal_page(db, user.id, "activities", [_personal_list_item(max_hr=181)])
        db.commit()
    # The same values again: no spurious workout.updated, and min HR survives the list's lack of it.
    created.assert_not_called()
    updated.assert_not_called()
    assert _served_heart_rate(client, user.id) == (96, 181)

    normalize_personal_page(db, user.id, "activities", [_personal_list_item(max_hr=174)])
    db.commit()
    assert _served_heart_rate(client, user.id) == (96, 174)


def test_a_detail_poll_then_a_list_correction_downward(db: Session, client: TestClient) -> None:
    user: User = UserFactory()
    normalize_personal_page(db, user.id, "activity", [_personal_detail_item(max_hr=188, min_hr=92)])
    db.commit()

    normalize_personal_page(db, user.id, "activities", [_personal_list_item(max_hr=175)])
    db.commit()
    assert _served_heart_rate(client, user.id) == (92, 175)

    normalize_personal_page(db, user.id, "activity", [_personal_detail_item(max_hr=170, min_hr=99)])
    db.commit()
    assert _served_heart_rate(client, user.id) == (99, 170)


STRAVA_WRITTEN = WrittenSummary(10012.5, 183, 57.0, 612.25)
STRAVA_ACTIVITY = {
    "id": 13579024680,
    "name": "H5 Strava run",
    "type": "Run",
    "sport_type": "Run",
    "start_date": "2025-03-10T07:00:00Z",
    "elapsed_time": 3600,
    "distance": STRAVA_WRITTEN.distance_meters,
    "moving_time": 3500,
    "total_elevation_gain": STRAVA_WRITTEN.elevation_gain_meters,
    "average_heartrate": 150.0,
    "max_heartrate": float(STRAVA_WRITTEN.max_heart_rate_bpm),
    "calories": STRAVA_WRITTEN.calories_kcal,
    "athlete": {"id": 4242},
}


def _strava_push(db: Session, user: User) -> UUID:
    """Upstream's Strava webhook ingest, against a live Strava connection."""
    UserConnectionFactory(
        user=user,
        provider=ProviderName.STRAVA.value,
        provider_user_id="4242",
        access_token="synthetic-token-not-sent",
        refresh_token=None,
        token_expires_at=None,
        scope="activity:read_all",
        status=ConnectionStatus.ACTIVE,
    )
    workouts = strava_activity_refresh_service.workouts.workouts
    (record_id,) = workouts.process_push_activity(db, StravaActivityJSON.model_validate(STRAVA_ACTIVITY), user.id)
    return record_id


def _served(row: dict) -> WrittenSummary:
    return WrittenSummary(
        distance_meters=row["distance_meters"],
        max_heart_rate_bpm=row["max_heart_rate_bpm"],
        elevation_gain_meters=row["elevation_gain_meters"],
        calories_kcal=row["calories_kcal"],
    )


def test_strava_summary_fields_are_served_from_the_refresh_receipt(
    db: Session, client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The Strava writer reaches the aggregates, the list masks them, the receipt serves what was written."""
    monkeypatch.setattr(settings, "workout_owned_detail_read_enabled", True)
    user: User = UserFactory()
    record_id = _strava_push(db, user)

    # The writer reached event_record_aggregate (0.11's only source for these fields; Strava names no energy
    # series, so its calories stay in workout_details.energy_burned, which the list reads next)...
    statistics = event_record_service.crud.get_workout_statistics(db, [record_id])[record_id]
    details = db.get(EventRecord, record_id).workout_detail
    assert (
        float(statistics["distance"]),
        int(statistics["heart_rate_max"]),
        float(statistics["total_elevation_gain"]),
        float(details.energy_burned),
    ) == STRAVA_WRITTEN

    # ...but the workout list serves a Strava workout masked, whatever it holds.
    (row,) = listed_workouts(client, user.id).values()
    assert row["id"] == str(record_id)
    assert row["type"] == "unknown"
    assert _served(row) == WrittenSummary(None, None, None, None)

    # A demand refresh (Strava's API stubbed with the same activity) is what serves the summary.
    def fetch_detail(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        return AuthenticatedJsonResponse(payload=STRAVA_ACTIVITY, received_at=datetime.now(timezone.utc))

    def fetch_streams(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        streams = {"time": {"data": [0, 1, 2]}, "heartrate": {"data": [148, 150, 152]}}
        return AuthenticatedJsonResponse(payload=streams, received_at=datetime.now(timezone.utc))

    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_detail", fetch_detail)
    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_streams", fetch_streams)
    headers = api_key_headers(ApiKeyFactory().plain_key)
    refreshed = client.post(
        f"/api/v1/providers/strava/users/{user.id}/workouts/{STRAVA_ACTIVITY['id']}/refresh",
        headers={**headers, "Idempotency-Key": "h5-strava-summary"},
    )
    assert refreshed.status_code == 200, refreshed.text

    detail = client.get(f"/api/v1/users/{user.id}/events/workouts/{record_id}/detail", headers=headers)
    assert detail.status_code == 200, detail.text
    assert _served(detail.json()["aggregates"]) == STRAVA_WRITTEN
