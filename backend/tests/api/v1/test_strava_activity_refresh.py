"""PostgreSQL-backed Strava refresh and expiry safety regressions."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from threading import Event
from typing import Callable
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlalchemy import delete, select
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from app.config import settings
from app.models import (
    ApiKey,
    DataPointSeries,
    DataPointSeriesArchive,
    DataSource,
    EventRecord,
    StravaActivityRefresh,
    User,
    UserConnection,
    WorkoutDetailGeneration,
    WorkoutDetailRevisionOutbox,
    WorkoutDetails,
    WorkoutRouteChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from app.repositories.archival_repository import DataPointSeriesArchiveRepository
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import AggregationMethod, ProviderName
from app.schemas.model_crud.activities.data_point_series import TimeSeriesQueryParams
from app.schemas.providers.strava.refresh import STRAVA_REFRESH_TTL, StravaActivityRefreshReceipt
from app.services.event_record_service import event_record_service
from app.services.providers.api_client import AuthenticatedJsonResponse
from app.services.strava_activity_refresh_service import strava_activity_refresh_service
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    UserConnectionFactory,
    UserFactory,
    WorkoutDetailsFactory,
)
from tests.utils import api_key_headers


class ActivityPayload(BaseModel):
    id: int
    name: str
    type: str
    sport_type: str
    start_date: str
    elapsed_time: int
    distance: float
    moving_time: int
    average_heartrate: float
    max_heartrate: float
    average_speed: float
    max_speed: float
    athlete: dict[str, int]


class StreamPayload(BaseModel):
    data: list[int | float | list[float]]


class StreamsPayload(BaseModel):
    time: StreamPayload
    heartrate: StreamPayload
    cadence: StreamPayload
    distance: StreamPayload
    altitude: StreamPayload
    latlng: StreamPayload


@dataclass(frozen=True)
class StravaSourceFixture:
    user_id: UUID
    activity_id: str
    connection: UserConnection
    source: DataSource
    record: EventRecord


@dataclass
class FetchCounts:
    detail: int = 0
    streams: int = 0


@pytest.fixture(autouse=True)
def owned_detail_reads_enabled() -> None:
    with pytest.MonkeyPatch.context() as patcher:
        patcher.setattr(settings, "workout_owned_detail_read_enabled", True)
        yield


@pytest.fixture
def strava_source(db: Session) -> StravaSourceFixture:
    user = UserFactory()
    connection = UserConnectionFactory(
        user=user,
        provider=ProviderName.STRAVA.value,
        provider_user_id="1",
        access_token="test-token-not-used-by-mocks",
        refresh_token=None,
        token_expires_at=None,
        scope="activity:read_all",
        status=ConnectionStatus.ACTIVE,
        authorization_version=1,
    )
    source = DataSourceFactory(
        user=user,
        provider=ProviderName.STRAVA,
        user_connection_id=connection.id,
        device_model="Strava",
        source="strava-refresh-test",
        original_source_name="Strava",
    )
    start = datetime.now(timezone.utc) - timedelta(days=1)
    activity_id = "9232001"
    record = EventRecordFactory(
        data_source=source,
        external_id=activity_id,
        type="Run",
        source_name="Strava",
        duration_seconds=3600,
        start_datetime=start,
        end_datetime=start + timedelta(hours=1),
        zone_offset="+00:00",
    )
    db.flush()
    return StravaSourceFixture(user.id, activity_id, connection, source, record)


def _activity_payload(source: StravaSourceFixture) -> dict[str, object]:
    start = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat().replace("+00:00", "Z")
    return ActivityPayload(
        id=int(source.activity_id),
        name="Mocked Strava run",
        type="Run",
        sport_type="Run",
        start_date=start,
        elapsed_time=3600,
        distance=10000.0,
        moving_time=3500,
        average_heartrate=150.0,
        max_heartrate=180.0,
        average_speed=2.85,
        max_speed=4.2,
        athlete={"id": 1},
    ).model_dump()


def _streams_payload() -> dict[str, object]:
    return StreamsPayload(
        time=StreamPayload(data=[0, 1, 2]),
        heartrate=StreamPayload(data=[145, 150, 155]),
        cadence=StreamPayload(data=[80, 81, 82]),
        distance=StreamPayload(data=[0.0, 2.8, 5.7]),
        altitude=StreamPayload(data=[10.0, 11.0, 12.0]),
        latlng=StreamPayload(data=[[51.5001, -0.1201], [51.5002, -0.1202], [51.5003, -0.1203]]),
    ).model_dump()


def _install_provider_stubs(
    monkeypatch: pytest.MonkeyPatch,
    source: StravaSourceFixture,
    *,
    after_detail: Callable[[Session], None] | None = None,
    streams_returned: Event | None = None,
) -> FetchCounts:
    calls = FetchCounts()

    def fetch_detail(db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        calls.detail += 1
        if after_detail is not None:
            after_detail(db)
        return AuthenticatedJsonResponse(payload=_activity_payload(source), received_at=datetime.now(timezone.utc))

    def fetch_streams(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        calls.streams += 1
        response = AuthenticatedJsonResponse(payload=_streams_payload(), received_at=datetime.now(timezone.utc))
        if streams_returned is not None:
            streams_returned.set()
        return response

    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_detail", fetch_detail)
    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_streams", fetch_streams)
    return calls


def _refresh_url(api_v1_prefix: str, source: StravaSourceFixture) -> str:
    return f"{api_v1_prefix}/providers/strava/users/{source.user_id}/workouts/{source.activity_id}/refresh"


def _refresh(
    client: TestClient,
    api_v1_prefix: str,
    source: StravaSourceFixture,
    api_key_header: dict[str, str],
    key: str,
) -> httpx.Response:
    return client.post(
        _refresh_url(api_v1_prefix, source),
        headers={**api_key_header, "Idempotency-Key": key},
    )


def test_refresh_commits_generation_receipt_and_generic_outbox_and_replays_same_key(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_provider_stubs(monkeypatch, strava_source)
    key = "circle-refresh-stable-001"
    headers = api_key_headers(api_key.plain_key)

    first = _refresh(client, api_v1_prefix, strava_source, headers, key)

    assert first.status_code == 200
    body = first.json()
    assert body["status"] == "succeeded"
    assert body["refresh_id"] == key
    assert body["components"]["detail"]["status"] == "ready"
    assert body["components"]["detail"]["payload"]["id"] == int(strava_source.activity_id)
    assert body["components"]["streams"]["status"] == "ready"
    assert calls == FetchCounts(detail=1, streams=1)

    receipt = db.query(StravaActivityRefresh).filter_by(idempotency_key=key).one()
    generation = db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).one()
    outbox = db.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=strava_source.record.id).one()
    assert receipt.detail_generation_id == generation.id
    assert receipt.streams_generation_id == generation.id
    assert outbox.generation_id == generation.id
    assert outbox.event_type == "published"
    assert set(outbox.payload) == {
        "user_id",
        "event_record_id",
        "generation_id",
        "generation_number",
        "root_content_hash",
        "schema_version",
        "provider",
        "deleted",
    }
    assert outbox.payload["provider"] == "strava"
    assert "refresh_id" not in outbox.payload
    assert "components" not in outbox.payload
    stream_manifests = db.query(WorkoutStreamManifest).filter_by(generation_id=generation.id).all()
    route_manifest = db.query(WorkoutRouteManifest).filter_by(generation_id=generation.id).one()
    assert len(stream_manifests) == 4
    for manifest in (*stream_manifests, route_manifest):
        assert manifest.source_refresh_id == key
        assert manifest.source_connection_revision == receipt.connection_revision
        assert manifest.source_expires_at == manifest.source_fetched_at + STRAVA_REFRESH_TTL

    second = _refresh(client, api_v1_prefix, strava_source, headers, key)
    receipt_get = client.get(f"{_refresh_url(api_v1_prefix, strava_source)}/{key}", headers=headers)

    assert second.status_code == 200
    assert second.json() == body
    assert receipt_get.status_code == 200
    assert receipt_get.json() == body
    assert calls == FetchCounts(detail=1, streams=1)
    assert db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).count() == 1
    assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=strava_source.record.id).count() == 1

    read_base = f"{api_v1_prefix}/users/{strava_source.user_id}/events/workouts/{strava_source.record.id}"
    detail = client.get(f"{read_base}/detail", headers=headers)
    streams = client.get(f"{read_base}/streams?metrics=heart_rate,cadence", headers=headers)
    route = client.get(f"{read_base}/route", headers=headers)
    structure = client.get(f"{read_base}/structure", headers=headers)
    assert detail.status_code == streams.status_code == route.status_code == structure.status_code == 200
    assert detail.json()["aggregates"]["name"] == "Mocked Strava run"
    assert detail.json()["identity"]["provider"] == "strava"
    assert detail.json()["identity"]["original_timezone_offset"] is None
    assert detail.json()["identity"]["healthkit_workout_uuid"] is None
    assert detail.json()["source_detail"] is None
    assert streams.json()["streams"]["heart_rate"]["points"]["value"] == [145.0, 150.0, 155.0]
    assert streams.json()["streams"]["cadence"]["points"]["value"] == [80.0, 81.0, 82.0]
    assert streams.json()["streams"]["cadence"]["source_provider"] == "strava"
    assert route.json()["availability"] == "available"
    assert structure.json()["events"]["entries"] == []
    assert structure.json()["activities"]["entries"] == []


def test_detail_rate_limit_skips_second_upstream_component_request(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = FetchCounts()

    def rate_limited_detail(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        calls.detail += 1
        raise HTTPException(status_code=429, detail="rate_limited", headers={"Retry-After": "120"})

    def unexpected_streams(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        calls.streams += 1
        return AuthenticatedJsonResponse(payload=_streams_payload(), received_at=datetime.now(timezone.utc))

    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_detail", rate_limited_detail)
    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_streams", unexpected_streams)

    response = _refresh(
        client,
        api_v1_prefix,
        strava_source,
        api_key_headers(api_key.plain_key),
        "detail-rate-limit-no-stream-retry",
    )

    assert response.status_code == 200
    assert response.json()["status"] == "failed"
    assert response.json()["reason_code"] == "rate_limited"
    assert response.json()["retry_after_s"] == 120
    assert calls == FetchCounts(detail=1, streams=0)


def test_live_running_receipt_waits_and_expired_same_key_lease_is_reclaimed(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_provider_stubs(monkeypatch, strava_source)
    key = "circle-refresh-expired-lease-001"
    now = datetime.now(timezone.utc)
    db.add(
        StravaActivityRefresh(
            id=uuid4(),
            user_id=strava_source.user_id,
            event_record_id=strava_source.record.id,
            user_connection_id=strava_source.connection.id,
            provider_activity_id=strava_source.activity_id,
            idempotency_key=key,
            connection_revision=f"{strava_source.connection.id}:1",
            status="running",
            requested_at=now,
            completed_at=None,
            lease_token=uuid4(),
            lease_expires_at=now + timedelta(minutes=1),
            attempt_count=1,
            retry_after_s=None,
            reason_code=None,
            detail_status="failed",
            detail_fetched_at=None,
            detail_expires_at=None,
            detail_generation_id=None,
            detail_content_hash=None,
            detail_payload=None,
            streams_status="failed",
            streams_fetched_at=None,
            streams_expires_at=None,
            streams_generation_id=None,
            streams_content_hash=None,
            streams_payload=None,
        )
    )
    db.flush()
    headers = api_key_headers(api_key.plain_key)

    live = _refresh(client, api_v1_prefix, strava_source, headers, key)

    assert live.status_code == 202
    assert live.json()["status"] == "running"
    assert calls == FetchCounts()

    receipt = db.query(StravaActivityRefresh).filter_by(idempotency_key=key).one()
    receipt.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    db.flush()
    reclaimed = _refresh(client, api_v1_prefix, strava_source, headers, key)

    assert reclaimed.status_code == 200
    assert reclaimed.json()["status"] == "succeeded"
    assert db.query(StravaActivityRefresh).filter_by(idempotency_key=key).one().attempt_count == 2
    assert calls == FetchCounts(detail=1, streams=1)


@pytest.mark.parametrize("mutation", ["revoked", "expired", "authorization_epoch", "deleted"])
def test_provider_result_is_discarded_if_exact_source_authority_changes_during_fetch(
    mutation: str,
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def mutate_authority(session: Session) -> None:
        if mutation == "deleted":
            record = session.get(EventRecord, strava_source.record.id)
            assert record is not None
            record.deleted_at = datetime.now(timezone.utc)
        else:
            connection = session.get(UserConnection, strava_source.connection.id)
            assert connection is not None
            if mutation == "revoked":
                connection.status = ConnectionStatus.REVOKED
            elif mutation == "expired":
                connection.status = ConnectionStatus.EXPIRED
            else:
                connection.authorization_version += 1
        session.flush()

    calls = _install_provider_stubs(monkeypatch, strava_source, after_detail=mutate_authority)

    response = _refresh(
        client,
        api_v1_prefix,
        strava_source,
        api_key_headers(api_key.plain_key),
        f"authority-change-{mutation}",
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "unavailable"
    assert body["components"]["detail"]["payload"] is None
    assert body["components"]["streams"]["payload"] is None
    assert body["event_record_id"] == str(strava_source.record.id)
    expected_reason = {
        "revoked": "connection_revoked",
        "expired": "authorization_required",
        "authorization_epoch": "source_or_connection_changed",
        "deleted": "source_deleted",
    }[mutation]
    assert body["reason_code"] == expected_reason
    assert calls == FetchCounts(detail=1, streams=1)
    if mutation == "expired":
        receipt_read = client.get(
            f"{_refresh_url(api_v1_prefix, strava_source)}/{body['refresh_id']}",
            headers=api_key_headers(api_key.plain_key),
        )
        assert receipt_read.status_code == 200
        assert receipt_read.json()["reason_code"] == "authorization_required"
        assert receipt_read.json()["components"]["detail"]["payload"] is None
    assert db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).count() == 0
    assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=strava_source.record.id).count() == 0


def test_expired_components_are_independent_and_cleanup_preserves_overlapping_apple_data(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_provider_stubs(monkeypatch, strava_source)
    key = "component-expiry-cleanup-001"
    headers = api_key_headers(api_key.plain_key)
    assert _refresh(client, api_v1_prefix, strava_source, headers, key).status_code == 200
    receipt = db.query(StravaActivityRefresh).filter_by(idempotency_key=key).one()
    generation = db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).one()
    stream_manifests = db.query(WorkoutStreamManifest).filter_by(generation_id=generation.id).all()
    stream_manifest_ids = [row.id for row in stream_manifests]
    route_manifest = db.query(WorkoutRouteManifest).filter_by(generation_id=generation.id).one()
    route_manifest_id = route_manifest.id
    route_part_ids = [row.id for row in db.query(WorkoutRoutePart).filter_by(route_manifest_id=route_manifest.id).all()]
    fresh_detail_fetched_at = receipt.detail_fetched_at
    fresh_detail_expires_at = receipt.detail_expires_at
    read_base = f"{api_v1_prefix}/users/{strava_source.user_id}/events/workouts/{strava_source.record.id}"
    expired_fetch = datetime.now(timezone.utc) - timedelta(days=8)
    expired_at = expired_fetch + STRAVA_REFRESH_TTL

    receipt.detail_fetched_at = expired_fetch
    receipt.detail_expires_at = expired_at
    db.flush()
    stale_detail = client.get(f"{read_base}/detail", headers={**headers, "If-None-Match": "*"})
    live_streams = client.get(f"{read_base}/streams?metrics=heart_rate", headers={**headers, "If-None-Match": "*"})
    assert stale_detail.status_code == 200
    assert stale_detail.json()["aggregates"]["name"] is None
    assert stale_detail.json()["aggregates"]["duration_seconds"] is None
    assert stale_detail.json()["families"]["heart_rate"] is not None
    assert live_streams.status_code == 304

    receipt.detail_fetched_at = fresh_detail_fetched_at
    receipt.detail_expires_at = fresh_detail_expires_at
    receipt.streams_fetched_at = expired_fetch
    receipt.streams_expires_at = expired_at
    for manifest in stream_manifests:
        manifest.source_fetched_at = expired_fetch
        manifest.source_expires_at = expired_at
    route_manifest.source_fetched_at = expired_fetch
    route_manifest.source_expires_at = expired_at
    db.flush()
    still_fresh_detail = client.get(f"{read_base}/detail", headers={**headers, "If-None-Match": "*"})
    expired_streams = client.get(f"{read_base}/streams?metrics=heart_rate", headers={**headers, "If-None-Match": "*"})
    expired_route = client.get(f"{read_base}/route", headers={**headers, "If-None-Match": "*"})
    assert still_fresh_detail.status_code == 200
    assert still_fresh_detail.json()["aggregates"]["name"] == "Mocked Strava run"
    assert still_fresh_detail.json()["families"]["heart_rate"] is None
    assert expired_streams.status_code == 200
    assert expired_streams.json()["streams"] == {}
    assert expired_route.status_code == 200
    assert expired_route.json()["availability"] == "not_available_or_not_authorized"

    # Raw EventRecord and WorkoutDetails summaries are never a fallback while
    # a receipt is expired, even before the daily cleanup reaches these rows.
    WorkoutDetailsFactory(event_record=strava_source.record, distance=Decimal("10000.0"), label="legacy raw")
    legacy_summary = event_record_service.get_workout_detailed(db, strava_source.user_id, strava_source.record.id)
    assert legacy_summary is not None
    assert legacy_summary.type == "unknown"
    assert legacy_summary.name is None
    assert legacy_summary.duration_seconds is None
    assert legacy_summary.zone_offset is None
    list_summary = event_record_service._build_response(strava_source.record, strava_source.source)
    assert list_summary.type is None
    assert list_summary.duration_seconds is None
    assert list_summary.zone_offset is None

    receipt.detail_fetched_at = expired_fetch
    receipt.detail_expires_at = expired_at
    old_ingest = datetime.now(timezone.utc) - timedelta(days=8)
    strava_source.record.created_at = old_ingest
    sample_time = strava_source.record.start_datetime + timedelta(minutes=5)
    # A separate Apple source for the same owner has a sample at exactly the
    # same workout time. The legacy Strava sample intentionally lacks a parent id.
    apple_source = DataSource(
        id=uuid4(),
        user_id=strava_source.user_id,
        provider=ProviderName.APPLE,
        user_connection_id=None,
        device_model="Overlapping Apple Watch",
        software_version=None,
        source="apple-overlap-test",
        device_type="watch",
        original_source_name="Apple Health",
    )
    db.add(apple_source)
    db.flush()
    old_strava_sample = DataPointSeriesFactory(
        data_source=strava_source.source,
        recorded_at=sample_time,
        parent_external_id=None,
        value=222,
        created_at=old_ingest,
    )
    recent_strava_sample = DataPointSeriesFactory(
        data_source=strava_source.source,
        recorded_at=sample_time + timedelta(seconds=1),
        parent_external_id=None,
        value=223,
    )
    apple_sample = DataPointSeriesFactory(data_source=apple_source, recorded_at=sample_time, value=144)
    old_strava_sample_id = old_strava_sample.id
    recent_strava_sample_id = recent_strava_sample.id
    apple_sample_id = apple_sample.id
    strava_archive = DataPointSeriesArchive(
        id=uuid4(),
        data_source_id=strava_source.source.id,
        series_type_definition_id=old_strava_sample.series_type_definition_id,
        bucket_start_at=sample_time.replace(hour=0, minute=0, second=0, microsecond=0),
        aggregation_type=AggregationMethod.AVG,
        value=Decimal("222"),
        sample_count=1,
    )
    apple_archive = DataPointSeriesArchive(
        id=uuid4(),
        data_source_id=apple_source.id,
        series_type_definition_id=apple_sample.series_type_definition_id,
        bucket_start_at=sample_time.replace(hour=0, minute=0, second=0, microsecond=0),
        aggregation_type=AggregationMethod.AVG,
        value=Decimal("144"),
        sample_count=1,
    )
    db.add_all([strava_archive, apple_archive])
    db.flush()
    strava_archive_id = strava_archive.id
    apple_archive_id = apple_archive.id

    series_repository = DataPointSeriesRepository(DataPointSeries)
    visible, _ = series_repository.get_samples(db, TimeSeriesQueryParams(), [], strava_source.user_id)
    assert {sample.id for sample, _source in visible} == {apple_sample_id}
    cleanup_counts = DataPointSeriesArchiveRepository().cleanup_expired_strava_material(db, datetime.now(timezone.utc))

    assert cleanup_counts["detail_payloads_cleared"] == 1
    assert cleanup_counts["streams_payloads_cleared"] == 1
    assert cleanup_counts["stream_manifests_deleted"] == 4
    assert cleanup_counts["route_manifests_deleted"] == 1
    assert cleanup_counts["legacy_workout_details_deleted"] == 1
    assert cleanup_counts["legacy_event_scalars_cleared"] == 1
    assert cleanup_counts["legacy_samples_deleted"] == 1
    assert cleanup_counts["legacy_archive_rows_deleted"] == 1
    db.expire(strava_source.record)
    assert db.get(EventRecord, strava_source.record.id).external_id == strava_source.activity_id
    assert db.get(EventRecord, strava_source.record.id).data_source_id == strava_source.source.id
    assert db.get(EventRecord, strava_source.record.id).type is None
    assert db.get(EventRecord, strava_source.record.id).duration_seconds is None
    assert db.get(EventRecord, strava_source.record.id).zone_offset is None
    assert db.query(WorkoutDetails).filter_by(record_id=strava_source.record.id).count() == 0
    assert db.query(DataPointSeries).filter_by(id=old_strava_sample_id).count() == 0
    assert db.query(DataPointSeries).filter_by(id=recent_strava_sample_id).count() == 1
    assert db.query(DataPointSeries).filter_by(id=apple_sample_id).count() == 1
    assert db.query(DataPointSeriesArchive).filter_by(id=strava_archive_id).count() == 0
    assert db.query(DataPointSeriesArchive).filter_by(id=apple_archive_id).count() == 1
    assert db.query(WorkoutStreamManifest).filter_by(generation_id=generation.id).count() == 0
    assert db.query(WorkoutRouteManifest).filter_by(generation_id=generation.id).count() == 0
    assert (
        db.query(WorkoutStreamChunk)
        .filter(WorkoutStreamChunk.stream_manifest_id.in_(stream_manifest_ids))
        .count()
        == 0
    )
    assert db.query(WorkoutRoutePart).filter_by(route_manifest_id=route_manifest_id).count() == 0
    assert db.query(WorkoutRouteChunk).filter(WorkoutRouteChunk.route_part_id.in_(route_part_ids)).count() == 0
    visible_after, _ = series_repository.get_samples(db, TimeSeriesQueryParams(), [], strava_source.user_id)
    assert {sample.id for sample, _source in visible_after} == {apple_sample_id}


def test_legacy_strava_cleanup_drains_small_batches_without_identity_rows_starving_later_rows(
    db: Session,
    strava_source: StravaSourceFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.repositories.archival_repository as archival_module

    monkeypatch.setattr(archival_module, "ARCHIVE_BATCH_SIZE", 1)
    cutoff = datetime.now(timezone.utc) - timedelta(days=8)
    records = [strava_source.record]
    for index in range(2):
        records.append(
            EventRecordFactory(
                data_source=strava_source.source,
                external_id=f"legacy-cleanup-{index}",
                type="Run",
                duration_seconds=1800 + index,
                zone_offset="+00:00",
            )
        )
    for record in records:
        record.created_at = cutoff
        WorkoutDetailsFactory(event_record=record, distance=Decimal("5000.0"))
    db.flush()

    counts = DataPointSeriesArchiveRepository().cleanup_expired_strava_material(db, datetime.now(timezone.utc))

    assert counts["legacy_event_scalars_cleared"] == 3
    assert counts["legacy_workout_details_deleted"] == 3
    for record in records:
        db.refresh(record)
        assert record.external_id is not None
        assert record.type is None
        assert record.duration_seconds is None
        assert record.zone_offset is None
        assert db.query(WorkoutDetails).filter_by(record_id=record.id).count() == 0


def test_strava_samples_are_never_rearchived_and_other_provider_samples_are_archived(
    db: Session,
) -> None:
    user = UserFactory()
    strava_source = DataSourceFactory(
        user=user,
        provider=ProviderName.STRAVA,
        device_model="Strava archive test",
        source="strava-archive-test",
    )
    apple_source = DataSourceFactory(
        user=user,
        provider=ProviderName.APPLE,
        device_model="Apple archive test",
        source="apple-archive-test",
    )
    now = datetime.now(timezone.utc)
    recorded_at = now - timedelta(days=90)
    strava_sample = DataPointSeriesFactory(data_source=strava_source, recorded_at=recorded_at, value=211)
    apple_sample = DataPointSeriesFactory(data_source=apple_source, recorded_at=recorded_at, value=133)
    db.flush()
    strava_sample_id = strava_sample.id
    apple_sample_id = apple_sample.id
    strava_source_id = strava_source.id
    apple_source_id = apple_source.id

    removed = DataPointSeriesArchiveRepository().archive_data_before(db, now.date())

    assert removed == 1
    assert db.query(DataPointSeries).filter_by(id=strava_sample_id).count() == 1
    assert db.query(DataPointSeries).filter_by(id=apple_sample_id).count() == 0
    assert db.query(DataPointSeriesArchive).filter_by(data_source_id=strava_source_id).count() == 0
    assert db.query(DataPointSeriesArchive).filter_by(data_source_id=apple_source_id).count() == 1


def test_final_publication_fence_rechecks_lease_clock_after_waiting_on_source_locks(
    engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import app.services.strava_activity_refresh_service as refresh_module

    monkeypatch.setattr(refresh_module, "LEASE_SECONDS", 0.25)
    now = datetime.now(timezone.utc)
    user_id, connection_id, source_id, event_id = uuid4(), uuid4(), uuid4(), uuid4()
    activity_id = "9232001"
    with Session(engine) as seed:
        user = User(id=user_id, email=f"lease-fence-{user_id.hex}@test.invalid")
        connection = UserConnection(
            id=connection_id,
            user_id=user_id,
            provider=ProviderName.STRAVA.value,
            provider_user_id="1",
            provider_username="lease-fence-test",
            access_token=None,
            refresh_token=None,
            token_expires_at=None,
            scope="activity:read_all",
            status=ConnectionStatus.ACTIVE,
            last_synced_at=None,
            updated_at=now,
            authorization_version=1,
        )
        source = DataSource(
            id=source_id,
            user_id=user_id,
            provider=ProviderName.STRAVA,
            user_connection_id=connection_id,
            device_model="Strava lease fence",
            software_version=None,
            source="strava-lease-fence-test",
            device_type=None,
            original_source_name="Strava",
        )
        record = EventRecord(
            id=event_id,
            external_id=activity_id,
            data_source_id=source_id,
            category="workout",
            type="Run",
            source_name="Strava",
            duration_seconds=3600,
            start_datetime=now - timedelta(days=1),
            end_datetime=now - timedelta(days=1) + timedelta(hours=1),
            zone_offset="+00:00",
        )
        seed.add(user)
        seed.flush()
        seed.add(connection)
        seed.flush()
        seed.add(source)
        seed.flush()
        seed.add(record)
        seed.commit()

    returned_from_streams = Event()
    allow_stream_return = Event()
    workouts = strava_activity_refresh_service.workouts

    def fetch_detail(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        payload = ActivityPayload(
            id=int(activity_id),
            name="Lease fence run",
            type="Run",
            sport_type="Run",
            start_date=(datetime.now(timezone.utc) - timedelta(days=1)).isoformat().replace("+00:00", "Z"),
            elapsed_time=3600,
            distance=10000.0,
            moving_time=3500,
            average_heartrate=150.0,
            max_heartrate=180.0,
            average_speed=2.85,
            max_speed=4.2,
            athlete={"id": 1},
        ).model_dump()
        return AuthenticatedJsonResponse(payload=payload, received_at=datetime.now(timezone.utc))

    def fetch_streams(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        response = AuthenticatedJsonResponse(payload=_streams_payload(), received_at=datetime.now(timezone.utc))
        returned_from_streams.set()
        allow_stream_return.wait(timeout=5)
        return response

    monkeypatch.setattr(workouts, "fetch_refresh_detail", fetch_detail)
    monkeypatch.setattr(workouts, "fetch_refresh_streams", fetch_streams)
    blocker = Session(engine)

    def run_refresh() -> StravaActivityRefreshReceipt:
        with Session(engine) as worker_db:
            return strava_activity_refresh_service.refresh(worker_db, user_id, activity_id, "lease-lock-contention")

    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(run_refresh)
            reached_provider = returned_from_streams.wait(timeout=5)
            if reached_provider:
                blocker.execute(
                    select(EventRecord, DataSource)
                    .join(DataSource, EventRecord.data_source_id == DataSource.id)
                    .where(EventRecord.id == event_id)
                    .with_for_update(of=(EventRecord, DataSource))
                ).one()
                allow_stream_return.set()
                # Provider I/O is done; final publication now waits on the exact
                # EventRecord/DataSource locks held by this transaction.
                time.sleep(0.4)
            else:
                allow_stream_return.set()
            blocker.rollback()
            receipt = future.result(timeout=5)
            assert reached_provider
    finally:
        allow_stream_return.set()
        blocker.rollback()
        blocker.close()

    assert receipt.status == "failed"
    assert receipt.reason_code == "lease_expired"
    with Session(engine) as verify:
        assert verify.query(WorkoutDetailGeneration).filter_by(event_record_id=event_id).count() == 0
        assert verify.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=event_id).count() == 0
        verify.execute(delete(User).where(User.id == user_id))
        verify.commit()
