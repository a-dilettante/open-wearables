"""PostgreSQL-backed Strava refresh and expiry safety regressions."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from threading import Event
from typing import Any, Callable
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient
from pydantic import BaseModel
from sqlalchemy import delete, select
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.api.routes.v1 import workout_detail_reads as detail_routes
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
from app.repositories import strava_activity_refresh_repository as refresh_repository
from app.repositories.archival_repository import DataPointSeriesArchiveRepository
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import AggregationMethod, ProviderName
from app.schemas.model_crud.activities import EventRecordQueryParams
from app.schemas.model_crud.activities.data_point_series import TimeSeriesQueryParams
from app.schemas.providers.strava.refresh import STRAVA_REFRESH_TTL, StravaActivityRefreshReceipt
from app.services import strava_activity_refresh_service as refresh_service_module
from app.services.event_record_service import event_record_service
from app.services.providers.api_client import AuthenticatedJsonResponse
from app.services.strava_activity_refresh_service import strava_activity_refresh_service
from app.services.workout_owned_detail import reads as reads_module
from app.services.workout_owned_detail import strava_publication as native_publication
from app.services.workout_owned_detail.reads import owned_detail_read_service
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
    start = source.record.start_datetime.isoformat().replace("+00:00", "Z")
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


@pytest.mark.parametrize(
    ("start", "elapsed"),
    [
        ("2026-10-13T12:00:00", 3600),
        ("not-an-instant", 3600),
        (None, 3600),
        (123, 3600),
        ("2026-10-13T12:00:00Z", True),
        ("2026-10-13T12:00:00Z", False),
        ("2026-10-13T12:00:00Z", "3600"),
        ("2026-10-13T12:00:00Z", 3600.0),
        ("2026-10-13T12:00:00Z", -1),
    ],
)
def test_raw_native_clock_rejects_naive_malformed_and_coerced_fields(start: object, elapsed: object) -> None:
    assert native_publication.validated_activity_clock(start, elapsed) is None


def test_native_clock_compares_exact_instants_and_optional_parent_duration(
    strava_source: StravaSourceFixture,
) -> None:
    record = strava_source.record
    offset_start = record.start_datetime.astimezone(timezone(timedelta(hours=5, minutes=30)))
    clock = native_publication.validated_activity_clock(offset_start.isoformat(), 3600)
    assert clock is not None
    assert clock.start == record.start_datetime
    assert clock.end == record.end_datetime
    assert clock.duration_seconds == 3600
    assert native_publication.clock_matches_event(clock, record)
    record.duration_seconds = None
    assert native_publication.clock_matches_event(clock, record)
    record.duration_seconds = 3599
    assert not native_publication.clock_matches_event(clock, record)
    assert not native_publication.clock_matches_event(None, record)


@pytest.mark.parametrize(
    ("mutation", "reason"),
    [
        ("shifted_start", "source_clock_changed"),
        ("different_elapsed", "source_clock_changed"),
        ("naive_start", "invalid_provider_response"),
        ("invalid_start", "invalid_provider_response"),
        ("bool_elapsed", "invalid_provider_response"),
        ("string_elapsed", "invalid_provider_response"),
    ],
)
def test_fresh_strava_detail_requires_exact_strict_parent_clock_before_native_publication(
    mutation: str,
    reason: str,
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_provider_stubs(monkeypatch, strava_source)
    payload = _activity_payload(strava_source)
    if mutation == "shifted_start":
        payload["start_date"] = (strava_source.record.start_datetime + timedelta(microseconds=1)).isoformat()
    elif mutation == "different_elapsed":
        payload["elapsed_time"] = 3601
    elif mutation == "naive_start":
        payload["start_date"] = strava_source.record.start_datetime.replace(tzinfo=None).isoformat()
    elif mutation == "invalid_start":
        payload["start_date"] = "synthetic-invalid-time"
    elif mutation == "bool_elapsed":
        payload["elapsed_time"] = True
    else:
        payload["elapsed_time"] = "3600"

    def detail_with_clock(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        calls.detail += 1
        return AuthenticatedJsonResponse(payload=payload, received_at=datetime.now(timezone.utc))

    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_detail", detail_with_clock)
    response = _refresh(
        client, api_v1_prefix, strava_source, api_key_headers(api_key.plain_key), f"strict-clock-{mutation}"
    )
    assert response.status_code == 200
    body = response.json()
    assert body["status"] in {"failed", "unavailable"}
    assert body["reason_code"] == reason
    assert body["components"]["detail"]["payload"] is None
    assert body["components"]["streams"]["payload"] is None
    assert db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).count() == 0
    assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=strava_source.record.id).count() == 0


@pytest.mark.parametrize("field", ["start_datetime", "end_datetime", "duration_seconds"])
def test_locked_parent_clock_change_during_fetch_discards_original_provider_result(
    field: str,
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_provider_stubs(monkeypatch, strava_source)
    original_payload = _activity_payload(strava_source)

    def fetch_then_change_parent(session: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        record = session.get(EventRecord, strava_source.record.id)
        assert record is not None
        if field == "duration_seconds":
            record.duration_seconds = 3601
        else:
            setattr(record, field, getattr(record, field) + timedelta(microseconds=1))
        session.flush()
        return AuthenticatedJsonResponse(payload=original_payload, received_at=datetime.now(timezone.utc))

    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_detail", fetch_then_change_parent)
    response = _refresh(
        client, api_v1_prefix, strava_source, api_key_headers(api_key.plain_key), f"locked-clock-{field}"
    )
    assert response.status_code == 200
    assert response.json()["reason_code"] == "source_clock_changed"
    assert response.json()["components"]["detail"]["payload"] is None
    assert response.json()["components"]["streams"]["payload"] is None
    assert db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).count() == 0
    assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=strava_source.record.id).count() == 0


def test_timezone_equivalent_provider_clock_is_accepted_without_parent_retiming(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_provider_stubs(monkeypatch, strava_source)
    original_start, original_end = strava_source.record.start_datetime, strava_source.record.end_datetime
    payload = _activity_payload(strava_source)
    payload["start_date"] = original_start.astimezone(timezone(timedelta(hours=-4))).isoformat()

    def offset_detail(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        return AuthenticatedJsonResponse(payload=payload, received_at=datetime.now(timezone.utc))

    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_detail", offset_detail)
    response = _refresh(client, api_v1_prefix, strava_source, api_key_headers(api_key.plain_key), "equivalent-clock")
    assert response.status_code == 200
    assert response.json()["status"] == "succeeded"
    assert db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).count() == 1
    db.refresh(strava_source.record)
    assert strava_source.record.start_datetime == original_start
    assert strava_source.record.end_datetime == original_end


def test_detail_failure_skips_stream_fetch_and_native_publication(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = FetchCounts()

    def failed_detail(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        calls.detail += 1
        raise HTTPException(status_code=502, detail="synthetic-provider-failure")

    def unproved_streams(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        calls.streams += 1
        return AuthenticatedJsonResponse(payload=_streams_payload(), received_at=datetime.now(timezone.utc))

    def refuse_publication(*args: object, **kwargs: object) -> None:
        raise AssertionError("unproved source clock reached native publication")

    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_detail", failed_detail)
    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_streams", unproved_streams)
    monkeypatch.setattr(refresh_repository, "publish_strava_refresh_generation", refuse_publication)
    response = _refresh(client, api_v1_prefix, strava_source, api_key_headers(api_key.plain_key), "detail-failed-clock")
    assert response.status_code == 200
    assert calls == FetchCounts(detail=1, streams=0)
    assert response.json()["components"]["streams"]["payload"] is None
    assert db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).count() == 0
    assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=strava_source.record.id).count() == 0


def test_repository_refuses_ready_streams_when_no_detail_clock_was_accepted(
    strava_source: StravaSourceFixture, db: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    repository = strava_activity_refresh_service.repository
    revision = f"{strava_source.connection.id}:{strava_source.connection.authorization_version}"
    row, token, should_run = repository.claim(
        db,
        strava_source.record,
        strava_source.connection,
        user_id=strava_source.user_id,
        activity_id=strava_source.activity_id,
        idempotency_key="repository-ready-streams-unproved-clock",
        connection_revision=revision,
        lease_seconds=120,
        prior=None,
    )
    assert should_run is True

    def refuse_publication(*args: object, **kwargs: object) -> None:
        raise AssertionError("ready streams without an accepted clock reached native publication")

    monkeypatch.setattr(refresh_repository, "publish_strava_refresh_generation", refuse_publication)
    finished, _authority_loss = repository.finish(
        db,
        row_id=row.id,
        lease_token=token,
        user_id=strava_source.user_id,
        activity_id=strava_source.activity_id,
        connection_id=strava_source.connection.id,
        connection_revision=revision,
        detail=None,
        detail_failure="provider_error",
        detail_retry_after=None,
        streams=AuthenticatedJsonResponse(payload=_streams_payload(), received_at=datetime.now(timezone.utc)),
        streams_failure=None,
        streams_retry_after=None,
    )
    # The primary detail failure retains its public receipt reason; the ready
    # stream's unproved clock still prevents all native publication and bytes.
    assert finished.reason_code == "provider_error"
    assert finished.streams_payload is None
    assert finished.streams_generation_id is None
    assert db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).count() == 0
    assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=strava_source.record.id).count() == 0


@pytest.mark.parametrize("component", ["detail", "streams"])
@pytest.mark.parametrize("status", ["ready", "empty"])
def test_accepted_component_requires_nonnull_deadline_in_database(
    strava_source: StravaSourceFixture, db: Session, component: str, status: str
) -> None:
    now = datetime.now(timezone.utc)
    values: dict[str, Any] = {
        "id": uuid4(),
        "user_id": strava_source.user_id,
        "event_record_id": strava_source.record.id,
        "user_connection_id": strava_source.connection.id,
        "provider_activity_id": strava_source.activity_id,
        "idempotency_key": f"missing-expiry-{component}-{status}",
        "connection_revision": f"{strava_source.connection.id}:1",
        "status": "failed",
        "requested_at": now,
        "completed_at": now,
        "attempt_count": 1,
        "detail_status": "unavailable",
        "streams_status": "unavailable",
        f"{component}_status": status,
        f"{component}_fetched_at": now,
        f"{component}_expires_at": None,
    }

    # The savepoint isolates the expected constraint violation from the fixture
    # transaction, so subsequent assertions still use a healthy session.
    def insert_without_deadline() -> None:
        with db.begin_nested():
            db.add(StravaActivityRefresh(**values))
            db.flush()

    with pytest.raises(IntegrityError) as error:
        insert_without_deadline()
    assert error.value.orig.diag.constraint_name == f"ck_strava_activity_refresh_{component}_retention"
    assert db.get(EventRecord, strava_source.record.id) is not None
    assert db.query(StravaActivityRefresh).filter_by(idempotency_key=values["idempotency_key"]).count() == 0


@pytest.mark.parametrize("mutation", ["expired", "revoked", "deleted", "clock_drift"])
@pytest.mark.parametrize("conditional", [False, True])
def test_strava_route_rechecks_authority_after_assembly_and_before_cached_304(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
    mutation: str,
    conditional: bool,
) -> None:
    _install_provider_stubs(monkeypatch, strava_source)
    headers = api_key_headers(api_key.plain_key)
    published = _refresh(client, api_v1_prefix, strava_source, headers, "route-final-authority")
    assert published.json()["status"] == "succeeded"
    route_url = f"{api_v1_prefix}/users/{strava_source.user_id}/events/workouts/{strava_source.record.id}/route"
    initial = client.get(route_url, headers=headers)
    assert initial.status_code == 200
    receipt = db.query(StravaActivityRefresh).filter_by(idempotency_key="route-final-authority").one()
    changed = False

    def change_authority() -> None:
        nonlocal changed
        if changed:
            return
        changed = True
        if mutation == "revoked":
            strava_source.connection.status = ConnectionStatus.REVOKED
        elif mutation == "deleted":
            strava_source.record.deleted_at = datetime.now(timezone.utc)
        elif mutation == "clock_drift":
            strava_source.record.start_datetime += timedelta(microseconds=1)
            strava_source.record.end_datetime += timedelta(microseconds=1)
        else:
            fetched = datetime.now(timezone.utc) - timedelta(days=8)
            expiry = fetched + STRAVA_REFRESH_TTL
            receipt.streams_fetched_at = fetched
            receipt.streams_expires_at = expiry
            for manifest in db.query(WorkoutStreamManifest).all():
                manifest.source_fetched_at = fetched
                manifest.source_expires_at = expiry
            route = db.query(WorkoutRouteManifest).one()
            route.source_fetched_at = fetched
            route.source_expires_at = expiry
        db.flush()

    if conditional:
        original_conditional = detail_routes._not_modified

        def change_before_cached_response(*args: Any, **kwargs: Any) -> Any:
            cached = original_conditional(*args, **kwargs)
            assert cached is not None
            change_authority()
            return cached

        monkeypatch.setattr(detail_routes, "_not_modified", change_before_cached_response)
    else:
        original_decode = owned_detail_read_service._decode_route

        def change_after_geometry_decoding(*args: Any, **kwargs: Any) -> Any:
            geometry = original_decode(*args, **kwargs)
            change_authority()
            return geometry

        monkeypatch.setattr(owned_detail_read_service, "_decode_route", change_after_geometry_decoding)
    response = client.get(
        route_url, headers={**headers, **({"If-None-Match": initial.headers["ETag"]} if conditional else {})}
    )
    assert changed is True
    assert response.status_code == 404
    assert response.json() == {"detail": "no_owned_detail"}
    assert "polyline" not in response.text
    assert "relief_parts" not in response.text
    assert "ETag" not in response.headers


@pytest.mark.parametrize("conditional", [False, True])
@pytest.mark.parametrize("metadata_phase", ["initial_etag", "final_fence"])
def test_route_expiry_after_etag_metadata_read_refuses_live_body_or_304_without_deadline_changes(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
    conditional: bool,
    metadata_phase: str,
) -> None:
    _install_provider_stubs(monkeypatch, strava_source)
    headers = api_key_headers(api_key.plain_key)
    published = _refresh(client, api_v1_prefix, strava_source, headers, "late-etag-metadata-expiry")
    assert published.json()["status"] == "succeeded"
    route_url = f"{api_v1_prefix}/users/{strava_source.user_id}/events/workouts/{strava_source.record.id}/route"
    initial = client.get(route_url, headers=headers)
    assert initial.status_code == 200
    receipt = db.query(StravaActivityRefresh).filter_by(idempotency_key="late-etag-metadata-expiry").one()
    deadlines = receipt.detail_expires_at, receipt.streams_expires_at
    assert deadlines[0] is not None
    assert deadlines[1] is not None
    route_manifest = db.query(WorkoutRouteManifest).one()
    route_deadline = route_manifest.source_expires_at
    stream_deadlines = {row.id: row.source_expires_at for row in db.query(WorkoutStreamManifest).all()}
    future_now: datetime | None = None
    in_final_fence = False
    advanced_after_metadata = False

    class MetadataClock(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            if future_now is None:
                return datetime.now(tz)
            return future_now.astimezone(tz) if tz is not None else future_now.replace(tzinfo=None)

    original_scalar = db.scalar

    def finish_metadata_then_advance(statement: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal future_now, advanced_after_metadata
        result = original_scalar(statement, *args, **kwargs)
        is_route_metadata = any(
            column.get("expr") is WorkoutRouteManifest for column in getattr(statement, "column_descriptions", [])
        )
        phase_matches = in_final_fence if metadata_phase == "final_fence" else not in_final_fence
        if phase_matches and is_route_metadata and future_now is None:
            assert result is not None
            future_now = max(deadlines) + timedelta(microseconds=1)
            advanced_after_metadata = True
        return result

    original_fence = detail_routes._fence_response

    def enter_final_fence(*args: Any, **kwargs: Any) -> None:
        nonlocal in_final_fence
        in_final_fence = True
        original_fence(*args, **kwargs)

    monkeypatch.setattr(reads_module, "datetime", MetadataClock)
    monkeypatch.setattr(db, "scalar", finish_metadata_then_advance)
    monkeypatch.setattr(detail_routes, "_fence_response", enter_final_fence)
    response = client.get(
        route_url, headers={**headers, **({"If-None-Match": initial.headers["ETag"]} if conditional else {})}
    )
    assert advanced_after_metadata is True
    if metadata_phase == "final_fence":
        assert response.status_code == 404
        assert response.json() == {"detail": "no_owned_detail"}
        assert "polyline" not in response.text
        assert "relief_parts" not in response.text
        assert "ETag" not in response.headers
    else:
        # The initial validator was built after expiry. Its body must use that
        # same completed-time context instead of the older live resolution.
        assert response.status_code == 200
        assert response.json()["availability"] == "not_available_or_not_authorized"
        assert response.json()["polyline"] is None
        assert response.json()["relief_parts"] == []
        assert response.headers["ETag"] != initial.headers["ETag"]
    assert (receipt.detail_expires_at, receipt.streams_expires_at) == deadlines
    assert route_manifest.source_expires_at == route_deadline
    assert {row.id: row.source_expires_at for row in db.query(WorkoutStreamManifest).all()} == stream_deadlines


def test_resolver_resamples_utc_after_last_clock_barrier_metadata_query(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_provider_stubs(monkeypatch, strava_source)
    published = _refresh(
        client, api_v1_prefix, strava_source, api_key_headers(api_key.plain_key), "late-resolution-metadata-expiry"
    )
    assert published.json()["status"] == "succeeded"
    receipt = db.query(StravaActivityRefresh).filter_by(idempotency_key="late-resolution-metadata-expiry").one()
    deadlines = receipt.detail_expires_at, receipt.streams_expires_at
    assert deadlines[0] is not None
    assert deadlines[1] is not None
    future_now: datetime | None = None

    class ResolutionClock(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            if future_now is None:
                return datetime.now(tz)
            return future_now.astimezone(tz) if tz is not None else future_now.replace(tzinfo=None)

    original_scalar = db.scalar

    def finish_clock_barrier_then_advance(statement: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal future_now
        result = original_scalar(statement, *args, **kwargs)
        is_clock_barrier = any(
            column.get("entity") is StravaActivityRefresh and column.get("name") == "completed_at"
            for column in getattr(statement, "column_descriptions", [])
        )
        if is_clock_barrier:
            future_now = max(deadlines) + timedelta(microseconds=1)
        return result

    monkeypatch.setattr(reads_module, "datetime", ResolutionClock)
    monkeypatch.setattr(db, "scalar", finish_clock_barrier_then_advance)
    resolved = owned_detail_read_service.resolve(db, strava_source.user_id, strava_source.record.id)
    assert future_now is not None
    assert resolved is not None
    assert resolved.read_at == future_now
    assert resolved.strava_detail_receipt is None
    assert reads_module.has_ineligible_strava_component(db, resolved, "route") is True
    assert (receipt.detail_expires_at, receipt.streams_expires_at) == deadlines


@pytest.mark.parametrize("mutation", ["revoked", "deleted", "expired", "clock_drift"])
def test_repeated_post_redacts_receipt_when_authority_changes_during_serialization(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
    mutation: str,
) -> None:
    calls = _install_provider_stubs(monkeypatch, strava_source)
    key = "cached-receipt-final-fence"
    headers = api_key_headers(api_key.plain_key)
    assert _refresh(client, api_v1_prefix, strava_source, headers, key).json()["status"] == "succeeded"
    original = strava_activity_refresh_service._to_receipt
    changed = False

    def change_after_receipt_snapshot(row: StravaActivityRefresh, now: datetime) -> StravaActivityRefreshReceipt:
        nonlocal changed
        receipt = original(row, now)
        assert receipt.components.detail.payload is not None
        assert receipt.components.streams.payload is not None
        if not changed:
            changed = True
            if mutation == "revoked":
                strava_source.connection.status = ConnectionStatus.REVOKED
            elif mutation == "deleted":
                strava_source.record.deleted_at = datetime.now(timezone.utc)
            elif mutation == "clock_drift":
                strava_source.record.start_datetime += timedelta(microseconds=1)
                strava_source.record.end_datetime += timedelta(microseconds=1)
            else:
                fetched = datetime.now(timezone.utc) - timedelta(days=8)
                for component in ("detail", "streams"):
                    setattr(row, f"{component}_fetched_at", fetched)
                    setattr(row, f"{component}_expires_at", fetched + STRAVA_REFRESH_TTL)
            db.flush()
        return receipt

    monkeypatch.setattr(strava_activity_refresh_service, "_to_receipt", change_after_receipt_snapshot)
    response = _refresh(client, api_v1_prefix, strava_source, headers, key)
    assert response.status_code == 200
    assert changed is True
    assert response.json()["components"]["detail"]["payload"] is None
    assert response.json()["components"]["streams"]["payload"] is None
    assert calls == FetchCounts(detail=1, streams=1)


def test_rejected_new_provider_clock_records_barrier_without_republishing_old_native_material(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_provider_stubs(monkeypatch, strava_source)
    headers = api_key_headers(api_key.plain_key)
    published = _refresh(client, api_v1_prefix, strava_source, headers, "clock-before-correction")
    assert published.json()["status"] == "succeeded"
    native_url = (
        f"{api_v1_prefix}/users/{strava_source.user_id}/events/workouts/{strava_source.record.id}/analytics/manifest"
    )
    before = client.get(native_url, headers=headers)
    assert before.status_code == 200
    assert len(before.json()["manifests"]) == 4
    payload = _activity_payload(strava_source)
    payload["start_date"] = (strava_source.record.start_datetime + timedelta(seconds=1)).isoformat()
    original_start, original_end = strava_source.record.start_datetime, strava_source.record.end_datetime

    def corrected_clock(_db: Session, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        return AuthenticatedJsonResponse(payload=payload, received_at=datetime.now(timezone.utc))

    monkeypatch.setattr(strava_activity_refresh_service.workouts, "fetch_refresh_detail", corrected_clock)
    rejected = _refresh(client, api_v1_prefix, strava_source, headers, "clock-correction-refused")
    assert rejected.status_code == 200
    assert rejected.json()["reason_code"] == "source_clock_changed"
    assert rejected.json()["components"]["detail"]["payload"] is None
    assert rejected.json()["components"]["streams"]["payload"] is None
    barrier = db.query(StravaActivityRefresh).filter_by(idempotency_key="clock-correction-refused").one()
    assert barrier.completed_at is not None
    assert barrier.reason_code == "source_clock_changed"
    assert db.query(WorkoutDetailGeneration).filter_by(event_record_id=strava_source.record.id).count() == 1
    assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_record_id=strava_source.record.id).count() == 1
    after = client.get(native_url, headers=headers)
    assert after.status_code == 200
    assert after.json()["generation"] == before.json()["generation"]
    assert after.json()["manifests"] == []
    assert strava_source.record.start_datetime == original_start
    assert strava_source.record.end_datetime == original_end


def test_repeated_post_uses_latest_utc_after_receipt_snapshot_without_changing_deadlines(
    client: TestClient,
    api_v1_prefix: str,
    api_key: ApiKey,
    strava_source: StravaSourceFixture,
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_provider_stubs(monkeypatch, strava_source)
    headers = api_key_headers(api_key.plain_key)
    key = "receipt-clock-advances-during-assembly"
    first = _refresh(client, api_v1_prefix, strava_source, headers, key)
    assert first.json()["status"] == "succeeded"
    row = db.query(StravaActivityRefresh).filter_by(idempotency_key=key).one()
    deadlines = row.detail_expires_at, row.streams_expires_at
    assert deadlines[0] is not None
    assert deadlines[1] is not None
    future_now: datetime | None = None

    class ReceiptClock(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            if future_now is None:
                return datetime.now(tz)
            return future_now.astimezone(tz) if tz is not None else future_now.replace(tzinfo=None)

    original = strava_activity_refresh_service._to_receipt

    def advance_clock_after_snapshot(receipt_row: StravaActivityRefresh, now: datetime) -> StravaActivityRefreshReceipt:
        nonlocal future_now
        receipt = original(receipt_row, now)
        if future_now is None:
            assert receipt.components.detail.payload is not None
            assert receipt.components.streams.payload is not None
            future_now = max(deadlines) + timedelta(microseconds=1)
        return receipt

    monkeypatch.setattr(refresh_service_module, "datetime", ReceiptClock)
    monkeypatch.setattr(strava_activity_refresh_service, "_to_receipt", advance_clock_after_snapshot)
    repeated = _refresh(client, api_v1_prefix, strava_source, headers, key)
    assert repeated.status_code == 200
    assert future_now is not None
    assert repeated.json()["components"]["detail"]["payload"] is None
    assert repeated.json()["components"]["streams"]["payload"] is None
    for component in ("detail", "streams"):
        original_expiry = first.json()["components"][component]["expires_at"]
        assert repeated.json()["components"][component]["expires_at"] == original_expiry
    assert (row.detail_expires_at, row.streams_expires_at) == deadlines
    assert calls == FetchCounts(detail=1, streams=1)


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
    legacy_page = event_record_service.get_workouts(
        db, strava_source.user_id, EventRecordQueryParams(category="workout")
    )
    legacy_summary = next(workout for workout in legacy_page.data if workout.id == strava_source.record.id)
    assert legacy_summary.type == "unknown"
    assert legacy_summary.name is None
    assert legacy_summary.duration_seconds is None
    assert legacy_summary.zone_offset is None
    assert legacy_summary.distance_meters is None
    assert legacy_summary.avg_pace_sec_per_km is None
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
        db.query(WorkoutStreamChunk).filter(WorkoutStreamChunk.stream_manifest_id.in_(stream_manifest_ids)).count() == 0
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

    assert removed.rows == 1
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
            start_date=(now - timedelta(days=1)).isoformat().replace("+00:00", "Z"),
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
