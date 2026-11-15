"""Serve the real OW Strava-refresh API against a validated disposable Circle test DB.

The helper creates one random ``ow_refresh_<hex>`` schema in the Circle
activity-projection test database, seeds one exact Strava source and API key,
then serves ``app.main.api`` on loopback. Its only provider stubs replace the
two refresh fetch methods. The API, durable receipt, generation writer and
transactional outbox remain real.

Launch with ``ACTIVITY_PROJECTION_QUEUE_TEST_DSN=<runner DSN> uv run python
scripts/strava_refresh_test_server.py``. The first JSON line with kind
``ow-strava-refresh-test-ready`` is the ready contract. Control routes are
loopback-only and require ``X-OW-Test-Control`` from that line:

* ``GET /__test__/strava-refresh/state`` returns mocked upstream fetch counts.
* ``POST /__test__/strava-refresh/seed-running`` with
  ``{"idempotency_key":"..."}`` creates a live durable running receipt.
* ``POST /__test__/strava-refresh/expire-lease`` with the same body backdates
  only that receipt's lease, allowing the real same-key POST to reclaim it.

The helper validates the DSN's loopback host, exact database/user, and
``circle.test_cluster`` marker before creating its schema. It drops only that
random schema on orderly shutdown; it never migrates or modifies ``public``.
"""

from __future__ import annotations

import asyncio
import hmac
import os
import secrets
import socket
import threading
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any
from urllib.parse import quote
from uuid import UUID, uuid4

import uvicorn
from fastapi import FastAPI, Header, HTTPException, Request, status
from pydantic import BaseModel, Field, ValidationError
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import Engine, make_url

_EXPECTED_DATABASE = "circle_activity_projection_queue_test_isolated"
_EXPECTED_USER = "projection_queue_test"
_EXPECTED_MARKER = "activity_projection_queue_isolated_v1"
_ALLOWED_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_ACTIVITY_ID = "9232001"


class RefreshControlRequest(BaseModel):
    idempotency_key: str = Field(min_length=1, max_length=255)


class FetchState(BaseModel):
    detail_fetch_count: int
    streams_fetch_count: int


class RunningReceiptState(BaseModel):
    refresh_id: str
    status: str
    lease_expires_at: datetime


class ReadyState(BaseModel):
    kind: str
    base_url: str
    api_prefix: str
    api_key: str
    user_id: UUID
    activity_id: str
    event_record_id: UUID
    connection_revision: str
    schema_name: str
    control_token: str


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


class StreamPayload(BaseModel):
    data: list[int | float | list[float]]


class StreamsPayload(BaseModel):
    time: StreamPayload
    heartrate: StreamPayload
    distance: StreamPayload
    altitude: StreamPayload
    latlng: StreamPayload


class FetchCounter:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._detail = 0
        self._streams = 0

    def record_detail(self) -> None:
        with self._lock:
            self._detail += 1

    def record_streams(self) -> None:
        with self._lock:
            self._streams += 1

    def snapshot(self) -> FetchState:
        with self._lock:
            return FetchState(detail_fetch_count=self._detail, streams_fetch_count=self._streams)


def _validated_dsn() -> tuple[str, str, Engine]:
    dsn = os.environ.get("ACTIVITY_PROJECTION_QUEUE_TEST_DSN")
    if not dsn:
        raise RuntimeError("ACTIVITY_PROJECTION_QUEUE_TEST_DSN is required")
    url = make_url(dsn)
    if (
        not url.drivername.startswith("postgresql")
        or (url.host or "").lower() not in _ALLOWED_HOSTS
        or url.username != _EXPECTED_USER
        or url.database != _EXPECTED_DATABASE
    ):
        raise RuntimeError("refusing DSN outside the validated disposable Circle Postgres test database")

    # This runner may supply SQLAlchemy's driver-neutral ``postgresql://``
    # URL, while OW installs psycopg 3 rather than the legacy psycopg2 driver.
    admin_engine = create_engine(url.set(drivername="postgresql+psycopg"), pool_pre_ping=True)
    with admin_engine.connect() as connection:
        database, user, marker = connection.execute(
            text("SELECT current_database(), current_user, current_setting('circle.test_cluster', true)")
        ).one()
    if database != _EXPECTED_DATABASE or user != _EXPECTED_USER or marker != _EXPECTED_MARKER:
        admin_engine.dispose()
        raise RuntimeError("refusing database without the exact Circle isolated-test marker")
    return dsn, url.password or "", admin_engine


def _create_schema(admin_engine: Engine, schema_name: str) -> None:
    with admin_engine.begin() as connection:
        connection.exec_driver_sql(f'CREATE SCHEMA "{schema_name}"')


def _configure_ow_environment(dsn: str, password: str, schema_name: str) -> None:
    url = make_url(dsn)
    os.environ.update(
        {
            "DB_HOST": url.host or "127.0.0.1",
            "DB_PORT": str(url.port or 5432),
            "DB_NAME": _EXPECTED_DATABASE,
            "DB_USER": _EXPECTED_USER,
            "DB_PASSWORD": quote(password, safe=""),
            "ENVIRONMENT": "test",
            "SECRET_KEY": secrets.token_urlsafe(32),
            "SENTRY_ENABLED": "false",
            "OUTGOING_WEBHOOKS_ENABLED": "false",
            "RAW_PAYLOAD_STORAGE": "disabled",
            "WORKOUT_OWNED_DETAIL_READ_ENABLED": "true",
            # The test GUC is retained on every OW connection, and its search path
            # cannot fall through to Circle's public tables with colliding names.
            "PGOPTIONS": f"-ccircle.test_cluster={_EXPECTED_MARKER} -csearch_path={schema_name}",
        }
    )


def _create_ow_tables(engine: Engine) -> None:
    from app.database import BaseDbModel
    from app.models import (  # noqa: PLC0415 - import only after DSN validation and env setup
        ApiKey,
        DataSource,
        Developer,
        EventRecord,
        StravaActivityRefresh,
        User,
        UserConnection,
        WorkoutActivityEntry,
        WorkoutDetailGeneration,
        WorkoutDetailRevisionOutbox,
        WorkoutEventEntry,
        WorkoutRouteChunk,
        WorkoutRouteManifest,
        WorkoutRoutePart,
        WorkoutSourceIdentity,
        WorkoutStreamChunk,
        WorkoutStreamManifest,
    )

    required_models = (
        ApiKey,
        DataSource,
        Developer,
        EventRecord,
        StravaActivityRefresh,
        User,
        UserConnection,
        WorkoutActivityEntry,
        WorkoutDetailGeneration,
        WorkoutDetailRevisionOutbox,
        WorkoutEventEntry,
        WorkoutRouteChunk,
        WorkoutRouteManifest,
        WorkoutRoutePart,
        WorkoutSourceIdentity,
        WorkoutStreamChunk,
        WorkoutStreamManifest,
    )
    required_names = {model.__tablename__ for model in required_models}
    tables = [table for table in BaseDbModel.metadata.sorted_tables if table.name in required_names]
    if {table.name for table in tables} != required_names:
        raise RuntimeError("OW test schema is missing a required model table")
    BaseDbModel.metadata.create_all(bind=engine, tables=tables)


def _seed_source() -> tuple[UUID, UUID, UUID, UUID, str, str, datetime, datetime]:
    from app.database import SessionLocal
    from app.models import ApiKey, DataSource, EventRecord, User, UserConnection
    from app.schemas.auth import ConnectionStatus
    from app.schemas.enums import ProviderName
    from app.utils.security import hash_api_key

    now = datetime.now(timezone.utc)
    user_id = uuid4()
    connection_id = uuid4()
    source_id = uuid4()
    event_record_id = uuid4()
    raw_api_key = f"sk-{secrets.token_hex(16)}"
    connection_revision = f"{connection_id}:1"
    start = now - timedelta(days=1)
    end = start + timedelta(hours=1)

    with SessionLocal() as db:
        db.add(User(id=user_id, email=f"refresh-{user_id.hex}@test.invalid"))
        db.add(
            UserConnection(
                id=connection_id,
                user_id=user_id,
                provider=ProviderName.STRAVA.value,
                provider_user_id="test-athlete-1",
                provider_username="refresh-test",
                access_token=None,
                refresh_token=None,
                token_expires_at=None,
                scope="activity:read_all",
                status=ConnectionStatus.ACTIVE,
                last_synced_at=None,
                updated_at=now,
                authorization_version=1,
            )
        )
        db.flush()
        db.add(
            DataSource(
                id=source_id,
                user_id=user_id,
                provider=ProviderName.STRAVA,
                user_connection_id=connection_id,
                device_model=None,
                software_version=None,
                source="strava-refresh-test",
                device_type=None,
                original_source_name="Strava",
            )
        )
        db.flush()
        db.add(
            EventRecord(
                id=event_record_id,
                external_id=_ACTIVITY_ID,
                data_source_id=source_id,
                category="workout",
                type="Run",
                source_name="Strava",
                duration_seconds=3600,
                start_datetime=start,
                end_datetime=end,
                zone_offset="+00:00",
            )
        )
        db.add(
            ApiKey(
                id=uuid4(),
                key_hash=hash_api_key(raw_api_key),
                key_prefix=raw_api_key[:10],
                name="Circle Strava refresh test",
                created_by=None,
            )
        )
        db.commit()
    return user_id, connection_id, source_id, event_record_id, raw_api_key, connection_revision, start, end


def _register_test_controls(
    api: FastAPI,
    *,
    counter: FetchCounter,
    control_token: str,
    user_id: UUID,
    connection_id: UUID,
    event_record_id: UUID,
    connection_revision: str,
) -> None:
    from app.database import SessionLocal
    from app.models import StravaActivityRefresh

    def require_control(
        request: Request,
        supplied_token: Annotated[str | None, Header(alias="X-OW-Test-Control")] = None,
    ) -> None:
        address = request.client.host if request.client else None
        if (
            address not in _ALLOWED_HOSTS
            or supplied_token is None
            or not hmac.compare_digest(supplied_token, control_token)
        ):
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="test_control_forbidden")

    def state(
        request: Request,
        supplied_token: Annotated[str | None, Header(alias="X-OW-Test-Control")] = None,
    ) -> FetchState:
        require_control(request, supplied_token)
        return counter.snapshot()

    async def seed_running(
        request: Request,
        supplied_token: Annotated[str | None, Header(alias="X-OW-Test-Control")] = None,
    ) -> RunningReceiptState:
        require_control(request, supplied_token)
        try:
            body = RefreshControlRequest.model_validate(await request.json())
        except (ValueError, ValidationError) as exc:
            raise HTTPException(status_code=400, detail="invalid_test_control_request") from exc
        now = datetime.now(timezone.utc)
        with SessionLocal() as db:
            row = db.scalar(
                select(StravaActivityRefresh).where(
                    StravaActivityRefresh.user_id == user_id,
                    StravaActivityRefresh.provider_activity_id == _ACTIVITY_ID,
                    StravaActivityRefresh.idempotency_key == body.idempotency_key,
                )
            )
            if row is not None:
                if row.status != "running":
                    raise HTTPException(status_code=409, detail="test_refresh_already_terminal")
                return RunningReceiptState(
                    refresh_id=row.idempotency_key,
                    status=row.status,
                    lease_expires_at=row.lease_expires_at or now,
                )
            row = StravaActivityRefresh(
                id=uuid4(),
                user_id=user_id,
                event_record_id=event_record_id,
                user_connection_id=connection_id,
                provider_activity_id=_ACTIVITY_ID,
                idempotency_key=body.idempotency_key,
                connection_revision=connection_revision,
                status="running",
                requested_at=now,
                completed_at=None,
                lease_token=uuid4(),
                lease_expires_at=now + timedelta(seconds=85),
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
            db.add(row)
            db.commit()
            return RunningReceiptState(
                refresh_id=row.idempotency_key,
                status=row.status,
                lease_expires_at=row.lease_expires_at or now,
            )

    async def expire_lease(
        request: Request,
        supplied_token: Annotated[str | None, Header(alias="X-OW-Test-Control")] = None,
    ) -> RunningReceiptState:
        require_control(request, supplied_token)
        try:
            body = RefreshControlRequest.model_validate(await request.json())
        except (ValueError, ValidationError) as exc:
            raise HTTPException(status_code=400, detail="invalid_test_control_request") from exc
        now = datetime.now(timezone.utc)
        with SessionLocal() as db:
            row = db.scalar(
                select(StravaActivityRefresh).where(
                    StravaActivityRefresh.user_id == user_id,
                    StravaActivityRefresh.event_record_id == event_record_id,
                    StravaActivityRefresh.provider_activity_id == _ACTIVITY_ID,
                    StravaActivityRefresh.idempotency_key == body.idempotency_key,
                )
            )
            if row is None or row.status != "running":
                raise HTTPException(status_code=404, detail="running_test_receipt_not_found")
            row.lease_expires_at = now - timedelta(seconds=1)
            db.add(row)
            db.commit()
            return RunningReceiptState(
                refresh_id=row.idempotency_key,
                status=row.status,
                lease_expires_at=row.lease_expires_at,
            )

    api.add_api_route("/__test__/strava-refresh/state", state, methods=["GET"], response_model=FetchState)
    api.add_api_route(
        "/__test__/strava-refresh/seed-running",
        seed_running,
        methods=["POST"],
        response_model=RunningReceiptState,
    )
    api.add_api_route(
        "/__test__/strava-refresh/expire-lease",
        expire_lease,
        methods=["POST"],
        response_model=RunningReceiptState,
    )


def _install_provider_stubs(counter: FetchCounter, *, workout_start: datetime, workout_end: datetime) -> None:
    from app.services.providers.api_client_fork import AuthenticatedJsonResponse
    from app.services.strava_activity_refresh_service import strava_activity_refresh_service
    from app.services.workout_owned_detail.strava_publication import validated_activity_clock

    start = workout_start.isoformat().replace("+00:00", "Z")
    elapsed_seconds = (workout_end - workout_start) // timedelta(seconds=1)
    assert workout_end - workout_start == timedelta(seconds=elapsed_seconds)
    detail = ActivityPayload(
        id=int(_ACTIVITY_ID),
        name="Cross-service refresh fixture",
        type="Run",
        sport_type="Run",
        start_date=start,
        elapsed_time=elapsed_seconds,
        distance=10000.0,
        moving_time=3500,
        average_heartrate=150.0,
        max_heartrate=180.0,
        average_speed=2.85,
        max_speed=4.2,
    ).model_dump()
    accepted_clock = validated_activity_clock(detail["start_date"], detail["elapsed_time"])
    assert accepted_clock is not None
    assert accepted_clock.start == workout_start
    assert accepted_clock.end == workout_end
    streams = StreamsPayload(
        time=StreamPayload(data=[0, 1, 2]),
        heartrate=StreamPayload(data=[145, 150, 155]),
        distance=StreamPayload(data=[0.0, 2.8, 5.7]),
        altitude=StreamPayload(data=[10, 11, 12]),
        latlng=StreamPayload(data=[[51.5001, -0.1201], [51.5002, -0.1202], [51.5003, -0.1203]]),
    ).model_dump()

    def fetch_detail(_db: Any, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        counter.record_detail()
        return AuthenticatedJsonResponse(payload=detail, received_at=datetime.now(timezone.utc))

    def fetch_streams(_db: Any, _user_id: UUID, _activity_id: str) -> AuthenticatedJsonResponse:
        counter.record_streams()
        return AuthenticatedJsonResponse(payload=streams, received_at=datetime.now(timezone.utc))

    workouts = strava_activity_refresh_service.workouts
    workouts.fetch_refresh_detail = fetch_detail  # ty:ignore[invalid-assignment]  # synthetic provider seam
    workouts.fetch_refresh_streams = fetch_streams  # ty:ignore[invalid-assignment]


async def _serve(api: FastAPI, ready: ReadyState) -> None:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(socket.SOMAXCONN)
    listener.setblocking(False)
    port = listener.getsockname()[1]
    ready = ready.model_copy(update={"base_url": f"http://127.0.0.1:{port}"})
    print(ready.model_dump_json(), flush=True)
    server = uvicorn.Server(uvicorn.Config(api, log_level="warning", access_log=False))
    await server.serve(sockets=[listener])


def main() -> None:
    dsn, password, admin_engine = _validated_dsn()
    schema_name = f"ow_refresh_{secrets.token_hex(6)}"
    _create_schema(admin_engine, schema_name)
    ow_engine: Engine | None = None
    try:
        _configure_ow_environment(dsn, password, schema_name)
        from app.database import engine
        from app.main import api

        ow_engine = engine
        _create_ow_tables(ow_engine)
        (
            user_id,
            connection_id,
            _source_id,
            event_record_id,
            raw_api_key,
            connection_revision,
            workout_start,
            workout_end,
        ) = _seed_source()
        counter = FetchCounter()
        _install_provider_stubs(counter, workout_start=workout_start, workout_end=workout_end)
        control_token = secrets.token_urlsafe(32)
        _register_test_controls(
            api,
            counter=counter,
            control_token=control_token,
            user_id=user_id,
            connection_id=connection_id,
            event_record_id=event_record_id,
            connection_revision=connection_revision,
        )
        ready = ReadyState(
            kind="ow-strava-refresh-test-ready",
            base_url="",
            api_prefix="/api/v1",
            api_key=raw_api_key,
            user_id=user_id,
            activity_id=_ACTIVITY_ID,
            event_record_id=event_record_id,
            connection_revision=connection_revision,
            schema_name=schema_name,
            control_token=control_token,
        )
        asyncio.run(_serve(api, ready))
    finally:
        if ow_engine is not None:
            ow_engine.dispose()
        with admin_engine.begin() as connection:
            connection.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema_name}" CASCADE')
        admin_engine.dispose()


if __name__ == "__main__":
    main()
