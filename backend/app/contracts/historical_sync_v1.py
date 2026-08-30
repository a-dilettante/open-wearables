"""Producer-owned contract package for durable historical synchronization.

The OpenAPI artifact is derived from the production FastAPI router and the
recursive Pydantic schema closure used by the selected endpoints. Golden
scenarios are built from those same request and response models.
"""

from __future__ import annotations

import hashlib
import json
import sys
from collections.abc import Iterator
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from importlib import import_module
from types import ModuleType
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, FastAPI
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.schemas.enums import ProviderName
from app.schemas.historical_sync import (
    APPLE_COACHING_V1_TYPE_MANIFEST,
    HistoricalSyncBatchCreate,
    HistoricalSyncBatchProjection,
    HistoricalSyncBatchReceipt,
    HistoricalSyncBatchResumeProjection,
    HistoricalSyncBatchState,
    HistoricalSyncCanonicalBatch,
    HistoricalSyncCanonicalMetric,
    HistoricalSyncCanonicalSleep,
    HistoricalSyncCanonicalSource,
    HistoricalSyncCanonicalWorkout,
    HistoricalSyncCircleAcknowledgement,
    HistoricalSyncDiscoveryUpdate,
    HistoricalSyncDroppedItem,
    HistoricalSyncMaterializationEnvelope,
    HistoricalSyncOriginalBatchData,
    HistoricalSyncScope,
    HistoricalSyncSessionCreate,
    HistoricalSyncSessionOutcome,
    HistoricalSyncSessionOutcomeAcknowledgement,
    HistoricalSyncSessionProjection,
    HistoricalSyncSessionState,
    HistoricalSyncSleepSummary,
    HistoricalSyncTerminalUpdate,
    HistoricalSyncWorkoutSummary,
)
from app.schemas.providers.mobile_sdk.sync_request import (
    MetricRecord,
    SleepRecord,
    SyncRequestData,
    Workout,
)

CONTRACT_ID = "historical-sync-v1"
CONTRACT_VERSION = "1.0.0"
CONTRACT_TITLE = "Open Wearables Historical Sync V1"
API_PREFIX = "/api/v1"
CIRCLE_MATERIALIZATION_PATH = "/api/v1/internal/ow/historical-materializations"
CIRCLE_SESSION_OUTCOME_PATH = "/api/v1/internal/ow/historical-session-outcomes"
FIXTURE_TIME = datetime(2026, 8, 10, 16, 0, tzinfo=timezone.utc)
USER_ID = UUID("00000000-0000-4000-8000-000000000001")
SESSION_ID = UUID("00000000-0000-4000-8000-000000000101")
PRIORITY_SESSION_ID = UUID("00000000-0000-4000-8000-000000000090")
BATCH_ZERO_ID = UUID("00000000-0000-4000-8000-000000000201")
BATCH_ONE_ID = UUID("00000000-0000-4000-8000-000000000202")

SDK_SESSION_ROOT = f"{API_PREFIX}/sdk/users/{{user_id}}/historical-sync-sessions"
PROVIDER_HISTORICAL_ROOT = f"{API_PREFIX}/providers/{{provider}}/users/{{user_id}}/sync/historical"
CONTRACT_PATHS = (
    PROVIDER_HISTORICAL_ROOT,
    f"{PROVIDER_HISTORICAL_ROOT}/requests/{{request_id}}",
    SDK_SESSION_ROOT,
    f"{SDK_SESSION_ROOT}/{{session_id}}",
    f"{SDK_SESSION_ROOT}/{{session_id}}/discovery",
    f"{SDK_SESSION_ROOT}/{{session_id}}/type-outcomes",
    f"{SDK_SESSION_ROOT}/{{session_id}}/checkpoints",
    f"{SDK_SESSION_ROOT}/{{session_id}}/batches",
    f"{SDK_SESSION_ROOT}/{{session_id}}/terminal",
    f"{API_PREFIX}/historical-sync-sessions/{{session_id}}/batches/{{batch_id}}/circle-acknowledgement",
    f"{API_PREFIX}/historical-sync-sessions/{{session_id}}/circle-coverage-acknowledgement",
    f"{API_PREFIX}/historical-sync-sessions/{{session_id}}/empty-circle-acknowledgement",
)


class HistoricalSyncFixtureStep(BaseModel):
    """One canonical HTTP interaction in a generated scenario."""

    model_config = ConfigDict(extra="forbid")

    label: str = Field(min_length=1)
    method: Literal["GET", "POST"]
    path: str = Field(min_length=1)
    request: dict[str, Any] | None = None
    response_status: int = Field(ge=100, le=599)
    response: dict[str, Any] | list[dict[str, Any]]


class HistoricalSyncFixtureCase(BaseModel):
    """A locked producer scenario consumed by SDK contract tests."""

    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, pattern=r"^[a-z0-9-]+$")
    description: str = Field(min_length=1)
    steps: list[HistoricalSyncFixtureStep] = Field(min_length=1)

    @model_validator(mode="after")
    def require_selected_paths(self) -> HistoricalSyncFixtureCase:
        allowed = {
            path.format(
                user_id=USER_ID,
                session_id=SESSION_ID,
                batch_id=BATCH_ZERO_ID,
                provider="strava",
                request_id=SESSION_ID,
            )
            for path in CONTRACT_PATHS
        }
        allowed.update(
            path.format(
                user_id=USER_ID,
                session_id=PRIORITY_SESSION_ID,
                batch_id=BATCH_ONE_ID,
                provider="strava",
                request_id=PRIORITY_SESSION_ID,
            )
            for path in CONTRACT_PATHS
        )
        allowed.add(CIRCLE_MATERIALIZATION_PATH)
        allowed.add(CIRCLE_SESSION_OUTCOME_PATH)
        for step in self.steps:
            if step.path not in allowed:
                raise ValueError(f"fixture step uses a path outside the contract: {step.path}")
        return self


class HistoricalSyncFixtureManifestEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str = Field(min_length=1, pattern=r"^[a-z0-9-]+$")
    file: str = Field(min_length=1, pattern=r"^[a-z0-9-]+\.json$")


class HistoricalSyncFixtureManifest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    contract: Literal["historical-sync-v1"] = CONTRACT_ID
    schema_version: Literal["1.0.0"] = CONTRACT_VERSION
    fixtures: list[HistoricalSyncFixtureManifestEntry] = Field(min_length=1)

    @model_validator(mode="after")
    def require_unique_entries(self) -> HistoricalSyncFixtureManifest:
        ids = [entry.id for entry in self.fixtures]
        files = [entry.file for entry in self.fixtures]
        if len(ids) != len(set(ids)) or len(files) != len(set(files)):
            raise ValueError("historical sync fixture ids and files must be unique")
        return self


def build_historical_sync_openapi() -> dict[str, object]:
    """Return a deterministic, route-derived, historical-sync-only OpenAPI."""
    app = FastAPI(title=CONTRACT_TITLE, version=CONTRACT_VERSION)
    app.include_router(_load_historical_sync_router(), prefix=API_PREFIX, tags=["Historical Sync"])
    full_schema = app.openapi()
    selected_paths = {path: deepcopy(full_schema["paths"][path]) for path in CONTRACT_PATHS}
    component_schemas = full_schema["components"]["schemas"]
    selected_schemas: dict[str, object] = {}
    pending = list(_schema_references(selected_paths))
    while pending:
        name = pending.pop()
        if name in selected_schemas:
            continue
        schema = deepcopy(component_schemas[name])
        selected_schemas[name] = schema
        pending.extend(_schema_references(schema))

    security_names = {
        name
        for path_item in selected_paths.values()
        for operation in path_item.values()
        if isinstance(operation, dict)
        for requirement in operation.get("security", [])
        if isinstance(requirement, dict)
        for name in requirement
    }
    security_schemes = full_schema.get("components", {}).get("securitySchemes", {})
    return {
        "openapi": full_schema["openapi"],
        "info": deepcopy(full_schema["info"]),
        "paths": selected_paths,
        "components": {
            "schemas": dict(sorted(selected_schemas.items())),
            "securitySchemes": {name: deepcopy(security_schemes[name]) for name in sorted(security_names)},
        },
    }


def build_materialization_envelope_schema() -> dict[str, Any]:
    """Derive the OW→Circle delivery schema from the producer Pydantic model."""
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://openwearables.io/contracts/historical-sync-v1.materialization.schema.json",
        **HistoricalSyncMaterializationEnvelope.model_json_schema(),
    }


def build_session_outcome_schema() -> dict[str, Any]:
    """Derive the revisioned zero-batch outcome schema from the producer model."""
    return {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$id": "https://openwearables.io/contracts/historical-sync-v1.session-outcome.schema.json",
        **HistoricalSyncSessionOutcome.model_json_schema(),
    }


def _load_historical_sync_router() -> APIRouter:
    """Load the real route declarations without initializing worker integrations.

    The route imports the Celery task only to issue a best-effort wake after a
    durable database acceptance. Contract generation does not execute requests,
    so importing the task's full HealthKit dependency graph would be both slow
    and unrelated to the HTTP schema derived here.
    """
    task_module_name = "app.integrations.celery.tasks.historical_sync_task"
    task_module = ModuleType(task_module_name)

    class _NoopTask:
        @staticmethod
        def delay() -> None:
            return None

    task_module.drain_historical_sync_batches = _NoopTask()
    task_module.drain_historical_sync_outbox = _NoopTask()
    previous = sys.modules.get(task_module_name)
    sys.modules[task_module_name] = task_module
    try:
        router = APIRouter()
        router.include_router(import_module("app.api.routes.v1.historical_sync").router)
        router.include_router(import_module("app.api.routes.v1.sync_data").router, prefix="/providers")
        return router
    finally:
        if previous is None:
            sys.modules.pop(task_module_name, None)
        else:
            sys.modules[task_module_name] = previous


def _schema_references(value: Any) -> Iterator[str]:
    if isinstance(value, dict):
        reference = value.get("$ref")
        if isinstance(reference, str) and reference.startswith("#/components/schemas/"):
            yield reference.rsplit("/", maxsplit=1)[-1]
        for nested in value.values():
            yield from _schema_references(nested)
    elif isinstance(value, list):
        for nested in value:
            yield from _schema_references(nested)


def build_historical_sync_fixture_cases() -> tuple[HistoricalSyncFixtureCase, ...]:
    """Build the canonical create, replay, conflict, ordering, and horizon cases."""
    custom = _create_payload()
    accepted = _session()
    return (
        _case(
            "create",
            "A new idempotent request creates one durable accepted session.",
            _step_create(custom, accepted),
        ),
        _case(
            "replay",
            "Replaying the identical request returns the byte-equivalent session projection.",
            _step_create(custom, accepted, label="create"),
            _step_create(custom, accepted, label="identical replay"),
        ),
        _case(
            "conflict",
            "Reusing an idempotency key for a different immutable range is rejected.",
            _step_create(custom, accepted, label="create"),
            HistoricalSyncFixtureStep(
                label="conflicting replay",
                method="POST",
                path=_session_root(),
                request=_dump(_create_payload(days=29)),
                response_status=409,
                response={"detail": "idempotency key already exists with a different request"},
            ),
        ),
        _case(
            "reordered",
            "Batch receipts remain ordinal-specific when uploads arrive out of order.",
            _step_create(custom, accepted),
            _step_discovery(2, 2),
            _step_batch(ordinal=2, batch_id=BATCH_ONE_ID),
            _step_batch(ordinal=0, batch_id=BATCH_ZERO_ID),
            _step_resume_batches(),
        ),
        _terminal_case("empty", HistoricalSyncSessionState.EMPTY),
        _terminal_case("capped", HistoricalSyncSessionState.CAPPED, provider_available_days=30),
        _case(
            "failed",
            "A provider failure is durable and never implies persistence or readiness.",
            _step_create(custom, accepted),
            _step_terminal(HistoricalSyncSessionState.FAILED, error_code="provider_unavailable"),
        ),
        _materialization_delivery_case(),
        *(
            _session_outcome_case(state)
            for state in ("complete", "empty", "capped", "failed", "cancelled", "paused", "expired")
        ),
    )


def build_historical_sync_fixture_manifest() -> HistoricalSyncFixtureManifest:
    return HistoricalSyncFixtureManifest(
        fixtures=[
            HistoricalSyncFixtureManifestEntry(id=case.id, file=f"{case.id}.json")
            for case in build_historical_sync_fixture_cases()
        ]
    )


def _case(
    fixture_id: str,
    description: str,
    *steps: HistoricalSyncFixtureStep,
) -> HistoricalSyncFixtureCase:
    return HistoricalSyncFixtureCase(id=fixture_id, description=description, steps=list(steps))


def _create_payload(
    *,
    days: int = 28,
) -> HistoricalSyncSessionCreate:
    return HistoricalSyncSessionCreate(
        provider=ProviderName.APPLE,
        source_installation_id="fixture-installation",
        request_id="fixture-apple-coaching-v1",
        idempotency_key="fixture-apple-coaching-v1-key",
        requested_from=FIXTURE_TIME.replace(hour=0) - _days(days),
        requested_to=FIXTURE_TIME.replace(hour=0),
        scope_id=HistoricalSyncScope.APPLE_COACHING_V1,
        requested_type_manifest=list(APPLE_COACHING_V1_TYPE_MANIFEST),
        sdk_version="1.0.0",
        platform_version="ios-26.0",
    )


def _session(
    *,
    session_id: UUID = SESSION_ID,
    state: HistoricalSyncSessionState = HistoricalSyncSessionState.ACCEPTED,
    reported_terminal_state: HistoricalSyncSessionState | None = None,
    days: int = 28,
    provider_available_days: int | None = None,
    discovered_items: int | None = None,
    discovery_complete: bool = False,
    final_batch_ordinal: int | None = None,
    revision: int = 1,
    terminal_at: datetime | None = None,
    error_code: str | None = None,
) -> HistoricalSyncSessionProjection:
    requested_to = FIXTURE_TIME.replace(hour=0)
    return HistoricalSyncSessionProjection(
        id=session_id,
        user_id=USER_ID,
        provider="apple",
        source_installation_id="fixture-installation",
        request_id="fixture-apple-coaching-v1",
        scope_id=HistoricalSyncScope.APPLE_COACHING_V1,
        requested_type_manifest=list(APPLE_COACHING_V1_TYPE_MANIFEST),
        sdk_version="1.0.0",
        platform_version="ios-26.0",
        type_outcomes=[],
        checkpoints=[],
        priority=50,
        requested_from=requested_to - _days(days),
        requested_to=requested_to,
        provider_available_from=(
            requested_to - _days(provider_available_days) if provider_available_days is not None else None
        ),
        state=state,
        reported_terminal_state=reported_terminal_state,
        discovered_items=discovered_items,
        discovery_complete=discovery_complete,
        final_batch_ordinal=final_batch_ordinal,
        accepted_items=0,
        persisted_items=0,
        materialized_items=0,
        rejected_items=0,
        coverage_proven=False,
        covered_from=None,
        covered_through=None,
        last_batch_ordinal=None,
        revision=revision,
        started_at=FIXTURE_TIME,
        updated_at=FIXTURE_TIME,
        terminal_at=terminal_at,
        error_code=error_code,
    )


def _step_create(
    payload: HistoricalSyncSessionCreate,
    response: HistoricalSyncSessionProjection,
    *,
    label: str = "create session",
) -> HistoricalSyncFixtureStep:
    return HistoricalSyncFixtureStep(
        label=label,
        method="POST",
        path=_session_root(),
        request=_dump(payload),
        response_status=200,
        response=_dump(response),
    )


def _step_discovery(discovered_items: int, final_batch_ordinal: int | None) -> HistoricalSyncFixtureStep:
    payload = HistoricalSyncDiscoveryUpdate(
        discovered_items=discovered_items,
        final_batch_ordinal=final_batch_ordinal,
    )
    response = _session(
        state=HistoricalSyncSessionState.ACCEPTED,
        discovered_items=discovered_items,
        discovery_complete=True,
        final_batch_ordinal=final_batch_ordinal,
        revision=2,
    )
    return HistoricalSyncFixtureStep(
        label="record discovery manifest",
        method="POST",
        path=_session_path("discovery"),
        request=_dump(payload),
        response_status=200,
        response=_dump(response),
    )


def _step_batch(*, ordinal: int, batch_id: UUID) -> HistoricalSyncFixtureStep:
    source_to = FIXTURE_TIME.replace(hour=0) - _days(ordinal)
    payload = HistoricalSyncBatchCreate(
        idempotency_key=f"fixture-batch-{ordinal}",
        ordinal=ordinal,
        source_from=source_to - _days(1),
        source_to=source_to,
        data=SyncRequestData(
            records=[
                MetricRecord(
                    id=f"metric-{ordinal}",
                    startDate=source_to - _days(1),
                    endDate=source_to,
                    value=Decimal("42"),
                    unit="count",
                )
            ]
        ),
    )
    receipt = HistoricalSyncBatchReceipt(
        sync_session_id=SESSION_ID,
        batch_id=batch_id,
        task_id=f"historical-batch-{batch_id}",
        accepted_items=1,
        payload_checksum=hashlib.sha256(
            json.dumps(
                payload.canonical_payload(),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode("utf-8")
        ).hexdigest(),
        session_revision=3 if ordinal == 2 else 4,
        state=HistoricalSyncBatchState.ACCEPTED,
    )
    return HistoricalSyncFixtureStep(
        label=f"accept batch ordinal {ordinal}",
        method="POST",
        path=_session_path("batches"),
        request=_dump(payload),
        response_status=202,
        response=_dump(receipt),
    )


def _step_resume_batches() -> HistoricalSyncFixtureStep:
    projections = [
        HistoricalSyncBatchResumeProjection(
            id=batch_id,
            session_id=SESSION_ID,
            ordinal=ordinal,
            idempotency_key=f"fixture-batch-{ordinal}",
            payload_checksum=("a" if ordinal == 0 else "b") * 64,
            task_id=f"historical-batch-{batch_id}",
            receipt_session_revision=3 + ordinal,
            state=HistoricalSyncBatchState.ACCEPTED,
            accepted_items=1,
            persisted_items=0,
            materialized_items=0,
            rejected_items=0,
            source_from=FIXTURE_TIME - _days(3 - ordinal),
            source_to=FIXTURE_TIME - _days(2 - ordinal),
        )
        for ordinal, batch_id in ((0, BATCH_ZERO_ID), (2, BATCH_ONE_ID))
    ]
    return HistoricalSyncFixtureStep(
        label="resume server-authoritative batch ledger with missing ordinal 1",
        method="GET",
        path=_session_path("batches"),
        response_status=200,
        response=[_dump(projection) for projection in projections],
    )


def _step_terminal(
    state: HistoricalSyncSessionState,
    *,
    error_code: str | None = None,
    provider_available_days: int | None = None,
) -> HistoricalSyncFixtureStep:
    payload = HistoricalSyncTerminalUpdate(state=state, error_code=error_code)
    response = _session(
        state=(
            HistoricalSyncSessionState.ACCEPTED
            if state in {HistoricalSyncSessionState.EMPTY, HistoricalSyncSessionState.CAPPED}
            else state
        ),
        reported_terminal_state=(
            state if state in {HistoricalSyncSessionState.EMPTY, HistoricalSyncSessionState.CAPPED} else None
        ),
        provider_available_days=provider_available_days,
        discovered_items=0,
        discovery_complete=True,
        revision=3,
        terminal_at=(
            None if state in {HistoricalSyncSessionState.EMPTY, HistoricalSyncSessionState.CAPPED} else FIXTURE_TIME
        ),
        error_code=error_code,
    )
    return HistoricalSyncFixtureStep(
        label=f"record {state.value} transport outcome",
        method="POST",
        path=_session_path("terminal"),
        request=_dump(payload),
        response_status=200,
        response=_dump(response),
    )


def _terminal_case(
    fixture_id: str,
    state: HistoricalSyncSessionState,
    *,
    provider_available_days: int | None = None,
) -> HistoricalSyncFixtureCase:
    created = _session(provider_available_days=provider_available_days)
    ack = HistoricalSyncCircleAcknowledgement(
        materialized_items=0,
    )
    completed = _session(
        state=state,
        reported_terminal_state=state,
        provider_available_days=provider_available_days,
        discovered_items=0,
        discovery_complete=True,
        revision=4,
        terminal_at=FIXTURE_TIME,
    )
    return _case(
        fixture_id,
        f"A {state.value} transport outcome remains distinct until Circle confirms coverage.",
        _step_create(_create_payload(), created),
        _step_discovery(0, None),
        _step_terminal(state, provider_available_days=provider_available_days),
        HistoricalSyncFixtureStep(
            label="acknowledge empty materialization coverage",
            method="POST",
            path=_internal_session_path("empty-circle-acknowledgement"),
            request=_dump(ack),
            response_status=200,
            response=_dump(completed),
        ),
    )


def build_circle_acknowledgement_fixture_step() -> HistoricalSyncFixtureStep:
    """Canonical Circle acknowledgement callback for schema coverage."""
    batch = HistoricalSyncBatchProjection(
        id=BATCH_ZERO_ID,
        session_id=SESSION_ID,
        ordinal=0,
        state=HistoricalSyncBatchState.PERSISTED,
        accepted_items=1,
        persisted_items=1,
        materialized_items=0,
        rejected_items=0,
        coverage_proven=False,
        attempt_count=1,
        priority=10,
        source_from=FIXTURE_TIME - _days(1),
        source_to=FIXTURE_TIME,
        circle_covered_from=None,
        circle_covered_through=None,
    )
    materialized = batch.model_copy(
        update={
            "materialized_items": 1,
        }
    )
    return HistoricalSyncFixtureStep(
        label="acknowledge Circle materialization",
        method="POST",
        path=_internal_batch_path(BATCH_ZERO_ID, "circle-acknowledgement"),
        request=_dump(
            HistoricalSyncCircleAcknowledgement(
                materialized_items=1,
            )
        ),
        response_status=200,
        response=_dump(materialized),
    )


def _materialization_delivery_case() -> HistoricalSyncFixtureCase:
    source_from = FIXTURE_TIME - _days(1)
    source = HistoricalSyncCanonicalSource(
        provider="apple",
        source="com.apple.health",
        device="fixture-watch-device",
        source_name="Apple Watch",
        device_model="Watch7,1",
        device_type="watch",
        upstream_source_key="ow-source-v1:fixture",
        recording_method="automatic",
    )

    original_data = SyncRequestData(
        records=[
            MetricRecord(
                id="metric-kept",
                startDate=source_from,
                endDate=FIXTURE_TIME,
                value=Decimal("42"),
                unit="count",
            ),
            MetricRecord(
                id="metric-dropped",
                startDate=source_from,
                endDate=FIXTURE_TIME,
                value=Decimal("1"),
                unit="count",
            ),
        ],
        sleep=[
            SleepRecord(
                id="sleep-kept",
                stage="deep",
                startDate=source_from,
                endDate=FIXTURE_TIME,
            )
        ],
        workouts=[
            Workout(
                id="workout-kept",
                type="RUNNING",
                startDate=source_from,
                endDate=FIXTURE_TIME,
            )
        ],
    )
    batch_request = HistoricalSyncBatchCreate(
        idempotency_key="fixture-batch-0",
        ordinal=0,
        source_from=source_from,
        source_to=FIXTURE_TIME,
        data=original_data,
    )
    payload_checksum = hashlib.sha256(
        json.dumps(
            batch_request.canonical_payload(),
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    envelope_values = {
        "ow_user_id": USER_ID,
        "sync_session_id": SESSION_ID,
        "batch_id": BATCH_ZERO_ID,
        "correlation_id": "fixture-custom",
        "idempotency_key": batch_request.idempotency_key,
        "payload_checksum": payload_checksum,
        "provider": "apple",
        "scope_id": HistoricalSyncScope.APPLE_COACHING_V1,
        "requested_type_manifest": list(APPLE_COACHING_V1_TYPE_MANIFEST),
        "sdk_version": "1.0.0",
        "platform_version": "ios-26.0",
        "type_outcomes": [],
        "coverage_proven": False,
        "ordinal": 0,
        "session_revision": 4,
        "accepted_items": 4,
        "persisted_items": 3,
        "requested_from": FIXTURE_TIME - _days(28),
        "requested_to": FIXTURE_TIME,
        "provider_available_from": None,
        "source_from": batch_request.source_from,
        "source_to": batch_request.source_to,
        "persisted_at": FIXTURE_TIME,
        "data": HistoricalSyncOriginalBatchData.model_validate(_dump(original_data)),
        "canonical": HistoricalSyncCanonicalBatch(
            workouts=[
                HistoricalSyncCanonicalWorkout(
                    ow_event_record_id=UUID("00000000-0000-4000-8000-000000000301"),
                    external_id="workout-kept",
                    input_item_keys=["workouts:0"],
                    normalized_type="running",
                    start_at=source_from,
                    end_at=FIXTURE_TIME,
                    source=source,
                    summary=HistoricalSyncWorkoutSummary(duration_seconds=86400),
                )
            ],
            metrics=[
                HistoricalSyncCanonicalMetric(
                    ow_sample_id=UUID("00000000-0000-4000-8000-000000000302"),
                    external_id="metric-kept",
                    input_item_keys=["records:0"],
                    normalized_series_type="steps",
                    recorded_at=FIXTURE_TIME,
                    zone_offset="+01:00",
                    normalized_value=Decimal("42"),
                    unit="count",
                    source=source,
                    measurement_definition="steps",
                    measurement_context="daily",
                    provider_resource_id="metric-kept",
                    is_daily_total=True,
                )
            ],
            sleep_sessions=[
                HistoricalSyncCanonicalSleep(
                    ow_event_record_id=UUID("00000000-0000-4000-8000-000000000303"),
                    external_id="sleep-kept",
                    input_item_keys=["sleep:0"],
                    start_at=source_from,
                    end_at=FIXTURE_TIME,
                    zone_offset="+01:00",
                    is_nap=False,
                    source=source,
                    summary=HistoricalSyncSleepSummary(duration_seconds=86400),
                )
            ],
        ),
        "dropped_items": [
            HistoricalSyncDroppedItem(
                collection="records",
                index=1,
                loc="data.records.1.type",
                msg="unsupported metric type",
                type="unsupported_metric",
            )
        ],
    }
    unsigned = HistoricalSyncMaterializationEnvelope.model_construct(
        **envelope_values,
        delivery_checksum="",
    )
    checksum_payload = unsigned.model_dump(mode="json", exclude={"delivery_checksum"})
    delivery_checksum = hashlib.sha256(
        json.dumps(checksum_payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    envelope = HistoricalSyncMaterializationEnvelope.model_validate(
        {**envelope_values, "delivery_checksum": delivery_checksum}
    )
    return _case(
        "materialization-delivery",
        "The durable outbox delivers normalized identities and explicit dropped inputs to Circle.",
        HistoricalSyncFixtureStep(
            label="deliver canonical materialization envelope",
            method="POST",
            path=CIRCLE_MATERIALIZATION_PATH,
            request=_dump(envelope),
            response_status=200,
            response={
                "sync_session_id": str(SESSION_ID),
                "batch_id": str(BATCH_ZERO_ID),
                "materialized_items": 3,
                "covered_from": source_from.isoformat(),
                "covered_through": FIXTURE_TIME.isoformat(),
                "readiness_revision": 8,
                "replayed": False,
            },
        ),
    )


def _session_outcome_case(
    state: Literal["complete", "empty", "capped", "failed", "cancelled", "paused", "expired"],
) -> HistoricalSyncFixtureCase:
    revision_by_state = {
        "paused": 5,
        "complete": 6,
        "empty": 7,
        "capped": 8,
        "failed": 9,
        "cancelled": 10,
        "expired": 11,
    }
    revision = revision_by_state[state]
    zero_discovery = state in {"empty", "capped", "cancelled", "paused", "expired"}
    values = {
        "ow_user_id": USER_ID,
        "sync_session_id": SESSION_ID,
        "correlation_id": "fixture-custom",
        "idempotency_key": f"historical-session-outcome:{SESSION_ID}:{revision}",
        "session_revision": revision,
        "provider": "apple",
        "scope_id": HistoricalSyncScope.APPLE_COACHING_V1,
        "requested_type_manifest": list(APPLE_COACHING_V1_TYPE_MANIFEST),
        "sdk_version": "1.0.0",
        "platform_version": "ios-26.0",
        "type_outcomes": [],
        "coverage_proven": False,
        "covered_from": None,
        "covered_through": None,
        "state": state,
        "requested_from": FIXTURE_TIME - _days(28),
        "requested_to": FIXTURE_TIME,
        "provider_available_from": FIXTURE_TIME - _days(30) if state == "capped" else None,
        "discovered_items": 0 if zero_discovery else 1,
        "accepted_items": 0 if zero_discovery else 1,
        "persisted_items": 0 if zero_discovery or state == "failed" else 1,
        "occurred_at": FIXTURE_TIME,
    }
    unsigned = HistoricalSyncSessionOutcome.model_construct(**values, delivery_checksum="")
    checksum_payload = unsigned.model_dump(mode="json", exclude={"delivery_checksum"})
    checksum = hashlib.sha256(json.dumps(checksum_payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    outcome = HistoricalSyncSessionOutcome.model_validate({**values, "delivery_checksum": checksum})
    covered_from = (
        values["provider_available_from"] or values["requested_from"] if state in {"empty", "capped"} else None
    )
    acknowledgement = HistoricalSyncSessionOutcomeAcknowledgement(
        sync_session_id=SESSION_ID,
        session_revision=revision,
        readiness_revision=20 + revision,
        materialized_items=0,
        covered_from=covered_from,
        covered_through=values["requested_to"] if covered_from is not None else None,
        replayed=False,
    )
    return _case(
        f"outcome-{state}",
        f"A revisioned {state} source fact is durably projected without inventing batch persistence.",
        HistoricalSyncFixtureStep(
            label=f"deliver {state} session outcome revision {revision}",
            method="POST",
            path=CIRCLE_SESSION_OUTCOME_PATH,
            request=_dump(outcome),
            response_status=200,
            response=_dump(acknowledgement),
        ),
    )


def _days(value: int) -> timedelta:
    return timedelta(days=value)


def _dump(value: BaseModel) -> dict[str, Any]:
    return value.model_dump(mode="json", by_alias=True)


def _session_root() -> str:
    return SDK_SESSION_ROOT.format(user_id=USER_ID)


def _session_path(suffix: str) -> str:
    return f"{_session_root()}/{SESSION_ID}/{suffix}"


def _internal_session_path(suffix: str) -> str:
    return f"{API_PREFIX}/historical-sync-sessions/{SESSION_ID}/{suffix}"


def _internal_batch_path(batch_id: UUID, suffix: str) -> str:
    return f"{API_PREFIX}/historical-sync-sessions/{SESSION_ID}/batches/{batch_id}/{suffix}"
