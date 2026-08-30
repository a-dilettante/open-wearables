# ruff: noqa: D103

"""Drift and semantic tests for the producer-owned historical-sync contract."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path

from app.contracts.historical_sync_v1 import (
    CIRCLE_MATERIALIZATION_PATH,
    CIRCLE_SESSION_OUTCOME_PATH,
    CONTRACT_PATHS,
    HistoricalSyncFixtureCase,
    HistoricalSyncFixtureManifest,
    build_historical_sync_openapi,
    build_materialization_envelope_schema,
    build_session_outcome_schema,
)
from scripts.export_historical_sync_v1_contract import rendered_artifacts

BACKEND_ROOT = Path(__file__).resolve().parents[2]
OPENAPI_PATH = BACKEND_ROOT / "contracts" / "historical-sync-v1.openapi.json"
FIXTURE_ROOT = BACKEND_ROOT / "tests" / "fixtures" / "historical_sync_v1"
MANIFEST_PATH = FIXTURE_ROOT / "manifest.json"
EXPECTED_IDS = {
    "create",
    "replay",
    "conflict",
    "reordered",
    "empty",
    "capped",
    "failed",
    "materialization-delivery",
    "outcome-complete",
    "outcome-empty",
    "outcome-capped",
    "outcome-failed",
    "outcome-cancelled",
    "outcome-paused",
    "outcome-expired",
}


def _manifest() -> HistoricalSyncFixtureManifest:
    return HistoricalSyncFixtureManifest.model_validate_json(MANIFEST_PATH.read_text())


def _case(fixture_id: str) -> HistoricalSyncFixtureCase:
    entry = next(entry for entry in _manifest().fixtures if entry.id == fixture_id)
    return HistoricalSyncFixtureCase.model_validate_json((FIXTURE_ROOT / entry.file).read_text())


def test_generated_artifacts_have_no_drift() -> None:
    for path, expected in rendered_artifacts().items():
        assert path.read_text() == expected


def test_openapi_is_pruned_to_the_actual_historical_sync_routes() -> None:
    expected = build_historical_sync_openapi()
    assert json.loads(OPENAPI_PATH.read_text()) == expected
    assert set(expected["paths"]) == set(CONTRACT_PATHS)
    assert expected["paths"][CONTRACT_PATHS[0]]["post"]["responses"]["200"]
    batch_path = next(path for path in CONTRACT_PATHS if path.endswith("/{session_id}/batches"))
    assert expected["paths"][batch_path]["post"]["responses"]["202"]
    schemas = expected["components"]["schemas"]
    assert "HistoricalSyncSessionProjection" in schemas
    assert "HistoricalSyncBatchReceipt" in schemas
    assert "HistoricalSyncBatchResumeProjection" in schemas
    assert "HistoricalSyncCircleAcknowledgement" in schemas


def test_materialization_schema_is_derived_from_the_canonical_envelope() -> None:
    schema = build_materialization_envelope_schema()
    assert schema["title"] == "HistoricalSyncMaterializationEnvelope"
    assert {
        "delivery_checksum",
        "persisted_at",
        "data",
        "canonical",
    }.issubset(schema["required"])
    assert schema["properties"]["coverage_proven"]["default"] is False
    assert "HistoricalSyncCanonicalWorkout" in schema["$defs"]
    assert "HistoricalSyncCanonicalMetric" in schema["$defs"]
    assert "HistoricalSyncCanonicalSleep" in schema["$defs"]
    source_schema = schema["$defs"]["HistoricalSyncCanonicalSource"]
    metric_schema = schema["$defs"]["HistoricalSyncCanonicalMetric"]
    sleep_schema = schema["$defs"]["HistoricalSyncCanonicalSleep"]
    assert "device_type" in source_schema["required"]
    assert {
        "zone_offset",
        "measurement_definition",
        "measurement_context",
    }.issubset(metric_schema["required"])
    assert "zone_offset" in sleep_schema["required"]
    assert "is_nap" in sleep_schema["required"]


def test_materialization_fixture_never_marks_batch_coverage_proven() -> None:
    delivery = _case("materialization-delivery").steps[0].request
    assert delivery["coverage_proven"] is False


def test_materialization_fixture_preserves_source_and_local_time_context() -> None:
    canonical = _case("materialization-delivery").steps[0].request["canonical"]
    metric = canonical["metrics"][0]
    sleep = canonical["sleep_sessions"][0]

    assert metric["source"] == {
        "provider": "apple",
        "source": "com.apple.health",
        "device": "fixture-watch-device",
        "device_type": "watch",
        "source_name": "Apple Watch",
        "device_model": "Watch7,1",
        "upstream_source_key": "ow-source-v1:fixture",
        "recording_method": "automatic",
    }
    assert metric["measurement_definition"] == "steps"
    assert metric["measurement_context"] == "daily"
    assert metric["provider_resource_id"] == "metric-kept"
    assert metric["zone_offset"] == "+01:00"
    assert sleep["source"]["device_type"] == "watch"
    assert sleep["zone_offset"] == "+01:00"
    assert sleep["is_nap"] is False


def test_session_outcome_schema_locks_revision_idempotency_and_source_counts() -> None:
    schema = build_session_outcome_schema()
    assert schema["title"] == "HistoricalSyncSessionOutcome"
    assert {
        "idempotency_key",
        "session_revision",
        "state",
        "discovered_items",
        "delivery_checksum",
    }.issubset(schema["required"])


def test_manifest_is_locked_and_every_fixture_validates() -> None:
    manifest = _manifest()
    assert {entry.id for entry in manifest.fixtures} == EXPECTED_IDS
    for entry in manifest.fixtures:
        case = HistoricalSyncFixtureCase.model_validate_json((FIXTURE_ROOT / entry.file).read_text())
        assert case.id == entry.id


def test_replay_is_byte_equivalent_and_conflict_is_explicit() -> None:
    replay = _case("replay")
    assert replay.steps[0].request == replay.steps[1].request
    assert replay.steps[0].response == replay.steps[1].response
    conflict = _case("conflict")
    assert conflict.steps[-1].response_status == 409
    assert conflict.steps[0].request != conflict.steps[-1].request


def test_reordered_receipts_are_bound_to_their_batch_and_ordinal() -> None:
    case = _case("reordered")
    receipts = [step for step in case.steps if step.response_status == 202]
    assert [step.request["ordinal"] for step in receipts] == [2, 0]
    assert receipts[0].response["batch_id"] != receipts[1].response["batch_id"]
    assert any(step.label == "acknowledge Circle materialization" for step in case.steps)
    resume = next(step for step in case.steps if step.method == "GET")
    assert [batch["ordinal"] for batch in resume.response] == [0, 2]
    assert 1 not in {batch["ordinal"] for batch in resume.response}
    assert all("receipt_session_revision" in batch for batch in resume.response)


def test_empty_capped_and_failed_remain_transport_facts() -> None:
    for fixture_id in ("empty", "capped"):
        case = _case(fixture_id)
        terminal = next(step for step in case.steps if step.label == f"record {fixture_id} transport outcome")
        assert terminal.response["state"] == "accepted"
        assert terminal.response["reported_terminal_state"] == fixture_id
        assert terminal.response["terminal_at"] is None
        assert case.steps[-1].response["state"] == fixture_id
        assert case.steps[-1].request["materialized_items"] == 0
    failed = _case("failed").steps[-1]
    assert failed.response["state"] == "failed"
    assert failed.response["materialized_items"] == 0


def test_generated_batch_fixtures_match_runtime_identity_and_discovery_state() -> None:
    reordered = _case("reordered")
    discovery = next(step for step in reordered.steps if step.label == "record discovery manifest")
    receipts = [step for step in reordered.steps if step.response_status == 202]

    assert discovery.response["state"] == "accepted"
    assert all(step.response["task_id"].startswith("historical-batch-") for step in receipts)


def test_materialization_delivery_maps_every_persisted_input_to_canonical_identity() -> None:
    step = _case("materialization-delivery").steps[0]
    assert step.path == CIRCLE_MATERIALIZATION_PATH
    envelope = step.request
    canonical = (
        envelope["canonical"]["workouts"] + envelope["canonical"]["metrics"] + envelope["canonical"]["sleep_sessions"]
    )
    input_keys = {key for row in canonical for key in row["input_item_keys"]}
    dropped_keys = {f"{item['collection']}:{item['index']}" for item in envelope["dropped_items"]}
    assert input_keys == {"workouts:0", "records:0", "sleep:0"}
    assert dropped_keys == {"records:1"}
    assert len(input_keys) == envelope["persisted_items"]
    assert len(input_keys | dropped_keys) == envelope["accepted_items"]
    assert all(row.get("normalized_type") for row in envelope["canonical"]["workouts"])
    checksum = envelope.pop("delivery_checksum")
    expected_checksum = hashlib.sha256(json.dumps(envelope, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    assert checksum == expected_checksum
    raw_batch = {
        "ordinal": envelope["ordinal"],
        "source_from": datetime.fromisoformat(envelope["source_from"]).isoformat(timespec="milliseconds"),
        "source_to": datetime.fromisoformat(envelope["source_to"]).isoformat(timespec="milliseconds"),
        "data": envelope["data"],
    }
    expected_payload_checksum = hashlib.sha256(
        json.dumps(raw_batch, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    ).hexdigest()
    assert envelope["payload_checksum"] == expected_payload_checksum


def test_revisioned_session_outcomes_preserve_transport_facts_without_false_coverage() -> None:
    expected_states = {"complete", "empty", "capped", "failed", "cancelled", "paused", "expired"}
    cases = [_case(f"outcome-{state}").steps[0] for state in expected_states]
    assert {step.request["state"] for step in cases} == expected_states
    assert all(step.path == CIRCLE_SESSION_OUTCOME_PATH for step in cases)
    assert all(step.response["session_revision"] == step.request["session_revision"] for step in cases)
    assert all(step.request["discovered_items"] == 0 for step in cases if step.request["state"] == "empty")
    for step in cases:
        if step.request["state"] not in {"empty", "capped"}:
            assert step.response["covered_from"] is None
            assert step.response["covered_through"] is None
    paused = _case("outcome-paused").steps[0]
    complete = _case("outcome-complete").steps[0]
    assert paused.request["session_revision"] < complete.request["session_revision"]
    assert paused.request["idempotency_key"] != complete.request["idempotency_key"]
