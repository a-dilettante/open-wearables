#!/usr/bin/env python3
"""Generate the mounted internal contract and isolated synthetic native fixtures.

No database connection, athlete values or provider request is used. Generation
is authorized contract work; --check is reserved for final verification.
"""

from __future__ import annotations

import argparse
import copy
import gzip
import json
import sys
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import UUID

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.main import api  # noqa: E402
from app.models import WorkoutStreamChunk, WorkoutStreamManifest  # noqa: E402
from app.schemas.workout_owned_detail.analytics_responses import (  # noqa: E402
    CONTRACT_NAME,
    CONTRACT_VERSION,
    AnalyticsChunkPage,
    AnalyticsGeneration,
    AnalyticsManifestResponse,
    AnalyticsRecordingIdentity,
)
from app.schemas.workout_owned_detail.manifest import StreamProvenance  # noqa: E402
from app.services.workout_owned_detail.analytics import build_entry, decode_native_chunk  # noqa: E402
from app.services.workout_owned_detail.hashing import root_hash, stream_family_hash  # noqa: E402
from scripts.export_workout_owned_detail_contract import _referenced_schemas  # noqa: E402

CONTRACT_PATH = BACKEND_ROOT / "contracts" / f"{CONTRACT_NAME}.openapi.json"
FIXTURES_PATH = BACKEND_ROOT / "contracts" / f"{CONTRACT_NAME}.fixtures.json"
_BASE = "/api/v1/users/{user_id}/events/workouts/{event_record_id}/analytics"
PATHS = (_BASE + "/manifest", _BASE + "/manifests/{manifest_id}/chunks")


def build_contract() -> dict[str, Any]:
    """Derive only real mounted paths and their transitive response schemas."""
    spec = api.openapi()
    paths = {path: spec["paths"][path] for path in PATHS}
    components = {
        "schemas": _referenced_schemas(paths, spec["components"]["schemas"]),
        "securitySchemes": {"APIKeyHeader": spec["components"]["securitySchemes"]["APIKeyHeader"]},
    }
    return {
        "openapi": spec["openapi"],
        "info": {"title": "Open Wearables Internal Native Workout Evidence", "version": CONTRACT_VERSION},
        "paths": paths,
        "components": components,
    }


def _id(number: int) -> UUID:
    return UUID(f"00000000-0000-4000-8000-{number:012d}")


def _case(
    name: str,
    *,
    axis: str = "point",
    tied: bool = False,
    unequal_end: bool = False,
    provider: str = "apple",
    metric: str = "heart_rate",
) -> dict[str, Any]:
    start = datetime(2026, 10, 13, 12, tzinfo=timezone.utc)
    recording = AnalyticsRecordingIdentity(
        owner_id=_id(1),
        event_record_id=_id(2),
        data_source_id=_id(3),
        source_identity_id=_id(4) if provider == "apple" else None,
        source_identity_updated_at=start if provider == "apple" else None,
        source_sync_version=2 if provider == "apple" else None,
        provider=provider,
        provider_resource_id="00000000-0000-4000-8000-000000000005" if provider == "apple" else "synthetic-activity-5",
        workout_start=start,
        workout_end=start + timedelta(minutes=30),
    )
    generation = AnalyticsGeneration(
        generation_id=_id(6), generation_number=3, root_content_hash="a" * 64, schema_version=1, published_at=start
    )
    provenance: dict[str, str | None] = (
        StreamProvenance(
            association="exact_workout", source_name="Synthetic é watch", device_model="Synthetic Watch"
        ).model_dump()
        if provider == "apple"
        else {"association": "exact_workout", "provider": "strava", "source_name": "Strava"}
    )
    source_key = "synthetic-watch" if provider == "apple" else f"strava:{metric}"
    chunks: list[WorkoutStreamChunk] = []
    for index, offsets in enumerate(([0, 2_000_000, 7_000_000], [7_000_000 if tied else 9_000_000, 14_000_000])):
        values = [120.25 + index + position / 4 for position in range(len(offsets))]
        ends = [offset + 1_000_000 for offset in offsets] if axis == "interval" or unequal_end else offsets
        payload = {
            "schema_version": 1,
            "metric": metric,
            "elapsed_us": offsets,
            "end_elapsed_us": ends,
            "value": values,
            "ordinal": [position + index * 3 for position in range(len(offsets))],
            "flags": [["synthetic-é"] for _ in offsets],
        }
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        chunks.append(
            WorkoutStreamChunk(
                id=_id(10 + index),
                stream_manifest_id=_id(8),
                chunk_index=index,
                point_count=len(offsets),
                start_elapsed_us=offsets[0],
                end_elapsed_us=offsets[-1],
                payload=gzip.compress(raw, mtime=0),
                uncompressed_bytes=len(raw),
                checksum=sha256(raw).hexdigest(),
            )
        )
    checksums = [row.checksum for row in chunks]
    manifest = WorkoutStreamManifest(
        id=_id(8),
        generation_id=generation.generation_id,
        metric=metric,
        source_key=source_key,
        canonical_unit="m" if metric == "distance" else "count/min",
        source_type_identifier="HKQuantityTypeIdentifierHeartRate" if provider == "apple" else f"strava:{metric}",
        axis=axis,
        availability="available",
        sample_count=5,
        coverage={"observed_from_elapsed_us": 0, "observed_through_elapsed_us": 14_000_000},
        gaps=None,
        provenance=provenance,
        source_provider="strava" if provider == "strava" else None,
        source_refresh_id="synthetic-refresh" if provider == "strava" else None,
        source_connection_revision="synthetic-connection:2" if provider == "strava" else None,
        source_fetched_at=start if provider == "strava" else None,
        source_expires_at=start + timedelta(days=7) if provider == "strava" else None,
        content_hash=stream_family_hash(metric, source_key, 5, checksums, provenance),
        schema_version=1,
        observed_at=None,
        received_at=start,
    )
    generation.root_content_hash = root_hash(
        {metric if provider == "apple" else f"stream:{metric}:{source_key}": manifest.content_hash}
    )
    entry = build_entry(recording, generation, manifest, chunks, provenance, _id(7) if provider == "strava" else None)
    response = AnalyticsManifestResponse(recording=recording, generation=generation, manifests=[entry], exclusions=[])
    pages = [
        AnalyticsChunkPage(
            recording=recording,
            generation=generation,
            manifest_id=entry.manifest_id,
            manifest_receipt_hash=entry.manifest_receipt_hash,
            start_chunk=index,
            next_chunk=index + 1 if index + 1 < len(chunks) else None,
            total_chunk_count=2,
            total_sample_count=5,
            complete=index + 1 == len(chunks),
            chunks=[decode_native_chunk(row, entry.chunks[index], metric)[0]],
        ).model_dump(mode="json")
        for index, row in enumerate(chunks)
    ]
    return {"name": name, "manifest": response.model_dump(mode="json"), "pages": pages}


def build_fixtures() -> dict[str, Any]:
    """Deterministic synthetic bytes and malformed transports, never live export."""
    valid = [
        _case("complete_irregular_points_unicode_equal_ends"),
        _case("equal_clocks_distinct_ordinals", tied=True),
        _case("unknown_interval_semantics", axis="interval"),
        _case("point_unequal_end_method_refusal", unequal_end=True),
        _case("strava_native_distance_carried_component", provider="strava", metric="distance"),
        _case("strava_cadence_convention_unknown", provider="strava", metric="cadence"),
    ]
    base = valid[0]
    separated = copy.deepcopy(base)
    separated["name"] = "separate_sensor_source"
    entry = separated["manifest"]["manifests"][0]
    entry["manifest_id"] = str(_id(20))
    entry["source_key"] = "synthetic-strap"
    entry["provenance"]["device_model"] = "Synthetic Strap"
    entry["content_hash"] = stream_family_hash(
        entry["metric"],
        entry["source_key"],
        entry["sample_count"],
        [row["checksum"] for row in entry["chunks"]],
        entry["provenance"],
    )
    _seal_wire_entry(separated["manifest"], entry)
    separated["manifest"]["manifests"].insert(0, copy.deepcopy(base["manifest"]["manifests"][0]))
    for page in separated["pages"]:
        page["manifest_id"] = entry["manifest_id"]
        page["manifest_receipt_hash"] = entry["manifest_receipt_hash"]
    valid.append(separated)
    explicit_gaps = copy.deepcopy(base)
    explicit_gaps["name"] = "explicit_metric_gap"
    gap_entry = explicit_gaps["manifest"]["manifests"][0]
    gap_entry["gaps"] = [{"start_elapsed_us": 2_000_000, "end_elapsed_us": 7_000_000}]
    _seal_wire_entry(explicit_gaps["manifest"], gap_entry)
    for page in explicit_gaps["pages"]:
        page["manifest_receipt_hash"] = gap_entry["manifest_receipt_hash"]
    valid.append(explicit_gaps)
    unavailable = copy.deepcopy(base["manifest"])
    unavailable["manifests"] = []
    unavailable["exclusions"] = [
        {
            "manifest_id": str(_id(8)),
            "metric": "heart_rate",
            "source_key": "legacy-watch",
            "reason": "unsupported_hash_recipe",
        }
    ]
    invalid: list[dict[str, Any]] = []
    for name in (
        "missing_chunk",
        "duplicate_chunk",
        "out_of_order_chunks",
        "checksum_mismatch",
        "byte_count_mismatch",
        "point_count_mismatch",
        "generation_changed_mid_read",
        "mixed_source",
        "unit_changed_without_receipt",
        "axis_changed_without_receipt",
        "gap_null_to_empty_without_receipt",
        "expiry_changed_without_receipt",
        "connection_changed_without_receipt",
        "source_identity_revision_changed_without_receipt",
        "same_generation_corrected_chunk",
        "source_key_changed_without_receipt",
        "provenance_changed_without_receipt",
        "unknown_contract_version",
        "wrong_owner",
        "wrong_event",
    ):
        case = copy.deepcopy(base)
        case["name"] = name
        case["expected"] = "refuse_native_evidence"
        selected = case["manifest"]["manifests"][0]
        if name == "missing_chunk":
            case["pages"].pop()
        elif name == "duplicate_chunk":
            case["pages"][1] = copy.deepcopy(case["pages"][0])
        elif name == "out_of_order_chunks":
            case["pages"].reverse()
        elif name == "checksum_mismatch":
            case["pages"][0]["chunks"][0]["raw_json"] = case["pages"][0]["chunks"][0]["raw_json"].replace(
                "120.25", "121.25"
            )
        elif name == "byte_count_mismatch":
            case["pages"][0]["chunks"][0]["descriptor"]["uncompressed_bytes"] += 1
        elif name == "point_count_mismatch":
            case["pages"][0]["chunks"][0]["descriptor"]["point_count"] += 1
        elif name == "generation_changed_mid_read":
            case["pages"][1]["generation"]["generation_number"] += 1
        elif name == "mixed_source":
            case["pages"][1]["manifest_id"] = str(_id(99))
        elif name == "unit_changed_without_receipt":
            selected["unit"] = "m/s"
        elif name == "axis_changed_without_receipt":
            selected["axis"] = "interval"
        elif name == "gap_null_to_empty_without_receipt":
            selected["gaps"] = []
        elif name == "expiry_changed_without_receipt":
            selected["source_expires_at"] = "2026-10-20T12:00:00Z"
        elif name == "connection_changed_without_receipt":
            selected["source_connection_revision"] = "synthetic-connection:3"
        elif name == "source_identity_revision_changed_without_receipt":
            case["manifest"]["recording"]["source_sync_version"] += 1
        elif name == "same_generation_corrected_chunk":
            corrected = case["pages"][1]["chunks"][0]
            corrected["raw_json"] = corrected["raw_json"].replace("121.25", "122.25")
            raw = corrected["raw_json"].encode("utf-8")
            corrected["descriptor"]["checksum"] = sha256(raw).hexdigest()
            corrected["descriptor"]["uncompressed_bytes"] = len(raw)
        elif name == "source_key_changed_without_receipt":
            selected["source_key"] = "synthetic-other-sensor"
        elif name == "provenance_changed_without_receipt":
            selected["provenance"]["device_model"] = "Synthetic Different Sensor"
        elif name == "unknown_contract_version":
            case["manifest"]["version"] = "2.0.0"
        elif name == "wrong_owner":
            case["manifest"]["recording"]["owner_id"] = str(_id(98))
        elif name == "wrong_event":
            case["manifest"]["recording"]["event_record_id"] = str(_id(98))
        invalid.append(case)
    return {
        "contract": CONTRACT_NAME,
        "version": CONTRACT_VERSION,
        "synthetic_only": True,
        "valid_cases": valid,
        "unavailable_manifest": unavailable,
        "invalid_cases": invalid,
        "refusal_cases": [
            {"name": name, "status_code": 404, "detail": "no_owned_detail"}
            for name in (
                "missing_owner",
                "foreign_owner",
                "deleted_workout",
                "unpublished_generation",
                "expired_source",
                "revoked_connection",
                "unsupported_provenance",
            )
        ]
        + [{"name": "bearer_only_auth", "status_code": 401}],
    }


def _seal_wire_entry(manifest: dict[str, Any], entry: dict[str, Any]) -> None:
    body = {
        "contract": CONTRACT_NAME,
        "version": CONTRACT_VERSION,
        "recording": manifest["recording"],
        "generation": manifest["generation"],
        "manifest": {key: value for key, value in entry.items() if key != "manifest_receipt_hash"},
    }
    entry["manifest_receipt_hash"] = sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    ).hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="final verification only; do not write artifacts")
    args = parser.parse_args()
    outputs = {CONTRACT_PATH: build_contract(), FIXTURES_PATH: build_fixtures()}
    for path, value in outputs.items():
        rendered = json.dumps(value, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
        if args.check:
            if not path.exists() or path.read_text() != rendered:
                print(f"out of date: {path.name}", file=sys.stderr)
                return 1
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(rendered)
            print(f"generated: {path.name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
