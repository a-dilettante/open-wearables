#!/usr/bin/env python3
"""Export or verify the canonical workout-owned-detail V1 contract.

Circle generates its consumer types from this artifact, so it is a
cross-repository interface rather than build output: it is committed, reviewed in
diffs, and regenerated - never hand-edited. Editing the JSON directly would let
the published spec and the running app disagree, which is exactly the failure the
artifact exists to prevent.

The spec is *derived from the mounted app*, so it cannot drift from the routes.
It is a subset: the four stored read endpoints Circle consumes plus the SDK
upload endpoints the device uses, and only the component schemas those paths
actually reference. Exporting the whole OW spec would bury the contract in
unrelated churn and make every unrelated endpoint change look like a contract
break.

Usage::

    python scripts/export_workout_owned_detail_contract.py           # write
    python scripts/export_workout_owned_detail_contract.py --check   # verify
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

BACKEND_ROOT = Path(__file__).resolve().parents[1]
CONTRACT_PATH = BACKEND_ROOT / "contracts" / "workout-owned-detail-v1.openapi.json"

if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.main import api  # noqa: E402

CONTRACT_TITLE = "Open Wearables Workout Owned Detail V1"
CONTRACT_VERSION = "1.0.0"

_SCHEMA_PREFIX = "#/components/schemas/"

# The consumer surface: owner-scoped stored reads of one published generation.
READ_PATHS = (
    "/api/v1/users/{user_id}/events/workouts/{event_record_id}/detail",
    "/api/v1/users/{user_id}/events/workouts/{event_record_id}/streams",
    "/api/v1/users/{user_id}/events/workouts/{event_record_id}/route",
    "/api/v1/users/{user_id}/events/workouts/{event_record_id}/structure",
)

# The device surface. Four paths carry the five upload operations: the manifest
# PUT and the receipt GET share one path and differ only by method.
UPLOAD_PATHS = (
    "/api/v1/sdk/users/{user_id}/workout-details/uploads/{upload_id}",
    "/api/v1/sdk/users/{user_id}/workout-details/uploads/{upload_id}/chunks/{family}/{chunk_index}",
    "/api/v1/sdk/users/{user_id}/workout-details/uploads/{upload_id}/complete",
    "/api/v1/sdk/users/{user_id}/workout-details/tombstones",
)

CONTRACT_PATHS = READ_PATHS + UPLOAD_PATHS


def build_contract() -> dict[str, Any]:
    """The contract paths and their transitively referenced schemas."""
    spec = api.openapi()

    missing = [path for path in CONTRACT_PATHS if path not in spec["paths"]]
    if missing:
        # A renamed or dropped path is a cross-repository break. Failing loudly
        # here is the whole point: a silently shorter artifact would ship as if
        # nothing had happened.
        raise SystemExit(f"contract paths missing from the app: {', '.join(missing)}")

    paths = {path: spec["paths"][path] for path in CONTRACT_PATHS}
    schemas = _referenced_schemas(paths, spec.get("components", {}).get("schemas", {}))

    components: dict[str, Any] = {"schemas": schemas}
    security_schemes = spec.get("components", {}).get("securitySchemes")
    if security_schemes:
        components["securitySchemes"] = security_schemes

    return {
        "openapi": spec["openapi"],
        "info": {"title": CONTRACT_TITLE, "version": CONTRACT_VERSION},
        "paths": paths,
        "components": components,
    }


def _referenced_schemas(paths: dict[str, Any], available: dict[str, Any]) -> dict[str, Any]:
    """Close over ``$ref`` until nothing new appears.

    A schema that references another must bring it along or the artifact is not
    self-contained, and a consumer's generator fails on a dangling ``$ref``.
    """
    pending = _collect_refs(paths)
    resolved: dict[str, Any] = {}

    while pending:
        name = pending.pop()
        if name in resolved or name not in available:
            continue
        schema = available[name]
        resolved[name] = schema
        pending |= _collect_refs(schema) - resolved.keys()

    return dict(sorted(resolved.items()))


def _collect_refs(node: Any) -> set[str]:
    if isinstance(node, dict):
        found: set[str] = set()
        for key, value in node.items():
            if key == "$ref" and isinstance(value, str) and value.startswith(_SCHEMA_PREFIX):
                found.add(value.removeprefix(_SCHEMA_PREFIX))
            else:
                found |= _collect_refs(value)
        return found
    if isinstance(node, list):
        found = set()
        for item in node:
            found |= _collect_refs(item)
        return found
    return set()


def _render(value: object) -> str:
    """Stable rendering, so a diff shows a contract change and nothing else."""
    return json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Export or verify the workout-owned-detail V1 contract.")
    parser.add_argument("--check", action="store_true", help="verify the committed artifact rather than write it")
    args = parser.parse_args()

    expected = _render(build_contract())
    drifted = not CONTRACT_PATH.exists() or CONTRACT_PATH.read_text() != expected

    if args.check:
        if drifted:
            print(f"{CONTRACT_PATH} is out of date; re-run without --check", file=sys.stderr)
            return 1
        print(f"{CONTRACT_PATH} is up to date")
        return 0

    CONTRACT_PATH.parent.mkdir(parents=True, exist_ok=True)
    CONTRACT_PATH.write_text(expected)
    print(f"{'updated' if drifted else 'unchanged'}: {CONTRACT_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
