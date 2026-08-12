#!/usr/bin/env python3
"""Export or verify the canonical historical-sync V1 contract package."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

BACKEND_ROOT = Path(__file__).resolve().parents[1]
OPENAPI_PATH = BACKEND_ROOT / "contracts" / "historical-sync-v1.openapi.json"
MATERIALIZATION_SCHEMA_PATH = BACKEND_ROOT / "contracts" / "historical-sync-v1.materialization.schema.json"
SESSION_OUTCOME_SCHEMA_PATH = BACKEND_ROOT / "contracts" / "historical-sync-v1.session-outcome.schema.json"
FIXTURE_ROOT = BACKEND_ROOT / "tests" / "fixtures" / "historical_sync_v1"

if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

from app.contracts.historical_sync_v1 import (  # noqa: E402
    build_circle_acknowledgement_fixture_step,
    build_historical_sync_fixture_cases,
    build_historical_sync_fixture_manifest,
    build_historical_sync_openapi,
    build_materialization_envelope_schema,
    build_session_outcome_schema,
)


def _render(value: object) -> str:
    return json.dumps(value, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def rendered_artifacts() -> dict[Path, str]:
    cases = list(build_historical_sync_fixture_cases())
    acknowledged = build_circle_acknowledgement_fixture_step()
    reordered = next(case for case in cases if case.id == "reordered")
    reordered.steps.append(acknowledged)
    artifacts = {
        OPENAPI_PATH: _render(build_historical_sync_openapi()),
        MATERIALIZATION_SCHEMA_PATH: _render(build_materialization_envelope_schema()),
        SESSION_OUTCOME_SCHEMA_PATH: _render(build_session_outcome_schema()),
        FIXTURE_ROOT / "manifest.json": _render(
            build_historical_sync_fixture_manifest().model_dump(mode="json")
        ),
    }
    for case in cases:
        artifacts[FIXTURE_ROOT / f"{case.id}.json"] = _render(case.model_dump(mode="json"))
    return artifacts


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true", help="verify rather than write")
    args = parser.parse_args()
    drifted = [
        path for path, expected in rendered_artifacts().items()
        if not path.exists() or path.read_text() != expected
    ]
    if args.check:
        for path in drifted:
            print(f"Historical-sync V1 contract artifact is out of date: {path}")
        return 1 if drifted else 0
    for path, expected in rendered_artifacts().items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(expected)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
