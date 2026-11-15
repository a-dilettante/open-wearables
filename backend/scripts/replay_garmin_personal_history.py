#!/usr/bin/env python3
"""Upgrade every owner-scoped Garmin Personal original, latest first.

Run from backend with the same environment as the app:
    uv run python -m scripts.replay_garmin_personal_history --user-id <UUID> --dry-run
    uv run python -m scripts.replay_garmin_personal_history --user-id <UUID> --max-seconds 300

This foreground command downloads absent originals from the existing Personal
activity inventory (without the wellness history date floor), then replays saved
bytes through the current canonical normalizer. Each batch holds the shared sync
lock briefly and yields to queued live ingestion. There is one sequential parser
call at a time. Metadata scans do not load binary payloads; each archive is loaded
and released separately. No Celery task or detached process continues afterward.

Outcomes bind original record ID, raw content SHA256, the composite archived
metadata/mapping fingerprint and NORMALIZER_VERSION. The atomic owner/version
checkpoint records the download/replay phase and metadata scan cursor; rerun
the same command after interruption to resume. --rescan starts latest first
while retaining all immutable outcomes. A completed scan starts fresh on the
next invocation so changed metadata and new originals can be discovered. Current-version
malformed, timed-out, unsupported, and unavailable outcomes remain terminal and
visible in the report. Use --retry-failed once to explicitly retry those outcomes;
successful fingerprints are retained. Normalizer version changes reprocess all
saved originals. Existing successful private projection receipts skip redundant
publication but receive a durable replay outcome.

--dry-run reads only inventory and progress. No migration is applied by this
command. Complete source/schema verification before starting a live upgrade.
"""

import argparse
from datetime import datetime, timezone
from math import isfinite
from pathlib import Path
from time import monotonic, sleep
from typing import Literal
from uuid import UUID

from pydantic import BaseModel

from app.database import SessionLocal
from app.repositories.garmin_personal_repository import personal_repository
from app.services.providers.garmin.personal_auth import require_personal_owner
from app.services.providers.garmin.personal_normalizer import NORMALIZER_VERSION
from app.services.providers.garmin.personal_service import personal_service


class ReplayCheckpoint(BaseModel):
    user_id: UUID
    normalizer_version: str
    phase: Literal["download", "replay", "complete"] = "download"
    cursor: UUID | None = None
    updated_at: datetime


def save_checkpoint(path: Path, checkpoint: ReplayCheckpoint) -> None:
    """Persist only identifiers after each committed batch; replace atomically."""
    checkpoint.updated_at = datetime.now(timezone.utc)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(checkpoint.model_dump_json() + "\n")
    temporary.replace(path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--user-id", type=UUID, required=True)
    parser.add_argument("--batch-size", type=int, default=5, choices=range(1, 101), metavar="1..100")
    parser.add_argument("--max-seconds", type=int, default=300)
    parser.add_argument(
        "--per-file-timeout",
        type=float,
        default=30,
        metavar="SECONDS",
        help="Cooperative FIT parsing deadline per file (1..300 seconds; default 30)",
    )
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--saved-only", action="store_true", help="Replay archive without fetching missing originals")
    parser.add_argument("--retry-failed", action="store_true", help="Explicitly reset current-version terminal errors")
    parser.add_argument("--checkpoint", type=Path, help="Atomic scan cursor file (default: owner/version under /tmp)")
    parser.add_argument(
        "--rescan", action="store_true", help="Restart latest-first metadata scan, retaining terminal outcomes"
    )
    args = parser.parse_args()
    if args.max_seconds < 1:
        parser.error("--max-seconds must be positive")
    if not isfinite(args.per_file_timeout) or not 1 <= args.per_file_timeout <= 300:
        parser.error("--per-file-timeout must be between 1 and 300 seconds")
    return args


def main() -> None:
    args = parse_args()
    require_personal_owner(args.user_id)
    deadline = monotonic() + args.max_seconds
    path = args.checkpoint or Path(f"/tmp/garmin-personal-history-{args.user_id}-{NORMALIZER_VERSION}.json")
    checkpoint = ReplayCheckpoint(
        user_id=args.user_id, normalizer_version=NORMALIZER_VERSION, updated_at=datetime.now(timezone.utc)
    )
    if path.exists() and not args.rescan and not args.retry_failed:
        prior = ReplayCheckpoint.model_validate_json(path.read_text())
        if prior.user_id != args.user_id or prior.normalizer_version != NORMALIZER_VERSION:
            raise ValueError("Replay checkpoint belongs to another owner or normalizer version")
        if prior.phase != "complete":
            checkpoint = prior
    if args.saved_only:
        checkpoint.phase = "replay"
    with SessionLocal() as db:
        if not args.dry_run:
            personal_service._connected(db, args.user_id)
            if args.retry_failed:
                personal_repository.retry_replay_failures(db, args.user_id, NORMALIZER_VERSION)
            while monotonic() < deadline:
                if checkpoint.phase == "download":
                    downloaded = personal_service.fetch_missing_originals(db, args.user_id, args.batch_size)
                    print(downloaded.model_dump_json(), flush=True)
                    if not downloaded.has_more:
                        checkpoint.phase = "replay"
                    save_checkpoint(path, checkpoint)
                    if downloaded.retry_after and not downloaded.deferred:
                        break  # Report Garmin's throttle; never retry before Retry-After.
                    if checkpoint.phase == "download":
                        sleep(min(downloaded.retry_after or 1, 5, max(0, deadline - monotonic())))
                        continue
                replayed = personal_service.replay_saved_files(
                    db,
                    args.user_id,
                    args.batch_size,
                    after_id=checkpoint.cursor,
                    parse_timeout_seconds=args.per_file_timeout,
                )
                print(replayed.model_dump_json(), flush=True)
                if not replayed.deferred:
                    checkpoint.cursor = replayed.next_cursor
                if not replayed.has_more:
                    checkpoint.phase = "complete"
                save_checkpoint(path, checkpoint)
                if checkpoint.phase == "complete":
                    break
                sleep(min(replayed.retry_after or 1, 5, max(0, deadline - monotonic())))
        print(personal_repository.replay_progress(db, args.user_id, NORMALIZER_VERSION).model_dump_json(), flush=True)
        print(checkpoint.model_dump_json(), flush=True)


if __name__ == "__main__":
    main()
