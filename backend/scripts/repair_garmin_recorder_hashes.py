"""Repair reviewed JSONB numeric hash failures from saved originals only.

Unlike historical replay, this operation does not skip processed receipts. It
accepts at most five immutable generation IDs, verifies owner/source/archive
identity, and requires an actual legacy section hash failure that v2 numeric
canonicalization explains. The canonical normalizer publishes a new generation
using recorder-hash v2 in its source revision, with its normal outbox notification.
Old generations, raw originals and replay outcomes remain immutable. A separate
repair receipt binds original/input fingerprint, hash version and old generation.
Reruns verify the replacement and skip it. --dry-run is read-only. Each batch
uses the ingestion owner lock and yields to queued live work. No downloads.
"""

import argparse
import hashlib
from datetime import datetime, timezone
from time import monotonic
from uuid import UUID

from pydantic import BaseModel
from redis.exceptions import LockError
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.database import SessionLocal
from app.integrations.redis_client import get_redis_client
from app.models import (
    DataSource,
    EventRecord,
    GarminPersonalRecord,
    WorkoutDetailGeneration,
    WorkoutRecorderEntry,
    WorkoutRecorderSnapshot,
)
from app.repositories.garmin_personal_repository import personal_repository
from app.schemas.workout_owned_detail.recorder import RecorderEntry
from app.schemas.workout_owned_detail.recorder_hash import RECORDER_HASH_VERSION, recorder_digest
from app.services.providers.garmin.personal_auth import require_personal_owner
from app.services.providers.garmin.personal_normalizer import (
    NORMALIZER_VERSION,
    normalize_personal_fit,
    personal_original_input_fingerprint,
)
from app.services.providers.garmin.personal_service import personal_service
from app.services.workout_owned_detail.garmin_publication import digest


class RepairResult(BaseModel):
    old_generation: UUID
    generation: UUID
    source_activity_id: str
    hash_version: int
    mismatched_sections: list[str]
    applied: bool = False
    already_repaired: bool = False
    checked_at: datetime


def section_failures(db: Session, snapshot: WorkoutRecorderSnapshot) -> list[str]:
    rows = db.scalars(
        select(WorkoutRecorderEntry)
        .where(WorkoutRecorderEntry.generation_id == snapshot.generation_id)
        .order_by(WorkoutRecorderEntry.position)
    ).all()
    entries = [
        RecorderEntry(section=row.section, index=row.entry_index, data=row.data).model_dump(mode="json") for row in rows
    ]
    sections = snapshot.manifest["sections"]
    if set(sections) != {entry["section"] for entry in entries}:
        raise ValueError("Recorder section inventory mismatch")
    failures = []
    for section, inventory in sections.items():
        items = [entry for entry in entries if entry["section"] == section]
        if len(items) != inventory["entry_count"]:
            raise ValueError("Recorder entry count mismatch")
        if recorder_digest(items, snapshot.manifest.get("hash_version", 1)) != inventory["content_hash"]:
            failures.append(section)
    return failures


def repair(db: Session, owner: UUID, generation_id: UUID, *, dry_run: bool) -> RepairResult:
    personal_service._connected(db, owner)
    old = db.scalar(
        select(WorkoutRecorderSnapshot)
        .join(WorkoutDetailGeneration, WorkoutDetailGeneration.id == WorkoutRecorderSnapshot.generation_id)
        .join(EventRecord, EventRecord.id == WorkoutDetailGeneration.event_record_id)
        .join(DataSource, DataSource.id == EventRecord.data_source_id)
        .where(
            DataSource.user_id == owner,
            WorkoutRecorderSnapshot.generation_id == generation_id,
            WorkoutRecorderSnapshot.provider == "garmin",
        )
    )
    if old is None:
        raise ValueError("Reviewed generation is not owned Garmin evidence")
    old_generation = db.get(WorkoutDetailGeneration, generation_id)
    current = db.scalar(
        select(WorkoutRecorderSnapshot)
        .join(WorkoutDetailGeneration, WorkoutDetailGeneration.id == WorkoutRecorderSnapshot.generation_id)
        .where(
            WorkoutDetailGeneration.event_record_id == old_generation.event_record_id,
            WorkoutDetailGeneration.is_published.is_(True),
        )
    )
    if current is None or current.source_activity_id != old.source_activity_id:
        raise ValueError("Current generation source identity changed")
    failures = section_failures(db, current)
    result = RepairResult(
        old_generation=generation_id,
        generation=current.generation_id,
        source_activity_id=current.source_activity_id,
        hash_version=current.manifest.get("hash_version", 1),
        mismatched_sections=failures,
        checked_at=datetime.now(timezone.utc),
    )
    if not failures:
        if current.generation_id == generation_id or result.hash_version != RECORDER_HASH_VERSION:
            raise ValueError("Selected generation has no repairable hash failure")
        result.already_repaired = True
        return result
    if current.generation_id != generation_id or result.hash_version != 1:
        raise ValueError("Current generation is not the reviewed legacy failure")
    original = db.scalar(
        select(GarminPersonalRecord).where(
            GarminPersonalRecord.user_id == owner,
            GarminPersonalRecord.endpoint == "activity_files",
            GarminPersonalRecord.activity_id == int(old.source_activity_id),
        )
    )
    if (
        original is None
        or original.binary_payload is None
        or hashlib.sha256(original.binary_payload).hexdigest() != original.content_hash
    ):
        raise ValueError("Saved Garmin original integrity mismatch")
    if dry_run:
        return result
    targets: list[str] = []
    normalize_personal_fit(
        db,
        owner,
        old.source_activity_id,
        original.binary_payload,
        projected_activity_ids=targets,
        parse_timeout_seconds=30,
        recorder_hash_repair_generation=generation_id,
    )
    if old.provider_resource_id not in targets:
        raise ValueError("Repaired original did not publish the reviewed exact target")
    db.flush()
    replacement = db.scalar(
        select(WorkoutRecorderSnapshot)
        .join(WorkoutDetailGeneration, WorkoutDetailGeneration.id == WorkoutRecorderSnapshot.generation_id)
        .where(
            WorkoutDetailGeneration.event_record_id == old_generation.event_record_id,
            WorkoutDetailGeneration.is_published.is_(True),
        )
    )
    if (
        replacement.generation_id == generation_id
        or replacement.manifest.get("hash_version") != RECORDER_HASH_VERSION
        or section_failures(db, replacement)
    ):
        raise ValueError("Corrected recorder generation did not pass integrity")
    # Verify a real PostgreSQL JSONB round trip before committing the repair.
    db.expire_all()
    replacement = db.get(WorkoutRecorderSnapshot, replacement.id)
    if section_failures(db, replacement):
        raise ValueError("Persisted corrected recorder generation failed integrity")
    fingerprint = personal_original_input_fingerprint(db, owner, original)
    personal_repository.mark_projected(
        db, [original], NORMALIZER_VERSION, source_activity_ids=targets, input_fingerprint=fingerprint
    )
    repair_key = digest(
        {
            "original": str(original.id),
            "input": fingerprint,
            "hash_version": RECORDER_HASH_VERSION,
            "generation": str(generation_id),
        }
    )
    personal_repository.outcome(
        db,
        owner,
        "activity_files",
        "recorder_repair",
        repair_key,
        "processed",
        original.observed_date,
        original.observed_date,
        record_count=1,
    )
    result.generation = replacement.generation_id
    result.hash_version = RECORDER_HASH_VERSION
    result.applied = True
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--user-id", type=UUID, required=True)
    parser.add_argument("--generation-id", type=UUID, action="append", required=True)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--max-seconds", type=int, default=300)
    args = parser.parse_args()
    if not 1 <= len(set(args.generation_id)) <= 5 or not 1 <= args.max_seconds <= 300:
        parser.error("Use one batch of at most five reviewed generations and 1..300 seconds")
    require_personal_owner(args.user_id)
    redis = get_redis_client()
    deadline = monotonic() + args.max_seconds
    for generation in dict.fromkeys(args.generation_id):
        if monotonic() >= deadline or redis.exists(f"garmin_personal_queued:{args.user_id}:live"):
            print("deferred_live_ingestion", flush=True)
            raise SystemExit(75)
        try:
            with (
                redis.lock(f"garmin_personal_sync:{args.user_id}", timeout=120, blocking_timeout=1),
                SessionLocal() as db,
            ):
                if redis.exists(f"garmin_personal_queued:{args.user_id}:live"):
                    raise SystemExit(75)
                print(repair(db, args.user_id, generation, dry_run=args.dry_run).model_dump_json(), flush=True)
                db.rollback()
        except LockError:
            print("deferred_live_ingestion", flush=True)
            raise SystemExit(75) from None


if __name__ == "__main__":
    main()
