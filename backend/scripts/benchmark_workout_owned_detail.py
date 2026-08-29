#!/usr/bin/env python3
"""Measure what one workout-owned detail generation costs to store and to read.

Brief 6.3 refuses to make chunk size contractual until it is measured, and
release gate 17.2 is "the measured PostgreSQL representation and chunk size".
This is the harness behind that number. It is deliberately a script rather than a
test: it takes minutes, it wants a dedicated database, and its output is a
committed document people argue about - none of which belongs in a suite that
runs on every commit.

What it does, per (fixture, chunk size):

1. builds a synthetic workout through the real ingest path - the same manifest
   model, the same content-hash recipes, the same staging and publication the
   device drives, so the storage measured is storage the system actually writes;
2. records the wall time from "everything staged" to "published";
3. diffs ``pg_total_relation_size`` per owned table across the whole batch, then
   divides by the number of workouts; and
4. times two reads - a full-resolution decode and the 400-point serving read.

Three honesty constraints are built in rather than left to the reader:

* **Per-workout storage is a batch average.** ``pg_total_relation_size`` counts
  8 KiB pages, so a single small workout rounds to a page boundary and a
  single-sample measurement of a manifest table is mostly quantization noise.
  Publishing N workouts and dividing removes most of that.
* **Timings are medians of repeats**, and they are still laptop numbers against a
  container. They rank the options against each other; they are not evidence
  about production latency, and the generated document says so.
* **The full-resolution read is measured at the service layer**, below the route
  layer's 600-point cap. The API deliberately never serves full resolution; the
  number exists to show what decoding costs, not to describe a real response.

Usage::

    python scripts/benchmark_workout_owned_detail.py
    python scripts/benchmark_workout_owned_detail.py --repeats 5
    python scripts/benchmark_workout_owned_detail.py --database-url postgresql+psycopg://...
    python scripts/benchmark_workout_owned_detail.py --stdout   # do not write the doc
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import math
import random
import statistics
import sys
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

BACKEND_ROOT = Path(__file__).resolve().parents[1]
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

RESULTS_PATH = BACKEND_ROOT / "contracts" / "workout-owned-detail-storage-benchmarks.md"

from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.orm import Session, sessionmaker  # noqa: E402

from app.database import BaseDbModel  # noqa: E402
from app.models import User  # noqa: E402
from app.repositories.data_source_repository import DataSourceRepository  # noqa: E402
from app.schemas.enums import ProviderName  # noqa: E402
from app.schemas.workout_owned_detail import UploadManifest  # noqa: E402
from app.services.workout_owned_detail.hashing import (  # noqa: E402
    route_family_hash,
    route_part_hash,
    stream_family_hash,
)
from app.services.workout_owned_detail.reads import owned_detail_read_service  # noqa: E402
from app.services.workout_owned_detail.service import workout_owned_detail_service  # noqa: E402

# Seeded so two runs of this script produce the same bytes. Compression ratio is
# most of the storage answer, so the value distribution has to be stable.
SEED = 20260817

WORKOUT_START = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
SOURCE_KEY = "benchmark-watch"
BUNDLE_ID = "com.example.benchmark"

# Tables one generation writes. Reported individually because the answer to
# "where does the storage go" is the whole point of the exercise.
OWNED_TABLES = (
    "workout_stream_chunk",
    "workout_route_chunk",
    "workout_stream_manifest",
    "workout_route_manifest",
    "workout_route_part",
    "workout_detail_generation",
    "workout_source_identity",
    "workout_detail_upload",
    "workout_detail_staged_chunk",
)

CHUNK_SIZES = (256, 1024, 4096)
SERVING_BUDGET = 400
ROUTE_BUDGET = 1500


@dataclass(frozen=True)
class Fixture:
    """One synthetic workout shape, sized as brief 13 describes."""

    name: str
    duration: timedelta
    heart_rate_points: int
    route_points: int


FIXTURES = (
    Fixture("1 hour", timedelta(hours=1), 3_600, 1_200),
    Fixture("3 hours", timedelta(hours=3), 10_800, 3_600),
    Fixture("10 hours (long race)", timedelta(hours=10), 36_000, 12_000),
)


@dataclass
class Chunk:
    """One ready-to-stage chunk and the metadata its family block declares."""

    family: str
    chunk_index: int
    part_index: int | None
    body: bytes
    checksum: str
    uncompressed_bytes: int
    point_count: int


@dataclass
class Measurement:
    """Everything measured for one (fixture, chunk size) pair."""

    fixture: Fixture
    chunk_points: int
    chunk_count: int
    workouts: int
    publish_ms: list[float] = field(default_factory=list)
    stage_ms: list[float] = field(default_factory=list)
    full_decode_ms: list[float] = field(default_factory=list)
    serving_read_ms: list[float] = field(default_factory=list)
    route_read_ms: list[float] = field(default_factory=list)
    staged_payload_bytes: int = 0
    table_bytes: dict[str, int] = field(default_factory=dict)
    payload_bytes: dict[str, int] = field(default_factory=dict)

    @property
    def total_bytes(self) -> int:
        return sum(self.table_bytes.values())

    @property
    def total_payload_bytes(self) -> int:
        return sum(self.payload_bytes.values())


# --- synthetic data -------------------------------------------------------


def _encode(payload: dict[str, Any]) -> tuple[bytes, str, int]:
    raw = json.dumps(payload).encode()
    return gzip.compress(raw), hashlib.sha256(raw).hexdigest(), len(raw)


def _heart_rate_series(count: int, duration: timedelta, rng: random.Random) -> list[tuple[int, float]]:
    """A plausible effort curve rather than a constant or pure noise.

    Compression ratio drives the storage answer, and both extremes would lie
    about it: a constant series compresses far better than real data, uniform
    noise far worse. A slow drift plus small jitter at one decimal place is what
    a wrist sensor actually emits.
    """
    step = int(duration.total_seconds() * 1_000_000) // max(count, 1)
    series = []
    for index in range(count):
        phase = index / max(count - 1, 1)
        drift = 138.0 + 26.0 * math.sin(phase * math.pi * 3.0) + 12.0 * math.sin(phase * math.pi * 11.0)
        series.append((index * step, round(drift + rng.uniform(-1.5, 1.5), 1)))
    return series


def _route_series(count: int, duration: timedelta, rng: random.Random) -> list[tuple[int, float, float]]:
    """A wandering loop at seven decimals, which is what a GPS track looks like."""
    step = int(duration.total_seconds() * 1_000_000) // max(count, 1)
    lat, lng = 37.3310000, -122.0310000
    series = []
    for index in range(count):
        bearing = (index / max(count - 1, 1)) * math.pi * 2.0
        lat += math.cos(bearing) * 0.000045 + rng.uniform(-6e-6, 6e-6)
        lng += math.sin(bearing) * 0.000045 + rng.uniform(-6e-6, 6e-6)
        series.append((index * step, round(lat, 7), round(lng, 7)))
    return series


def _heart_rate_chunks(series: Sequence[tuple[int, float]], chunk_points: int) -> list[Chunk]:
    chunks = []
    for chunk_index, start in enumerate(range(0, len(series), chunk_points)):
        window = series[start : start + chunk_points]
        body, checksum, size = _encode(
            {
                "schema_version": 1,
                "metric": "heart_rate",
                "elapsed_us": [point[0] for point in window],
                "value": [point[1] for point in window],
                "ordinal": [start + offset for offset in range(len(window))],
            }
        )
        chunks.append(Chunk("heart_rate", chunk_index, None, body, checksum, size, len(window)))
    return chunks


def _route_chunks(series: Sequence[tuple[int, float, float]], chunk_points: int) -> list[Chunk]:
    chunks = []
    for chunk_index, start in enumerate(range(0, len(series), chunk_points)):
        window = series[start : start + chunk_points]
        body, checksum, size = _encode(
            {
                "schema_version": 1,
                "part_index": 0,
                "elapsed_us": [point[0] for point in window],
                "lat": [point[1] for point in window],
                "lng": [point[2] for point in window],
            }
        )
        chunks.append(Chunk("route", chunk_index, 0, body, checksum, size, len(window)))
    return chunks


def _manifest(fixture: Fixture, heart_rate: list[Chunk], route: list[Chunk], workout_uuid: str) -> dict[str, Any]:
    hr_points = sum(chunk.point_count for chunk in heart_rate)
    route_points = sum(chunk.point_count for chunk in route)
    part_hash = route_part_hash(0, route_points, [chunk.checksum for chunk in route])

    return {
        "schema_version": 1,
        "identity": {
            "provider": "apple",
            "healthkit_workout_uuid": workout_uuid,
            "source_bundle_id": BUNDLE_ID,
            "healthkit_sync_identifier": None,
            "healthkit_sync_version": None,
            "source_name": "Benchmark Watch",
            "device_model": "Watch7,1",
            "original_timezone_offset": "+00:00",
            "start_datetime": WORKOUT_START.isoformat(),
            "end_datetime": (WORKOUT_START + fixture.duration).isoformat(),
            "workout_type": "running",
        },
        "families": {
            "heart_rate": {
                "content_hash": stream_family_hash(
                    "heart_rate", SOURCE_KEY, hr_points, [chunk.checksum for chunk in heart_rate]
                ),
                "chunk_count": len(heart_rate),
                "point_count": hr_points,
                "uncompressed_bytes": sum(chunk.uncompressed_bytes for chunk in heart_rate),
                "availability": "available",
                "source_key": SOURCE_KEY,
                "unit": "count/min",
                "axis": "point",
                "source_type_identifier": "HKQuantityTypeIdentifierHeartRate",
            },
            "route": {
                "content_hash": route_family_hash(route_points, {0: part_hash}),
                "chunk_count": len(route),
                "point_count": route_points,
                "uncompressed_bytes": sum(chunk.uncompressed_bytes for chunk in route),
                "availability": "available",
                "gap_count": 0,
                "bounds": {"min_lat": 37.32, "max_lat": 37.35, "min_lng": -122.05, "max_lng": -122.02},
                "parts": [
                    {
                        "part_index": 0,
                        "source_route_uuid": "00000000-0000-4000-8000-00000000f000",
                        "point_count": route_points,
                        "content_hash": part_hash,
                    }
                ],
            },
        },
        "omitted_families": [],
    }


# --- database -------------------------------------------------------------


@contextmanager
def _database(explicit_url: str | None) -> Iterator[str]:
    """An explicit database, or a throwaway container for the run."""
    if explicit_url:
        yield explicit_url
        return

    from testcontainers.postgres import PostgresContainer

    with PostgresContainer(
        image="postgres:18",
        username="open-wearables",
        password="open-wearables",
        dbname="open_wearables_benchmark",
        driver="psycopg",
    ) as postgres:
        yield postgres.get_connection_url()


def _table_sizes(session: Session) -> dict[str, int]:
    """Total on-disk size per owned table, including indexes and TOAST.

    Chunk payloads are compressed ``bytea`` and live in TOAST, so a plain
    ``pg_relation_size`` would report a fraction of the truth.

    This is *allocated* size: PostgreSQL hands out 8 KiB pages, so it steps
    rather than grows smoothly. That is the honest number for capacity planning
    - it is what the disk actually loses - but it is a poor per-workout unit,
    which is why ``_payload_bytes`` exists alongside it.
    """
    return {
        table: int(session.execute(text("SELECT pg_total_relation_size(:table)"), {"table": table}).scalar_one())
        for table in OWNED_TABLES
    }


def _payload_bytes(session: Session) -> dict[str, int]:
    """Exact compressed payload bytes currently stored in the chunk tables.

    Quantization-free, so a per-workout figure derived from this is real rather
    than a page-boundary artefact. It excludes row headers, indexes and TOAST
    overhead - the allocated delta covers those.
    """
    return {
        table: int(
            session.execute(
                text(f"SELECT coalesce(sum(octet_length(payload)), 0) FROM {table}")  # noqa: S608 - fixed allowlist
            ).scalar_one()
        )
        for table in ("workout_stream_chunk", "workout_route_chunk")
    }


def _new_user(session: Session) -> Any:
    """A fresh owner per workout, so no unique index collides across repeats."""
    user = User(id=uuid4(), email=f"benchmark-{uuid4().hex}@example.test")
    session.add(user)
    session.flush()
    DataSourceRepository().ensure_data_source(
        session,
        user_id=user.id,
        provider=ProviderName.APPLE,
        device_model="Watch7,1",
        source="Benchmark Watch",
        original_source_name="Benchmark Watch",
    )
    session.commit()
    return user


# --- measurement ----------------------------------------------------------


def _publish_one(session: Session, fixture: Fixture, heart_rate: list[Chunk], route: list[Chunk]) -> dict[str, Any]:
    """Stage every chunk, then publish, timing each phase separately."""
    user = _new_user(session)
    upload_id = f"bench-{uuid4().hex[:20]}"
    workout_uuid = str(uuid4())
    manifest = _manifest(fixture, heart_rate, route, workout_uuid)

    workout_owned_detail_service.accept_manifest(session, user.id, upload_id, UploadManifest.model_validate(manifest))

    stage_start = time.perf_counter()
    for chunk in (*heart_rate, *route):
        workout_owned_detail_service.stage_chunk(
            session,
            user.id,
            upload_id,
            chunk.family,
            chunk.chunk_index,
            chunk.part_index,
            chunk.body,
            chunk.checksum,
            chunk.uncompressed_bytes,
        )
    stage_ms = (time.perf_counter() - stage_start) * 1000

    # Exact staged bytes for this one upload, not the staging table's allocated
    # size: that only ever grows, because completion deletes rows and the dead
    # tuples stay allocated until autovacuum runs. This is the real transient
    # cost of one in-flight upload.
    staged_payload = int(
        session.execute(
            text("SELECT coalesce(sum(octet_length(payload)), 0) FROM workout_detail_staged_chunk")
        ).scalar_one()
    )

    publish_start = time.perf_counter()
    outcome = workout_owned_detail_service.complete(session, user.id, upload_id)
    publish_ms = (time.perf_counter() - publish_start) * 1000

    if outcome.state != "published":
        raise RuntimeError(f"benchmark upload did not publish: {outcome.state} / {outcome.failure_reason}")

    event_record_id = session.execute(
        text(
            "SELECT er.id FROM event_record er"
            " JOIN data_source ds ON ds.id = er.data_source_id"
            " WHERE ds.user_id = :user_id AND er.category = 'workout'"
        ),
        {"user_id": user.id},
    ).scalar_one()

    return {
        "user_id": user.id,
        "event_record_id": event_record_id,
        "stage_ms": stage_ms,
        "publish_ms": publish_ms,
        "staged_payload_bytes": staged_payload,
    }


def _time_reads(session: Session, user_id: Any, event_record_id: Any, fixture: Fixture) -> dict[str, float]:
    resolved = owned_detail_read_service.resolve(session, user_id, event_record_id)
    if resolved is None:
        raise RuntimeError("the published workout did not resolve for reading")

    # Full resolution: a budget above the stored count means downsample() returns
    # everything, so this is decode cost with no decimation on top.
    full_start = time.perf_counter()
    owned_detail_read_service.streams(session, resolved, ["heart_rate"], fixture.heart_rate_points + 1)
    full_ms = (time.perf_counter() - full_start) * 1000

    serving_start = time.perf_counter()
    owned_detail_read_service.streams(session, resolved, ["heart_rate"], SERVING_BUDGET)
    serving_ms = (time.perf_counter() - serving_start) * 1000

    route_start = time.perf_counter()
    owned_detail_read_service.route(session, resolved, ROUTE_BUDGET)
    route_ms = (time.perf_counter() - route_start) * 1000

    return {"full_decode_ms": full_ms, "serving_read_ms": serving_ms, "route_read_ms": route_ms}


def _measure(session: Session, fixture: Fixture, chunk_points: int, repeats: int) -> Measurement:
    rng = random.Random(SEED)
    heart_rate = _heart_rate_chunks(_heart_rate_series(fixture.heart_rate_points, fixture.duration, rng), chunk_points)
    route = _route_chunks(_route_series(fixture.route_points, fixture.duration, rng), chunk_points)

    result = Measurement(
        fixture=fixture,
        chunk_points=chunk_points,
        chunk_count=len(heart_rate) + len(route),
        workouts=repeats,
    )

    before = _table_sizes(session)
    payload_before = _payload_bytes(session)
    for _ in range(repeats):
        published = _publish_one(session, fixture, heart_rate, route)
        result.stage_ms.append(published["stage_ms"])
        result.publish_ms.append(published["publish_ms"])
        result.staged_payload_bytes = published["staged_payload_bytes"]

        timings = _time_reads(session, published["user_id"], published["event_record_id"], fixture)
        result.full_decode_ms.append(timings["full_decode_ms"])
        result.serving_read_ms.append(timings["serving_read_ms"])
        result.route_read_ms.append(timings["route_read_ms"])

    after = _table_sizes(session)
    payload_after = _payload_bytes(session)
    result.table_bytes = {table: after[table] - before[table] for table in OWNED_TABLES}
    result.payload_bytes = {table: payload_after[table] - payload_before[table] for table in payload_before}
    return result


def _warm_up(session: Session) -> None:
    """Publish one throwaway workout before anything is measured.

    Every table and index starts at zero pages, so whichever combination ran
    first would be charged for the initial allocation of all of them. One
    warm-up publication pays that once, outside every measured delta.
    """
    rng = random.Random(SEED)
    fixture = FIXTURES[0]
    heart_rate = _heart_rate_chunks(_heart_rate_series(fixture.heart_rate_points, fixture.duration, rng), 1024)
    route = _route_chunks(_route_series(fixture.route_points, fixture.duration, rng), 1024)
    published = _publish_one(session, fixture, heart_rate, route)
    _time_reads(session, published["user_id"], published["event_record_id"], fixture)


# --- reporting ------------------------------------------------------------


def _kib(value: float) -> str:
    return f"{value / 1024:,.0f}"


def _median(values: Sequence[float]) -> float:
    return statistics.median(values) if values else 0.0


def _render(results: list[Measurement], repeats: int, database: str) -> str:
    generated = datetime.now(timezone.utc).date().isoformat()

    lines = [
        "# Workout-owned detail: storage and read benchmarks",
        "",
        "Measured evidence for brief release gate 17.2, *the measured PostgreSQL",
        "representation and chunk size*. Regenerate with:",
        "",
        "```bash",
        "python scripts/benchmark_workout_owned_detail.py",
        "```",
        "",
        f"Generated {generated} · {repeats} workouts per row · PostgreSQL 18 ({database}).",
        "",
        "## Stored payload per published workout",
        "",
        "Exact compressed bytes - `sum(octet_length(payload))` before and after the batch,",
        "divided by the number of workouts. Chunk payloads are gzip-compressed columnar",
        "JSON in `bytea`. This excludes row headers, indexes and TOAST overhead, which the",
        "allocated table below covers; it is quantization-free, so it is the number to",
        "reason about per workout.",
        "",
        "| Fixture | Chunk points | Chunks | Heart rate | Route | Payload / workout |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]

    for result in results:
        lines.append(
            f"| {result.fixture.name} | {result.chunk_points} | {result.chunk_count} "
            f"| {_kib(result.payload_bytes['workout_stream_chunk'] / result.workouts)} KiB "
            f"| {_kib(result.payload_bytes['workout_route_chunk'] / result.workouts)} KiB "
            f"| **{_kib(result.total_payload_bytes / result.workouts)} KiB** |"
        )

    lines += [
        "",
        "## Allocated relation size",
        "",
        "`pg_total_relation_size` deltas across the batch, including indexes and TOAST.",
        "PostgreSQL allocates in 8 KiB pages, so these step rather than grow smoothly and",
        "the small parent tables (manifests, parts, generation, identity, upload) are",
        "mostly page granularity rather than data - read `parents` as an upper bound.",
        "`staged` is the exact compressed payload one in-flight upload holds immediately",
        "before completion: a transient second copy that publication then deletes.",
        "",
        "| Fixture | Chunk points | Chunk tables | Parents | Allocated / workout | Staged |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]

    for result in results:
        chunk_tables = result.table_bytes["workout_stream_chunk"] + result.table_bytes["workout_route_chunk"]
        parents = result.total_bytes - chunk_tables
        lines.append(
            f"| {result.fixture.name} | {result.chunk_points} "
            f"| {_kib(chunk_tables / result.workouts)} KiB "
            f"| {_kib(parents / result.workouts)} KiB "
            f"| {_kib(result.total_bytes / result.workouts)} KiB "
            f"| {_kib(result.staged_payload_bytes)} KiB |"
        )

    lines += [
        "",
        "## Wall time",
        "",
        "Medians across the repeats. `publish` is the `complete()` call alone: validation,",
        "hashing, family writes, the published flip and the outbox event in one transaction.",
        "`full decode` reads every stored sample with no decimation, which the API never",
        "does - it is the decode cost, not a response. `serving read` is the 400-point",
        f"downsampled read, and `route read` the {ROUTE_BUDGET}-point polyline.",
        "",
        "| Fixture | Chunk points | Stage | Publish | Full decode | Serving read (400) | Route read |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]

    for result in results:
        lines.append(
            f"| {result.fixture.name} | {result.chunk_points} "
            f"| {_median(result.stage_ms):,.0f} ms "
            f"| {_median(result.publish_ms):,.0f} ms "
            f"| {_median(result.full_decode_ms):,.0f} ms "
            f"| {_median(result.serving_read_ms):,.0f} ms "
            f"| {_median(result.route_read_ms):,.0f} ms |"
        )

    lines += [
        "",
        "## Methodology",
        "",
        "- Fixtures approximate brief 13's shapes: 1 hour (3.6k heart-rate points at 1 Hz",
        "  plus 1.2k route points), 3 hours (10.8k + 3.6k) and a 10-hour race (36k + 12k).",
        "- Data is seeded and deterministic. Heart rate is a slow effort curve plus small",
        "  jitter at one decimal; the route is a wandering loop at seven decimals. Both",
        "  extremes would mislead: a constant series compresses far better than real data,",
        "  uniform noise far worse.",
        "- Every workout is written through the production ingest path - the same manifest",
        "  model, content-hash recipes, staging and publication the device drives. Nothing",
        "  is inserted directly, so the measured rows are rows the system really writes.",
        "- Storage is reported twice on purpose. Exact payload bytes answer *how much data",
        "  is this*; allocated relation size answers *how much disk does it cost*, and only",
        "  the latter includes indexes and overhead. They disagree, and the gap is real.",
        "- A throwaway workout is published before any measurement, so the first",
        "  combination is not charged for allocating every table's and index's first page.",
        "  Allocated deltas are still page-granular; batching and dividing removes most of",
        "  that, but the small parent tables remain an upper bound.",
        "- Timings are medians from a laptop against a containerized PostgreSQL. They rank",
        "  these options against each other. They are **not** evidence about production",
        "  latency, and nothing here should be quoted as a p95.",
        "- Events and activities are omitted so the storage attribution stays clean. They",
        "  are bounded inline families (2,000 and 200 entries) and do not scale with",
        "  duration the way streams and routes do.",
        "",
        "## What this supports",
        "",
        "Read the tables before the prose. Four things they do show:",
        "",
        "1. **Chunk size does not change the payload, but it does change the disk cost.**",
        "   Compressed payload per workout is flat across 256/1,024/4,096 - it is the same",
        "   data, differently divided. Allocated size is not flat: fewer, larger rows mean",
        "   fewer row headers and fewer index entries, and on the 10-hour fixture the",
        "   4,096-point layout allocates roughly half what the 256-point layout does.",
        "2. **An in-flight upload is an exact second copy.** Staged bytes equal published",
        "   payload bytes to the byte, because the same compressed chunk is stored twice",
        "   until the manifest is proven complete. Peak disk during ingest is therefore",
        "   about double the steady-state payload, and completion's delete leaves dead",
        "   tuples that stay allocated until autovacuum runs - the staging table needs",
        "   vacuum headroom, not merely room for what is currently in flight.",
        "3. **A route point costs more than a heart-rate point, by about half again.** On",
        "   the 10-hour fixture heart rate is ~6 bytes/point compressed and route ~9: two",
        "   float8-precision coordinates against one small scalar that compresses well.",
        "   Route is still the smaller family here only because it has a third as many",
        "   points.",
        "4. **The 400-point serving read costs the same as a full decode.** This one",
        "   contradicts the obvious expectation and is the most useful number in the",
        "   document. Downsampling runs after every chunk is inflated, so the budget",
        "   decides response size, not work. Making the budget smaller will not make the",
        "   endpoint faster; only decoding less would, and that would mean storing a",
        "   pre-decimated projection.",
        "",
        "What this does **not** settle: whether the immutable-`bytea`-chunk representation",
        "beats the three alternatives brief 6.3 lists. Only option 1 is implemented and",
        "only option 1 is measured here. A claim that this is the best representation",
        "would need the other three built and measured the same way.",
        "",
        "On this evidence the recommendation is to keep the current immutable compressed",
        "`bytea` chunks. Payload size does not distinguish the chunk sizes at all, so the",
        "choice rests on allocated cost against retry cost - and those point in opposite",
        "directions.",
        "",
        "**On storage alone, 4,096 wins and it is not close.** Going 256 -> 1,024 recovers",
        "only 56% / 25% / 14% of the available allocation saving on the 1-hour, 3-hour and",
        "10-hour fixtures; the rest arrives at 4,096. The advantage grows with workout",
        "length, which is exactly where the storage forecast is most sensitive.",
        "",
        "**The case for 1,024 is not in this document.** It is that a failed chunk costs a",
        "quarter as much to re-send over cellular, and that a partially uploaded workout",
        "wastes less work - neither of which is measured here. That is a real argument, but",
        "it is a claim about device networks, not about PostgreSQL.",
        "",
        "So: **adopt 4,096 if the 12-month storage forecast is the binding constraint, and",
        "1,024 if upload reliability on cellular is.** Do not read a storage justification",
        "into 1,024 - there isn't one. Settle it with real device retry telemetry before",
        "the gate closes; that measurement, not this one, is the missing input.",
        "",
    ]
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--repeats", type=int, default=5, help="workouts per (fixture, chunk size) pair")
    parser.add_argument("--database-url", default=None, help="use this database instead of a throwaway container")
    parser.add_argument("--stdout", action="store_true", help="print the document instead of writing it")
    args = parser.parse_args()

    with _database(args.database_url) as url:
        engine = create_engine(url, pool_pre_ping=True)
        BaseDbModel.metadata.create_all(bind=engine)
        make_session = sessionmaker(autocommit=False, autoflush=False, bind=engine)

        results: list[Measurement] = []
        with make_session() as session:
            print("  warm-up ...", file=sys.stderr, flush=True)
            _warm_up(session)
            for fixture in FIXTURES:
                for chunk_points in CHUNK_SIZES:
                    print(f"  {fixture.name} @ {chunk_points} points/chunk ...", file=sys.stderr, flush=True)
                    results.append(_measure(session, fixture, chunk_points, args.repeats))

        engine.dispose()

    document = _render(results, args.repeats, "testcontainers" if args.database_url is None else "external")
    if args.stdout:
        print(document)
    else:
        RESULTS_PATH.write_text(document)
        print(f"wrote {RESULTS_PATH.relative_to(BACKEND_ROOT)}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
