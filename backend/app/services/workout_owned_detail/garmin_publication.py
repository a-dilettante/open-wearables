"""Publish Garmin FIT evidence through shared immutable exact-workout generations.

Parsing writes to a private temporary SQLite spool in bounded batches. Publication
reads one metric/chunk at a time; it never builds a whole activity's sample model
list or uses time-window matches against the generic biometric table.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import math
import sqlite3
from collections.abc import Iterator, Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select

from app.database import DbSession
from app.models import (
    DataSource,
    EventRecord,
    GarminPersonalRecord,
    UserConnection,
    WorkoutDetailGeneration,
    WorkoutDetailRevisionOutbox,
    WorkoutRecorderEntry,
    WorkoutRecorderSnapshot,
    WorkoutRouteChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from app.repositories.workout_detail_generation_repository import WorkoutDetailGenerationRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import SeriesType
from app.schemas.model_crud.activities.data_point_series import TimeSeriesSampleCreate
from app.schemas.responses.activity import Workout
from app.schemas.workout_owned_detail.constants import MAX_CHUNK_POINTS, SCHEMA_VERSION
from app.schemas.workout_owned_detail.recorder import (
    GARMIN_METRICS,
    GarminStreamProvenance,
    RecorderCapability,
    RecorderEntry,
    RecorderManifest,
    RecorderSection,
)
from app.schemas.workout_owned_detail.recorder_hash import (
    RECORDER_HASH_VERSION,
    canonical_recorder_value,
    recorder_digest,
)
from app.services.event_record_service import event_record_service
from app.services.fit_recording import FitRecording
from app.services.workout_owned_detail.hashing import root_hash, route_family_hash, route_part_hash, stream_family_hash

PUBLISHER_VERSION = "3"
MAX_FIT_SAMPLES = 10_000_000
MAX_RECORDER_ENTRIES = 20_000
MAX_RECORDER_BYTES = 16 * 1024 * 1024
FIT_PARSE_BUDGET_SECONDS = 30

# FIT cadence remains native cycles/min; no sport-wide doubling occurs here.
UNITS = {
    "heart_rate": "count/min",
    "speed": "m/s",
    "cadence": "count/min",
    "power": "W",
    "elevation": "m",
    "distance": "m",
    "air_temperature": "celsius",
    "running_vertical_oscillation": "cm",
    "running_ground_contact_time": "ms",
    "running_stride_length": "cm",
    "running_vertical_ratio": "percent",
    "running_stance_time_balance": "percent",
}

# A stream's metric names the owned-detail stream; its FIT samples are stored under a series. They differ only
# for distance: a FIT record's distance is cumulative, stored as ``distance_cumulative`` (9002). Upstream's
# ``distance`` (185) is a whole-workout total that OW's rollup sums, so it is never a recorder stream.
STREAM_SERIES: dict[str, SeriesType] = {"distance": SeriesType.distance_cumulative}


def _external_id_token(series: str) -> str:
    """The series token in a stored sample's external id: 9002 keeps the ``distance`` token its rows had before
    the rename, so a re-projection neither rewrites them nor leaves two id shapes."""
    return "distance" if series == SeriesType.distance_cumulative.value else series


def stream_series(metric: str) -> str:
    """The series a stream metric's samples are stored under, in the spool and in ``series_sample``."""
    return STREAM_SERIES[metric].value if metric in STREAM_SERIES else metric


def digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False).encode()
    ).hexdigest()


def input_content_hash(db: DbSession, user_id: UUID, source_activity_id: str, activity_id: str, fit_hash: str) -> str:
    """Include every archived component that can contribute recorder evidence."""
    ids = {int(value) for value in (source_activity_id, activity_id) if value.isascii() and value.isdecimal()}
    rows = db.execute(
        select(GarminPersonalRecord.endpoint, GarminPersonalRecord.resource_key, GarminPersonalRecord.content_hash)
        .where(
            GarminPersonalRecord.user_id == user_id,
            GarminPersonalRecord.activity_id.in_(ids),
            GarminPersonalRecord.endpoint.in_(("activity", "activity_workouts")),
        )
        .order_by(GarminPersonalRecord.endpoint, GarminPersonalRecord.resource_key)
    ).all()
    return digest({"fit": fit_hash, "components": [list(row) for row in rows], "publisher": PUBLISHER_VERSION})


def garmin_connection(db: DbSession, user_id: UUID, *, lock: bool = False) -> UserConnection | None:
    statement = (
        select(UserConnection)
        .where(
            UserConnection.user_id == user_id,
            UserConnection.provider == "garmin",
            UserConnection.auth_mode == "personal_api",
            UserConnection.status == ConnectionStatus.ACTIVE,
        )
        .execution_options(populate_existing=True)
    )
    if lock:
        statement = statement.with_for_update()
    return db.scalar(statement)


def connection_revision(connection: UserConnection) -> str:
    return f"{connection.id}:{connection.authorization_version}"


class GarminFitSpool:
    """Bounded-memory sample staging; private files disappear on every exit."""

    def __init__(self, parse_timeout_seconds: float = FIT_PARSE_BUDGET_SECONDS) -> None:
        self.directory: TemporaryDirectory[str] | None = None
        self.connection: sqlite3.Connection | None = None
        self.sample_count = 0
        if not 1 <= parse_timeout_seconds <= 300:
            raise ValueError("Garmin FIT parse budget must be between 1 and 300 seconds")
        self.deadline = monotonic() + parse_timeout_seconds

    def __enter__(self) -> GarminFitSpool:
        self.directory = TemporaryDirectory(prefix="ow-garmin-fit-")
        self.connection = sqlite3.connect(self.directory.name + "/samples.sqlite")
        self.connection.execute("PRAGMA cache_size=-4096")
        self.connection.execute(
            "CREATE TABLE sample (id INTEGER PRIMARY KEY, metric TEXT NOT NULL, "
            "at INTEGER NOT NULL, value REAL NOT NULL)"
        )
        return self

    def __exit__(self, *args: object) -> None:
        if self.connection is not None:
            self.connection.close()
        if self.directory is not None:
            self.directory.cleanup()

    def ingest(self, samples: list[TimeSeriesSampleCreate]) -> None:
        if monotonic() >= self.deadline:
            raise TimeoutError("Garmin FIT parse budget exceeded")
        self.sample_count += len(samples)
        if self.sample_count > MAX_FIT_SAMPLES:
            raise ValueError("Garmin FIT sample limit exceeded")
        assert self.connection is not None
        rows = []
        for sample in samples:
            if sample.series_type == SeriesType.distance:
                raise ValueError("A whole-workout distance total is not a Garmin FIT stream")
            number = float(sample.value)
            if not math.isfinite(number):
                raise ValueError("Garmin FIT sample is non-finite")
            ts = sample.recorded_at
            if ts.tzinfo is None:
                raise ValueError("Garmin FIT sample has no UTC offset")
            rows.append((sample.series_type.value, int(ts.timestamp() * 1_000_000), number))
        self.connection.executemany("INSERT INTO sample(metric, at, value) VALUES (?, ?, ?)", rows)

    def sample_batches(
        self, record: EventRecord, user_id: UUID, *, source: DataSource, include_end: bool = True
    ) -> Iterator[list[TimeSeriesSampleCreate]]:
        assert self.connection is not None
        operator = "<=" if include_end else "<"
        cursor = self.connection.execute(
            f"SELECT metric,at,value FROM sample WHERE at>=? AND at{operator}? ORDER BY id",
            (int(record.start_datetime.timestamp() * 1_000_000), int(record.end_datetime.timestamp() * 1_000_000)),
        )
        while rows := cursor.fetchmany(1000):
            yield [
                TimeSeriesSampleCreate(
                    id=uuid4(),
                    user_id=user_id,
                    data_source_id=record.data_source_id,
                    source=source.source,
                    provider="garmin",
                    device_model=source.device_model,
                    device_id=source.device_id,
                    source_app_id=source.source_app_id,
                    user_connection_id=source.user_connection_id,
                    recorded_at=datetime.fromtimestamp(at / 1_000_000, tz=timezone.utc),
                    value=value,
                    series_type=metric,
                    external_id=f"personal:fit:{record.external_id}:{_external_id_token(metric)}:{at}",
                    parent_external_id=record.external_id,
                )
                for metric, at, value in rows
            ]

    def finish(self) -> None:
        assert self.connection is not None
        self.connection.execute("CREATE INDEX ix_sample_metric_clock ON sample(metric, at, id)")
        self.connection.commit()

    def samples(
        self, metric: str, start: datetime, end: datetime, *, include_end: bool = True
    ) -> Iterator[tuple[int, float]]:
        assert self.connection is not None
        operator = "<=" if include_end else "<"
        for at, value in self.connection.execute(
            f"SELECT at, value FROM sample WHERE metric=? AND at>=? AND at{operator}? ORDER BY at,id",
            (metric, int(start.timestamp() * 1_000_000), int(end.timestamp() * 1_000_000)),
        ):
            yield at - int(start.timestamp() * 1_000_000), value

    def route(
        self, start: datetime, end: datetime, *, include_end: bool = True
    ) -> Iterator[tuple[int, float, float, float | None, float | None]]:
        assert self.connection is not None
        operator = "<=" if include_end else "<"
        # Equal-clock observations retain native occurrence order, rather than
        # multiplying latitude/longitude rows in a timestamp-only join.
        query = f"""WITH coordinates AS (
            SELECT metric,at,value,row_number() OVER (PARTITION BY metric,at ORDER BY id) AS ordinal
            FROM sample WHERE metric IN ('latitude','longitude','elevation','speed') AND at>=? AND at{operator}?
        ) SELECT a.at,a.value,b.value,e.value,s.value FROM coordinates a JOIN coordinates b
            ON a.at=b.at AND a.ordinal=b.ordinal AND b.metric='longitude'
            LEFT JOIN coordinates e ON a.at=e.at AND a.ordinal=e.ordinal AND e.metric='elevation'
            LEFT JOIN coordinates s ON a.at=s.at AND a.ordinal=s.ordinal AND s.metric='speed'
            WHERE a.metric='latitude' ORDER BY a.at,a.ordinal"""
        for at, lat, lon, altitude, speed in self.connection.execute(
            query, (int(start.timestamp() * 1_000_000), int(end.timestamp() * 1_000_000))
        ):
            if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                raise ValueError("Garmin FIT route coordinate out of range")
            yield at - int(start.timestamp() * 1_000_000), lat, lon, altitude, speed


def _chunk(payload: dict[str, Any]) -> tuple[bytes, int, str]:
    raw = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode()
    return gzip.compress(raw, compresslevel=1, mtime=0), len(raw), hashlib.sha256(raw).hexdigest()


def _recorder_session(session: dict[str, Any]) -> dict[str, Any]:
    """Keep decoded zone arrays and units without duplicating nested field values.

    The parser retains the complete original FIT message. Within a session, its
    redundant fields/value representation adds two levels of nesting and exceeds
    the recorder metadata limit for array-valued zones. Direct decoded fields
    already retain every value; a unit map preserves their contextual units.
    """
    if "time_in_zones" not in session:
        return session
    zones = []
    for message in session["time_in_zones"]:
        zone = {key: value for key, value in message.items() if key != "fields"}
        zone["field_units"] = {field["name"]: field["units"] for field in message.get("fields", [])}
        zones.append(zone)
    return {**session, "time_in_zones": zones}


def recorder_entries(
    parsed: FitRecording, segments: list[dict[str, Any]], *, session: dict[str, Any] | None = None
) -> list[RecorderEntry]:
    entries: list[RecorderEntry] = []
    total_bytes = 0
    sessions = [session] if session is not None else parsed.sessions
    groups = [("session", sessions)]
    groups.extend(
        (kind, [row for row in segments if row.get("kind") == kind]) for kind in ("lap", "length", "split", "set")
    )
    groups.extend(
        (kind, getattr(parsed, attribute))
        for kind, attribute in (
            ("timer_event", "timer_events"),
            ("workout", "workouts"),
            ("workout_step", "workout_steps"),
            ("device", "devices"),
        )
    )
    for section, values in groups:
        for index, raw in enumerate(values):
            entries.append(
                RecorderEntry(
                    section=section, index=index, data=_recorder_session(raw) if section == "session" else raw
                )
            )
            total_bytes += len(entries[-1].model_dump_json().encode())
            if len(entries) > MAX_RECORDER_ENTRIES or total_bytes > MAX_RECORDER_BYTES:
                raise ValueError("Garmin recorder entry limit exceeded")
    return entries


def timer_gaps(entries: Sequence[RecorderEntry], start: datetime, end: datetime) -> list[dict[str, int]]:
    """Only explicit timer stop/start pairs declare pauses; gaps are not inferred."""
    stopped: datetime | None = None
    result = []
    for entry in entries:
        if entry.section != "timer_event" or not entry.data.get("timestamp"):
            continue
        at = datetime.fromisoformat(str(entry.data["timestamp"]))
        if at.tzinfo is None:
            raise ValueError("Garmin timer event has no UTC offset")
        event_type = str(entry.data.get("event_type", ""))
        if event_type.startswith("stop") and stopped is None:
            stopped = at
        elif event_type == "start" and stopped is not None:
            left, right = max(start, stopped), min(end, at)
            if right > left:
                result.append(
                    {
                        "start_elapsed_us": round((left - start).total_seconds() * 1_000_000),
                        "end_elapsed_us": round((right - start).total_seconds() * 1_000_000),
                    }
                )
            stopped = None
    return result


def _aggregate_snapshot(db: DbSession, record: EventRecord, entries: Sequence[RecorderEntry]) -> Workout:
    source = db.get(DataSource, record.data_source_id)
    if source is None:
        raise ValueError("Garmin workout data source is missing")
    detail = record.workout_detail
    session = next((entry.data for entry in entries if entry.section == "session"), {})

    def number(key: str, fallback: object = None) -> float | None:
        value = session.get(key, fallback)
        return float(value) if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool) else None

    return Workout(
        id=record.id,
        external_id=record.external_id,
        type=record.type or "unknown",
        name=detail.label if detail else None,
        start_time=record.start_datetime,
        end_time=record.end_datetime,
        zone_offset=record.zone_offset,
        duration_seconds=record.duration_seconds,
        source=event_record_service._map_source(source),
        calories_kcal=float(detail.energy_burned) if detail and detail.energy_burned is not None else None,
        distance_meters=number(
            "distance_meters", float(detail.distance) if detail and detail.distance is not None else None
        ),
        avg_heart_rate_bpm=round(value)
        if (value := number("avg_heart_rate", detail.heart_rate_avg if detail else None)) is not None
        else None,
        max_heart_rate_bpm=round(value)
        if (value := number("max_heart_rate", detail.heart_rate_max if detail else None)) is not None
        else None,
        average_speed=number(
            "avg_speed", float(detail.average_speed) if detail and detail.average_speed is not None else None
        ),
        max_speed=number("max_speed", float(detail.max_speed) if detail and detail.max_speed is not None else None),
        average_watts=number(
            "avg_power", float(detail.average_watts) if detail and detail.average_watts is not None else None
        ),
        max_watts=number("max_power", float(detail.max_watts) if detail and detail.max_watts is not None else None),
        average_cadence=number(
            "avg_cadence", float(detail.average_cadence) if detail and detail.average_cadence is not None else None
        ),
        elevation_gain_meters=number(
            "total_ascent",
            float(detail.total_elevation_gain) if detail and detail.total_elevation_gain is not None else None,
        ),
        moving_time_seconds=round(value)
        if (value := number("moving_seconds", detail.moving_time_seconds if detail else None)) is not None
        else None,
        hr_zones=session.get("hr_zones") if session else detail.hr_zones if detail else None,
        power_zones=session.get("power_zones") if session else detail.power_zones if detail else None,
    )


def _write_stream(
    db: DbSession,
    generation: WorkoutDetailGeneration,
    spool: GarminFitSpool,
    metric: str,
    record: EventRecord,
    provenance: dict[str, str],
    now: datetime,
    *,
    include_end: bool,
    gaps: list[dict[str, int]],
) -> WorkoutStreamManifest | None:
    manifest_id = uuid4()
    elapsed: list[int] = []
    values: list[float] = []
    first: int | None = None
    last: int | None = None
    total = 0
    checksums = []
    manifest = WorkoutStreamManifest(
        id=manifest_id,
        generation_id=generation.id,
        metric=metric,
        source_key=f"garmin:fit:{metric}",
        canonical_unit=UNITS[metric],
        source_type_identifier="FIT:record:step_length"
        if metric == "running_stride_length"
        else f"FIT:record:{metric}",
        axis="point",
        availability="available",
        sample_count=0,
        min_timestamp=None,
        max_timestamp=None,
        min_elapsed_us=None,
        max_elapsed_us=None,
        coverage=None,
        gaps=gaps,
        provenance=provenance,
        source_provider="garmin",
        source_fetched_at=now,
        source_expires_at=None,
        source_refresh_id=provenance["source_revision"],
        source_connection_revision=provenance["source_connection_revision"],
        content_hash="0" * 64,
        schema_version=1,
        observed_at=None,
        received_at=now,
    )
    db.add(manifest)
    db.flush()

    def flush() -> None:
        if not elapsed:
            return
        packed, size, checksum = _chunk(
            {
                "schema_version": 1,
                "metric": metric,
                "elapsed_us": elapsed,
                "value": values,
                "ordinal": list(range(total - len(elapsed), total)),
            }
        )
        row = WorkoutStreamChunk(
            id=uuid4(),
            stream_manifest_id=manifest_id,
            chunk_index=len(checksums),
            point_count=len(elapsed),
            start_elapsed_us=elapsed[0],
            end_elapsed_us=elapsed[-1],
            payload=packed,
            uncompressed_bytes=size,
            checksum=checksum,
        )
        db.add(row)
        db.flush()
        db.expunge(row)
        checksums.append(checksum)
        elapsed.clear()
        values.clear()

    samples = spool.samples(stream_series(metric), record.start_datetime, record.end_datetime, include_end=include_end)
    for offset, value in samples:
        first = offset if first is None else first
        last = offset
        total += 1
        elapsed.append(offset)
        values.append(value)
        if len(elapsed) == MAX_CHUNK_POINTS:
            flush()
    flush()
    if first is None or last is None:
        db.delete(manifest)
        db.flush()
        return None
    manifest.sample_count = total
    manifest.min_timestamp = record.start_datetime + timedelta(microseconds=first)
    manifest.max_timestamp = record.start_datetime + timedelta(microseconds=last)
    manifest.min_elapsed_us, manifest.max_elapsed_us = first, last
    manifest.coverage = {"observed_from_elapsed_us": first, "observed_through_elapsed_us": last}
    manifest.content_hash = stream_family_hash(metric, manifest.source_key, total, checksums, provenance)
    db.flush()
    return manifest


def _write_route(
    db: DbSession,
    generation: WorkoutDetailGeneration,
    spool: GarminFitSpool,
    record: EventRecord,
    entries: Sequence[RecorderEntry],
    provenance: dict[str, str],
    now: datetime,
    *,
    include_end: bool,
) -> WorkoutRouteManifest | None:
    stops = sorted(
        datetime.fromisoformat(str(entry.data["timestamp"]))
        for entry in entries
        if entry.section == "timer_event"
        and entry.data.get("timestamp")
        and str(entry.data.get("event_type", "")).startswith("stop")
    )
    manifest_id = uuid4()
    manifest = WorkoutRouteManifest(
        id=manifest_id,
        generation_id=generation.id,
        availability="available",
        part_count=0,
        point_count=0,
        bounds=None,
        gap_count=0,
        content_hash="0" * 64,
        schema_version=1,
        source_provider="garmin",
        source_fetched_at=now,
        source_expires_at=None,
        source_refresh_id=provenance["source_revision"],
        source_connection_revision=provenance["source_connection_revision"],
        observed_at=None,
        received_at=now,
    )
    db.add(manifest)
    db.flush()
    part_hashes: dict[int, str] = {}
    part: WorkoutRoutePart | None = None
    checksums: list[str] = []
    rows: list[tuple[int, float, float, float | None, float | None]] = []
    part_count = 0
    point_count = 0
    chunk_index = 0
    previous: int | None = None
    stop_index = 0
    bounds = [90.0, 180.0, -90.0, -180.0]

    def flush_chunk() -> None:
        nonlocal chunk_index
        if not rows or part is None:
            return
        packed, size, checksum = _chunk(
            {
                "schema_version": 1,
                "part_index": part.part_index,
                "elapsed_us": [r[0] for r in rows],
                "lat": [r[1] for r in rows],
                "lng": [r[2] for r in rows],
                "altitude": [r[3] for r in rows],
                "speed": [r[4] for r in rows],
            }
        )
        chunk = WorkoutRouteChunk(
            id=uuid4(),
            route_part_id=part.id,
            chunk_index=chunk_index,
            point_count=len(rows),
            start_elapsed_us=rows[0][0],
            end_elapsed_us=rows[-1][0],
            payload=packed,
            uncompressed_bytes=size,
            checksum=checksum,
        )
        db.add(chunk)
        db.flush()
        db.expunge(chunk)
        checksums.append(checksum)
        chunk_index += 1
        rows.clear()

    def finish_part() -> None:
        nonlocal part
        if part is None:
            return
        flush_chunk()
        part.content_hash = route_part_hash(part.part_index, part.point_count, checksums)
        part_hashes[part.part_index] = part.content_hash
        db.flush()
        db.expunge(part)
        part = None
        checksums.clear()

    for offset, lat, lon, altitude, speed in spool.route(
        record.start_datetime, record.end_datetime, include_end=include_end
    ):
        crossed_stop = False
        current = record.start_datetime + timedelta(microseconds=offset)
        while stop_index < len(stops) and stops[stop_index] < current:
            if previous is not None and stops[stop_index] >= record.start_datetime + timedelta(microseconds=previous):
                crossed_stop = True
            stop_index += 1
        if crossed_stop:
            finish_part()
        if part is None:
            part = WorkoutRoutePart(
                id=uuid4(),
                route_manifest_id=manifest_id,
                part_index=part_count,
                source_route_uuid=None,
                point_count=0,
                content_hash="0" * 64,
            )
            db.add(part)
            db.flush()
            part_count += 1
            if part_count > 256:
                raise ValueError("Garmin route part limit exceeded")
            chunk_index = 0
        part.point_count += 1
        point_count += 1
        bounds[0], bounds[1] = min(bounds[0], lat), min(bounds[1], lon)
        bounds[2], bounds[3] = max(bounds[2], lat), max(bounds[3], lon)
        rows.append((offset, lat, lon, altitude, speed))
        previous = offset
        if len(rows) == MAX_CHUNK_POINTS:
            flush_chunk()
    finish_part()
    if not point_count:
        db.delete(manifest)
        db.flush()
        return None
    manifest.part_count, manifest.point_count, manifest.gap_count = part_count, point_count, max(0, part_count - 1)
    manifest.bounds = {"min_lat": bounds[0], "min_lng": bounds[1], "max_lat": bounds[2], "max_lng": bounds[3]}
    manifest.content_hash = route_family_hash(point_count, part_hashes)
    db.flush()
    return manifest


def canonical_recorder_entries(entries: list[RecorderEntry]) -> list[RecorderEntry]:
    """Revalidate all metadata and byte limits after JSONB numeric expansion."""
    if len(entries) > MAX_RECORDER_ENTRIES:
        raise ValueError("Garmin recorder entry limit exceeded")
    canonical: list[RecorderEntry] = []
    total_bytes = 0
    for entry in entries:
        normalized = RecorderEntry(section=entry.section, index=entry.index, data=canonical_recorder_value(entry.data))
        total_bytes += len(normalized.model_dump_json().encode())
        if total_bytes > MAX_RECORDER_BYTES:
            raise ValueError("Garmin recorder entry limit exceeded")
        canonical.append(normalized)
    return canonical


def validate_numeric_recorder_repair(
    db: DbSession, generation_id: UUID, record: EventRecord, entries: list[RecorderEntry]
) -> None:
    """Prove saved bytes match the old receipt and only numeric spelling drifted."""
    generation = db.get(WorkoutDetailGeneration, generation_id)
    snapshot = db.scalar(select(WorkoutRecorderSnapshot).where(WorkoutRecorderSnapshot.generation_id == generation_id))
    if (
        generation is None
        or generation.event_record_id != record.id
        or snapshot is None
        or snapshot.manifest.get("hash_version", 1) != 1
    ):
        raise ValueError("Recorder repair generation identity mismatch")
    stored = db.scalars(
        select(WorkoutRecorderEntry)
        .where(WorkoutRecorderEntry.generation_id == generation_id)
        .order_by(WorkoutRecorderEntry.position)
    ).all()
    sections = snapshot.manifest["sections"]
    if set(sections) != {entry.section for entry in entries} or set(sections) != {entry.section for entry in stored}:
        raise ValueError("Recorder repair section inventory mismatch")
    for section, inventory in sections.items():
        fresh = [entry.model_dump(mode="json") for entry in entries if entry.section == section]
        persisted = [
            RecorderEntry(section=entry.section, index=entry.entry_index, data=entry.data).model_dump(mode="json")
            for entry in stored
            if entry.section == section
        ]
        if (
            len(fresh) != inventory["entry_count"]
            or len(persisted) != len(fresh)
            or recorder_digest(fresh, 1) != inventory["content_hash"]
            or recorder_digest(fresh, RECORDER_HASH_VERSION) != recorder_digest(persisted, RECORDER_HASH_VERSION)
        ):
            raise ValueError("Recorder repair is not explained by numeric canonicalization")


def publish_garmin_generation(
    db: DbSession,
    record: EventRecord,
    spool: GarminFitSpool,
    entries: list[RecorderEntry],
    *,
    user_id: UUID,
    source_activity_id: str,
    fit_hash: str,
    normalizer_version: str,
    include_end: bool = True,
) -> WorkoutDetailGeneration:
    repository = WorkoutDetailGenerationRepository()
    locked = repository.lock_event_record(db, record.id)
    connection = garmin_connection(db, user_id, lock=True)
    if locked is None or connection is None or locked.external_id is None:
        raise ValueError("Garmin publication identity or authorization is missing")
    source = db.get(DataSource, locked.data_source_id)
    if source is None or source.user_id != user_id or getattr(source.provider, "value", source.provider) != "garmin":
        raise ValueError("Garmin publication source is not owned by this user")
    session = next((entry.data for entry in entries if entry.section == "session"), None)
    if session and session.get("start_time") and session.get("elapsed_seconds") is not None:
        start = datetime.fromisoformat(str(session["start_time"]))
        elapsed = float(session["elapsed_seconds"])
        if start.tzinfo is None or elapsed < 0 or abs((start - locked.start_datetime).total_seconds()) > 1:
            raise ValueError("Garmin FIT session clock does not match its native activity")
        repository.refine_workout_clock(db, locked, start, start + timedelta(seconds=elapsed))
    content_hash = input_content_hash(db, user_id, source_activity_id, locked.external_id, fit_hash)
    revision_hash = digest(
        {
            "content": content_hash,
            "activity": locked.external_id,
            "clock": [locked.start_datetime, locked.end_datetime],
            "recorder_hash_version": RECORDER_HASH_VERSION,
        }
    )
    revision = f"garmin-personal:{normalizer_version}:{revision_hash}"

    conn_revision = connection_revision(connection)
    previous = repository.published(db, record.id)
    if previous is not None:
        old = db.scalar(select(WorkoutRecorderSnapshot).where(WorkoutRecorderSnapshot.generation_id == previous.id))
        if old is not None and old.source_revision == revision and old.source_connection_revision == conn_revision:
            return previous
    entries = canonical_recorder_entries(entries)
    now = datetime.now(timezone.utc)
    generation = repository.add(
        db,
        WorkoutDetailGeneration(
            id=uuid4(),
            event_record_id=locked.id,
            generation_number=repository.next_generation_number(db, locked.id),
            root_content_hash="0" * 64,
            schema_version=SCHEMA_VERSION,
            source_sync_version=None,
            is_published=False,
            published_at=None,
        ),
    )
    provenance = GarminStreamProvenance(source_revision=revision, source_connection_revision=conn_revision).model_dump()
    hashes = {"garmin_receipt": digest(provenance)}
    capabilities: dict[str, RecorderCapability] = {}
    gaps = timer_gaps(entries, locked.start_datetime, locked.end_datetime)
    for metric in sorted(GARMIN_METRICS):
        stream = _write_stream(
            db, generation, spool, metric, locked, provenance, now, include_end=include_end, gaps=gaps
        )
        capabilities[metric] = RecorderCapability(
            status="available" if stream else "absent", entry_count=stream.sample_count if stream else 0
        )
        if stream:
            hashes[f"stream:{metric}:{stream.source_key}"] = stream.content_hash
    route = _write_route(db, generation, spool, locked, entries, provenance, now, include_end=include_end)
    capabilities["route"] = RecorderCapability(
        status="available" if route else "absent", entry_count=route.point_count if route else 0
    )
    if route:
        hashes["route"] = route.content_hash
    sections: dict[str, RecorderSection] = {}
    for section in sorted({entry.section for entry in entries}):
        items = [entry.model_dump(mode="json") for entry in entries if entry.section == section]
        sections[section] = RecorderSection(
            entry_count=len(items), content_hash=recorder_digest(items, RECORDER_HASH_VERSION)
        )
    for capability, section in {
        "laps": "lap",
        "swim_lengths": "length",
        "workout_steps": "workout_step",
        "devices": "device",
        "timer_events": "timer_event",
        "sessions": "session",
    }.items():
        count = sections[section].entry_count if section in sections else 0
        capabilities[capability] = RecorderCapability(status="available" if count else "absent", entry_count=count)
    manifest = RecorderManifest(
        hash_version=RECORDER_HASH_VERSION,
        generation_id=generation.id,
        source_revision=revision,
        source_connection_revision=conn_revision,
        capabilities=capabilities,
        sections=sections,
    )
    summary = _aggregate_snapshot(db, locked, entries).model_dump(mode="json")
    hashes["recorder"] = digest(
        {"entries": [entry.model_dump(mode="json") for entry in entries], "aggregates": summary}
    )
    snapshot = WorkoutRecorderSnapshot(
        id=uuid4(),
        generation_id=generation.id,
        provider="garmin",
        schema_version=1,
        source_revision=revision,
        source_connection_revision=conn_revision,
        source_content_hash=content_hash,
        provider_resource_id=locked.external_id,
        source_activity_id=source_activity_id,
        aggregates=summary,
        manifest=manifest.model_dump(mode="json"),
    )
    db.add(snapshot)
    for position, entry in enumerate(entries):
        db.add(
            WorkoutRecorderEntry(
                id=uuid4(),
                generation_id=generation.id,
                position=position,
                section=entry.section,
                entry_index=entry.index,
                data=entry.data,
            )
        )
        if position % 500 == 499:
            db.flush()
    generation.root_content_hash = root_hash(hashes)
    repository.demote_published(db, record.id, exclude_id=generation.id)
    repository.promote(db, generation, now)
    repository.add_outbox_event(
        db,
        WorkoutDetailRevisionOutbox(
            id=uuid4(),
            event_record_id=locked.id,
            generation_id=generation.id,
            event_type="published",
            payload={
                "user_id": str(user_id),
                "event_record_id": str(locked.id),
                "generation_id": str(generation.id),
                "generation_number": generation.generation_number,
                "root_content_hash": generation.root_content_hash,
                "provider": "garmin",
                "schema_version": 1,
                "deleted": False,
                "replaced_families": ["streams", "route", "recorder"],
                "carried_families": [],
            },
            delivered_at=None,
        ),
    )
    # Caller owns the commit and successful private archive receipt together.
    db.flush()
    return generation
