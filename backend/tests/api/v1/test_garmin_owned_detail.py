"""Garmin's exact protocol uses native chunks, atomic revisions and pinned reads."""

import hashlib
import io
import json
import struct
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4
from zipfile import ZipFile, ZipInfo

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session
from starlette.testclient import TestClient

from app.config import settings
from app.models import (
    DataSource,
    EventRecordAggregate,
    GarminPersonalRecord,
    SeriesSample,
    WorkoutDetailGeneration,
    WorkoutRecorderEntry,
    WorkoutRecorderSnapshot,
    WorkoutRouteManifest,
    WorkoutStreamManifest,
)
from app.repositories.garmin_personal_repository import personal_repository
from app.repositories.series_rollup_repository import SeriesRollupRepository
from app.schemas.enums import ComputedBy, ProviderName, SeriesType, get_series_type_id
from app.schemas.model_crud.activities.data_point_series import TimeSeriesSampleCreate
from app.schemas.workout_owned_detail import manifest as recorder_schema_limits
from app.schemas.workout_owned_detail.recorder import RecorderEntry
from app.schemas.workout_owned_detail.recorder_hash import recorder_digest
from app.services.fit_recording import parse_fit_recording
from app.services.providers.garmin.personal_errors import UnsupportedPersonalOriginalError
from app.services.providers.garmin.personal_normalizer import normalize_personal_fit
from app.services.providers.garmin.personal_service import GarminPersonalService
from app.services.workout_owned_detail import garmin_publication as publication
from app.services.workout_owned_detail.garmin_publication import GarminFitSpool, publish_garmin_generation
from app.services.workout_owned_detail.reads import owned_detail_read_service
from scripts import repair_garmin_recorder_hashes as repair_command
from tests.factories import ApiKeyFactory, DataSourceFactory, EventRecordFactory, UserConnectionFactory, UserFactory
from tests.fixtures.fit_builder import _data_msg, _definition_msg, _Field, _fit_file, make_running_fit
from tests.fixtures.fit_builder_fork import DISTANCE_FIT_START, make_distance_fit, make_multisport_fit
from tests.utils import api_key_headers

START = datetime(2026, 10, 1, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def enable_reads(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "workout_owned_detail_read_enabled", True)


@pytest.fixture
def recording(db: Session) -> tuple:
    owner = UserFactory()
    connection = UserConnectionFactory(user=owner, provider="garmin", auth_mode="personal_api", authorization_version=1)
    source = DataSourceFactory(
        user=owner, provider=ProviderName.GARMIN, user_connection_id=connection.id, source="Garmin"
    )
    record = EventRecordFactory(
        data_source=source,
        external_id="9001",
        category="workout",
        type="running",
        start_datetime=START,
        end_datetime=START + timedelta(seconds=20),
        duration_seconds=16,
    )
    content = b"synthetic archived original"
    archive = GarminPersonalRecord(
        id=uuid4(),
        user_id=owner.id,
        endpoint="activity_files",
        request_key="9001",
        resource_key="9001",
        activity_id=9001,
        item_index=0,
        observed_date=START.date(),
        payload={"data": {"activityId": 9001}},
        binary_payload=content,
        content_hash=hashlib.sha256(content).hexdigest(),
        fetched_at=START,
    )
    db.add(archive)
    db.flush()
    return owner, connection, record, archive


def _publish(
    db: Session, recording: tuple, *, observations: int = 4, extra_entries: tuple[RecorderEntry, ...] = ()
) -> WorkoutDetailGeneration:
    owner, _, record, archive = recording
    samples = []
    for index, seconds in enumerate((0, 5, 15, 20)[:observations]):
        for metric, value in (
            (SeriesType.heart_rate, 130 + index),
            (SeriesType.latitude, 51 + index / 1000),
            (SeriesType.longitude, -1 + index / 1000),
            (SeriesType.elevation, 20 + index),
        ):
            samples.append(
                TimeSeriesSampleCreate(
                    id=uuid4(),
                    user_id=owner.id,
                    recorded_at=START + timedelta(seconds=seconds),
                    value=value,
                    series_type=metric,
                )
            )
    entries = [
        RecorderEntry(
            section="session",
            index=0,
            data={
                "kind": "session",
                "index": 0,
                "start_time": START.isoformat(),
                "elapsed_seconds": 20,
                "timer_seconds": 16,
                "avg_heart_rate": 132,
                "distance_meters": 100,
            },
        )
    ]
    for index, (seconds, event_type) in enumerate(((0, "start"), (8, "stop"), (12, "start"), (20, "stop_all"))):
        entries.append(
            RecorderEntry(
                section="timer_event",
                index=index,
                data={
                    "index": index,
                    "event_type": event_type,
                    "timestamp": (START + timedelta(seconds=seconds)).isoformat(),
                },
            )
        )
    entries.extend(extra_entries)
    with GarminFitSpool() as spool:
        spool.ingest(samples)
        spool.finish()
        generation = publish_garmin_generation(
            db,
            record,
            spool,
            entries,
            user_id=owner.id,
            source_activity_id="9001",
            fit_hash=archive.content_hash,
            normalizer_version="4",
        )
    db.flush()
    return generation


def _base(prefix: str, recording: tuple) -> str:
    return f"{prefix}/users/{recording[0].id}/events/workouts/{recording[2].id}"


def test_shared_manifest_native_bytes_and_pause_route(
    db: Session, recording: tuple, client: TestClient, api_v1_prefix: str
) -> None:
    generation = _publish(db, recording)
    headers = api_key_headers(ApiKeyFactory().plain_key)
    base = _base(api_v1_prefix, recording)
    detail = client.get(base + "/detail", headers=headers)
    assert detail.status_code == 200, detail.text
    manifest = detail.json()
    assert manifest["recorder"]["generation_id"] == str(generation.id)
    assert manifest["recorder"]["capabilities"]["heart_rate"] == {"status": "available", "entry_count": 4}
    assert manifest["recorder"]["capabilities"]["power"] == {"status": "absent", "entry_count": 0}
    assert "lat" not in manifest["families"]["route"]
    assert manifest["aggregates"]["avg_heart_rate_bpm"] == 132
    response = client.get(base + "/route", headers=headers, params={"generation_id": str(generation.id)})
    assert response.status_code == 200, response.text
    assert response.json()["gap_count"] == 1
    assert len(response.json()["parts"]) == 2
    assert response.json()["relief_parts"][0][0]["altitude_m"] == 20
    native = client.get(base + "/analytics/manifest", headers=headers)
    assert native.status_code == 200, native.text
    snapshot = native.json()
    hr = next(entry for entry in snapshot["manifests"] if entry["metric"] == "heart_rate")
    assert hr["sample_count"] == 4
    page = client.get(
        base + f"/analytics/manifests/{hr['manifest_id']}/chunks",
        headers=headers,
        params={
            "generation_id": snapshot["generation"]["generation_id"],
            "root_content_hash": snapshot["generation"]["root_content_hash"],
            "manifest_receipt_hash": hr["manifest_receipt_hash"],
        },
    )
    assert page.status_code == 200, page.text
    chunk = page.json()["chunks"][0]
    assert hashlib.sha256(chunk["raw_json"].encode()).hexdigest() == chunk["descriptor"]["checksum"]
    assert json.loads(chunk["raw_json"])["value"] == [130, 131, 132, 133]


def test_revision_replaces_removed_samples_and_rejects_old_pin(
    db: Session, recording: tuple, client: TestClient, api_v1_prefix: str
) -> None:
    first = _publish(db, recording)
    assert _publish(db, recording).id == first.id
    recording[3].content_hash = hashlib.sha256(b"corrected").hexdigest()
    db.flush()
    second = _publish(db, recording, observations=1)
    assert second.generation_number == 2
    assert (
        db.scalar(
            select(WorkoutStreamManifest.sample_count).where(
                WorkoutStreamManifest.generation_id == second.id, WorkoutStreamManifest.metric == "heart_rate"
            )
        )
        == 1
    )
    assert (
        db.scalar(select(WorkoutDetailGeneration.is_published).where(WorkoutDetailGeneration.id == first.id)) is False
    )
    headers = api_key_headers(ApiKeyFactory().plain_key)
    stale = client.get(
        _base(api_v1_prefix, recording) + "/route", headers=headers, params={"generation_id": str(first.id)}
    )
    assert stale.status_code == 409
    assert stale.json()["detail"] == "evidence_generation_changed"


def test_structure_pages_are_pinned_and_receipted(
    db: Session, recording: tuple, client: TestClient, api_v1_prefix: str
) -> None:
    generation = _publish(db, recording)
    headers = api_key_headers(ApiKeyFactory().plain_key)
    base = _base(api_v1_prefix, recording)
    first = client.get(base + "/structure", headers=headers, params={"limit": 1, "generation_id": str(generation.id)})
    assert first.status_code == 200, first.text
    page = first.json()["recorder"]
    assert page["total_entries"] == 5
    assert len(page["entries"]) == 1
    assert page["next_cursor"] == 1
    unpinned = client.get(base + "/structure", headers=headers, params={"cursor": page["next_cursor"]})
    assert unpinned.status_code == 422
    second = client.get(
        base + "/structure",
        headers=headers,
        params={"limit": 1, "cursor": page["next_cursor"], "generation_id": str(generation.id)},
    )
    assert second.json()["recorder"]["entries"][0]["section"] == "timer_event"


def test_new_raw_inputs_and_revoked_authorization_hide_old_generation(
    db: Session, recording: tuple, client: TestClient, api_v1_prefix: str
) -> None:
    _publish(db, recording)
    headers = api_key_headers(ApiKeyFactory().plain_key)
    base = _base(api_v1_prefix, recording)
    original_hash = recording[3].content_hash
    recording[3].content_hash = hashlib.sha256(b"not projected yet").hexdigest()
    db.flush()
    assert client.get(base + "/detail", headers=headers).status_code == 404
    recording[3].content_hash = original_hash
    recording[1].authorization_version += 1
    db.flush()
    assert client.get(base + "/detail", headers=headers).status_code == 404
    other = UserFactory()
    assert client.get(base.replace(str(recording[0].id), str(other.id)) + "/detail", headers=headers).status_code == 404


def test_failed_generation_keeps_previous_authority(
    db: Session, recording: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _publish(db, recording)

    def fail(*args: object, **kwargs: object) -> None:
        raise ValueError("synthetic route failure")

    def attempt() -> None:
        with db.begin_nested():
            recording[3].content_hash = hashlib.sha256(b"correction").hexdigest()
            db.flush()
            monkeypatch.setattr(publication, "_write_route", fail)
            _publish(db, recording)

    with pytest.raises(ValueError, match="synthetic route failure"):
        attempt()
    assert db.scalar(
        select(WorkoutRecorderSnapshot.source_revision).where(WorkoutRecorderSnapshot.generation_id == first.id)
    )


def test_archived_fit_streams_through_normalizer_without_anonymous_source(db: Session, recording: tuple) -> None:
    owner, _, record, archive = recording
    start = datetime(2025, 6, 1, 8, tzinfo=timezone.utc)
    record.start_datetime = start
    record.end_datetime = start + timedelta(seconds=20)
    record.duration_seconds = 20
    content = make_running_fit()
    archive.binary_payload = content
    archive.content_hash = hashlib.sha256(content).hexdigest()
    db.flush()
    collector = []
    counts = normalize_personal_fit(db, owner.id, "9001", content, projected_activity_ids=collector)
    assert collector == ["9001"]
    assert counts.inserted > 0
    published = db.scalar(
        select(WorkoutDetailGeneration).where(
            WorkoutDetailGeneration.event_record_id == record.id, WorkoutDetailGeneration.is_published.is_(True)
        )
    )
    assert published is not None
    heart_rate = db.scalar(
        select(WorkoutStreamManifest).where(
            WorkoutStreamManifest.generation_id == published.id, WorkoutStreamManifest.metric == "heart_rate"
        )
    )
    assert heart_rate.sample_count == 20
    assert len(list(db.scalars(select(DataSource).where(DataSource.user_id == owner.id)))) == 1


def test_fit_record_distance_is_stored_as_cumulative_series_never_as_workout_total(
    db: Session, recording: tuple
) -> None:
    """H2: FIT distance samples land on series 9002; upstream's 185 is a summed whole-workout total."""
    owner, _, record, archive = recording
    record.start_datetime = DISTANCE_FIT_START
    record.end_datetime = DISTANCE_FIT_START + timedelta(seconds=19)
    record.duration_seconds = 19
    content = make_distance_fit()
    archive.binary_payload = content
    archive.content_hash = hashlib.sha256(content).hexdigest()
    db.flush()

    normalize_personal_fit(db, owner.id, "9001", content)

    def stored(series: SeriesType) -> list[SeriesSample]:
        return list(
            db.scalars(
                select(SeriesSample)
                .where(
                    SeriesSample.data_source_id == record.data_source_id,
                    SeriesSample.series_type_definition_id == get_series_type_id(series),
                )
                .order_by(SeriesSample.recorded_at)
            )
        )

    cumulative = stored(SeriesType.distance_cumulative)
    assert get_series_type_id(SeriesType.distance_cumulative) == 9002
    assert [float(sample.value) for sample in cumulative] == [second * 3.0 for second in range(20)]
    assert all(sample.parent_external_id == "9001" for sample in cumulative)
    # The external id keeps the pre-rename token, as the rows stored before 9002 carry it.
    assert all(":distance:" in sample.external_id for sample in cumulative)
    assert not any("distance_cumulative" in sample.external_id for sample in cumulative)
    assert stored(SeriesType.distance) == []
    published = db.scalar(
        select(WorkoutDetailGeneration).where(
            WorkoutDetailGeneration.event_record_id == record.id, WorkoutDetailGeneration.is_published.is_(True)
        )
    )
    stream = db.scalar(
        select(WorkoutStreamManifest).where(
            WorkoutStreamManifest.generation_id == published.id, WorkoutStreamManifest.metric == "distance"
        )
    )
    # The owned-detail stream keeps its own metric name; only the stored series is distance_cumulative.
    assert stream.sample_count == 20
    assert stream.source_type_identifier == "FIT:record:distance"

    # OW's own rollup of the workout takes the stream's maximum; it never sums it into a distance total.
    SeriesRollupRepository().roll_up(db, record.data_source_id, [DISTANCE_FIT_START.date()])
    rolled = {
        row.series_type_definition_id: row
        for row in db.scalars(
            select(EventRecordAggregate).where(
                EventRecordAggregate.record_id == record.id,
                EventRecordAggregate.computed_by == ComputedBy.OPEN_WEARABLES,
            )
        )
    }
    assert float(rolled[get_series_type_id(SeriesType.distance_cumulative)].max) == 57.0
    assert rolled[get_series_type_id(SeriesType.distance_cumulative)].sum is None
    assert get_series_type_id(SeriesType.distance) not in rolled


def test_spool_rejects_a_whole_workout_distance_total(recording: tuple) -> None:
    sample = TimeSeriesSampleCreate(
        id=uuid4(), user_id=recording[0].id, recorded_at=START, value=100, series_type=SeriesType.distance
    )
    with GarminFitSpool() as spool, pytest.raises(ValueError, match="whole-workout distance total"):
        spool.ingest([sample])


def _garmin_download(fit: bytes, entry_time: tuple[int, int, int, int, int, int]) -> bytes:
    """Garmin wraps each download in a fresh ZIP stamped with the download time."""
    buffer = io.BytesIO()
    with ZipFile(buffer, "w") as archive:
        archive.writestr(ZipInfo("9001_ACTIVITY.fit", date_time=entry_time), fit)
    return buffer.getvalue()


def test_redownloaded_zip_of_same_fit_publishes_no_new_generation(db: Session, recording: tuple) -> None:
    owner, _, record, archive = recording
    start = datetime(2025, 6, 1, 8, tzinfo=timezone.utc)
    record.start_datetime = start
    record.end_datetime = start + timedelta(seconds=20)
    record.duration_seconds = 20
    file_payload = {"activityId": "9001", "format": "original_zip"}
    archive.resource_key = personal_repository.resource_key("activity_files", file_payload, START.date())
    db.flush()
    service = GarminPersonalService()

    def download(content: bytes) -> None:
        rows = personal_repository.archive(
            db, owner.id, "activity_files", "9001", [file_payload], START.date(), content
        )
        service._project_rows(db, owner.id, "activity_files", rows)

    def generations() -> list[WorkoutDetailGeneration]:
        return list(
            db.scalars(select(WorkoutDetailGeneration).where(WorkoutDetailGeneration.event_record_id == record.id))
        )

    first_download = _garmin_download(make_running_fit(), (2026, 10, 31, 18, 47, 6))
    second_download = _garmin_download(make_running_fit(), (2026, 10, 31, 18, 52, 8))
    assert first_download != second_download

    download(first_download)
    download(second_download)

    assert len(generations()) == 1
    assert archive.binary_payload == first_download
    assert archive.content_hash == hashlib.sha256(first_download).hexdigest()
    assert owned_detail_read_service.resolve(db, owner.id, record.id) is not None

    download(_garmin_download(make_running_fit(n_records=19), (2026, 10, 31, 18, 57, 8)))

    assert len(generations()) == 2
    assert owned_detail_read_service.resolve(db, owner.id, record.id) is not None


@pytest.mark.parametrize("sport", [1, 2], ids=["running", "cycling"])
def test_array_valued_session_zones_preserve_evidence_within_recorder_limit(sport: int) -> None:
    # Real binary parsing reproduces the session -> zones -> fields -> value[]
    # nesting found in archived originals, without any user data in the fixture.
    record_fields = [_Field(253, 0x86, 4), _Field(3, 0x02, 1)]
    session_fields = [_Field(254, 0x84, 2), _Field(2, 0x86, 4), _Field(5, 0x00, 1), _Field(7, 0x86, 4)]
    zone_fields = [
        _Field(0, 0x84, 2),
        _Field(1, 0x84, 2),
        _Field(2, 0x86, 12),
        _Field(5, 0x86, 12),
        _Field(6, 0x02, 2),
        _Field(9, 0x84, 4),
    ]
    messages = _definition_msg(record_fields)
    messages += _data_msg(record_fields, [1_100_000_000, 120])
    messages += _data_msg(record_fields, [1_100_000_001, 121])
    messages += _definition_msg(session_fields, global_num=18)
    messages += _data_msg(session_fields, [3, 1_100_000_000, sport, 20_000])
    messages += _definition_msg(zone_fields, global_num=216)
    messages += bytes([0]) + struct.pack("<HH3I3I2B2H", 18, 3, 1000, 2000, 3000, 4000, 5000, 6000, 100, 130, 100, 200)
    parsed = parse_fit_recording(_fit_file(messages), uuid4())
    original = deepcopy(parsed.sessions)
    assert parsed.sample_count == 2
    assert len(parsed.sessions) == 1
    # Keep the existing depth guard: publishing the redundant representation
    # directly must still fail, rather than loosening the metadata contract.
    with pytest.raises(ValueError, match="nests deeper than 6"):
        RecorderEntry(section="session", index=0, data=parsed.sessions[0])

    entries = publication.recorder_entries(parsed, parsed.segments)

    assert len(entries) == 1
    entry = entries[0]
    assert (entry.section, entry.index, entry.data["message_index"]) == ("session", 0, 3)
    raw = original[0]["time_in_zones"][0]
    zone = entry.data["time_in_zones"][0]
    assert zone == {
        **{key: value for key, value in raw.items() if key != "fields"},
        "field_units": {field["name"]: field["units"] for field in raw["fields"]},
    }
    assert zone["source_message"] == "time_in_zone"
    assert zone["reference_index"] == 3
    assert zone["time_in_hr_zone"] == [1.0, 2.0, 3.0]
    assert zone["time_in_power_zone"] == [4.0, 5.0, 6.0]
    assert zone["field_units"]["time_in_hr_zone"] == "s"
    assert entry.data["hr_zones"] == original[0]["hr_zones"]
    assert entry.data["power_zones"] == original[0]["power_zones"]
    assert parsed.sessions == original
    assert parsed.sample_count == 2


@pytest.mark.parametrize(
    ("native_index", "sport", "offset", "elapsed"),
    [(0, "open_water_swimming", 0, 10), (2, "cycling", 12, 20), (4, "running", 34, 10)],
    ids=["swim-first-session", "cycle-middle-session", "run-last-session"],
)
def test_direct_child_multisport_original_publishes_only_its_native_leg(
    db: Session, recording: tuple, native_index: int, sport: str, offset: int, elapsed: int
) -> None:
    owner, _, record, archive = recording
    start = datetime(2025, 6, 1, 8, tzinfo=timezone.utc) + timedelta(seconds=offset)
    record.type = sport
    record.start_datetime = start
    record.duration_seconds = elapsed - 2
    record.end_datetime = start + timedelta(seconds=elapsed - 2)
    content = make_multisport_fit()
    archive.binary_payload = content
    archive.content_hash = hashlib.sha256(content).hexdigest()
    db.flush()
    collector = []

    normalize_personal_fit(db, owner.id, "9001", content, projected_activity_ids=collector)

    assert collector == ["9001"]
    generation = db.scalar(select(WorkoutDetailGeneration).where(WorkoutDetailGeneration.event_record_id == record.id))
    assert generation is not None
    assert generation.is_published
    entries = list(
        db.scalars(
            select(WorkoutRecorderEntry)
            .where(WorkoutRecorderEntry.generation_id == generation.id)
            .order_by(WorkoutRecorderEntry.position)
        )
    )
    sessions = [entry.data for entry in entries if entry.section == "session"]
    assert len(sessions) == 1
    assert sessions[0]["message_index"] == native_index
    laps = [entry.data for entry in entries if entry.section == "lap"]
    assert [lap["message_index"] for lap in laps] == [native_index]
    assert all(lap["session_index"] == native_index for lap in laps)
    events = [entry.data for entry in entries if entry.section == "timer_event"]
    assert len(events) == 4
    assert [event["event_type"] for event in events] == ["start", "stop", "start", "stop"]
    assert all(event["event_group"] == native_index for event in events)
    assert [datetime.fromisoformat(event["timestamp"]) - start for event in events] == [
        timedelta(seconds=value) for value in (0, 4, 5, elapsed)
    ]
    heart_rate = db.scalar(
        select(WorkoutStreamManifest).where(
            WorkoutStreamManifest.generation_id == generation.id, WorkoutStreamManifest.metric == "heart_rate"
        )
    )
    assert heart_rate.sample_count == elapsed
    assert heart_rate.min_elapsed_us == 0
    assert heart_rate.max_elapsed_us == (elapsed - 1) * 1_000_000
    assert heart_rate.gaps == [{"start_elapsed_us": 4_000_000, "end_elapsed_us": 5_000_000}]
    route = db.scalar(select(WorkoutRouteManifest).where(WorkoutRouteManifest.generation_id == generation.id))
    assert route.point_count == elapsed
    assert record.end_datetime == start + timedelta(seconds=elapsed)
    assert record.duration_seconds == elapsed - 2
    assert len(list(db.scalars(select(DataSource).where(DataSource.user_id == owner.id)))) == 1


@pytest.mark.parametrize("ambiguous", [False, True], ids=["no-compatible-session", "ambiguous-native-session"])
def test_direct_child_multisport_original_rejects_unproven_session(
    db: Session, recording: tuple, ambiguous: bool
) -> None:
    owner, _, record, archive = recording
    record.type = "cycling"
    # A run at the same start is insufficient; duplicate cycling sessions are
    # also insufficient even though the owned child identity itself is exact.
    offset = 12 if ambiguous else 34
    record.start_datetime = datetime(2025, 6, 1, 8, tzinfo=timezone.utc) + timedelta(seconds=offset)
    record.end_datetime = record.start_datetime + timedelta(seconds=20)
    content = make_multisport_fit(duplicate_cycling_session=ambiguous)
    archive.binary_payload = content
    archive.content_hash = hashlib.sha256(content).hexdigest()
    db.flush()
    collector = []

    with pytest.raises(UnsupportedPersonalOriginalError, match="no unique native session"):
        normalize_personal_fit(db, owner.id, "9001", content, projected_activity_ids=collector)

    assert collector == []
    assert (
        db.scalar(select(WorkoutDetailGeneration).where(WorkoutDetailGeneration.event_record_id == record.id)) is None
    )


def test_numeric_recorder_hash_survives_real_jsonb_and_corrects_immutable_generation(
    db: Session, recording: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    extra = (
        RecorderEntry(
            section="split",
            index=0,
            data={
                "fields": [
                    {"name": "native_float", "value": 9.999999562023526e24},
                    {"name": "precise", "value": 0.123456789012345},
                    {"name": "ordinary", "value": 1.0},
                ]
            },
        ),
    )
    with monkeypatch.context() as legacy:
        legacy.setattr(publication, "RECORDER_HASH_VERSION", 1)
        legacy.setattr(publication, "canonical_recorder_value", lambda value: value)
        old = _publish(db, recording, extra_entries=extra)
    old_id = old.id
    old_root = old.root_content_hash
    db.expire_all()
    snapshot = db.scalar(select(WorkoutRecorderSnapshot).where(WorkoutRecorderSnapshot.generation_id == old_id))
    old_manifest = deepcopy(snapshot.manifest)
    stored = db.scalar(
        select(WorkoutRecorderEntry).where(
            WorkoutRecorderEntry.generation_id == old_id, WorkoutRecorderEntry.section == "split"
        )
    )
    round_tripped = RecorderEntry(section="split", index=0, data=stored.data).model_dump(mode="json")
    assert isinstance(stored.data["fields"][0]["value"], int)
    assert stored.data["fields"][0]["value"] == 9999999562023526000000000
    assert recorder_digest([round_tripped], 1) != old_manifest["sections"]["split"]["content_hash"]
    assert recorder_digest([round_tripped], 2) == recorder_digest([extra[0].model_dump(mode="json")], 2)
    # A semantic change, even a small one, cannot qualify as numeric repair.
    all_rows = db.scalars(
        select(WorkoutRecorderEntry)
        .where(WorkoutRecorderEntry.generation_id == old_id)
        .order_by(WorkoutRecorderEntry.position)
    ).all()
    fresh = [
        extra[0] if row.section == "split" else RecorderEntry(section=row.section, index=row.entry_index, data=row.data)
        for row in all_rows
    ]
    publication.validate_numeric_recorder_repair(db, old_id, recording[2], fresh)
    corrupt = deepcopy(fresh)
    next(row for row in corrupt if row.section == "split").data["fields"][1]["value"] += 0.001
    with pytest.raises(ValueError, match="numeric canonicalization"):
        publication.validate_numeric_recorder_repair(db, old_id, recording[2], corrupt)
    monkeypatch.setattr(repair_command.personal_service, "_connected", lambda *_: None)
    preview = repair_command.repair(db, recording[0].id, old_id, dry_run=True)
    assert preview.mismatched_sections == ["split"]
    assert not preview.applied
    with pytest.raises(ValueError, match="not owned"):
        repair_command.repair(db, uuid4(), old_id, dry_run=True)
    normalized = []

    def replay_saved(
        db: Session,
        owner: UUID,
        activity_id: str,
        content: bytes,
        *,
        projected_activity_ids: list[str],
        parse_timeout_seconds: float,
        recorder_hash_repair_generation: UUID,
    ) -> None:
        assert recorder_hash_repair_generation == old_id
        assert content == recording[3].binary_payload
        assert activity_id == "9001"
        publication.validate_numeric_recorder_repair(db, old_id, recording[2], fresh)
        normalized.append(_publish(db, recording, extra_entries=extra).id)
        projected_activity_ids.append("9001")

    monkeypatch.setattr(repair_command, "normalize_personal_fit", replay_saved)
    result = repair_command.repair(db, recording[0].id, old_id, dry_run=False)
    assert result.applied
    assert result.hash_version == 2
    repeated = repair_command.repair(db, recording[0].id, old_id, dry_run=False)
    assert repeated.already_repaired
    assert len(normalized) == 1
    current = db.get(WorkoutDetailGeneration, result.generation)
    assert current.id != old_id
    assert current.generation_number == old.generation_number + 1
    db.expire_all()
    new_snapshot = db.scalar(select(WorkoutRecorderSnapshot).where(WorkoutRecorderSnapshot.generation_id == current.id))
    persisted = db.scalar(
        select(WorkoutRecorderEntry).where(
            WorkoutRecorderEntry.generation_id == current.id, WorkoutRecorderEntry.section == "split"
        )
    )
    assert new_snapshot.manifest["hash_version"] == 2
    assert new_snapshot.source_revision != snapshot.source_revision
    assert (
        recorder_digest([RecorderEntry(section="split", index=0, data=persisted.data).model_dump(mode="json")], 2)
        == new_snapshot.manifest["sections"]["split"]["content_hash"]
    )
    assert db.get(WorkoutDetailGeneration, old_id).root_content_hash == old_root
    assert db.get(WorkoutRecorderSnapshot, snapshot.id).manifest == old_manifest
    assert _publish(db, recording, extra_entries=extra).id == current.id


def test_canonical_recorder_expansion_keeps_count_and_total_byte_guards(monkeypatch: pytest.MonkeyPatch) -> None:
    entry = RecorderEntry(section="split", index=0, data={"native": 9.999999562023526e24})
    normalized = publication.canonical_recorder_entries([entry])
    assert normalized[0].data["native"] == 9999999562023526000000000
    assert len(normalized[0].model_dump_json().encode()) > len(entry.model_dump_json().encode())
    monkeypatch.setattr(publication, "MAX_RECORDER_BYTES", len(entry.model_dump_json().encode()))
    with pytest.raises(ValueError, match="entry limit"):
        publication.canonical_recorder_entries([entry])
    monkeypatch.setattr(publication, "MAX_RECORDER_ENTRIES", 1)
    with pytest.raises(ValueError, match="entry limit"):
        publication.canonical_recorder_entries([entry, entry])


def test_canonical_recorder_expansion_revalidates_individual_metadata_guard(monkeypatch: pytest.MonkeyPatch) -> None:
    entry = RecorderEntry(section="split", index=0, data={"native": 9.999999562023526e24})
    raw_size = len(json.dumps(entry.data, separators=(",", ":")).encode())
    monkeypatch.setattr(recorder_schema_limits, "MAX_METADATA_BYTES", raw_size)
    assert RecorderEntry.model_validate(entry.model_dump()).data == entry.data
    with pytest.raises(ValueError, match="exceeds"):
        publication.canonical_recorder_entries([entry])
