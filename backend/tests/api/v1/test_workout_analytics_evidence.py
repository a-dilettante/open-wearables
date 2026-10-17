"""Synthetic API regressions for pinned, full-resolution recording evidence.

Apple fixtures use real SDK staging/publication and explicit StreamProvenance.
Corruption is introduced only after that publication. Strava fixtures use the
maintained publisher and a synthetic durable receipt; no provider fetch is used.
A successful transport read proves bytes, not fitness qualification or interval
value semantics. Consumer method refusals belong to the consumer's own tests.
"""

import gzip
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, inspect
from sqlalchemy.exc import InvalidRequestError
from sqlalchemy.orm import Session

from app.config import settings
from app.models import (
    DataSource,
    EventRecord,
    StravaActivityRefresh,
    User,
    UserConnection,
    WorkoutDetailGeneration,
    WorkoutSourceIdentity,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from app.repositories.workout_detail_generation_repository import WorkoutDetailGenerationRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ProviderName
from app.schemas.workout_owned_detail.manifest import StreamProvenance
from app.services.sdk_token_service import create_sdk_user_token
from app.services.workout_owned_detail import analytics as analytics_service
from app.services.workout_owned_detail import reads as reads_module
from app.services.workout_owned_detail.hashing import stream_family_hash
from app.services.workout_owned_detail.reads import NATIVE_STREAM_MANIFEST_CAP, NativeStreamResolutionLimitError
from app.services.workout_owned_detail.strava_publication import (
    payload_hash,
    publish_strava_refresh_generation,
)
from tests.api.v1.workout_detail_builders import (
    StagedChunk,
    Upload,
    UploadApi,
    build_upload,
    heart_rate_chunk,
    heart_rate_family,
)
from tests.factories import (
    ApiKeyFactory,
    DataSourceFactory,
    DeveloperFactory,
    EventRecordFactory,
    UserConnectionFactory,
    UserFactory,
)
from tests.utils import api_key_headers, developer_auth_headers


@pytest.fixture(autouse=True)
def enable_owned_detail(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(settings, "workout_owned_detail_ingest_enabled", True)
    monkeypatch.setattr(settings, "workout_owned_detail_read_enabled", True)


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


@pytest.fixture
def uploads(client: TestClient, api_v1_prefix: str, user: User) -> UploadApi:
    return UploadApi(client, api_v1_prefix, user.id, create_sdk_user_token("app_test", str(user.id)))


class EvidenceApi:
    def __init__(self, client: TestClient, prefix: str, owner_id: UUID) -> None:
        self.client = client
        self.base = f"{prefix}/users/{owner_id}/events/workouts"
        self.headers = api_key_headers(ApiKeyFactory().plain_key)

    def manifest(self, event_id: UUID, headers: dict[str, str] | None = None) -> httpx.Response:
        return self.client.get(
            f"{self.base}/{event_id}/analytics/manifest", headers=self.headers if headers is None else headers
        )

    def page(
        self,
        event_id: UUID,
        snapshot: dict[str, Any],
        *,
        entry_index: int = 0,
        manifest_id: UUID | str | None = None,
        headers: dict[str, str] | None = None,
        **params: Any,
    ) -> httpx.Response:
        entry = snapshot["manifests"][entry_index]
        query = {
            "generation_id": snapshot["generation"]["generation_id"],
            "root_content_hash": snapshot["generation"]["root_content_hash"],
            "manifest_receipt_hash": entry["manifest_receipt_hash"],
            **params,
        }
        return self.client.get(
            f"{self.base}/{event_id}/analytics/manifests/{manifest_id or entry['manifest_id']}/chunks",
            headers=self.headers if headers is None else headers,
            params=query,
        )


@pytest.fixture
def evidence(client: TestClient, api_v1_prefix: str, user: User) -> EvidenceApi:
    return EvidenceApi(client, api_v1_prefix, user.id)


def _modern_upload(chunks: list[StagedChunk] | None = None, *, axis: str = "point") -> Upload:
    chunks = chunks or [heart_rate_chunk(0, [(0, 131.0, 0), (1_700_000, 142.0, 1)])]
    block = heart_rate_family(chunks, axis=axis)
    provenance = StreamProvenance(
        association="exact_workout",
        source_bundle_id="com.example.recorder",
        source_name="Synthetic Watch",
        device_model="Watch7,1",
        healthkit_workout_uuid="00000000-0000-4000-8000-000000000001",
    ).model_dump()
    block["provenance"] = provenance
    block["content_hash"] = stream_family_hash(
        "heart_rate", block["source_key"], block["point_count"], [row.checksum for row in chunks], provenance
    )
    return build_upload(heart_rate_chunks=chunks, heart_rate_block=block)


def _publish(uploads: UploadApi, db: Session, upload: Upload | None = None) -> EventRecord:
    assert uploads.publish("analytics-upload-0001", upload or _modern_upload()).json()["state"] == "published"
    return db.query(EventRecord).filter(EventRecord.category == "workout").one()


def _snapshot(evidence: EvidenceApi, record: EventRecord) -> dict[str, Any]:
    response = evidence.manifest(record.id)
    assert response.status_code == 200, response.text
    assert response.headers["Cache-Control"] == "private, no-store"
    return response.json()


def _stored_manifest(db: Session) -> WorkoutStreamManifest:
    return db.query(WorkoutStreamManifest).one()


def _assert_refusal(response: httpx.Response, status: int, reason: str) -> None:
    assert response.status_code == status
    assert response.json() == {"detail": reason}
    assert "raw_json" not in response.text


def _reseal_payload(db: Session, chunk: WorkoutStreamChunk, payload: dict[str, Any]) -> None:
    """Recompute synthetic storage hashes to reach the native payload validator."""
    raw = json.dumps(payload, separators=(",", ":")).encode()
    _reseal_raw(db, chunk, raw)


def _reseal_raw(db: Session, chunk: WorkoutStreamChunk, raw: bytes) -> None:
    chunk.payload = gzip.compress(raw, mtime=0)
    chunk.checksum = hashlib.sha256(raw).hexdigest()
    chunk.uncompressed_bytes = len(raw)
    db.flush()
    manifest = _stored_manifest(db)
    rows = db.query(WorkoutStreamChunk).order_by(WorkoutStreamChunk.chunk_index).all()
    manifest.content_hash = stream_family_hash(
        manifest.metric, manifest.source_key, manifest.sample_count, [row.checksum for row in rows], manifest.provenance
    )
    db.flush()


def _receipt_digest(snapshot: dict[str, Any], entry: dict[str, Any]) -> str:
    """Independent wire recipe: hash received strings, not reparsed datetimes."""
    body = {
        "contract": snapshot["contract"],
        "version": snapshot["version"],
        "recording": snapshot["recording"],
        "generation": snapshot["generation"],
        "manifest": {key: value for key, value in entry.items() if key != "manifest_receipt_hash"},
    }
    return hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()
    ).hexdigest()


def test_inventory_has_identity_receipt_and_no_native_values(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, user: User
) -> None:
    record = _publish(uploads, db)
    body = _snapshot(evidence, record)
    entry = body["manifests"][0]
    assert body["contract"] == "workout-analytics-evidence-v1"
    assert body["version"] == "1.0.0"
    assert body["recording"]["owner_id"] == str(user.id)
    assert body["recording"]["event_record_id"] == str(record.id)
    assert body["recording"]["data_source_id"] == str(record.data_source_id)
    assert body["recording"]["source_identity_id"] is not None
    assert body["generation"]["generation_number"] == 1
    assert entry["hash_recipe"] == "owd1_stream_provenance"
    assert entry["sample_count"] == 2
    assert entry["chunk_count"] == 1
    assert entry["value_semantics"] == "point_observation"
    assert entry["cadence_convention"] == "unknown"
    assert entry["gaps"] is None
    assert entry["coverage"] is None
    assert entry["manifest_receipt_hash"] == _receipt_digest(body, entry)
    assert body["exclusions"] == []
    assert "raw_json" not in body
    assert "value" not in entry
    assert "payload" not in entry["chunks"][0]


def test_manifest_never_decodes_payloads(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    record = _publish(uploads, db)

    def reject_decoding(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("manifest attempted to decode native bytes")

    monkeypatch.setattr(analytics_service, "decode_native_chunk", reject_decoding)
    assert len(_snapshot(evidence, record)["manifests"]) == 1


@pytest.mark.parametrize(
    "name",
    [
        "complete_irregular_points_unicode_equal_ends",
        "equal_clocks_distinct_ordinals",
        "unknown_interval_semantics",
        "point_unequal_end_method_refusal",
        "separate_sensor_source",
        "explicit_metric_gap",
    ],
)
def test_shared_synthetic_corpus_native_bytes_round_trip_through_real_sdk_publication(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, name: str
) -> None:
    fixture_path = Path(__file__).resolve().parents[3] / "contracts" / "workout-analytics-evidence-v1.fixtures.json"
    corpus = json.loads(fixture_path.read_text())
    assert corpus["synthetic_only"] is True
    case = next(case for case in corpus["valid_cases"] if case["name"] == name)
    entry = case["manifest"]["manifests"][-1]
    chunks = []
    for page in case["pages"]:
        wire = page["chunks"][0]
        raw = wire["raw_json"].encode()
        descriptor = wire["descriptor"]
        assert hashlib.sha256(raw).hexdigest() == descriptor["checksum"]
        chunks.append(
            StagedChunk(
                family="heart_rate",
                chunk_index=descriptor["chunk_index"],
                part_index=None,
                body=gzip.compress(raw, mtime=0),
                checksum=descriptor["checksum"],
                uncompressed_bytes=descriptor["uncompressed_bytes"],
                point_count=descriptor["point_count"],
            )
        )
    block = heart_rate_family(chunks, source_key=entry["source_key"], axis=entry["axis"])
    block.update(provenance=entry["provenance"], content_hash=entry["content_hash"], coverage=entry["coverage"])
    if entry["gaps"] is not None:
        block["gaps"] = entry["gaps"]
    record = _publish(uploads, db, build_upload(heart_rate_chunks=chunks, heart_rate_block=block))
    snapshot = _snapshot(evidence, record)
    assert snapshot["manifests"][0]["content_hash"] == entry["content_hash"]
    for index, expected in enumerate(case["pages"]):
        response = evidence.page(record.id, snapshot, start_chunk=index)
        assert response.status_code == 200
        assert response.json()["chunks"] == expected["chunks"]


def test_irregular_multichunk_pages_preserve_exact_bytes_ends_ties_and_flags(
    uploads: UploadApi, evidence: EvidenceApi, db: Session
) -> None:
    chunks = [
        heart_rate_chunk(0, [(0, 121.125, 0), (1_750_003, 142.5, 1)], ends=[0, 1_750_003]),
        heart_rate_chunk(1, [(1_750_003, 143.25, 2), (8_925_119, 150.0, 3)], ends=[1_750_003, 8_925_119]),
        heart_rate_chunk(2, [(14_888_003, 139.75, 4)]),
    ]
    payload = json.loads(gzip.decompress(chunks[1].body))
    payload["flags"] = [["synthetic_quality"], []]
    raw = json.dumps(payload, ensure_ascii=False, indent=1).encode()
    chunks[1].body = gzip.compress(raw, mtime=0)
    chunks[1].checksum = hashlib.sha256(raw).hexdigest()
    chunks[1].uncompressed_bytes = len(raw)
    upload = _modern_upload(chunks)
    upload.manifest["families"]["heart_rate"]["gaps"] = [{"start_elapsed_us": 8_925_119, "end_elapsed_us": 14_888_003}]
    record = _publish(uploads, db, upload)
    snapshot = _snapshot(evidence, record)
    entry = snapshot["manifests"][0]
    assert entry["gaps"] == upload.manifest["families"]["heart_rate"]["gaps"]
    pages = [evidence.page(record.id, snapshot, start_chunk=index) for index in range(3)]
    for index, (response, original) in enumerate(zip(pages, chunks, strict=True)):
        assert response.status_code == 200
        assert response.headers["Cache-Control"] == "private, no-store"
        body = response.json()
        assert body["generation"] == snapshot["generation"]
        assert body["manifest_receipt_hash"] == entry["manifest_receipt_hash"]
        assert body["start_chunk"] == index
        assert body["next_chunk"] == (index + 1 if index < 2 else None)
        assert body["complete"] is (index == 2)
        assert body["total_chunk_count"] == 3
        assert body["total_sample_count"] == 5
        served = body["chunks"][0]
        assert served["descriptor"] == entry["chunks"][index]
        assert served["raw_json"].encode() == gzip.decompress(original.body)
        assert hashlib.sha256(served["raw_json"].encode()).hexdigest() == original.checksum
    assert json.loads(pages[1].json()["chunks"][0]["raw_json"])["ordinal"] == [2, 3]
    assert json.loads(pages[1].json()["chunks"][0]["raw_json"])["flags"] == [["synthetic_quality"], []]
    assert "end_elapsed_us" not in json.loads(pages[2].json()["chunks"][0]["raw_json"])
    whole = evidence.page(record.id, snapshot, max_chunks=4).json()
    assert len(whole["chunks"]) == 3
    assert whole["complete"] is True


@pytest.mark.parametrize("axis", ["point", "interval"])
def test_reported_ends_are_transport_fidelity_not_constant_interval_semantics(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, axis: str
) -> None:
    # Nonzero duration on a point axis conflicts with a consumer's point-only
    # method, but is valid source evidence and must not be erased by transport.
    chunks = [heart_rate_chunk(0, [(0, 130.0, 0), (2_000_000, 140.0, 1)], ends=[1_000_000, None])]
    record = _publish(uploads, db, _modern_upload(chunks, axis=axis))
    snapshot = _snapshot(evidence, record)
    assert snapshot["manifests"][0]["axis"] == axis
    assert snapshot["manifests"][0]["value_semantics"] == ("point_observation" if axis == "point" else "unknown")
    response = evidence.page(record.id, snapshot)
    assert response.status_code == 200
    assert json.loads(response.json()["chunks"][0]["raw_json"])["end_elapsed_us"] == [1_000_000, None]
    assert "qualification" not in response.text
    assert "constant" not in response.text


def test_absent_foreign_deleted_and_unpublished_have_one_refusal(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, client: TestClient, api_v1_prefix: str
) -> None:
    record = _publish(uploads, db)
    snapshot = _snapshot(evidence, record)
    foreign = EvidenceApi(client, api_v1_prefix, UserFactory().id)
    responses = [evidence.manifest(uuid4()), foreign.manifest(record.id), foreign.page(record.id, snapshot)]
    generation = db.query(WorkoutDetailGeneration).one()
    generation.is_published = False
    db.flush()
    responses += [evidence.manifest(record.id), evidence.page(record.id, snapshot)]
    generation.is_published = True
    record.deleted_at = datetime.now(timezone.utc)
    db.flush()
    responses += [evidence.manifest(record.id), evidence.page(record.id, snapshot)]
    for response in responses:
        _assert_refusal(response, 404, "no_owned_detail")


def test_only_api_key_authorizes_native_manifest_and_pages(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, user: User
) -> None:
    record = _publish(uploads, db)
    snapshot = _snapshot(evidence, record)
    developer = DeveloperFactory()
    for headers in (
        {},
        api_key_headers("synthetic-invalid-api-key"),
        developer_auth_headers(developer.id),
        {"Authorization": f"Bearer {create_sdk_user_token('app_test', str(user.id))}"},
    ):
        _assert_refusal(evidence.manifest(record.id, headers=headers), 401, "Invalid or missing API key")
        _assert_refusal(evidence.page(record.id, snapshot, headers=headers), 401, "Invalid or missing API key")


def test_read_flag_hides_both_endpoints_before_authentication(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    record = _publish(uploads, db)
    snapshot = _snapshot(evidence, record)
    monkeypatch.setattr(settings, "workout_owned_detail_read_enabled", False)
    _assert_refusal(evidence.manifest(record.id, headers={}), 404, "no_owned_detail")
    _assert_refusal(evidence.page(record.id, snapshot, headers={}), 404, "no_owned_detail")


@pytest.mark.parametrize("kind", ["legacy", "unknown_shape", "schema", "metric"])
def test_unsupported_rows_are_excluded_and_cannot_be_read_as_chunks(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, kind: str
) -> None:
    record = _publish(uploads, db)
    before = _snapshot(evidence, record)
    manifest = _stored_manifest(db)
    if kind == "legacy":
        manifest.provenance = {"source_name": "Synthetic Watch"}
    elif kind == "unknown_shape":
        manifest.provenance = {**manifest.provenance, "invented_lineage": "synthetic"}
    elif kind == "schema":
        manifest.schema_version = 2
    else:
        manifest.metric = "unsupported_synthetic_metric"
    db.flush()
    after = _snapshot(evidence, record)
    assert after["manifests"] == []
    assert after["exclusions"][0]["reason"] == (
        "unsupported_schema"
        if kind == "schema"
        else "unsupported_metric"
        if kind == "metric"
        else "unsupported_hash_recipe"
    )
    _assert_refusal(evidence.page(record.id, before), 404, "no_owned_detail")


@pytest.mark.parametrize("field", ["sample_count", "source_key", "metric", "content_hash", "provenance"])
def test_manifest_inventory_corruption_refuses_before_native_bytes(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, field: str
) -> None:
    record = _publish(uploads, db)
    before = _snapshot(evidence, record)
    manifest = _stored_manifest(db)
    values: dict[str, Any] = {
        "sample_count": manifest.sample_count + 1,
        "source_key": "synthetic-different-source",
        "metric": "cadence",
        "content_hash": "f" * 64,
        "provenance": {**manifest.provenance, "source_name": "Different Synthetic Watch"},
    }
    setattr(manifest, field, values[field])
    db.flush()
    _assert_refusal(evidence.manifest(record.id), 409, "evidence_integrity_failed")
    _assert_refusal(evidence.page(record.id, before), 409, "evidence_integrity_failed")


@pytest.mark.parametrize("field", ["chunk_index", "point_count", "checksum", "backwards_span"])
def test_chunk_inventory_corruption_refuses_manifest_and_pages(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, field: str
) -> None:
    record = _publish(uploads, db)
    before = _snapshot(evidence, record)
    chunk = db.query(WorkoutStreamChunk).one()
    if field == "chunk_index":
        chunk.chunk_index = 1
    elif field == "point_count":
        chunk.point_count += 1
    elif field == "checksum":
        chunk.checksum = "f" * 64
    else:
        chunk.end_elapsed_us = chunk.start_elapsed_us - 1
    db.flush()
    _assert_refusal(evidence.manifest(record.id), 409, "evidence_integrity_failed")
    _assert_refusal(evidence.page(record.id, before), 409, "evidence_integrity_failed")


def test_payload_corruption_is_detected_even_when_inventory_receipt_is_unchanged(
    uploads: UploadApi, evidence: EvidenceApi, db: Session
) -> None:
    record = _publish(uploads, db)
    snapshot = _snapshot(evidence, record)
    chunk = db.query(WorkoutStreamChunk).one()
    payload = json.loads(gzip.decompress(chunk.payload))
    payload["value"][0] = 999.0
    chunk.payload = gzip.compress(json.dumps(payload).encode())
    db.flush()
    assert _snapshot(evidence, record) == snapshot
    _assert_refusal(evidence.page(record.id, snapshot), 409, "evidence_integrity_failed")


@pytest.mark.parametrize("kind", ["duplicate_key", "invalid_utf8", "invalid_json", "byte_count"])
def test_native_transport_rejects_resealed_invalid_raw_json_and_wrong_size(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, kind: str
) -> None:
    record = _publish(uploads, db)
    chunk = db.query(WorkoutStreamChunk).one()
    raw = gzip.decompress(chunk.payload)
    if kind == "duplicate_key":
        _reseal_raw(db, chunk, raw[:-1] + b', "metric": "heart_rate"}')
    elif kind == "invalid_utf8":
        _reseal_raw(db, chunk, b"\xff")
    elif kind == "invalid_json":
        _reseal_raw(db, chunk, b"not-json")
    else:
        chunk.uncompressed_bytes += 1
        db.flush()
    snapshot = _snapshot(evidence, record)
    _assert_refusal(evidence.page(record.id, snapshot), 409, "evidence_integrity_failed")


@pytest.mark.parametrize("kind", ["metric", "alignment", "order", "ordinal", "span", "interval_end"])
def test_resealed_invalid_native_columns_are_not_served(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, kind: str
) -> None:
    record = _publish(uploads, db)
    chunk = db.query(WorkoutStreamChunk).one()
    payload = json.loads(gzip.decompress(chunk.payload))
    if kind == "metric":
        payload["metric"] = "cadence"
    elif kind == "alignment":
        payload["value"] = [130.0]
    elif kind == "order":
        payload["elapsed_us"] = [1_700_000, 0]
    elif kind == "ordinal":
        payload["elapsed_us"] = [0, 0]
        payload["ordinal"] = [1, 1]
    elif kind == "span":
        payload["elapsed_us"][0] = 1
    else:
        payload["end_elapsed_us"] = [-1, None]
    _reseal_payload(db, chunk, payload)
    snapshot = _snapshot(evidence, record)
    _assert_refusal(evidence.page(record.id, snapshot), 409, "evidence_integrity_failed")


def test_boundary_order_checks_preceding_chunk_on_later_page(
    uploads: UploadApi, evidence: EvidenceApi, db: Session
) -> None:
    chunks = [
        heart_rate_chunk(0, [(0, 130.0, 0), (1_000_000, 140.0, 1)]),
        heart_rate_chunk(1, [(1_000_000, 150.0, 2), (2_000_000, 145.0, 3)]),
    ]
    record = _publish(uploads, db, _modern_upload(chunks))
    row = db.query(WorkoutStreamChunk).filter_by(chunk_index=1).one()
    payload = json.loads(gzip.decompress(row.payload))
    payload["ordinal"][0] = 1
    _reseal_payload(db, row, payload)
    snapshot = _snapshot(evidence, record)
    _assert_refusal(evidence.page(record.id, snapshot, start_chunk=1), 409, "evidence_integrity_failed")


def test_later_page_decodes_only_requested_chunks_and_one_boundary_guard(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    chunks = [heart_rate_chunk(index, [(index * 1_000_000, 130.0 + index, index)]) for index in range(6)]
    record = _publish(uploads, db, _modern_upload(chunks))
    snapshot = _snapshot(evidence, record)
    original = analytics_service.decode_native_chunk
    decoded_indexes: list[int] = []

    def record_decoding(*args: Any, **kwargs: Any) -> Any:
        decoded_indexes.append(args[0].chunk_index)
        return original(*args, **kwargs)

    monkeypatch.setattr(analytics_service, "decode_native_chunk", record_decoding)
    response = evidence.page(record.id, snapshot, start_chunk=2, max_chunks=2)
    assert response.status_code == 200
    assert decoded_indexes == [1, 2, 3]
    assert [row["descriptor"]["chunk_index"] for row in response.json()["chunks"]] == [2, 3]
    assert response.json()["complete"] is False
    assert response.json()["next_chunk"] == 4


@pytest.mark.parametrize(("start", "count"), [(-1, 1), (0, 0), (0, 5), (1, 1), (4096, 1)])
def test_page_bounds_never_truncate_silently(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, start: int, count: int
) -> None:
    record = _publish(uploads, db)
    snapshot = _snapshot(evidence, record)
    _assert_refusal(
        evidence.page(record.id, snapshot, start_chunk=start, max_chunks=count), 422, "chunk_page_out_of_range"
    )


@pytest.mark.parametrize("field", ["generation_id", "root_content_hash", "manifest_receipt_hash"])
def test_pinned_identity_is_required_for_every_page(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, field: str
) -> None:
    record = _publish(uploads, db)
    snapshot = _snapshot(evidence, record)
    value = str(uuid4()) if field == "generation_id" else "f" * 64
    _assert_refusal(evidence.page(record.id, snapshot, **{field: value}), 409, "evidence_generation_changed")
    _assert_refusal(evidence.page(record.id, snapshot, manifest_id=uuid4()), 404, "no_owned_detail")


def test_republication_between_pages_requires_restart(uploads: UploadApi, evidence: EvidenceApi, db: Session) -> None:
    chunks = [heart_rate_chunk(0, [(0, 130.0, 0)]), heart_rate_chunk(1, [(2_000_000, 140.0, 1)])]
    record = _publish(uploads, db, _modern_upload(chunks))
    before = _snapshot(evidence, record)
    assert evidence.page(record.id, before).json()["complete"] is False
    corrected = _modern_upload([heart_rate_chunk(0, [(0, 150.0, 0), (2_000_000, 155.0, 1)])])
    assert uploads.publish("analytics-upload-0002", corrected).json()["state"] == "published"
    _assert_refusal(evidence.page(record.id, before, start_chunk=1), 409, "evidence_generation_changed")
    after = _snapshot(evidence, record)
    assert after["generation"]["generation_number"] == 2
    assert after["generation"] != before["generation"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("canonical_unit", "beats/s"),
        ("axis", "interval"),
        ("gaps", []),
        ("gaps", [{"start_elapsed_us": 100, "end_elapsed_us": 200}]),
        ("coverage", {"observed_from_elapsed_us": 0, "observed_through_elapsed_us": 2_000_000}),
        ("availability", "partial"),
        ("source_type_identifier", "HKQuantityTypeIdentifierSynthetic"),
        ("source_refresh_id", "synthetic-receipt-metadata"),
        ("source_connection_revision", "synthetic-epoch"),
        ("observed_at", datetime(2026, 8, 16, 13, 0, tzinfo=timezone.utc)),
        ("received_at", datetime(2026, 8, 16, 14, 0, tzinfo=timezone.utc)),
    ],
)
def test_semantic_metadata_mutations_invalidate_receipt_even_when_family_hash_stays_equal(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, field: str, value: Any
) -> None:
    record = _publish(uploads, db)
    before = _snapshot(evidence, record)
    manifest = _stored_manifest(db)
    setattr(manifest, field, value)
    db.flush()
    after = _snapshot(evidence, record)
    assert after["generation"] == before["generation"]
    assert after["manifests"][0]["content_hash"] == before["manifests"][0]["content_hash"]
    assert after["manifests"][0]["manifest_receipt_hash"] != before["manifests"][0]["manifest_receipt_hash"]
    _assert_refusal(evidence.page(record.id, before), 409, "evidence_generation_changed")


def test_retention_metadata_is_part_of_receipt_and_expiry_is_a_live_fence(
    uploads: UploadApi, evidence: EvidenceApi, db: Session
) -> None:
    record = _publish(uploads, db)
    before = _snapshot(evidence, record)
    now = datetime.now(timezone.utc)
    manifest = _stored_manifest(db)
    manifest.source_fetched_at = now
    manifest.source_expires_at = now + timedelta(days=1)
    db.flush()
    live = _snapshot(evidence, record)
    assert live["manifests"][0]["manifest_receipt_hash"] != before["manifests"][0]["manifest_receipt_hash"]
    _assert_refusal(evidence.page(record.id, before), 409, "evidence_generation_changed")
    manifest.source_fetched_at = now - timedelta(days=2)
    manifest.source_expires_at = now - timedelta(days=1)
    db.flush()
    assert _snapshot(evidence, record)["manifests"] == []
    _assert_refusal(evidence.page(record.id, live), 404, "no_owned_detail")


@pytest.mark.parametrize("field", ["updated_at", "healthkit_sync_version"])
def test_source_identity_revision_changes_invalidate_pinned_receipt(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, field: str
) -> None:
    record = _publish(uploads, db)
    before = _snapshot(evidence, record)
    identity = db.query(WorkoutSourceIdentity).one()
    if field == "updated_at":
        identity.updated_at += timedelta(seconds=2)
    else:
        identity.healthkit_sync_version = 2
    db.flush()
    after = _snapshot(evidence, record)
    assert after["recording"]["source_identity_id"] == before["recording"]["source_identity_id"]
    assert after["recording"] != before["recording"]
    assert after["generation"] == before["generation"]
    _assert_refusal(evidence.page(record.id, before), 409, "evidence_generation_changed")


@pytest.mark.parametrize("kind", ["identity_time", "identity_version", "unit", "deleted", "owner_transfer"])
def test_final_fence_detects_changes_after_page_inventory_before_response(
    uploads: UploadApi, evidence: EvidenceApi, db: Session, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    record = _publish(uploads, db)
    snapshot = _snapshot(evidence, record)
    repository = analytics_service.workout_analytics_evidence_service.repository
    original = repository.page
    identity = db.query(WorkoutSourceIdentity).one()
    manifest = _stored_manifest(db)

    def change_after_selection(*args: Any, **kwargs: Any) -> Any:
        selected = original(*args, **kwargs)
        if kind == "identity_time":
            identity.updated_at += timedelta(seconds=3)
        elif kind == "identity_version":
            identity.healthkit_sync_version = 3
        elif kind == "unit":
            manifest.canonical_unit = "beats/s"
        elif kind == "owner_transfer":
            source = db.get(DataSource, record.data_source_id)
            assert source is not None
            source.user_id = UserFactory().id
        else:
            record.deleted_at = datetime.now(timezone.utc)
        db.flush()
        return selected

    monkeypatch.setattr(repository, "page", change_after_selection)
    _assert_refusal(
        evidence.page(record.id, snapshot),
        404 if kind in {"deleted", "owner_transfer"} else 409,
        "no_owned_detail" if kind in {"deleted", "owner_transfer"} else "evidence_generation_changed",
    )


@dataclass
class StravaEvidenceFixture:
    record: EventRecord
    connection: UserConnection
    receipt: StravaActivityRefresh
    evidence: EvidenceApi


@pytest.fixture
def strava_evidence(db: Session, client: TestClient, api_v1_prefix: str) -> StravaEvidenceFixture:
    user = UserFactory()
    connection = UserConnectionFactory(
        user=user, provider=ProviderName.STRAVA.value, status=ConnectionStatus.ACTIVE, authorization_version=1
    )
    source = DataSourceFactory(
        user=user,
        provider=ProviderName.STRAVA,
        user_connection_id=connection.id,
        source="strava",
        device_model="Strava",
    )
    now = datetime.now(timezone.utc)
    record = EventRecordFactory(
        data_source=source,
        external_id="9232101",
        category="workout",
        start_datetime=now - timedelta(days=1),
        end_datetime=now - timedelta(days=1) + timedelta(hours=1),
    )
    db.flush()
    streams = {
        "time": {"data": [0, 1.25, 1.25, 7.8]},
        "heartrate": {"data": [130, 140, 141, 142]},
        "cadence": {"data": [80, None, 81, 82]},
    }
    detail_clock = {
        "start_date": record.start_datetime.isoformat(),
        "elapsed_time": int((record.end_datetime - record.start_datetime).total_seconds()),
    }
    refresh_id = "synthetic-strava-evidence-001"
    revision = f"{connection.id}:1"
    expires = now + timedelta(days=7)
    repository = WorkoutDetailGenerationRepository()
    repository.lock_event_record(db, record.id)
    generation = publish_strava_refresh_generation(
        db,
        repository,
        record,
        user_id=user.id,
        refresh_id=refresh_id,
        connection_revision=revision,
        detail_content_hash=payload_hash(detail_clock),
        streams_payload=streams,
        streams_fetched_at=now,
        streams_expires_at=expires,
        streams_replaced=True,
        now=now,
    )
    receipt = StravaActivityRefresh(
        id=uuid4(),
        user_id=user.id,
        event_record_id=record.id,
        user_connection_id=connection.id,
        provider_activity_id=record.external_id,
        idempotency_key=refresh_id,
        connection_revision=revision,
        status="succeeded",
        requested_at=now,
        completed_at=now,
        attempt_count=1,
        detail_status="ready",
        detail_fetched_at=now,
        detail_expires_at=expires,
        detail_generation_id=generation.id,
        detail_content_hash=payload_hash(detail_clock),
        detail_payload=detail_clock,
        streams_status="ready",
        streams_fetched_at=now,
        streams_expires_at=expires,
        streams_generation_id=generation.id,
        streams_content_hash=payload_hash(streams),
        streams_payload=streams,
    )
    db.add(receipt)
    db.flush()
    return StravaEvidenceFixture(record, connection, receipt, EvidenceApi(client, api_v1_prefix, user.id))


def test_strava_native_sources_preserve_exact_recipe_unknown_cadence_and_gaps(
    strava_evidence: StravaEvidenceFixture,
) -> None:
    fixture = strava_evidence
    body = _snapshot(fixture.evidence, fixture.record)
    assert [entry["metric"] for entry in body["manifests"]] == ["cadence", "heart_rate"]
    for index, entry in enumerate(body["manifests"]):
        assert entry["provenance"] == {"association": "exact_workout", "provider": "strava", "source_name": "Strava"}
        assert entry["cadence_convention"] == "unknown"
        assert entry["component_generation_id"] == str(fixture.receipt.streams_generation_id)
        assert entry["source_connection_revision"] == fixture.receipt.connection_revision
        response = fixture.evidence.page(fixture.record.id, body, entry_index=index)
        assert response.status_code == 200
        native = json.loads(response.json()["chunks"][0]["raw_json"])
        assert native["metric"] == entry["metric"]
        raw = response.json()["chunks"][0]["raw_json"].encode()
        assert hashlib.sha256(raw).hexdigest() == entry["chunks"][0]["checksum"]
    cadence = body["manifests"][0]
    assert cadence["availability"] == "partial"
    assert cadence["sample_count"] == 3
    assert cadence["gaps"] == [{"start_elapsed_us": 0, "end_elapsed_us": 1_250_000}]


@pytest.mark.parametrize("request_kind", ["manifest", "initial_page_inventory", "final_page_inventory"])
def test_native_expiry_after_final_inventory_query_filters_entries_and_refuses_bytes_with_original_deadlines(
    strava_evidence: StravaEvidenceFixture, db: Session, monkeypatch: pytest.MonkeyPatch, request_kind: str
) -> None:
    fixture = strava_evidence
    before = _snapshot(fixture.evidence, fixture.record)
    deadlines = fixture.receipt.detail_expires_at, fixture.receipt.streams_expires_at
    assert deadlines[0] is not None
    assert deadlines[1] is not None
    manifests = db.query(WorkoutStreamManifest).order_by(WorkoutStreamManifest.metric).all()
    manifest_deadlines = {row.id: row.source_expires_at for row in manifests}
    manifest_count = len(manifests)
    last_manifest_id = manifests[-1].id
    assert manifest_count == 2
    future_now: datetime | None = None
    inventory_calls = 0
    decoded_chunks = 0
    advance_on_call = manifest_count * (2 if request_kind == "final_page_inventory" else 1)

    class InventoryClock(datetime):
        @classmethod
        def now(cls, tz: Any = None) -> datetime:
            if future_now is None:
                return datetime.now(tz)
            return future_now.astimezone(tz) if tz is not None else future_now.replace(tzinfo=None)

    repository = analytics_service.workout_analytics_evidence_service.repository
    original_inventory = repository.inventory
    original_decode = analytics_service.decode_native_chunk

    def finish_inventory_then_advance(session: Session, manifest_id: UUID) -> list[WorkoutStreamChunk]:
        nonlocal inventory_calls, future_now
        rows = original_inventory(session, manifest_id)
        inventory_calls += 1
        if inventory_calls == advance_on_call:
            # Move time only after the final SQL inventory has returned. This
            # leaves the resolved read time and every stored deadline unchanged.
            assert manifest_id == last_manifest_id
            future_now = max(deadlines) + timedelta(microseconds=1)
        return rows

    def count_native_decode(*args: Any, **kwargs: Any) -> Any:
        nonlocal decoded_chunks
        decoded_chunks += 1
        return original_decode(*args, **kwargs)

    monkeypatch.setattr(reads_module, "datetime", InventoryClock)
    monkeypatch.setattr(analytics_service, "datetime", InventoryClock)
    monkeypatch.setattr(repository, "inventory", finish_inventory_then_advance)
    monkeypatch.setattr(analytics_service, "decode_native_chunk", count_native_decode)
    if request_kind == "manifest":
        response = fixture.evidence.manifest(fixture.record.id)
        assert response.status_code == 200
        assert response.json()["manifests"] == []
        assert response.json()["exclusions"] == []
        assert decoded_chunks == 0
    else:
        response = fixture.evidence.page(fixture.record.id, before)
        _assert_refusal(response, 404, "no_owned_detail")
        assert decoded_chunks == (1 if request_kind == "final_page_inventory" else 0)
    assert future_now is not None
    assert inventory_calls == advance_on_call
    assert "raw_json" not in response.text
    assert (fixture.receipt.detail_expires_at, fixture.receipt.streams_expires_at) == deadlines
    assert {row.id: row.source_expires_at for row in db.query(WorkoutStreamManifest).all()} == manifest_deadlines


@pytest.mark.parametrize(
    "kind", ["inactive", "epoch", "receipt_activity", "receipt_connection", "receipt_status", "deadline"]
)
def test_strava_connection_receipt_and_retention_revalidated_after_inventory(
    strava_evidence: StravaEvidenceFixture, db: Session, kind: str
) -> None:
    fixture = strava_evidence
    before = _snapshot(fixture.evidence, fixture.record)
    if kind == "inactive":
        fixture.connection.status = ConnectionStatus.REVOKED
    elif kind == "epoch":
        fixture.connection.authorization_version += 1
    elif kind == "receipt_activity":
        fixture.receipt.provider_activity_id = "synthetic-different-activity"
    elif kind == "receipt_connection":
        replacement = UserConnectionFactory(
            provider=ProviderName.STRAVA.value,
            status=ConnectionStatus.ACTIVE,
        )
        fixture.receipt.user_connection_id = replacement.id
    elif kind == "receipt_status":
        fixture.receipt.status = "failed"
    else:
        # Valid DB retention windows, already elapsed; never extend freshness.
        fetched = datetime.now(timezone.utc) - timedelta(days=8)
        expiry = fetched + timedelta(days=7)
        fixture.receipt.streams_fetched_at = fetched
        fixture.receipt.streams_expires_at = expiry
        for manifest in db.query(WorkoutStreamManifest).all():
            manifest.source_fetched_at = fetched
            manifest.source_expires_at = expiry
    db.flush()
    assert _snapshot(fixture.evidence, fixture.record)["manifests"] == []
    _assert_refusal(fixture.evidence.page(fixture.record.id, before), 404, "no_owned_detail")


def test_strava_carry_forward_keeps_original_component_generation_and_deadline(
    strava_evidence: StravaEvidenceFixture, db: Session
) -> None:
    fixture = strava_evidence
    before = _snapshot(fixture.evidence, fixture.record)
    now = datetime.now(timezone.utc)
    repository = WorkoutDetailGenerationRepository()
    repository.lock_event_record(db, fixture.record.id)
    published = publish_strava_refresh_generation(
        db,
        repository,
        fixture.record,
        user_id=fixture.receipt.user_id,
        refresh_id="synthetic-strava-detail-only-002",
        connection_revision=fixture.receipt.connection_revision,
        detail_content_hash="b" * 64,
        streams_payload=None,
        streams_fetched_at=None,
        streams_expires_at=None,
        streams_replaced=False,
        now=now,
    )
    after = _snapshot(fixture.evidence, fixture.record)
    assert after["generation"]["generation_id"] == str(published.id)
    assert after["generation"] != before["generation"]
    for old, carried in zip(before["manifests"], after["manifests"], strict=True):
        assert carried["component_generation_id"] == old["component_generation_id"]
        assert carried["component_generation_id"] != str(published.id)
        assert carried["source_refresh_id"] == old["source_refresh_id"]
        assert carried["source_fetched_at"] == old["source_fetched_at"]
        assert carried["source_expires_at"] == old["source_expires_at"]
        assert carried["received_at"] == old["received_at"]
        assert carried["chunks"] == old["chunks"]
    assert fixture.evidence.page(fixture.record.id, after).status_code == 200
    _assert_refusal(fixture.evidence.page(fixture.record.id, before), 409, "evidence_generation_changed")


def test_native_resolver_loads_only_current_receipt_metadata_and_refuses_payload_attributes(
    strava_evidence: StravaEvidenceFixture, db: Session
) -> None:
    fixture = strava_evidence
    owner_id = fixture.receipt.user_id
    event_id = fixture.record.id
    referenced_id = fixture.receipt.id
    refresh_id = fixture.receipt.idempotency_key
    fetched = fixture.receipt.streams_fetched_at
    expiry = fixture.receipt.streams_expires_at
    component_id = fixture.receipt.streams_generation_id
    historical_ids: set[UUID] = set()
    # More history than the resolver's cap must not make a small current
    # generation unreadable or cause historical component JSON to be fetched.
    for index in range(NATIVE_STREAM_MANIFEST_CAP + 8):
        historical_id = uuid4()
        historical_ids.add(historical_id)
        db.add(
            StravaActivityRefresh(
                id=historical_id,
                user_id=owner_id,
                event_record_id=event_id,
                user_connection_id=fixture.connection.id,
                provider_activity_id=fixture.receipt.provider_activity_id,
                idempotency_key=f"synthetic-unreferenced-history-{index:03d}",
                connection_revision=fixture.receipt.connection_revision,
                status="succeeded",
                requested_at=fetched,
                completed_at=fetched,
                attempt_count=1,
                detail_status="ready",
                detail_fetched_at=fetched,
                detail_expires_at=expiry,
                detail_generation_id=component_id,
                detail_content_hash="c" * 64,
                detail_payload={"synthetic_only": True, "historical_index": index},
                streams_status="ready",
                streams_fetched_at=fetched,
                streams_expires_at=expiry,
                streams_generation_id=component_id,
                streams_content_hash="d" * 64,
                streams_payload={"synthetic_only": True, "historical_index": index},
            )
        )
    db.flush()
    db.expunge_all()
    receipt_selects: list[str] = []
    metadata_selects: list[str] = []
    full_payload_projections: list[str] = []

    def capture_receipt_projection(execute_state: Any) -> None:
        if execute_state.is_select:
            sql = str(execute_state.statement)
            if "FROM strava_activity_refresh" in sql:
                receipt_selects.append(sql)
                if any(
                    column.get("expr") is StravaActivityRefresh
                    for column in execute_state.statement.column_descriptions
                ):
                    metadata_selects.append(sql)
                    # An entity select lists every mapped column in
                    # ``selected_columns`` even when loader options defer them;
                    # the compiled SELECT is what reaches the database.
                    if "detail_payload" in sql or "streams_payload" in sql:
                        full_payload_projections.append(sql)
                    return
                for column in execute_state.statement.selected_columns:
                    if getattr(getattr(column, "table", None), "name", None) == "strava_activity_refresh" and getattr(
                        column, "key", None
                    ) in {"detail_payload", "streams_payload"}:
                        full_payload_projections.append(sql)

    event.listen(db, "do_orm_execute", capture_receipt_projection)
    try:
        resolved = analytics_service.owned_detail_read_service.resolve(db, owner_id, event_id, native_streams_only=True)
        assert resolved is not None
        assert resolved.strava_detail_receipt is None
        assert [row.id for row in resolved.strava_refreshes] == [referenced_id]
        assert resolved.refresh_for(refresh_id) is resolved.strava_refreshes[0]
        loaded_receipts = {row.id for row in db.identity_map.values() if isinstance(row, StravaActivityRefresh)}
        assert loaded_receipts == {referenced_id}
        assert not loaded_receipts.intersection(historical_ids)
        receipt = resolved.strava_refreshes[0]
        assert {"detail_payload", "streams_payload"} <= inspect(receipt).unloaded
        assert len(metadata_selects) == 1
        assert full_payload_projections == []
        # Two raw detail clock scalars may be read with JSON operators; the
        # historical/provider JSON object itself must never be selected.
        assert any("detail_payload" in sql for sql in receipt_selects)
        queries_before_refusal = len(receipt_selects)
        for column in ("detail_payload", "streams_payload"):
            with pytest.raises(InvalidRequestError, match="raiseload"):
                getattr(receipt, column)
        # Refusal must not issue a lazy provider-payload SELECT.
        assert len(receipt_selects) == queries_before_refusal
        response = fixture.evidence.manifest(event_id)
        assert response.status_code == 200
        assert len(response.json()["manifests"]) == 2
        assert full_payload_projections == []
    finally:
        event.remove(db, "do_orm_execute", capture_receipt_projection)


def test_native_reference_overflow_refuses_before_loading_receipts_or_chunk_inventory(
    strava_evidence: StravaEvidenceFixture, db: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture = strava_evidence
    owner_id = fixture.receipt.user_id
    event_id = fixture.record.id
    before = _snapshot(fixture.evidence, fixture.record)
    # The existing two manifests share one receipt. These distinct references
    # make 65 unique current references without creating historical JSON rows.
    for index in range(NATIVE_STREAM_MANIFEST_CAP):
        db.add(
            WorkoutStreamManifest(
                id=uuid4(),
                generation_id=fixture.receipt.streams_generation_id,
                metric="heart_rate",
                source_key=f"strava:synthetic-overflow-{index:03d}",
                canonical_unit="count/min",
                source_type_identifier="org.strava.stream.heartrate",
                axis="point",
                availability="available",
                sample_count=0,
                provenance={"association": "exact_workout", "provider": "strava", "source_name": "Strava"},
                source_provider="strava",
                source_fetched_at=fixture.receipt.streams_fetched_at,
                source_expires_at=fixture.receipt.streams_expires_at,
                source_refresh_id=f"synthetic-overflow-reference-{index:03d}",
                source_connection_revision=fixture.receipt.connection_revision,
                content_hash="e" * 64,
                schema_version=1,
                received_at=fixture.receipt.streams_fetched_at,
            )
        )
    db.flush()

    def refuse_inventory(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("overflow must refuse before stream/chunk inventory loading")

    repository = analytics_service.workout_analytics_evidence_service.repository
    monkeypatch.setattr(repository, "manifests", refuse_inventory)
    receipt_selects: list[str] = []

    def capture_receipt_select(execute_state: Any) -> None:
        if execute_state.is_select and "FROM strava_activity_refresh" in str(execute_state.statement):
            receipt_selects.append(str(execute_state.statement))

    event.listen(db, "do_orm_execute", capture_receipt_select)
    try:
        with pytest.raises(NativeStreamResolutionLimitError):
            analytics_service.owned_detail_read_service.resolve(db, owner_id, event_id, native_streams_only=True)
        _assert_refusal(fixture.evidence.manifest(event_id), 409, "evidence_integrity_failed")
        _assert_refusal(fixture.evidence.page(event_id, before), 409, "evidence_integrity_failed")
        assert receipt_selects == []
    finally:
        event.remove(db, "do_orm_execute", capture_receipt_select)


@pytest.mark.parametrize("kind", ["absent", "shifted_start", "naive_start", "bool_elapsed"])
def test_historical_stream_receipt_without_exact_raw_clock_proof_is_not_native_evidence(
    strava_evidence: StravaEvidenceFixture, db: Session, kind: str
) -> None:
    fixture = strava_evidence
    before = _snapshot(fixture.evidence, fixture.record)
    if kind == "absent":
        fixture.receipt.detail_status = "failed"
        fixture.receipt.detail_payload = None
    else:
        # Native resolution intentionally makes the full detail body raiseload;
        # construct the synthetic mutation from its owned clock metadata.
        payload = {
            "start_date": fixture.record.start_datetime.isoformat(),
            "elapsed_time": int((fixture.record.end_datetime - fixture.record.start_datetime).total_seconds()),
        }
        if kind == "shifted_start":
            payload["start_date"] = (fixture.record.start_datetime + timedelta(microseconds=1)).isoformat()
        elif kind == "naive_start":
            payload["start_date"] = fixture.record.start_datetime.replace(tzinfo=None).isoformat()
        else:
            payload["elapsed_time"] = True
        fixture.receipt.detail_payload = payload
        fixture.receipt.detail_content_hash = payload_hash(payload)
    db.flush()
    after = _snapshot(fixture.evidence, fixture.record)
    assert after["generation"] == before["generation"]
    assert after["manifests"] == []
    _assert_refusal(fixture.evidence.page(fixture.record.id, before), 404, "no_owned_detail")


def test_later_clock_change_barrier_blocks_old_copies_until_new_stream_clock_proof_is_accepted(
    strava_evidence: StravaEvidenceFixture, db: Session
) -> None:
    fixture = strava_evidence
    before = _snapshot(fixture.evidence, fixture.record)
    original_start, original_end = fixture.record.start_datetime, fixture.record.end_datetime
    original_component = fixture.receipt.streams_generation_id
    barrier_at = datetime.now(timezone.utc)
    barrier = StravaActivityRefresh(
        id=uuid4(),
        user_id=fixture.receipt.user_id,
        event_record_id=fixture.record.id,
        user_connection_id=fixture.connection.id,
        provider_activity_id=fixture.record.external_id,
        idempotency_key="synthetic-clock-change-barrier",
        connection_revision=fixture.receipt.connection_revision,
        status="failed",
        requested_at=barrier_at,
        completed_at=barrier_at,
        attempt_count=1,
        reason_code="source_clock_changed",
        detail_status="failed",
        streams_status="unavailable",
    )
    db.add(barrier)
    db.flush()
    assert _snapshot(fixture.evidence, fixture.record)["manifests"] == []
    _assert_refusal(fixture.evidence.page(fixture.record.id, before), 404, "no_owned_detail")

    repository = WorkoutDetailGenerationRepository()
    repository.lock_event_record(db, fixture.record.id)
    now = datetime.now(timezone.utc)
    detail = {"start_date": original_start.isoformat(), "elapsed_time": 3600}
    # A fresh detail-only publication copies the old stream receipt untouched;
    # that receipt must remain behind the barrier despite the newer generation.
    copied = publish_strava_refresh_generation(
        db,
        repository,
        fixture.record,
        user_id=fixture.receipt.user_id,
        refresh_id="synthetic-new-detail-old-streams",
        connection_revision=fixture.receipt.connection_revision,
        detail_content_hash=payload_hash(detail),
        streams_payload=None,
        streams_fetched_at=None,
        streams_expires_at=None,
        streams_replaced=False,
        now=now,
    )
    db.add(
        StravaActivityRefresh(
            id=uuid4(),
            user_id=fixture.receipt.user_id,
            event_record_id=fixture.record.id,
            user_connection_id=fixture.connection.id,
            provider_activity_id=fixture.record.external_id,
            idempotency_key="synthetic-new-detail-old-streams",
            connection_revision=fixture.receipt.connection_revision,
            status="partial",
            requested_at=now,
            completed_at=now,
            attempt_count=1,
            detail_status="ready",
            detail_fetched_at=now,
            detail_expires_at=now + timedelta(days=7),
            detail_generation_id=copied.id,
            detail_content_hash=payload_hash(detail),
            detail_payload=detail,
            streams_status="failed",
        )
    )
    db.flush()
    copied_snapshot = _snapshot(fixture.evidence, fixture.record)
    assert copied_snapshot["generation"]["generation_id"] == str(copied.id)
    assert copied_snapshot["manifests"] == []
    copied_manifests = db.query(WorkoutStreamManifest).filter_by(generation_id=copied.id).all()
    assert {row.source_refresh_id for row in copied_manifests} == {fixture.receipt.idempotency_key}

    now = datetime.now(timezone.utc)
    expiry = now + timedelta(days=7)
    streams = {"time": {"data": [0, 1.25]}, "heartrate": {"data": [144, 145]}}
    new_key = "synthetic-accepted-clock-after-barrier"
    repository.lock_event_record(db, fixture.record.id)
    accepted = publish_strava_refresh_generation(
        db,
        repository,
        fixture.record,
        user_id=fixture.receipt.user_id,
        refresh_id=new_key,
        connection_revision=fixture.receipt.connection_revision,
        detail_content_hash=payload_hash(detail),
        streams_payload=streams,
        streams_fetched_at=now,
        streams_expires_at=expiry,
        streams_replaced=True,
        now=now,
    )
    db.add(
        StravaActivityRefresh(
            id=uuid4(),
            user_id=fixture.receipt.user_id,
            event_record_id=fixture.record.id,
            user_connection_id=fixture.connection.id,
            provider_activity_id=fixture.record.external_id,
            idempotency_key=new_key,
            connection_revision=fixture.receipt.connection_revision,
            status="succeeded",
            requested_at=now,
            completed_at=now,
            attempt_count=1,
            detail_status="ready",
            detail_fetched_at=now,
            detail_expires_at=expiry,
            detail_generation_id=accepted.id,
            detail_content_hash=payload_hash(detail),
            detail_payload=detail,
            streams_status="ready",
            streams_fetched_at=now,
            streams_expires_at=expiry,
            streams_generation_id=accepted.id,
            streams_content_hash=payload_hash(streams),
            streams_payload=streams,
        )
    )
    db.flush()
    after = _snapshot(fixture.evidence, fixture.record)
    assert len(after["manifests"]) == 1
    assert after["manifests"][0]["source_refresh_id"] == new_key
    assert after["manifests"][0]["component_generation_id"] == str(accepted.id)
    assert after["manifests"][0]["component_generation_id"] != str(original_component)
    assert fixture.evidence.page(fixture.record.id, after).status_code == 200
    _assert_refusal(fixture.evidence.page(fixture.record.id, before), 409, "evidence_generation_changed")
    assert fixture.record.start_datetime == original_start
    assert fixture.record.end_datetime == original_end
