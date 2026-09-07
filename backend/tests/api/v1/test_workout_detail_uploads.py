"""Staging, transport and validation for the workout-owned detail upload API."""

import gzip
import hashlib
import json
from collections.abc import Generator
from unittest.mock import patch

import pytest
from sqlalchemy.orm import Session
from starlette.testclient import TestClient

from app.config import settings
from app.models import User, WorkoutDetailGeneration, WorkoutDetailStagedChunk, WorkoutStreamChunk
from app.schemas.workout_owned_detail import MAX_COMPRESSED_CHUNK_BYTES
from app.services.sdk_token_service import create_sdk_user_token
from tests.api.v1.workout_detail_builders import (
    StagedChunk,
    UploadApi,
    activity_entry,
    build_upload,
    event_entry,
    events_family,
    heart_rate_chunk,
    heart_rate_family,
    route_chunk,
    route_family,
)
from tests.factories import UserFactory

HEX = "a" * 64


@pytest.fixture(autouse=True)
def enable_ingest() -> Generator[None, None, None]:
    with patch.object(settings, "workout_owned_detail_ingest_enabled", True):
        yield


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


@pytest.fixture
def api(client: TestClient, api_v1_prefix: str, user: User) -> UploadApi:
    return UploadApi(client, api_v1_prefix, user.id, create_sdk_user_token("app_test", str(user.id)))


def _hr(chunk_index: int = 0) -> list:
    return [heart_rate_chunk(chunk_index, [(0, 131.0, 0), (1_000_000, 132.0, 1)])]


def _route(chunk_index: int = 0) -> list:
    return [route_chunk(chunk_index, 0, [(0, 37.331, -122.031), (1_000_000, 37.332, -122.030)])]


def _restage(api: UploadApi, upload_id: str, chunk: StagedChunk, payload: dict | bytes) -> None:
    """Send a hand-built body in place of the builder's, with matching headers."""
    raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
    api.put_chunk(
        upload_id,
        chunk,
        body=gzip.compress(raw),
        checksum=hashlib.sha256(raw).hexdigest(),
        uncompressed_bytes=len(raw),
    )


class TestHappyPath:
    def test_manifest_chunks_complete_publishes_every_family(self, api: UploadApi, db: Session) -> None:
        upload = build_upload(
            heart_rate_chunks=_hr(),
            route_chunks=_route(),
            events=[event_entry(0, "lap", 0, 600_000_000), event_entry(1, "marker", 900_000_000)],
            activities=[activity_entry(0, "running", 0, 1_800_000_000)],
        )

        staged = api.put_manifest("upload-happy-0001", upload.manifest)
        assert staged.status_code == 200
        assert staged.json()["state"] == "staging"
        assert sorted(m["family"] for m in staged.json()["missing_chunks"]) == ["heart_rate", "route"]

        for chunk in upload.chunks:
            assert api.put_chunk("upload-happy-0001", chunk).json() == {"received": True, "state": "staging"}

        result = api.complete("upload-happy-0001")
        assert result.status_code == 200
        assert result.json() == {"state": "published", "generation_number": 1, "failure_reason": None}

        generation = db.query(WorkoutDetailGeneration).one()
        assert generation.is_published is True
        assert generation.published_at is not None

    def test_published_chunk_payload_round_trips(self, api: UploadApi, db: Session) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        assert api.publish("upload-roundtrip-01", upload).json()["state"] == "published"

        stored = db.query(WorkoutStreamChunk).one()
        decoded = json.loads(gzip.decompress(stored.payload))
        assert decoded["value"] == [131.0, 132.0]
        assert decoded["elapsed_us"] == [0, 1_000_000]
        assert stored.checksum == upload.chunks[0].checksum
        assert stored.point_count == 2

    def test_staged_chunks_are_purged_after_publication(self, api: UploadApi, db: Session) -> None:
        assert api.publish("upload-purge-0001", build_upload(heart_rate_chunks=_hr())).status_code == 200
        assert db.query(WorkoutDetailStagedChunk).count() == 0


class TestManifestIdempotency:
    def test_identical_manifest_reput_is_idempotent(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        first = api.put_manifest("upload-idem-0001", upload.manifest)
        second = api.put_manifest("upload-idem-0001", upload.manifest)

        assert first.status_code == second.status_code == 200
        assert second.json()["state"] == "staging"
        assert second.json()["missing_chunks"] == first.json()["missing_chunks"]

    def test_conflicting_manifest_content_is_rejected(self, api: UploadApi) -> None:
        api.put_manifest("upload-conflict-01", build_upload(heart_rate_chunks=_hr()).manifest)
        other = build_upload(heart_rate_chunks=[heart_rate_chunk(0, [(0, 140.0, 0)])])

        assert api.put_manifest("upload-conflict-01", other.manifest).status_code == 409

    def test_reput_after_publication_reports_the_generation(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.publish("upload-reput-0001", upload)

        again = api.put_manifest("upload-reput-0001", upload.manifest)
        assert again.json()["state"] == "published"
        assert again.json()["generation_number"] == 1


class TestChunkStaging:
    def test_replaying_an_identical_chunk_is_a_no_op(self, api: UploadApi, db: Session) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-replay-001", upload.manifest)

        assert api.put_chunk("upload-replay-001", upload.chunks[0]).status_code == 200
        assert api.put_chunk("upload-replay-001", upload.chunks[0]).status_code == 200
        assert db.query(WorkoutDetailStagedChunk).count() == 1

    def test_same_index_with_different_content_conflicts(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-cconf-0001", upload.manifest)
        api.put_chunk("upload-cconf-0001", upload.chunks[0])

        rival = heart_rate_chunk(0, [(0, 99.0, 0)])
        assert api.put_chunk("upload-cconf-0001", rival).status_code == 409

    def test_chunks_may_arrive_out_of_order(self, api: UploadApi) -> None:
        chunks = [
            heart_rate_chunk(0, [(0, 131.0, 0), (1_000_000, 132.0, 1)]),
            heart_rate_chunk(1, [(2_000_000, 133.0, 2), (3_000_000, 134.0, 3)]),
            heart_rate_chunk(2, [(4_000_000, 135.0, 4)]),
        ]
        upload = build_upload(heart_rate_chunks=chunks)
        api.put_manifest("upload-order-0001", upload.manifest)

        for chunk in (chunks[2], chunks[0], chunks[1]):
            assert api.put_chunk("upload-order-0001", chunk).status_code == 200

        assert api.complete("upload-order-0001").json()["state"] == "published"

    def test_chunk_index_beyond_declared_count_is_rejected(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-range-0001", upload.manifest)

        assert api.put_chunk("upload-range-0001", heart_rate_chunk(7, [(0, 131.0, 0)])).status_code == 422

    def test_route_chunk_requires_a_declared_part(self, api: UploadApi) -> None:
        upload = build_upload(route_chunks=_route())
        api.put_manifest("upload-part-0001", upload.manifest)

        stray = route_chunk(0, 3, [(0, 37.33, -122.03)])
        assert api.put_chunk("upload-part-0001", stray).status_code == 422


class TestTransportRejections:
    def test_corrupt_checksum_is_rejected(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-cksum-0001", upload.manifest)

        response = api.put_chunk("upload-cksum-0001", upload.chunks[0], checksum=HEX)
        assert response.status_code == 422
        assert response.json()["detail"] == "chunk_checksum_mismatch"

    def test_declared_byte_count_must_match_the_body(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-bytes-0001", upload.manifest)

        response = api.put_chunk("upload-bytes-0001", upload.chunks[0], uncompressed_bytes=5)
        assert response.status_code == 422
        assert response.json()["detail"] == "byte_count_mismatch"

    def test_decompression_bomb_is_rejected(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-bomb-0001", upload.manifest)

        raw = b"0" * (32 * 1024 * 1024)
        bomb = gzip.compress(raw)
        assert len(raw) / len(bomb) > 100, "fixture must actually be a bomb"

        response = api.put_chunk(
            "upload-bomb-0001",
            upload.chunks[0],
            body=bomb,
            checksum=hashlib.sha256(raw).hexdigest(),
            uncompressed_bytes=len(raw),
        )
        assert response.status_code == 422
        assert response.json()["detail"] == "decompression_limit_exceeded"

    def test_oversized_request_is_rejected_before_it_is_read(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-huge-0001", upload.manifest)

        response = api.put_chunk("upload-huge-0001", upload.chunks[0], body=b"\0" * (MAX_COMPRESSED_CHUNK_BYTES + 1))
        assert response.status_code == 413

    def test_non_gzip_encoding_is_refused(self, api: UploadApi, client: TestClient) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-plain-0001", upload.manifest)

        response = client.put(
            f"{api.base}/uploads/upload-plain-0001/chunks/heart_rate/0",
            content=upload.chunks[0].body,
            headers={
                **api.headers,
                "Content-Encoding": "identity",
                "X-Chunk-Checksum": upload.chunks[0].checksum,
                "X-Uncompressed-Bytes": str(upload.chunks[0].uncompressed_bytes),
            },
        )
        assert response.status_code == 415


class TestPayloadValidation:
    """Impossible values are rejected with typed reasons - never clamped."""

    def test_latitude_out_of_bounds_is_rejected(self, api: UploadApi) -> None:
        upload = build_upload(route_chunks=_route())
        api.put_manifest("upload-lat-0001", upload.manifest)
        _restage(
            api,
            "upload-lat-0001",
            upload.chunks[0],
            {"schema_version": 1, "part_index": 0, "elapsed_us": [0, 1], "lat": [91.0, 37.3], "lng": [-122.0, -122.0]},
        )

        result = api.complete("upload-lat-0001").json()
        assert result["state"] == "failed"
        assert result["failure_reason"] == "value_out_of_range"

    def test_non_finite_value_is_rejected(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-nan-0001", upload.manifest)
        _restage(
            api,
            "upload-nan-0001",
            upload.chunks[0],
            b'{"schema_version":1,"metric":"heart_rate","elapsed_us":[0,1],"value":[NaN,2.0],"ordinal":[0,1]}',
        )

        result = api.complete("upload-nan-0001").json()
        assert result["state"] == "failed"
        assert result["failure_reason"] in {"value_out_of_range", "invalid_chunk_payload"}

    def test_non_monotonic_ordering_is_rejected(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-mono-0001", upload.manifest)
        _restage(
            api,
            "upload-mono-0001",
            upload.chunks[0],
            {
                "schema_version": 1,
                "metric": "heart_rate",
                "elapsed_us": [5_000_000, 1_000_000],
                "value": [131.0, 132.0],
                "ordinal": [0, 1],
            },
        )

        result = api.complete("upload-mono-0001").json()
        assert result["state"] == "failed"
        assert result["failure_reason"] == "non_monotonic_ordering"

    def test_offsets_outside_the_workout_are_rejected(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        api.put_manifest("upload-bounds-001", upload.manifest)
        _restage(
            api,
            "upload-bounds-001",
            upload.chunks[0],
            {
                "schema_version": 1,
                "metric": "heart_rate",
                "elapsed_us": [0, 99_000_000_000],
                "value": [131.0, 132.0],
                "ordinal": [0, 1],
            },
        )

        assert api.complete("upload-bounds-001").json()["failure_reason"] == "boundary_out_of_range"

    def test_tampered_family_hash_is_rejected(self, api: UploadApi) -> None:
        """The declared family hash is genuinely recomputed, not trusted."""
        upload = build_upload(heart_rate_chunks=_hr())
        upload.manifest["families"]["heart_rate"]["content_hash"] = HEX
        api.put_manifest("upload-fhash-0001", upload.manifest)
        api.put_chunk("upload-fhash-0001", upload.chunks[0])

        assert api.complete("upload-fhash-0001").json()["failure_reason"] == "family_hash_mismatch"

    def test_tampered_point_count_is_rejected(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        upload.manifest["families"]["heart_rate"]["point_count"] = 99
        api.put_manifest("upload-pcount-001", upload.manifest)
        api.put_chunk("upload-pcount-001", upload.chunks[0])

        assert api.complete("upload-pcount-001").json()["failure_reason"] == "point_count_mismatch"

    def test_overlapping_laps_are_refused_at_the_manifest(self, api: UploadApi) -> None:
        manifest = build_upload(events=[]).manifest
        manifest["families"]["events"] = events_family(
            [event_entry(0, "lap", 0, 600_000_000), event_entry(1, "lap", 300_000_000, 900_000_000)]
        )
        assert api.put_manifest("upload-laps-0001", manifest).status_code == 400

    def test_overlapping_segments_are_allowed(self, api: UploadApi) -> None:
        manifest = build_upload(events=[]).manifest
        manifest["families"]["events"] = events_family(
            [event_entry(0, "segment", 0, 600_000_000), event_entry(1, "segment", 300_000_000, 900_000_000)]
        )
        assert api.put_manifest("upload-segs-0001", manifest).status_code == 200

    def test_unrecognized_unit_is_refused(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        upload.manifest["families"]["heart_rate"]["unit"] = "bpm"
        assert api.put_manifest("upload-unit-0001", upload.manifest).status_code == 400

    def test_unknown_manifest_field_is_refused(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        upload.manifest["surprise"] = True
        assert api.put_manifest("upload-extra-0001", upload.manifest).status_code == 400


class TestMissingChunkRecovery:
    def test_incomplete_completion_fails_then_recovers(self, api: UploadApi, db: Session) -> None:
        chunks = [
            heart_rate_chunk(0, [(0, 131.0, 0), (1_000_000, 132.0, 1)]),
            heart_rate_chunk(1, [(2_000_000, 133.0, 2)]),
        ]
        upload = build_upload(heart_rate_chunks=chunks)
        api.put_manifest("upload-missing-01", upload.manifest)
        api.put_chunk("upload-missing-01", chunks[0])

        failed = api.complete("upload-missing-01").json()
        assert failed["state"] == "failed"
        assert failed["failure_reason"] == "missing_chunks"

        state = api.state("upload-missing-01").json()
        assert state["state"] == "failed"
        assert state["missing_chunks"] == [{"family": "heart_rate", "chunk_index": 1}]

        assert api.put_chunk("upload-missing-01", chunks[1]).status_code == 200
        assert api.complete("upload-missing-01").json()["state"] == "published"
        assert db.query(WorkoutDetailGeneration).count() == 1

    def test_terminal_failure_is_not_resumable(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        upload.manifest["families"]["heart_rate"]["content_hash"] = HEX
        api.put_manifest("upload-terminal-1", upload.manifest)
        api.put_chunk("upload-terminal-1", upload.chunks[0])

        assert api.complete("upload-terminal-1").json()["failure_reason"] == "family_hash_mismatch"
        assert api.complete("upload-terminal-1").json()["failure_reason"] == "family_hash_mismatch"


class TestAvailabilityStates:
    def test_unreadable_family_declares_no_chunks(self, api: UploadApi) -> None:
        manifest = build_upload(heart_rate_chunks=_hr()).manifest
        manifest["families"]["route"] = {
            **route_family(_route()),
            "availability": "not_available_or_not_authorized",
            "chunk_count": 0,
            "point_count": 0,
            "uncompressed_bytes": 0,
            "parts": [],
        }
        staged = api.put_manifest("upload-unavail-01", manifest)
        assert staged.status_code == 200
        assert [m["family"] for m in staged.json()["missing_chunks"]] == ["heart_rate"]

    def test_unreadable_family_cannot_carry_chunks(self, api: UploadApi) -> None:
        manifest = build_upload(heart_rate_chunks=_hr()).manifest
        manifest["families"]["heart_rate"] = {
            **heart_rate_family(_hr()),
            "availability": "pending_enrichment",
        }
        assert api.put_manifest("upload-badavail-1", manifest).status_code == 400


class TestFlagAndAuth:
    def test_every_route_is_absent_while_ingest_is_disabled(self, api: UploadApi) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        tombstone = {"schema_version": 1, "identity": {}, "deleted_at": "2026-08-16T13:00:00Z"}

        with patch.object(settings, "workout_owned_detail_ingest_enabled", False):
            assert api.put_manifest("upload-flag-0001", upload.manifest).status_code == 404
            assert api.put_chunk("upload-flag-0001", upload.chunks[0]).status_code == 404
            assert api.complete("upload-flag-0001").status_code == 404
            assert api.state("upload-flag-0001").status_code == 404
            assert api.tombstone(tombstone).status_code == 404

    def test_missing_auth_is_rejected(self, client: TestClient, api_v1_prefix: str, user: User) -> None:
        response = client.get(f"{api_v1_prefix}/sdk/users/{user.id}/workout-details/uploads/nope-0001")
        assert response.status_code == 401
