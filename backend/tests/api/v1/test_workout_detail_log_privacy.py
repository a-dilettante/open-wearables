"""Nothing a device uploaded may reappear in a log line.

Brief section 14 makes this an acceptance gate rather than a nicety: precise
location and physiological points are the most sensitive data this system holds,
and a log is the easiest place to leak them - it is written by hand, it escapes
to third-party aggregators, and a wrong field fails nothing unless a test looks.

So this drives the whole surface - manifest, chunks, completion, a validation
failure, every replay path, all four reads and a tombstone - captures everything
written to stdout, and asserts that none of the values the device sent appear
anywhere in it.

The probe values are deliberately distinctive. Coordinates carry seven decimal
places and the heart-rate samples are fractional, so a substring search cannot
coincidentally match a byte count, a duration, a chunk index or a point total.

One documented exception: the platform-wide ``http_request`` access log records
the request path, which contains the OW user id on every route in the service.
That is pre-existing middleware behaviour and out of scope here, so only the
user-id assertion skips those lines. Coordinates, sample values, HealthKit
identifiers and source names are asserted against every line without exception.
"""

from collections.abc import Generator
from typing import Any
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.config import settings
from app.models import User
from app.services.sdk_token_service import create_sdk_user_token
from tests.api.v1.workout_detail_builders import (
    WORKOUT_END,
    UploadApi,
    activity_entry,
    build_upload,
    event_entry,
    heart_rate_chunk,
    identity,
    route_chunk,
)
from tests.factories import ApiKeyFactory, UserFactory
from tests.utils import api_key_headers

WORKOUT_UUID = "00000000-0000-4000-8000-0000000abcde"
SYNC_IDENTIFIER = "privacy-probe-sync-identifier"
SOURCE_NAME = "Privacy Probe Watch"
BUNDLE_ID = "com.example.privacyprobe"
UPLOAD_ID = "privacy-probe-upload-01"

# Seven decimal places, and fractional heart rates: no byte count, duration,
# chunk index or point total can coincidentally contain these substrings.
TRACK = [
    (0, 37.3317891, -122.0312457),
    (1_000_000, 37.3318902, -122.0311346),
    (2_000_000, 37.3319013, -122.0310235),
]
HEART_RATE = [(0, 137.25, 0), (1_000_000, 142.75, 1)]
# Staged only by the deliberately-incomplete upload, so these also cover the
# failure path's logging.
UNSTAGED_HEART_RATE = [(2_000_000, 151.25, 2), (3_000_000, 155.75, 3)]

# Every value the device sent that must never be echoed back into a log.
FORBIDDEN_VALUES = (
    *(repr(lat) for _, lat, _ in TRACK),
    *(repr(lng) for _, _, lng in TRACK),
    *(repr(value) for _, value, _ in (*HEART_RATE, *UNSTAGED_HEART_RATE)),
    WORKOUT_UUID,
    SYNC_IDENTIFIER,
    SOURCE_NAME,
    BUNDLE_ID,
)


@pytest.fixture(autouse=True)
def enable_flags() -> Generator[None, None, None]:
    with (
        patch.object(settings, "workout_owned_detail_ingest_enabled", True),
        patch.object(settings, "workout_owned_detail_read_enabled", True),
    ):
        yield


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


@pytest.fixture
def uploads(client: TestClient, api_v1_prefix: str, user: User) -> UploadApi:
    return UploadApi(client, api_v1_prefix, user.id, create_sdk_user_token("app_test", str(user.id)))


def _probe_identity(workout_uuid: str = WORKOUT_UUID) -> dict[str, Any]:
    """The shared identity envelope, with probe-distinctive source fields."""
    block = identity(workout_uuid=workout_uuid, sync_identifier=SYNC_IDENTIFIER, sync_version=2)
    block["source_name"] = SOURCE_NAME
    block["source_bundle_id"] = BUNDLE_ID
    return block


def _exercise_every_path(
    client: TestClient,
    db: Session,
    api_v1_prefix: str,
    uploads: UploadApi,
    user: User,
) -> None:
    """Publish, replay, fail, read and tombstone - one of every logging path."""
    upload = build_upload(
        identity_block=_probe_identity(),
        heart_rate_chunks=[heart_rate_chunk(0, HEART_RATE)],
        route_chunks=[route_chunk(0, 0, TRACK)],
        events=[event_entry(0, "lap", 0, 600_000_000)],
        activities=[activity_entry(0, "running", 0, 600_000_000)],
    )
    assert uploads.publish(UPLOAD_ID, upload).json()["state"] == "published"

    # Idempotent paths: manifest replay, chunk replay, completion replay.
    uploads.put_manifest(UPLOAD_ID, upload.manifest)
    uploads.put_chunk(UPLOAD_ID, upload.chunks[0])
    uploads.complete(UPLOAD_ID)
    uploads.state(UPLOAD_ID)

    # A completion-time failure, so the failure logger runs with a real reason
    # code. The manifest declares two chunks and only one is staged, which is
    # invisible until completion - a manifest-level error would be rejected at
    # PUT time and never reach that logger.
    incomplete = build_upload(
        identity_block=_probe_identity(workout_uuid="00000000-0000-4000-8000-0000000fedcb"),
        heart_rate_chunks=[heart_rate_chunk(0, HEART_RATE), heart_rate_chunk(1, UNSTAGED_HEART_RATE)],
    )
    assert uploads.put_manifest("privacy-probe-broken-1", incomplete.manifest).status_code == 200
    assert uploads.put_chunk("privacy-probe-broken-1", incomplete.chunks[0]).status_code == 200
    failure = uploads.complete("privacy-probe-broken-1").json()
    assert failure["state"] == "failed"
    assert failure["failure_reason"] == "missing_chunks"

    event_record_id = db.execute(
        text("SELECT event_record_id FROM workout_detail_generation WHERE is_published")
    ).scalar_one()

    headers = api_key_headers(ApiKeyFactory().id)
    base = f"{api_v1_prefix}/users/{user.id}/events/workouts/{event_record_id}"
    for suffix, params in (
        ("detail", {}),
        ("streams", {"metrics": "heart_rate", "max_points": 4}),
        ("route", {"max_points": 2}),
        ("structure", {}),
    ):
        assert client.get(f"{base}/{suffix}", headers=headers, params=params).status_code == 200

    # TombstoneIdentity is deliberately narrower than the upload envelope: a
    # deletion needs only enough to name the workout, never its contents.
    tombstone = uploads.tombstone(
        {
            "schema_version": 1,
            "identity": {
                "provider": "apple",
                "healthkit_workout_uuid": WORKOUT_UUID,
                "source_bundle_id": BUNDLE_ID,
                "healthkit_sync_identifier": SYNC_IDENTIFIER,
            },
            "deleted_at": WORKOUT_END.isoformat(),
        }
    )
    assert tombstone.status_code == 200, tombstone.text


def _feature_lines(output: str) -> list[str]:
    """Structured lines this feature wrote, excluding the platform access log."""
    return [line for line in output.splitlines() if line.startswith("{") and '"message": "http_request"' not in line]


class TestLogPrivacy:
    def test_no_uploaded_value_reaches_a_log_line(
        self,
        client: TestClient,
        db: Session,
        api_v1_prefix: str,
        uploads: UploadApi,
        user: User,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        capsys.readouterr()

        _exercise_every_path(client, db, api_v1_prefix, uploads, user)
        output = capsys.readouterr().out

        # Without this the assertions below would pass against an empty capture.
        for expected in (
            "Workout detail manifest staged",
            "Chunk staged",
            "Workout detail generation published",
            "Workout detail read served",
            "Workout detail upload failed validation",
            "Workout detail tombstone applied",
        ):
            assert expected in output, f"{expected!r} never ran, so this audit covers less than it claims"

        for forbidden in FORBIDDEN_VALUES:
            assert forbidden not in output, f"{forbidden!r} leaked into a log line"

    def test_the_owner_is_never_named_outside_the_platform_access_log(
        self,
        client: TestClient,
        db: Session,
        api_v1_prefix: str,
        uploads: UploadApi,
        user: User,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """This feature's lines identify a workout by content hash, not by owner."""
        capsys.readouterr()

        _exercise_every_path(client, db, api_v1_prefix, uploads, user)

        lines = _feature_lines(capsys.readouterr().out)
        assert lines
        for line in lines:
            assert str(user.id) not in line, f"the owner leaked into: {line}"

    def test_the_upload_id_is_truncated_to_its_prefix(
        self,
        client: TestClient,
        db: Session,
        api_v1_prefix: str,
        uploads: UploadApi,
        user: User,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """A full upload id is client-chosen, so it can encode anything."""
        capsys.readouterr()

        _exercise_every_path(client, db, api_v1_prefix, uploads, user)

        for line in _feature_lines(capsys.readouterr().out):
            assert UPLOAD_ID not in line, f"the full upload id leaked into: {line}"
