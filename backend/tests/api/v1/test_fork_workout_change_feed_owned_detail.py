"""Circle fork: owned-detail uploads and the workout change feed.

An identical re-upload (a new upload id with the same content, as an SDK retry or a history
re-upload sends) must not touch ``workout_source_identity``, so the feed's trigger appends nothing.
A real provenance change still appends a ``workout.updated``.
"""

from collections.abc import Generator
from unittest.mock import patch

import pytest
from sqlalchemy.orm import Session
from starlette.testclient import TestClient

from app.config import settings
from app.models import User, WorkoutSourceIdentity
from app.services.sdk_token_service import create_sdk_user_token
from tests.api.v1.workout_detail_builders import UploadApi, build_upload, heart_rate_chunk, identity
from tests.factories import UserFactory
from tests.fork_workout_change_feed import install_workout_change_triggers, workout_changes

SYNC_IDENTIFIER = "sync-identifier-1"


@pytest.fixture(autouse=True)
def enable_ingest() -> Generator[None, None, None]:
    with patch.object(settings, "workout_owned_detail_ingest_enabled", True):
        yield


@pytest.fixture
def user(db: Session) -> User:
    user = UserFactory()
    install_workout_change_triggers(db)
    return user


@pytest.fixture
def api(client: TestClient, api_v1_prefix: str, user: User) -> UploadApi:
    return UploadApi(client, api_v1_prefix, user.id, create_sdk_user_token("app_test", str(user.id)))


def _upload(sync_version: int = 1) -> object:
    return build_upload(
        identity_block=identity(sync_identifier=SYNC_IDENTIFIER, sync_version=sync_version),
        heart_rate_chunks=[heart_rate_chunk(0, [(0, 131.0, 0), (1_000_000, 132.0, 1)])],
    )


def _feed(db: Session, user: User) -> list[tuple[int, str]]:
    db.expire_all()
    return [(change.revision, change.event_type) for change in workout_changes(db, user.id)]


def test_an_identical_re_upload_appends_no_workout_change(api: UploadApi, db: Session, user: User) -> None:
    assert api.publish("feed-upload-first-1", _upload()).json()["state"] == "published"
    before = _feed(db, user)
    stamped = db.query(WorkoutSourceIdentity).one().updated_at
    assert before, "the first upload creates the workout and must reach the feed"

    repeat = api.publish("feed-upload-again-1", _upload())

    assert repeat.json()["state"] == "noop"
    assert _feed(db, user) == before
    assert db.query(WorkoutSourceIdentity).one().updated_at == stamped


def test_a_provenance_change_appends_an_update(api: UploadApi, db: Session, user: User) -> None:
    api.publish("feed-upload-first-2", _upload(sync_version=1))
    before = _feed(db, user)

    api.publish("feed-upload-newer-2", _upload(sync_version=2))

    after = _feed(db, user)
    assert after[: len(before)] == before
    assert [event_type for _, event_type in after[len(before) :]] == ["workout.updated"]
    assert db.query(WorkoutSourceIdentity).one().healthkit_sync_version == 2
