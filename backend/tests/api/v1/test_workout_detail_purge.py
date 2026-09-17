"""Deletion reaches every owned-detail row, and the revision trail survives it.

Owned workout detail spans eleven tables that no other deletion path knew about
before this feature existed. A cascade that misses one leaves precise location
or physiological points behind after a user asked to be forgotten, so this
module asserts on ``count(*)`` straight out of SQL rather than on ORM state: the
question is what remains on disk, and a session with its own identity map is not
a witness to that.

Three deletion doors are covered, because they are genuinely different:

* **user deletion** - the account-level request, cascading user -> data source;
* **data-source deletion** - what a provider disconnect runs, which must remove
  the same rows without touching the user; and
* **workout deletion** - the existing per-workout route, which must remove one
  workout's detail and leave its neighbour's completely intact.

The revision outbox is the deliberate exception. Its foreign keys are
``ON DELETE SET NULL`` so a revision event can outlive the very cascade it
announces; a consumer still has to be told the workout is gone.
"""

from collections.abc import Generator
from datetime import timedelta
from typing import Any
from unittest.mock import patch

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session
from starlette.testclient import TestClient

from app.config import settings
from app.models import ApiKey, User
from app.repositories.data_source_repository import DataSourceRepository
from app.schemas.enums import ProviderName
from app.services.sdk_token_service import create_sdk_user_token
from app.services.user_service import user_service
from tests.api.v1.workout_detail_builders import (
    WORKOUT_END,
    WORKOUT_START,
    UploadApi,
    activity_entry,
    build_upload,
    event_entry,
    heart_rate_chunk,
    identity,
    route_chunk,
)
from tests.factories import UserFactory
from tests.utils import api_key_headers

FIRST_WORKOUT = "00000000-0000-4000-8000-000000000001"
SECOND_WORKOUT = "00000000-0000-4000-8000-000000000002"

# Every table an owned generation touches. A new child table added without a
# cascade shows up here as a non-zero count after deletion.
OWNED_TABLES = (
    "workout_source_identity",
    "workout_detail_generation",
    "workout_route_manifest",
    "workout_route_part",
    "workout_route_chunk",
    "workout_stream_manifest",
    "workout_stream_chunk",
    "workout_event_entry",
    "workout_activity_entry",
    "workout_detail_upload",
    "workout_detail_staged_chunk",
)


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


def _counts(db: Session) -> dict[str, int]:
    """Row counts for every owned-detail table, read as plain SQL."""
    return {
        table: int(db.execute(text(f"SELECT count(*) FROM {table}")).scalar_one())  # noqa: S608 - fixed allowlist
        for table in OWNED_TABLES
    }


def _outbox(db: Session) -> list[Any]:
    return db.execute(
        text("SELECT event_type, event_record_id, generation_id, payload FROM workout_detail_revision_outbox")
    ).all()


def _workout_records(db: Session) -> int:
    return int(db.execute(text("SELECT count(*) FROM event_record WHERE category = 'workout'")).scalar_one())


def _publish_everything(api: UploadApi, upload_id: str, workout_uuid: str) -> None:
    """One generation carrying all four families, so nothing is left untested."""
    upload = build_upload(
        identity_block=identity(workout_uuid=workout_uuid),
        heart_rate_chunks=[heart_rate_chunk(0, [(0, 131.0, 0), (1_000_000, 132.0, 1)])],
        route_chunks=[route_chunk(0, 0, [(0, 37.331, -122.031), (1_000_000, 37.332, -122.030)])],
        events=[event_entry(0, "lap", 0, 600_000_000)],
        activities=[activity_entry(0, "running", 0, 600_000_000)],
    )
    assert api.publish(upload_id, upload).json()["state"] == "published"


def _publish_neighbour(api: UploadApi, upload_id: str) -> None:
    """A second workout, in its own time window.

    ``event_record`` is uniquely indexed on (data source, start, end), so two
    workouts in the same window collide however different their HealthKit UUIDs
    are. This one carries route and heart rate only; the four-family workout is
    the one kept alive, so the survival assertions are the stronger direction.
    """
    upload = build_upload(
        identity_block=identity(
            workout_uuid=SECOND_WORKOUT,
            start=WORKOUT_START + timedelta(days=1),
            end=WORKOUT_END + timedelta(days=1),
        ),
        heart_rate_chunks=[heart_rate_chunk(0, [(0, 150.0, 0), (1_000_000, 151.0, 1)])],
        route_chunks=[route_chunk(0, 0, [(0, 37.341, -122.041), (1_000_000, 37.342, -122.040)])],
    )
    assert api.publish(upload_id, upload).json()["state"] == "published"


def _stage_without_completing(api: UploadApi, upload_id: str, workout_uuid: str) -> None:
    """An upload still mid-transfer, so staged chunks exist to be cascaded.

    Publication deletes staged chunks, so a suite that only ever published would
    assert an empty table and prove nothing about the staging cascade.
    """
    upload = build_upload(
        identity_block=identity(workout_uuid=workout_uuid),
        heart_rate_chunks=[heart_rate_chunk(0, [(0, 140.0, 0), (1_000_000, 141.0, 1)])],
    )
    assert api.put_manifest(upload_id, upload.manifest).status_code == 200
    for chunk in upload.chunks:
        assert api.put_chunk(upload_id, chunk).status_code == 200


@pytest.fixture
def populated(api: UploadApi, db: Session) -> None:
    """One published workout plus one upload still in flight."""
    _publish_everything(api, "purge-published-001", FIRST_WORKOUT)
    _stage_without_completing(api, "purge-inflight-001", SECOND_WORKOUT)

    before = _counts(db)
    assert all(count > 0 for count in before.values()), (
        f"the fixture must populate every owned table before deletion is meaningful: {before}"
    )


class TestUserDeletion:
    def test_deleting_a_user_removes_every_owned_detail_row(self, db: Session, user: User, populated: None) -> None:
        user_service.delete(db, user.id)
        db.commit()

        assert _counts(db) == dict.fromkeys(OWNED_TABLES, 0)
        assert _workout_records(db) == 0

    def test_the_revision_trail_outlives_the_user(self, db: Session, user: User, populated: None) -> None:
        """Publication events survive with their keys nulled.

        A consumer that already projected this workout still needs to learn the
        source is gone; a cascade that took the outbox with it would make the
        deletion silent.
        """
        before = _outbox(db)
        assert len(before) == 1
        original_event_record_id = before[0][1]

        user_service.delete(db, user.id)
        db.commit()

        after = _outbox(db)
        assert len(after) == 1, "the outbox must not be cascaded away"
        event_type, event_record_id, generation_id, payload = after[0]
        assert event_type == "published"
        assert event_record_id is None
        assert generation_id is None
        # The identifiers live on in the payload, which is what makes the
        # detached row still useful to a relay.
        assert payload["event_record_id"] == str(original_event_record_id)


class TestDataSourceDeletion:
    def test_deleting_the_data_source_removes_every_owned_detail_row(
        self, db: Session, user: User, populated: None
    ) -> None:
        """The provider-disconnect purge path, which never touches the user."""
        deleted = DataSourceRepository().delete_user_provider_data(db, user.id, ProviderName.APPLE)

        assert deleted >= 1
        assert _counts(db) == dict.fromkeys(OWNED_TABLES, 0)
        assert _workout_records(db) == 0
        assert db.get(User, user.id) is not None, "disconnecting a provider must not delete the account"

    def test_the_revision_trail_outlives_the_data_source(self, db: Session, user: User, populated: None) -> None:
        DataSourceRepository().delete_user_provider_data(db, user.id, ProviderName.APPLE)

        rows = _outbox(db)
        assert len(rows) == 1
        assert rows[0][1] is None
        assert rows[0][2] is None

    def test_another_users_detail_is_untouched(
        self, client: TestClient, db: Session, user: User, api_v1_prefix: str, populated: None
    ) -> None:
        """Deletion is scoped by data source, so a second account survives."""
        other = UserFactory()
        db.commit()
        other_api = UploadApi(client, api_v1_prefix, other.id, create_sdk_user_token("app_test", str(other.id)))
        _publish_everything(other_api, "purge-other-000001", FIRST_WORKOUT)
        assert _counts(db)["workout_detail_generation"] == 2

        DataSourceRepository().delete_user_provider_data(db, user.id, ProviderName.APPLE)

        surviving = _counts(db)
        assert surviving["workout_detail_generation"] == 1
        assert surviving["workout_route_chunk"] > 0
        assert surviving["workout_stream_chunk"] > 0


class TestWorkoutDeletion:
    def test_the_delete_workout_route_purges_that_workouts_owned_detail(
        self, client: TestClient, db: Session, user: User, api: UploadApi, api_key: ApiKey
    ) -> None:
        _publish_everything(api, "purge-route-000001", FIRST_WORKOUT)
        workout_id = db.execute(
            text("SELECT event_record_id FROM workout_detail_generation WHERE is_published")
        ).scalar_one()

        before = _counts(db)
        assert all(before[table] > 0 for table in OWNED_TABLES if table != "workout_detail_staged_chunk"), (
            f"nothing to purge would make the assertions below vacuous: {before}"
        )

        response = client.delete(
            f"/api/v1/users/{user.id}/events/workouts/{workout_id}",
            headers=api_key_headers(api_key.plain_key),
        )

        assert response.status_code == 204
        remaining = _counts(db)
        for table in (
            "workout_source_identity",
            "workout_detail_generation",
            "workout_route_manifest",
            "workout_route_part",
            "workout_route_chunk",
            "workout_stream_manifest",
            "workout_stream_chunk",
            "workout_event_entry",
            "workout_activity_entry",
        ):
            assert remaining[table] == 0, f"{table} survived the workout deletion"

    def test_deleting_one_workout_leaves_the_other_intact(
        self, client: TestClient, db: Session, user: User, api: UploadApi, api_key: ApiKey
    ) -> None:
        _publish_everything(api, "purge-keep-first-1", FIRST_WORKOUT)
        _publish_neighbour(api, "purge-keep-second")
        assert _counts(db)["workout_detail_generation"] == 2

        doomed = db.execute(
            text("SELECT event_record_id FROM workout_source_identity WHERE healthkit_workout_uuid = :workout_uuid"),
            {"workout_uuid": SECOND_WORKOUT},
        ).scalar_one()

        response = client.delete(
            f"/api/v1/users/{user.id}/events/workouts/{doomed}",
            headers=api_key_headers(api_key.plain_key),
        )

        assert response.status_code == 204
        # The survivor carries all four families, so every child table is
        # checked for over-deletion rather than only the two the victim had.
        surviving = _counts(db)
        assert surviving["workout_detail_generation"] == 1
        assert surviving["workout_source_identity"] == 1
        assert surviving["workout_route_manifest"] == 1
        assert surviving["workout_route_part"] == 1
        assert surviving["workout_route_chunk"] == 1
        assert surviving["workout_stream_manifest"] == 1
        assert surviving["workout_stream_chunk"] == 1
        assert surviving["workout_event_entry"] == 1
        assert surviving["workout_activity_entry"] == 1

    def test_the_upload_staging_trail_survives_its_workout(
        self, client: TestClient, db: Session, user: User, api: UploadApi, api_key: ApiKey
    ) -> None:
        """``published_generation_id`` detaches rather than cascades.

        The staging row is the receipt a replaying device reads; losing it to
        the cascade would turn a deleted workout into an accidental re-upload.
        """
        _publish_everything(api, "purge-staging-0001", FIRST_WORKOUT)
        workout_id = db.execute(
            text("SELECT event_record_id FROM workout_detail_generation WHERE is_published")
        ).scalar_one()

        client.delete(
            f"/api/v1/users/{user.id}/events/workouts/{workout_id}",
            headers=api_key_headers(api_key.plain_key),
        )

        row = db.execute(text("SELECT state, published_generation_id FROM workout_detail_upload")).one()
        assert row[0] == "published"
        assert row[1] is None, "the removed generation must detach, not take the trail with it"
