"""Generations, identity resolution and tombstones for workout-owned detail."""

from collections.abc import Generator
from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import patch

import pytest
from sqlalchemy.orm import Session
from starlette.testclient import TestClient

from app.config import settings
from app.database import INCLUDE_DELETED
from app.models import (
    DataSource,
    EventRecord,
    User,
    WorkoutDetailGeneration,
    WorkoutDetailRevisionOutbox,
    WorkoutEventEntry,
    WorkoutRouteManifest,
    WorkoutSourceIdentity,
    WorkoutStreamManifest,
)
from app.repositories.data_source_repository import DataSourceRepository
from app.schemas.enums import ProviderName
from app.services.sdk.import_service import import_service
from app.services.sdk_token_service import create_sdk_user_token
from app.services.workout_owned_detail.reads import OwnedDetailReadService
from tests.api.v1.workout_detail_builders import (
    WORKOUT_END,
    WORKOUT_START,
    UploadApi,
    build_upload,
    event_entry,
    heart_rate_chunk,
    identity,
    route_chunk,
)
from tests.factories import EventRecordFactory, UserFactory

WORKOUT_UUID = "00000000-0000-4000-8000-000000000001"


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


@pytest.fixture
def apple_source(db: Session, user: User) -> DataSource:
    """The data source an upload from these fixtures resolves onto."""
    source = DataSourceRepository().ensure_data_source(
        db,
        user_id=user.id,
        provider=ProviderName.APPLE,
        device_model="Watch7,1",
        source="Synthetic Watch",
        original_source_name="Synthetic Watch",
    )
    db.commit()
    return source


@pytest.fixture
def intruder(db: Session) -> tuple[User, str]:
    other = UserFactory()
    db.commit()
    return other, create_sdk_user_token("app_test", str(other.id))


def _hr(values: tuple[float, ...] = (131.0, 132.0)) -> list:
    points = [(index * 1_000_000, value, index) for index, value in enumerate(values)]
    return [heart_rate_chunk(0, points)]


def _route() -> list:
    return [route_chunk(0, 0, [(0, 37.331, -122.031), (1_000_000, 37.332, -122.030)])]


class TestGenerations:
    def test_identical_content_under_a_new_upload_id_is_a_noop(self, api: UploadApi, db: Session) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        assert api.publish("upload-gen-first-1", upload).json()["state"] == "published"

        # Same content, different idempotency key: the effective family set is
        # unchanged, so there is nothing to publish.
        repeat = api.publish("upload-gen-again-1", build_upload(heart_rate_chunks=_hr()))
        assert repeat.json()["state"] == "noop"
        assert repeat.json()["generation_number"] == 1
        assert db.query(WorkoutDetailGeneration).count() == 1

    def test_richer_content_publishes_a_second_generation(self, api: UploadApi, db: Session) -> None:
        first = build_upload(heart_rate_chunks=_hr(), events=[event_entry(0, "lap", 0, 600_000_000)])
        assert api.publish("upload-gen-one-001", first).json()["generation_number"] == 1

        # Adds a route, addresses nothing else: heart_rate and events carry forward.
        second = build_upload(route_chunks=_route(), omitted=["heart_rate", "events"])
        result = api.publish("upload-gen-two-001", second)
        assert result.json() == {"state": "published", "generation_number": 2, "failure_reason": None}

        generations = db.query(WorkoutDetailGeneration).order_by(WorkoutDetailGeneration.generation_number).all()
        assert [g.generation_number for g in generations] == [1, 2]
        assert [g.is_published for g in generations] == [False, True]

        published = generations[1]
        assert db.query(WorkoutRouteManifest).filter_by(generation_id=published.id).count() == 1
        assert db.query(WorkoutStreamManifest).filter_by(generation_id=published.id).count() == 1
        assert db.query(WorkoutEventEntry).filter_by(generation_id=published.id).count() == 1

    def test_carried_family_keeps_its_content_hash(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-carry-one-1", build_upload(heart_rate_chunks=_hr()))
        original = db.query(WorkoutStreamManifest).one().content_hash

        api.publish("upload-carry-two-1", build_upload(route_chunks=_route(), omitted=["heart_rate"]))

        published = db.query(WorkoutDetailGeneration).filter_by(is_published=True).one()
        carried = db.query(WorkoutStreamManifest).filter_by(generation_id=published.id).one()
        assert carried.content_hash == original

    def test_replaced_family_is_swapped_not_appended(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-swap-one-01", build_upload(heart_rate_chunks=_hr()))
        original = db.query(WorkoutStreamManifest).one().content_hash

        richer = build_upload(heart_rate_chunks=_hr((131.0, 132.0, 140.0, 141.0)))
        assert api.publish("upload-swap-two-01", richer).json()["generation_number"] == 2

        published = db.query(WorkoutDetailGeneration).filter_by(is_published=True).one()
        manifests = db.query(WorkoutStreamManifest).filter_by(generation_id=published.id).all()
        assert len(manifests) == 1, "a replaced family must not accumulate a second manifest"
        assert manifests[0].content_hash != original
        assert manifests[0].sample_count == 4

    def test_ten_sequential_completions_produce_one_generation(self, api: UploadApi, db: Session) -> None:
        upload = build_upload(heart_rate_chunks=_hr())
        assert api.publish("upload-replay-ten-1", upload).json()["state"] == "published"

        for _ in range(9):
            again = api.complete("upload-replay-ten-1")
            assert again.json() == {"state": "published", "generation_number": 1, "failure_reason": None}

        assert db.query(WorkoutDetailGeneration).count() == 1
        assert db.query(WorkoutStreamManifest).count() == 1

    def test_publication_writes_one_outbox_event_with_ids_only(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-outbox-001", build_upload(heart_rate_chunks=_hr()))

        row = db.query(WorkoutDetailRevisionOutbox).one()
        assert row.event_type == "published"
        assert row.event_record_id is not None
        assert row.generation_id is not None
        assert row.payload["generation_number"] == 1
        assert set(row.payload) == {
            "event_record_id",
            "generation_id",
            "generation_number",
            "root_content_hash",
            "identity_hash_prefix",
            "replaced_families",
            "carried_families",
            "schema_version",
            "provider",
            "deleted",
            "user_id",
        }

    def test_a_noop_publishes_no_revision_event(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-noopbox-01", build_upload(heart_rate_chunks=_hr()))
        api.publish("upload-noopbox-02", build_upload(heart_rate_chunks=_hr()))

        assert db.query(WorkoutDetailRevisionOutbox).count() == 1


class TestIdentityResolution:
    def test_a_new_workout_is_created_with_no_aggregates(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-newwork-001", build_upload(heart_rate_chunks=_hr()))

        record = db.query(EventRecord).filter_by(category="workout").one()
        assert record.external_id == WORKOUT_UUID
        assert record.start_datetime == WORKOUT_START
        assert record.type == "running"
        assert record.workout_detail is not None
        assert record.workout_detail.heart_rate_avg is None
        assert record.workout_detail.distance is None

    def test_second_upload_attaches_to_the_same_workout(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-attach-001", build_upload(heart_rate_chunks=_hr()))
        api.publish("upload-attach-002", build_upload(route_chunks=_route(), omitted=["heart_rate"]))

        assert db.query(EventRecord).filter_by(category="workout").count() == 1
        assert db.query(WorkoutSourceIdentity).count() == 1

    def test_sync_identifier_resolves_ahead_of_the_workout_uuid(self, api: UploadApi, db: Session) -> None:
        block = identity(workout_uuid=WORKOUT_UUID, sync_identifier="sync-0001", sync_version=1)
        api.publish("upload-syncid-001", build_upload(identity_block=block, heart_rate_chunks=_hr()))

        # The device re-exported the workout, so HealthKit minted a new object
        # UUID; the sync identifier still names the same logical workout.
        moved = identity(
            workout_uuid="00000000-0000-4000-8000-0000000000ff",
            sync_identifier="sync-0001",
            sync_version=2,
        )
        api.publish("upload-syncid-002", build_upload(identity_block=moved, route_chunks=_route()))

        assert db.query(EventRecord).filter_by(category="workout").count() == 1

    def test_legacy_workout_is_matched_by_external_id(
        self, api: UploadApi, db: Session, apple_source: DataSource
    ) -> None:
        legacy = EventRecordFactory(
            data_source=apple_source,
            category="workout",
            external_id=WORKOUT_UUID,
            start_datetime=WORKOUT_START,
            end_datetime=WORKOUT_END,
        )
        db.commit()

        api.publish("upload-legacy-0001", build_upload(heart_rate_chunks=_hr()))

        assert db.query(EventRecord).filter_by(category="workout").count() == 1
        assert db.query(WorkoutDetailGeneration).one().event_record_id == legacy.id

    def test_ambiguous_external_id_fails_rather_than_guessing(
        self, api: UploadApi, db: Session, user: User, apple_source: DataSource
    ) -> None:
        # Two rows on ONE data source can no longer share an external id - the
        # partial unique index rejects that outright (see
        # tests/repositories/test_event_record_identity.py). Ambiguity survives
        # only across data sources: the same HealthKit UUID legacy-imported
        # under two of the user's Apple sources, which the index cannot see.
        second_source = DataSourceRepository().ensure_data_source(
            db,
            user_id=user.id,
            provider=ProviderName.APPLE,
            device_model="Watch6,2",
            source="Other Watch",
            original_source_name="Other Watch",
        )
        for offset, source in enumerate((apple_source, second_source)):
            EventRecordFactory(
                data_source=source,
                category="workout",
                external_id=WORKOUT_UUID,
                start_datetime=WORKOUT_START + timedelta(hours=offset),
                end_datetime=WORKOUT_END + timedelta(hours=offset),
            )
        db.commit()

        result = api.publish("upload-ambig-0001", build_upload(heart_rate_chunks=_hr()))
        assert result.json()["state"] == "failed"
        assert result.json()["failure_reason"] == "ambiguous_identity"
        assert db.query(WorkoutDetailGeneration).count() == 0


class TestSyncVersionOrdering:
    def _publish(self, api: UploadApi, upload_id: str, version: int | None, values: tuple[float, ...]) -> Any:
        block = identity(sync_identifier="sync-0001", sync_version=version)
        return api.publish(upload_id, build_upload(identity_block=block, heart_rate_chunks=_hr(values))).json()

    def test_older_version_under_the_same_identifier_is_rejected(self, api: UploadApi, db: Session) -> None:
        assert self._publish(api, "upload-sv-new-0001", 5, (131.0, 132.0))["state"] == "published"

        stale = self._publish(api, "upload-sv-old-0001", 3, (140.0, 141.0, 142.0))
        assert stale["state"] == "failed"
        assert stale["failure_reason"] == "stale_sync_version"
        assert db.query(WorkoutDetailGeneration).count() == 1

    def test_newer_version_is_accepted(self, api: UploadApi) -> None:
        self._publish(api, "upload-sv-base-001", 5, (131.0, 132.0))
        newer = self._publish(api, "upload-sv-next-001", 6, (140.0, 141.0, 142.0))
        assert newer["state"] == "published"
        assert newer["generation_number"] == 2

    def test_versions_are_not_compared_when_one_side_is_absent(self, api: UploadApi) -> None:
        self._publish(api, "upload-sv-none-001", None, (131.0, 132.0))
        later = self._publish(api, "upload-sv-some-001", 2, (140.0, 141.0, 142.0))
        assert later["state"] == "published"

    def test_versions_are_not_compared_across_sync_identifiers(self, api: UploadApi, db: Session) -> None:
        first = identity(sync_identifier="sync-aaaa", sync_version=9)
        api.publish("upload-sv-ida-0001", build_upload(identity_block=first, heart_rate_chunks=_hr()))

        # A different workout entirely, whose writer restarted its counter. The
        # lower number carries no ordering meaning across identities, so it must
        # publish rather than be mistaken for a stale correction of the first.
        second = identity(
            workout_uuid="00000000-0000-4000-8000-0000000000bb",
            sync_identifier="sync-bbbb",
            sync_version=1,
            start=WORKOUT_START + timedelta(hours=2),
            end=WORKOUT_END + timedelta(hours=2),
        )
        result = api.publish("upload-sv-idb-0001", build_upload(identity_block=second, heart_rate_chunks=_hr()))
        assert result.json()["state"] == "published"
        assert db.query(EventRecord).filter_by(category="workout").count() == 2


class TestWorkoutCreationConflicts:
    def test_a_colliding_time_window_is_reported_not_crashed(self, api: UploadApi, db: Session) -> None:
        """event_record is still keyed by (data_source, start, end).

        A second, genuinely different workout that lands on an occupied window
        cannot be created. That is a conflict to report, never a guess and never
        a 500.
        """
        api.publish("upload-window-0001", build_upload(heart_rate_chunks=_hr()))

        collider = identity(workout_uuid="00000000-0000-4000-8000-0000000000dd")
        result = api.publish("upload-window-0002", build_upload(identity_block=collider, heart_rate_chunks=_hr()))

        assert result.status_code == 200
        assert result.json()["state"] == "failed"
        assert result.json()["failure_reason"] == "identity_conflict"
        assert db.query(EventRecord).filter_by(category="workout").count() == 1


class TestCrossUserIsolation:
    def test_a_token_cannot_address_another_users_path(
        self,
        api: UploadApi,
        client: TestClient,
        api_v1_prefix: str,
        user: User,
        intruder: tuple[User, str],
    ) -> None:
        api.publish("upload-isolate-001", build_upload(heart_rate_chunks=_hr()))
        _, token = intruder

        response = client.get(
            f"{api_v1_prefix}/sdk/users/{user.id}/workout-details/uploads/upload-isolate-001",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert response.status_code == 403

    def test_another_users_upload_is_invisible(
        self, api: UploadApi, client: TestClient, api_v1_prefix: str, intruder: tuple[User, str]
    ) -> None:
        api.publish("upload-isolate-002", build_upload(heart_rate_chunks=_hr()))
        other, token = intruder
        other_api = UploadApi(client, api_v1_prefix, other.id, token)

        assert other_api.state("upload-isolate-002").status_code == 404
        assert other_api.complete("upload-isolate-002").status_code == 404

    def test_another_users_workout_is_not_reused(
        self, api: UploadApi, client: TestClient, api_v1_prefix: str, intruder: tuple[User, str], db: Session
    ) -> None:
        api.publish("upload-isolate-003", build_upload(heart_rate_chunks=_hr()))
        other, token = intruder
        other_api = UploadApi(client, api_v1_prefix, other.id, token)

        # Same HealthKit identity, different account: it must resolve to that
        # account's own workout, never the first user's.
        published = other_api.publish("upload-isolate-004", build_upload(heart_rate_chunks=_hr()))
        assert published.json()["state"] == "published"
        assert db.query(EventRecord).filter_by(category="workout").count() == 2


class TestTombstones:
    def _tombstone(self, workout_uuid: str = WORKOUT_UUID) -> dict[str, Any]:
        return {
            "schema_version": 1,
            "identity": {
                "provider": "apple",
                "healthkit_workout_uuid": workout_uuid,
                "source_bundle_id": "com.example.recorder",
                "healthkit_sync_identifier": None,
            },
            "deleted_at": (WORKOUT_END + timedelta(hours=1)).isoformat(),
        }

    def test_deletion_tombstones_the_event_and_hides_everything_it_owns(
        self, api: UploadApi, db: Session, user: User
    ) -> None:
        api.publish("upload-tomb-0001", build_upload(heart_rate_chunks=_hr(), route_chunks=_route()))
        assert db.query(WorkoutDetailGeneration).count() == 1

        with patch("app.services.workout_owned_detail.service.on_workout_deleted") as deleted_event:
            response = api.tombstone(self._tombstone())
        assert response.status_code == 200
        assert response.json() == {"state": "deleted"}

        # The workout is gone from every default read...
        assert db.query(EventRecord).filter_by(category="workout").count() == 0
        tombstoned = (
            db.query(EventRecord).filter_by(category="workout").execution_options(**{INCLUDE_DELETED: True}).one()
        )
        assert tombstoned.deleted_at is not None
        assert OwnedDetailReadService().resolve(db, user.id, tombstoned.id) is None

        # ...but nothing it owns was destroyed, so the same workout can come
        # back under the same id instead of forking a duplicate.
        assert db.query(WorkoutDetailGeneration).count() == 1
        assert db.query(WorkoutStreamManifest).count() == 1
        assert db.query(WorkoutRouteManifest).count() == 1
        assert db.query(WorkoutSourceIdentity).count() == 1

        assert deleted_event.call_count == 1
        announced = deleted_event.call_args.kwargs
        assert announced["record_id"] == tombstoned.id
        assert announced["external_id"] == WORKOUT_UUID
        assert announced["data_source_id"] == tombstoned.data_source_id
        assert announced["deleted_at"]

        deletion = db.query(WorkoutDetailRevisionOutbox).filter_by(event_type="deleted").one()
        assert deletion.event_record_id is None
        assert deletion.generation_id is None
        assert deletion.payload["generation_number"] == 1
        assert "identity_hash_prefix" in deletion.payload

    def test_a_re_upload_revives_the_same_workout(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-tomb-0005", build_upload(heart_rate_chunks=_hr()))
        original_id = db.query(EventRecord).filter_by(category="workout").one().id
        api.tombstone(self._tombstone())

        with patch("app.services.workout_owned_detail.service.event_record_service") as records:
            republished = api.publish("upload-tomb-0006", build_upload(heart_rate_chunks=_hr()))

        assert republished.json()["state"] == "published"
        revived = db.query(EventRecord).filter_by(category="workout").one()
        assert revived.id == original_id, "a restore must not mint a new id"
        assert revived.deleted_at is None
        records.emit_workout_lifecycle_event.assert_called_once()
        assert records.emit_workout_lifecycle_event.call_args.args[1:] == (original_id, "updated")
        restoration = records.emit_workout_lifecycle_event.call_args.kwargs["restoration"]
        assert restoration.prior_deleted_at == WORKOUT_END + timedelta(hours=1)
        assert restoration.restored_at > restoration.prior_deleted_at

    def test_a_revival_sorts_after_a_tombstone_stamped_in_the_future(self, api: UploadApi, db: Session) -> None:
        """The tombstone carries the device clock; the revival must still order after it."""
        api.publish("upload-tomb-0007", build_upload(heart_rate_chunks=_hr()))
        future = datetime.now(timezone.utc) + timedelta(days=2)
        tombstone = self._tombstone()
        tombstone["deleted_at"] = future.isoformat()
        api.tombstone(tombstone)

        with patch("app.services.workout_owned_detail.service.event_record_service") as records:
            api.publish("upload-tomb-0008", build_upload(heart_rate_chunks=_hr()))

        restoration = records.emit_workout_lifecycle_event.call_args.kwargs["restoration"]
        assert restoration.restored_at > future

    def test_the_publication_event_survives_the_tombstone(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-tomb-0002", build_upload(heart_rate_chunks=_hr()))
        api.tombstone(self._tombstone())

        published = db.query(WorkoutDetailRevisionOutbox).filter_by(event_type="published").one()
        assert published.payload["generation_number"] == 1

    def test_tombstone_is_idempotent(self, api: UploadApi, db: Session) -> None:
        api.publish("upload-tomb-0003", build_upload(heart_rate_chunks=_hr()))

        assert api.tombstone(self._tombstone()).json() == {"state": "deleted"}
        assert api.tombstone(self._tombstone()).json() == {"state": "not_found"}
        assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_type="deleted").count() == 1

    def test_a_corrected_deletion_time_is_applied_and_re_announced(self, api: UploadApi, db: Session) -> None:
        """A second tombstone carrying a different deleted_at is a correction, not a replay."""
        api.publish("upload-tomb-0007", build_upload(heart_rate_chunks=_hr()))
        assert api.tombstone(self._tombstone()).json() == {"state": "deleted"}

        corrected = self._tombstone()
        corrected_at = WORKOUT_END + timedelta(hours=3)
        corrected["deleted_at"] = corrected_at.isoformat()

        with patch("app.services.workout_owned_detail.service.on_workout_deleted") as deleted_event:
            assert api.tombstone(corrected).json() == {"state": "deleted"}

        record = db.query(EventRecord).filter_by(category="workout").execution_options(**{INCLUDE_DELETED: True}).one()
        assert record.deleted_at == corrected_at
        assert db.query(WorkoutDetailRevisionOutbox).filter_by(event_type="deleted").count() == 2
        assert deleted_event.call_count == 1

    def test_unknown_workout_is_not_found(self, api: UploadApi) -> None:
        response = api.tombstone(self._tombstone("00000000-0000-4000-8000-0000000000cc"))
        assert response.json() == {"state": "not_found"}

    def test_tombstone_without_any_identifier_is_refused(self, api: UploadApi) -> None:
        body = self._tombstone()
        body["identity"]["healthkit_workout_uuid"] = None
        assert api.tombstone(body).status_code == 400


class TestHealthKitEndPrecision:
    def _summary(self, db: Session, user: User, end: datetime) -> None:
        import_service.load_data(
            db,
            {
                "provider": "apple",
                "sdkVersion": "1.0.0",
                "syncTimestamp": WORKOUT_END.isoformat(),
                "data": {
                    "workouts": [
                        {
                            "id": WORKOUT_UUID,
                            "type": "running",
                            "startDate": WORKOUT_START.isoformat(),
                            "endDate": end.isoformat(),
                            "zoneOffset": "-04:00",
                            "source": {"name": "Synthetic Watch", "deviceModel": "Watch7,1"},
                            "values": [{"type": "duration", "unit": "s", "value": 900}],
                        }
                    ],
                },
            },
            str(user.id),
        )

    @pytest.mark.parametrize("milliseconds", [420, 422, 259])
    def test_detail_restores_summary_end_precision_without_changing_reported_duration(
        self, api: UploadApi, db: Session, user: User, milliseconds: int
    ) -> None:
        self._summary(db, user, WORKOUT_END)
        record = db.query(EventRecord).filter_by(category="workout").one()
        original_id = record.id
        precise_end = WORKOUT_END + timedelta(milliseconds=milliseconds)

        with patch("app.services.workout_owned_detail.service.event_record_service") as records:
            result = api.publish(
                "upload-clock-precise-01",
                build_upload(identity_block=identity(end=precise_end), heart_rate_chunks=_hr()),
            )

        assert result.json()["state"] == "published"
        db.expire_all()
        record = db.query(EventRecord).filter_by(category="workout").one()
        assert record.id == original_id
        assert record.end_datetime == precise_end
        assert record.duration_seconds == 900
        records.emit_workout_lifecycle_event.assert_called_once()
        assert records.emit_workout_lifecycle_event.call_args.args[1:] == (original_id, "updated")

        # The lower-precision summary can arrive again after detail.
        self._summary(db, user, WORKOUT_END)
        db.expire_all()
        assert db.get(EventRecord, original_id).end_datetime == precise_end

    def test_clock_only_refinement_publishes_once_even_when_family_content_is_unchanged(
        self, api: UploadApi, db: Session
    ) -> None:
        api.publish("upload-clock-base-001", build_upload(heart_rate_chunks=_hr()))
        original = db.query(WorkoutDetailGeneration).one()
        original_hash = original.root_content_hash
        precise = build_upload(
            identity_block=identity(end=WORKOUT_END + timedelta(milliseconds=422)), heart_rate_chunks=_hr()
        )

        changed = api.publish("upload-clock-refine-1", precise)
        assert changed.json() == {"state": "published", "generation_number": 2, "failure_reason": None}
        assert db.query(WorkoutDetailGeneration).filter_by(is_published=True).one().root_content_hash == original_hash
        assert db.query(WorkoutDetailRevisionOutbox).count() == 2

        replay = api.publish("upload-clock-refine-2", precise)
        assert replay.json()["state"] == "noop"
        assert db.query(WorkoutDetailGeneration).count() == 2
        assert db.query(WorkoutDetailRevisionOutbox).count() == 2

    def test_summary_after_detail_keeps_precise_end_and_independent_duration(
        self, api: UploadApi, db: Session, user: User
    ) -> None:
        precise_end = WORKOUT_END + timedelta(milliseconds=422)
        api.publish(
            "upload-clock-first-01", build_upload(identity_block=identity(end=precise_end), heart_rate_chunks=_hr())
        )
        self._summary(db, user, WORKOUT_END)
        db.expire_all()
        record = db.query(EventRecord).filter_by(category="workout").one()
        assert record.end_datetime == precise_end
        assert record.duration_seconds == 900

    def test_unrelated_uuid_does_not_gain_another_workouts_precision(
        self, api: UploadApi, db: Session, apple_source: DataSource
    ) -> None:
        other_uuid = "00000000-0000-4000-8000-0000000000ff"
        original = EventRecordFactory(
            data_source=apple_source,
            category="workout",
            external_id=WORKOUT_UUID,
            start_datetime=WORKOUT_START,
            end_datetime=WORKOUT_END,
        )
        db.commit()
        api.publish(
            "upload-clock-other-01",
            build_upload(
                identity_block=identity(workout_uuid=other_uuid, end=WORKOUT_END + timedelta(milliseconds=422)),
                heart_rate_chunks=_hr(),
            ),
        )
        db.expire_all()
        assert db.get(EventRecord, original.id).end_datetime == WORKOUT_END
        assert db.query(EventRecord).filter_by(category="workout").count() == 2

    def test_stale_detail_cannot_refine_a_newer_versions_end(self, api: UploadApi, db: Session) -> None:
        api.publish(
            "upload-clock-newer-01",
            build_upload(
                identity_block=identity(sync_identifier="sync-clock", sync_version=5), heart_rate_chunks=_hr()
            ),
        )
        stale = api.publish(
            "upload-clock-stale-01",
            build_upload(
                identity_block=identity(
                    sync_identifier="sync-clock", sync_version=3, end=WORKOUT_END + timedelta(milliseconds=422)
                ),
                heart_rate_chunks=_hr(),
            ),
        )
        assert stale.json()["failure_reason"] == "stale_sync_version"
        db.expire_all()
        assert db.query(EventRecord).filter_by(category="workout").one().end_datetime == WORKOUT_END

    def test_precision_collision_fails_atomically(self, api: UploadApi, db: Session, apple_source: DataSource) -> None:
        api.publish("upload-clock-collide-1", build_upload(heart_rate_chunks=_hr()))
        precise_end = WORKOUT_END + timedelta(milliseconds=422)
        EventRecordFactory(
            data_source=apple_source,
            category="workout",
            external_id="different-healthkit-object",
            start_datetime=WORKOUT_START,
            end_datetime=precise_end,
        )
        db.commit()

        result = api.publish(
            "upload-clock-collide-2",
            build_upload(identity_block=identity(end=precise_end), heart_rate_chunks=_hr()),
        )
        assert result.json()["state"] == "failed"
        assert result.json()["failure_reason"] == "identity_conflict"
        db.expire_all()
        assert db.query(EventRecord).filter_by(external_id=WORKOUT_UUID).one().end_datetime == WORKOUT_END
        assert db.query(WorkoutDetailGeneration).count() == 1
        assert db.query(WorkoutDetailRevisionOutbox).count() == 1

    @pytest.mark.parametrize("end_delta", [timedelta(seconds=20), timedelta(milliseconds=789)])
    def test_actual_summary_corrections_are_not_suppressed(
        self, api: UploadApi, db: Session, user: User, end_delta: timedelta
    ) -> None:
        api.publish(
            "upload-clock-correction-1",
            build_upload(
                identity_block=identity(end=WORKOUT_END + timedelta(milliseconds=422)), heart_rate_chunks=_hr()
            ),
        )
        corrected_end = WORKOUT_END + end_delta
        self._summary(db, user, corrected_end)
        db.expire_all()
        assert db.query(EventRecord).filter_by(category="workout").one().end_datetime == corrected_end
