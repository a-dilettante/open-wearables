"""
Constraint tests for the iOS workout-owned detail tables.

These exercise guarantees the database has to enforce on its own, because the
ingest path cannot make them true by being careful:

- every owned child cascades away with the workout, its data source and its user
- exactly one generation per workout is published at any instant
- the two logical HealthKit identities are unique where they are present, and
  only where they are present
- a replayed chunk upload converges instead of duplicating

The test schema is built by ``BaseDbModel.metadata.create_all`` in conftest, so
these assert the model definitions. The migration is verified separately by
applying, downgrading and re-applying it against PostgreSQL.
"""

import gzip
from datetime import datetime, timezone
from uuid import uuid4

import pytest
from sqlalchemy import delete
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import (
    DataSource,
    EventRecord,
    WorkoutActivityEntry,
    WorkoutDetailGeneration,
    WorkoutDetailRevisionOutbox,
    WorkoutDetailStagedChunk,
    WorkoutDetailUpload,
    WorkoutEventEntry,
    WorkoutRouteChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutSourceIdentity,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from tests.factories import (
    DataSourceFactory,
    EventRecordFactory,
)
from tests.workout_owned_detail_factories import (
    WorkoutActivityEntryFactory,
    WorkoutDetailGenerationFactory,
    WorkoutDetailRevisionOutboxFactory,
    WorkoutDetailStagedChunkFactory,
    WorkoutDetailUploadFactory,
    WorkoutEventEntryFactory,
    WorkoutRouteChunkFactory,
    WorkoutRouteManifestFactory,
    WorkoutRoutePartFactory,
    WorkoutSourceIdentityFactory,
    WorkoutStreamChunkFactory,
    WorkoutStreamManifestFactory,
)

# Every table that must disappear with its owning workout.
#
# workout_detail_revision_outbox is deliberately absent. It is a notification
# log, not owned detail: a revision event has to outlive the workout it reports
# on, or the row announcing a deletion would be destroyed by that very deletion
# and the consumer would never learn to purge its projection. Its foreign keys
# detach with ON DELETE SET NULL instead, which TestOutboxSurvivesDeletion
# asserts directly.
OWNED_MODELS = (
    WorkoutSourceIdentity,
    WorkoutDetailGeneration,
    WorkoutStreamManifest,
    WorkoutStreamChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutRouteChunk,
    WorkoutEventEntry,
    WorkoutActivityEntry,
)


def _build_full_workout(data_source: DataSource | None = None) -> EventRecord:
    """Create one workout with a published generation and every owned family."""
    event_record = EventRecordFactory(category="workout", data_source=data_source)
    WorkoutSourceIdentityFactory(event_record=event_record)

    generation = WorkoutDetailGenerationFactory(event_record=event_record, is_published=True)

    stream_manifest = WorkoutStreamManifestFactory(generation=generation)
    WorkoutStreamChunkFactory(stream_manifest=stream_manifest)

    route_manifest = WorkoutRouteManifestFactory(generation=generation)
    route_part = WorkoutRoutePartFactory(route_manifest=route_manifest)
    WorkoutRouteChunkFactory(route_part=route_part)

    WorkoutEventEntryFactory(generation=generation)
    WorkoutActivityEntryFactory(generation=generation)
    WorkoutDetailRevisionOutboxFactory(generation=generation)

    return event_record


def _owned_row_counts(db: Session) -> dict[str, int]:
    return {model.__name__: db.query(model).count() for model in OWNED_MODELS}


class TestOwnedDetailCascade:
    """Deleting the workout or its data source removes all owned detail."""

    def test_every_owned_family_is_created(self, db: Session) -> None:
        _build_full_workout()
        db.flush()

        assert _owned_row_counts(db) == {model.__name__: 1 for model in OWNED_MODELS}

    def test_deleting_event_record_cascades_to_every_owned_child(self, db: Session) -> None:
        event_record = _build_full_workout()
        db.flush()

        db.execute(delete(EventRecord).where(EventRecord.id == event_record.id))
        db.expire_all()

        assert _owned_row_counts(db) == {model.__name__: 0 for model in OWNED_MODELS}

    def test_deleting_data_source_cascades_through_event_record(self, db: Session) -> None:
        data_source = DataSourceFactory()
        _build_full_workout(data_source=data_source)
        upload = WorkoutDetailUploadFactory(data_source=data_source)
        WorkoutDetailStagedChunkFactory(upload=upload)
        db.flush()

        db.execute(delete(DataSource).where(DataSource.id == data_source.id))
        db.expire_all()

        assert _owned_row_counts(db) == {model.__name__: 0 for model in OWNED_MODELS}
        # Staging is owned by the data source directly, not by the workout.
        assert db.query(WorkoutDetailUpload).count() == 0
        assert db.query(WorkoutDetailStagedChunk).count() == 0

    def test_deleting_one_workout_leaves_another_workouts_detail_intact(self, db: Session) -> None:
        doomed = _build_full_workout()
        _build_full_workout()
        db.flush()

        db.execute(delete(EventRecord).where(EventRecord.id == doomed.id))
        db.expire_all()

        assert _owned_row_counts(db) == {model.__name__: 1 for model in OWNED_MODELS}

    def test_deleting_generation_cascades_to_families_but_not_the_workout(self, db: Session) -> None:
        event_record = _build_full_workout()
        db.flush()
        generation_id = db.query(WorkoutDetailGeneration.id).scalar()

        db.execute(delete(WorkoutDetailGeneration).where(WorkoutDetailGeneration.id == generation_id))
        db.expire_all()

        assert db.query(WorkoutStreamChunk).count() == 0
        assert db.query(WorkoutRouteChunk).count() == 0
        assert db.query(WorkoutEventEntry).count() == 0
        assert db.query(WorkoutActivityEntry).count() == 0
        # The workout and its identity survive: a generation is disposable, the
        # workout it enriches is not.
        assert db.query(EventRecord).filter(EventRecord.id == event_record.id).count() == 1
        assert db.query(WorkoutSourceIdentity).count() == 1

    def test_upload_detaches_rather_than_dying_with_its_published_generation(self, db: Session) -> None:
        event_record = EventRecordFactory(category="workout")
        generation = WorkoutDetailGenerationFactory(event_record=event_record, is_published=True)
        upload = WorkoutDetailUploadFactory(
            data_source_id=event_record.data_source_id,
            state="published",
            published_generation_id=generation.id,
        )
        db.flush()

        db.execute(delete(WorkoutDetailGeneration).where(WorkoutDetailGeneration.id == generation.id))
        db.expire_all()

        surviving = db.query(WorkoutDetailUpload).filter(WorkoutDetailUpload.id == upload.id).one()
        assert surviving.published_generation_id is None
        assert surviving.state == "published"


class TestPublishedGenerationUniqueness:
    """At most one published generation per workout, flipped atomically."""

    def test_two_published_generations_for_one_workout_are_rejected(self, db: Session) -> None:
        event_record = EventRecordFactory(category="workout")
        WorkoutDetailGenerationFactory(event_record=event_record, generation_number=1, is_published=True)
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutDetailGenerationFactory(event_record=event_record, generation_number=2, is_published=True)
        db.rollback()

    def test_many_unpublished_generations_for_one_workout_are_allowed(self, db: Session) -> None:
        event_record = EventRecordFactory(category="workout")
        for number in (1, 2, 3):
            WorkoutDetailGenerationFactory(event_record=event_record, generation_number=number, is_published=False)
        db.flush()

        assert db.query(WorkoutDetailGeneration).count() == 3

    def test_publishing_a_second_generation_after_unpublishing_the_first_works(self, db: Session) -> None:
        event_record = EventRecordFactory(category="workout")
        first = WorkoutDetailGenerationFactory(event_record=event_record, generation_number=1, is_published=True)
        second = WorkoutDetailGenerationFactory(event_record=event_record, generation_number=2, is_published=False)
        db.flush()

        # The real publication flip: demote then promote inside one transaction.
        first.is_published = False
        db.flush()
        second.is_published = True
        second.published_at = datetime.now(timezone.utc)
        db.flush()

        published = db.query(WorkoutDetailGeneration).filter(WorkoutDetailGeneration.is_published).all()
        assert [generation.id for generation in published] == [second.id]

    def test_two_workouts_may_each_have_a_published_generation(self, db: Session) -> None:
        WorkoutDetailGenerationFactory(is_published=True)
        WorkoutDetailGenerationFactory(is_published=True)
        db.flush()

        assert db.query(WorkoutDetailGeneration).filter(WorkoutDetailGeneration.is_published).count() == 2

    def test_generation_number_is_unique_per_workout(self, db: Session) -> None:
        event_record = EventRecordFactory(category="workout")
        WorkoutDetailGenerationFactory(event_record=event_record, generation_number=1)
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutDetailGenerationFactory(event_record=event_record, generation_number=1)
        db.rollback()


class TestSourceIdentityUniqueness:
    """The two logical HealthKit identities are unique exactly where present."""

    def test_one_identity_row_per_event_record(self, db: Session) -> None:
        event_record = EventRecordFactory(category="workout")
        WorkoutSourceIdentityFactory(event_record=event_record)
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutSourceIdentityFactory(event_record=event_record)
        db.rollback()

    def test_same_workout_uuid_under_one_data_source_is_rejected(self, db: Session) -> None:
        data_source = DataSourceFactory()
        workout_uuid = str(uuid4())
        WorkoutSourceIdentityFactory(
            event_record=EventRecordFactory(category="workout", data_source=data_source),
            healthkit_workout_uuid=workout_uuid,
        )
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutSourceIdentityFactory(
                event_record=EventRecordFactory(category="workout", data_source=data_source),
                healthkit_workout_uuid=workout_uuid,
            )
        db.rollback()

    def test_same_workout_uuid_under_a_different_data_source_is_allowed(self, db: Session) -> None:
        workout_uuid = str(uuid4())
        for _ in range(2):
            WorkoutSourceIdentityFactory(
                event_record=EventRecordFactory(category="workout", data_source=DataSourceFactory()),
                healthkit_workout_uuid=workout_uuid,
            )
        db.flush()

        assert db.query(WorkoutSourceIdentity).count() == 2

    def test_null_workout_uuid_does_not_collide(self, db: Session) -> None:
        """The uuid index is partial, so rows without one are unconstrained by it."""
        data_source = DataSourceFactory()
        for index in range(3):
            WorkoutSourceIdentityFactory(
                event_record=EventRecordFactory(category="workout", data_source=data_source),
                healthkit_workout_uuid=None,
                healthkit_sync_identifier=f"synthetic-sync-{index}",
            )
        db.flush()

        assert db.query(WorkoutSourceIdentity).count() == 3

    def test_same_sync_identifier_and_bundle_under_one_data_source_is_rejected(self, db: Session) -> None:
        data_source = DataSourceFactory()
        WorkoutSourceIdentityFactory(
            event_record=EventRecordFactory(category="workout", data_source=data_source),
            healthkit_workout_uuid=None,
            source_bundle_id="com.example.recorder",
            healthkit_sync_identifier="synthetic-sync-1",
        )
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutSourceIdentityFactory(
                event_record=EventRecordFactory(category="workout", data_source=data_source),
                healthkit_workout_uuid=None,
                source_bundle_id="com.example.recorder",
                healthkit_sync_identifier="synthetic-sync-1",
            )
        db.rollback()

    def test_same_sync_identifier_with_a_null_bundle_still_collides(self, db: Session) -> None:
        """COALESCE keeps the constraint real when the bundle id is absent.

        Without it PostgreSQL would treat the two NULL bundles as distinct and
        allow a duplicate logical identity.
        """
        data_source = DataSourceFactory()
        WorkoutSourceIdentityFactory(
            event_record=EventRecordFactory(category="workout", data_source=data_source),
            healthkit_workout_uuid=None,
            source_bundle_id=None,
            healthkit_sync_identifier="synthetic-sync-1",
        )
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutSourceIdentityFactory(
                event_record=EventRecordFactory(category="workout", data_source=data_source),
                healthkit_workout_uuid=None,
                source_bundle_id=None,
                healthkit_sync_identifier="synthetic-sync-1",
            )
        db.rollback()

    def test_same_sync_identifier_under_different_bundles_is_allowed(self, db: Session) -> None:
        data_source = DataSourceFactory()
        for bundle in ("com.example.recorder", "com.example.other"):
            WorkoutSourceIdentityFactory(
                event_record=EventRecordFactory(category="workout", data_source=data_source),
                healthkit_workout_uuid=None,
                source_bundle_id=bundle,
                healthkit_sync_identifier="synthetic-sync-1",
            )
        db.flush()

        assert db.query(WorkoutSourceIdentity).count() == 2

    def test_null_sync_identifier_does_not_collide(self, db: Session) -> None:
        """Most Apple workouts have no sync identifier; they must not all collide."""
        data_source = DataSourceFactory()
        for _ in range(3):
            WorkoutSourceIdentityFactory(
                event_record=EventRecordFactory(category="workout", data_source=data_source),
                source_bundle_id="com.example.recorder",
                healthkit_sync_identifier=None,
            )
        db.flush()

        assert db.query(WorkoutSourceIdentity).count() == 3


class TestStagedChunkIdempotency:
    """A replayed chunk upload converges instead of duplicating."""

    def test_replaying_the_same_chunk_is_rejected(self, db: Session) -> None:
        upload = WorkoutDetailUploadFactory()
        WorkoutDetailStagedChunkFactory(upload=upload, family="stream", metric="heart_rate", chunk_index=0)
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutDetailStagedChunkFactory(upload=upload, family="stream", metric="heart_rate", chunk_index=0)
        db.rollback()

    def test_chunks_differing_only_by_index_metric_or_part_coexist(self, db: Session) -> None:
        upload = WorkoutDetailUploadFactory()
        WorkoutDetailStagedChunkFactory(upload=upload, family="stream", metric="heart_rate", chunk_index=0)
        WorkoutDetailStagedChunkFactory(upload=upload, family="stream", metric="heart_rate", chunk_index=1)
        WorkoutDetailStagedChunkFactory(upload=upload, family="stream", metric="running_speed", chunk_index=0)
        WorkoutDetailStagedChunkFactory(upload=upload, family="route", metric="", part_index=0, chunk_index=0)
        WorkoutDetailStagedChunkFactory(upload=upload, family="route", metric="", part_index=1, chunk_index=0)
        db.flush()

        assert db.query(WorkoutDetailStagedChunk).count() == 5

    def test_route_chunks_without_a_metric_still_collide(self, db: Session) -> None:
        """The neutral "" default is what keeps the constraint enforcing here.

        A nullable metric column would let PostgreSQL treat these two rows as
        distinct and stage the same route chunk twice.
        """
        upload = WorkoutDetailUploadFactory()
        WorkoutDetailStagedChunkFactory(upload=upload, family="route", part_index=0, chunk_index=0, metric="")
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutDetailStagedChunkFactory(upload=upload, family="route", part_index=0, chunk_index=0, metric="")
        db.rollback()

    def test_metric_and_part_index_default_to_neutral_values(self, db: Session) -> None:
        upload = WorkoutDetailUploadFactory()
        chunk = WorkoutDetailStagedChunk(
            id=uuid4(),
            upload_pk=upload.id,
            family="events",
            chunk_index=0,
            checksum=f"{uuid4().hex}{uuid4().hex}",
            payload=b"synthetic",
            uncompressed_bytes=9,
            received_at=datetime.now(timezone.utc),
        )
        db.add(chunk)
        db.flush()
        db.refresh(chunk)

        assert chunk.metric == ""
        assert chunk.part_index == 0

    def test_same_upload_id_under_one_data_source_is_rejected(self, db: Session) -> None:
        data_source = DataSourceFactory()
        WorkoutDetailUploadFactory(data_source=data_source, upload_id="synthetic-upload-fixed")
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutDetailUploadFactory(data_source=data_source, upload_id="synthetic-upload-fixed")
        db.rollback()

    def test_same_upload_id_under_a_different_data_source_is_allowed(self, db: Session) -> None:
        for _ in range(2):
            WorkoutDetailUploadFactory(data_source=DataSourceFactory(), upload_id="synthetic-upload-fixed")
        db.flush()

        assert db.query(WorkoutDetailUpload).count() == 2


class TestFamilyOrdinalUniqueness:
    """Ordinals inside a generation identify a child exactly once."""

    def test_stream_manifest_is_unique_per_metric_and_source(self, db: Session) -> None:
        generation = WorkoutDetailGenerationFactory()
        WorkoutStreamManifestFactory(generation=generation, metric="heart_rate", source_key="watch")
        # A second source for the same metric is preserved, never merged.
        WorkoutStreamManifestFactory(generation=generation, metric="heart_rate", source_key="chest-strap")
        db.flush()
        assert db.query(WorkoutStreamManifest).count() == 2

        with pytest.raises(IntegrityError):
            WorkoutStreamManifestFactory(generation=generation, metric="heart_rate", source_key="watch")
        db.rollback()

    def test_one_route_manifest_per_generation(self, db: Session) -> None:
        generation = WorkoutDetailGenerationFactory()
        WorkoutRouteManifestFactory(generation=generation)
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutRouteManifestFactory(generation=generation)
        db.rollback()

    def test_route_part_index_is_unique_per_manifest(self, db: Session) -> None:
        route_manifest = WorkoutRouteManifestFactory()
        WorkoutRoutePartFactory(route_manifest=route_manifest, part_index=0)
        WorkoutRoutePartFactory(route_manifest=route_manifest, part_index=1)
        db.flush()
        assert db.query(WorkoutRoutePart).count() == 2

        with pytest.raises(IntegrityError):
            WorkoutRoutePartFactory(route_manifest=route_manifest, part_index=0)
        db.rollback()

    def test_chunk_index_is_unique_per_owner(self, db: Session) -> None:
        stream_manifest = WorkoutStreamManifestFactory()
        WorkoutStreamChunkFactory(stream_manifest=stream_manifest, chunk_index=0)
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutStreamChunkFactory(stream_manifest=stream_manifest, chunk_index=0)
        db.rollback()

    def test_event_index_and_activity_position_are_unique_per_generation(self, db: Session) -> None:
        generation = WorkoutDetailGenerationFactory()
        WorkoutEventEntryFactory(generation=generation, event_index=0, event_type="lap")
        # Overlapping segments are legal; only the ordinal is constrained.
        WorkoutEventEntryFactory(generation=generation, event_index=1, event_type="segment")
        WorkoutActivityEntryFactory(generation=generation, position=0)
        db.flush()

        with pytest.raises(IntegrityError):
            WorkoutEventEntryFactory(generation=generation, event_index=0, event_type="marker")
        db.rollback()


class TestChunkPayloadRoundTrip:
    """Chunk payloads survive storage byte for byte."""

    def test_binary_payload_round_trips(self, db: Session) -> None:
        raw = b'{"t_us":[0,1000000],"lat":[0.0,1e-05],"lon":[0.0,1e-05]}'
        compressed = gzip.compress(raw)
        chunk = WorkoutRouteChunkFactory(payload=compressed, uncompressed_bytes=len(raw))
        db.flush()
        db.expire_all()

        stored = db.query(WorkoutRouteChunk).filter(WorkoutRouteChunk.id == chunk.id).one()
        assert bytes(stored.payload) == compressed
        assert gzip.decompress(bytes(stored.payload)) == raw
        assert stored.uncompressed_bytes == len(raw)

    def test_elapsed_offsets_hold_values_beyond_a_32_bit_column(self, db: Session) -> None:
        """A long event overflows int4 microseconds; the column must be bigint."""
        beyond_int4 = 9_000_000_000  # 2.5 hours in microseconds
        chunk = WorkoutStreamChunkFactory(start_elapsed_us=0, end_elapsed_us=beyond_int4)
        db.flush()
        db.expire_all()

        stored = db.query(WorkoutStreamChunk).filter(WorkoutStreamChunk.id == chunk.id).one()
        assert stored.end_elapsed_us == beyond_int4


class TestOutboxSurvivesDeletion:
    """A revision event must outlive the workout it reports on.

    The outbox is a notification log, not owned detail. Cascading it would make
    a deletion event self-destruct: the row announcing "this workout was
    removed" would be destroyed by that very removal, and the consumer would
    never learn to purge its projection.
    """

    def test_deleting_the_workout_detaches_the_event_instead_of_destroying_it(self, db: Session) -> None:
        event_record = _build_full_workout()
        db.flush()
        outbox_id = db.query(WorkoutDetailRevisionOutbox).one().id

        db.execute(delete(EventRecord).where(EventRecord.id == event_record.id))
        db.expire_all()

        surviving = db.query(WorkoutDetailRevisionOutbox).filter_by(id=outbox_id).one()
        assert surviving.event_record_id is None
        assert surviving.generation_id is None
        # The identifiers live on in the payload, which is what the relay reads.
        assert surviving.payload["event_record_id"] == str(event_record.id)

    def test_a_deletion_event_can_be_written_with_no_foreign_keys(self, db: Session) -> None:
        """Both columns are nullable, so a tombstone needs no surviving parent."""
        row = WorkoutDetailRevisionOutbox(
            id=uuid4(),
            event_record_id=None,
            generation_id=None,
            event_type="deleted",
            payload={"event_record_id": str(uuid4()), "identity_hash_prefix": "a1b2c3d4"},
        )
        db.add(row)
        db.flush()
        db.expire_all()

        stored = db.query(WorkoutDetailRevisionOutbox).filter_by(id=row.id).one()
        assert stored.event_type == "deleted"
        assert stored.event_record_id is None
