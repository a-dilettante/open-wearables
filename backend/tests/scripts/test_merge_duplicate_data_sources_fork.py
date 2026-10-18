"""Fork safety of the data source merge: owned workout detail, tombstones and source identity.

Upstream's merge only knows upstream's tables. These pin what the fork adds on top: a merged or
deduplicated event never takes its owned detail (generations, routes, streams, structure), source
identity, upload trail, outbox rows or Strava receipts with it; two copies of one HealthKit workout
cannot collide on uq_event_record_source_external_id; and tombstones stay tombstones.
"""

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import ModuleType
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, StravaActivityRefresh, WorkoutDetailGeneration
from app.schemas.enums import ProviderName
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    UserFactory,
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

_SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "data_migrations" / "merge_duplicate_data_sources.py"
START = datetime(2026, 9, 1, 7, tzinfo=timezone.utc)
DELETED_AT = datetime(2026, 9, 20, 12, tzinfo=timezone.utc)
HOUR = timedelta(hours=1)


def _load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("merge_duplicate_data_sources_fork", _SCRIPT_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


merge_duplicate_data_sources = _load_module().merge_duplicate_data_sources


def _workout(
    ds: DataSource,
    start: datetime = START,
    *,
    external_id: str | None = None,
    end: datetime | None = None,
    deleted_at: datetime | None = None,
) -> EventRecord:
    return EventRecordFactory(
        data_source=ds,
        category="workout",
        start_datetime=start,
        end_datetime=end or start + HOUR,
        external_id=external_id,
        deleted_at=deleted_at,
    )


def _owned_detail(event: EventRecord, *, published: bool = True) -> WorkoutDetailGeneration:
    """One generation with every family: route (manifest/part/chunk), stream (manifest/chunk), structure."""
    generation = WorkoutDetailGenerationFactory(event_record=event, is_published=published)
    part = WorkoutRoutePartFactory(route_manifest=WorkoutRouteManifestFactory(generation=generation))
    WorkoutRouteChunkFactory(route_part=part)
    WorkoutStreamChunkFactory(stream_manifest=WorkoutStreamManifestFactory(generation=generation))
    WorkoutEventEntryFactory(generation=generation)
    return generation


def _strava_receipt(db: Session, user_id: UUID, event: EventRecord, key: str) -> StravaActivityRefresh:
    receipt = StravaActivityRefresh(
        id=uuid4(),
        user_id=user_id,
        event_record_id=event.id,
        user_connection_id=None,
        provider_activity_id=event.external_id or "activity",
        idempotency_key=key,
        status="failed",
        requested_at=START,
        completed_at=START,
        attempt_count=1,
        detail_status="failed",
        streams_status="failed",
    )
    db.add(receipt)
    db.flush()
    return receipt


def _scalar(db: Session, sql: str, **params: object) -> object:
    """Raw SQL bypasses the ORM tombstone filter, so assertions see tombstoned rows too."""
    return db.execute(text(sql), params).scalar()


def _event_ids(db: Session, data_source_id: UUID) -> set[UUID]:
    return set(
        db.execute(text("SELECT id FROM event_record WHERE data_source_id = :d"), {"d": data_source_id}).scalars()
    )


def _owned_detail_totals(db: Session) -> dict[str, int]:
    tables = (
        "workout_detail_generation",
        "workout_route_manifest",
        "workout_route_part",
        "workout_route_chunk",
        "workout_stream_manifest",
        "workout_stream_chunk",
        "workout_event_entry",
        "workout_detail_upload",
        "workout_detail_staged_chunk",
        "workout_detail_revision_outbox",
        "strava_activity_refresh",
    )
    return {table: int(_scalar(db, f"SELECT count(*) FROM {table}") or 0) for table in tables}


def _apple_pair_to_merge() -> tuple[DataSource, DataSource]:
    """A legacy placeholder-model Apple source and the identity it now resolves to: phase 1 merges them."""
    user = UserFactory()
    legacy = DataSourceFactory(user=user, provider=ProviderName.APPLE, device_model="unknown", source="apple")
    target = DataSourceFactory(user=user, provider=ProviderName.APPLE, device_model=None, source="apple")
    return legacy, target


class TestSourceMergeKeepsOwnedDetail:
    def test_healthkit_uuid_on_both_sources_merges_without_violating_the_unique_index(self, db: Session) -> None:
        legacy, target = _apple_pair_to_merge()
        # One HealthKit workout on both sources, the window corrected by a second in between
        detailed = _workout(legacy, external_id="HK-1")
        WorkoutSourceIdentityFactory(event_record=detailed, healthkit_workout_uuid="HK-1")
        generation = _owned_detail(detailed)
        bare_id = _workout(target, external_id="HK-1", end=START + HOUR + timedelta(seconds=1)).id
        before = _owned_detail_totals(db)

        result = merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        assert result["merged_sources"] == 1
        assert result["failed"] == 0
        # The copy holding the published detail is the one kept, now under the target
        assert _event_ids(db, target.id) == {detailed.id}
        assert _scalar(db, "SELECT count(*) FROM event_record WHERE id = :id", id=bare_id) == 0
        assert _scalar(db, "SELECT event_record_id FROM workout_detail_generation WHERE id = :g", g=generation.id) == (
            detailed.id
        )
        assert _scalar(
            db, "SELECT data_source_id FROM workout_source_identity WHERE event_record_id = :e", e=detailed.id
        ) == (target.id)
        assert _owned_detail_totals(db) == before

    def test_detail_on_the_dropped_copy_moves_to_the_kept_one(self, db: Session) -> None:
        legacy, target = _apple_pair_to_merge()
        legacy_copy = _workout(legacy)
        published = _owned_detail(legacy_copy)
        staging = _owned_detail(legacy_copy, published=False)
        WorkoutSourceIdentityFactory(event_record=legacy_copy, healthkit_workout_uuid="HK-2")
        target_copy = _workout(target)
        unpublished = _owned_detail(target_copy, published=False)
        outbox = WorkoutDetailRevisionOutboxFactory(generation=unpublished)
        before = _owned_detail_totals(db)

        merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        # Both live and only the merged source's copy holds published detail, so that copy is kept and
        # the target's (unpublished) generation is appended to it rather than cascade-deleted
        assert _event_ids(db, target.id) == {legacy_copy.id}
        assert _owned_detail_totals(db) == before
        generations = db.execute(
            text(
                "SELECT id, generation_number, is_published FROM workout_detail_generation WHERE event_record_id = :e"
            ),
            {"e": legacy_copy.id},
        ).all()
        assert {g.id for g in generations} == {published.id, staging.id, unpublished.id}
        assert [g.id for g in generations if g.is_published] == [published.id]
        assert len({g.generation_number for g in generations}) == 3
        assert _scalar(db, "SELECT event_record_id FROM workout_detail_revision_outbox WHERE id = :o", o=outbox.id) == (
            legacy_copy.id
        )
        identity_source = _scalar(
            db, "SELECT data_source_id FROM workout_source_identity WHERE event_record_id = :e", e=legacy_copy.id
        )
        assert identity_source == target.id

    def test_both_published_keeps_targets_published_and_appends_the_other(self, db: Session) -> None:
        legacy, target = _apple_pair_to_merge()
        dropped, kept = _workout(legacy), _workout(target)
        theirs, ours = _owned_detail(dropped), _owned_detail(kept)
        before = _owned_detail_totals(db)

        merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        assert _event_ids(db, target.id) == {kept.id}
        assert _owned_detail_totals(db) == before
        rows = dict(
            db.execute(
                text("SELECT id, is_published FROM workout_detail_generation WHERE event_record_id = :e"),
                {"e": kept.id},
            ).all()
        )
        assert rows == {ours.id: True, theirs.id: False}

    def test_tombstones_stay_tombstones_and_lose_to_a_live_copy(self, db: Session) -> None:
        legacy, target = _apple_pair_to_merge()
        lone_tombstone = _workout(legacy, START + 2 * HOUR, external_id="HK-gone", deleted_at=DELETED_AT)
        # A tombstone on the target and a live copy on the merged source: the live one survives
        tgt_tombstone = _workout(target, START, external_id="HK-back", deleted_at=DELETED_AT)
        tombstone_detail = _owned_detail(tgt_tombstone)
        live = _workout(legacy, START, external_id="HK-back")
        # A live target copy and a tombstone on the merged source: the target's live copy survives
        live_target = _workout(target, START + 4 * HOUR, external_id="HK-kept")
        _workout(legacy, START + 4 * HOUR, external_id="HK-kept", deleted_at=DELETED_AT)

        result = merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        assert result["failed"] == 0
        assert _event_ids(db, target.id) == {lone_tombstone.id, live.id, live_target.id}
        assert _scalar(db, "SELECT deleted_at FROM event_record WHERE id = :e", e=lone_tombstone.id) == DELETED_AT
        assert _scalar(db, "SELECT deleted_at FROM event_record WHERE id = :e", e=live.id) is None
        assert _scalar(db, "SELECT deleted_at FROM event_record WHERE id = :e", e=live_target.id) is None
        # The removed tombstone's detail went to the live copy rather than the cascade
        assert _scalar(
            db, "SELECT event_record_id FROM workout_detail_generation WHERE id = :g", g=tombstone_detail.id
        ) == (live.id)

    def test_uploads_identities_and_samples_follow_the_source(self, db: Session) -> None:
        legacy, target = _apple_pair_to_merge()
        moved = _workout(legacy)
        identity = WorkoutSourceIdentityFactory(event_record=moved, healthkit_workout_uuid="HK-3")
        upload = WorkoutDetailUploadFactory(data_source=legacy, upload_id="retry-1")
        WorkoutDetailStagedChunkFactory(upload=upload)
        clash = WorkoutDetailUploadFactory(data_source=legacy, upload_id="shared-id")
        existing = WorkoutDetailUploadFactory(data_source=target, upload_id="shared-id")
        sample = DataPointSeriesFactory(
            data_source=legacy,
            recorded_at=START,
            recorded_end_at=START + timedelta(minutes=1),
            parent_external_id="HK-3",
            sample_kind="summary",
            unit_normalized=True,
        )
        before = _owned_detail_totals(db)

        merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        assert _owned_detail_totals(db) == before
        assert (
            _scalar(db, "SELECT data_source_id FROM workout_source_identity WHERE id = :i", i=identity.id) == target.id
        )
        uploads = dict(
            db.execute(
                text("SELECT id, upload_id FROM workout_detail_upload WHERE data_source_id = :d"), {"d": target.id}
            ).all()
        )
        assert uploads[upload.id] == "retry-1"
        assert uploads[existing.id] == "shared-id"
        assert uploads[clash.id].startswith("shared-id#")
        row = db.execute(
            text(
                "SELECT data_source_id, recorded_end_at, parent_external_id, sample_kind, unit_normalized "
                "FROM data_point_series WHERE id = :s"
            ),
            {"s": sample.id},
        ).one()
        assert tuple(row) == (target.id, START + timedelta(minutes=1), "HK-3", "summary", True)

    def test_rerun_is_a_noop(self, db: Session) -> None:
        legacy, target = _apple_pair_to_merge()
        _owned_detail(_workout(legacy, external_id="HK-4"))
        _workout(target, external_id="HK-4")

        merge_duplicate_data_sources(db, dry_run=False)
        after_first = _owned_detail_totals(db)
        rerun = merge_duplicate_data_sources(db, dry_run=False)

        assert not any(rerun.values())
        assert _owned_detail_totals(db) == after_first


class TestDuplicateEventsKeepOwnedDetail:
    @staticmethod
    def _apple_writer_pair() -> tuple[DataSource, DataSource]:
        """The legacy 'apple' source and the writer-app source: upstream keeps the writer's copy."""
        user = UserFactory()
        legacy = DataSourceFactory(user=user, provider=ProviderName.APPLE, device_model="Watch6,2", source="apple")
        writer = DataSourceFactory(
            user=user,
            provider=ProviderName.APPLE,
            device_model="Watch6,2",
            source="Apple Watch",
            source_app_id="com.apple.health.watch",
        )
        return legacy, writer

    def test_copy_with_published_detail_is_kept(self, db: Session) -> None:
        legacy, writer = self._apple_writer_pair()
        detailed = _workout(legacy, external_id="HK-5")
        WorkoutSourceIdentityFactory(event_record=detailed, healthkit_workout_uuid="HK-5")
        _owned_detail(detailed)
        _workout(writer, external_id="HK-5b")
        before = _owned_detail_totals(db)

        result = merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        assert result["duplicate_events_removed"] == 1
        assert _event_ids(db, legacy.id) == {detailed.id}
        assert _event_ids(db, writer.id) == set()
        assert _owned_detail_totals(db) == before

    def test_detail_of_a_dropped_copy_moves_with_its_identity(self, db: Session) -> None:
        legacy, writer = self._apple_writer_pair()
        dropped = _workout(legacy)
        identity = WorkoutSourceIdentityFactory(event_record=dropped, healthkit_workout_uuid="HK-6")
        theirs = _owned_detail(dropped)
        kept = _workout(writer)
        ours = _owned_detail(kept)
        before = _owned_detail_totals(db)

        merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        # Both published: upstream's source ranking decides, and the dropped detail is appended
        assert _event_ids(db, legacy.id) == set()
        assert _owned_detail_totals(db) == before
        rows = dict(
            db.execute(
                text("SELECT id, is_published FROM workout_detail_generation WHERE event_record_id = :e"),
                {"e": kept.id},
            ).all()
        )
        assert rows == {ours.id: True, theirs.id: False}
        assert db.execute(
            text("SELECT event_record_id, data_source_id FROM workout_source_identity WHERE id = :i"),
            {"i": identity.id},
        ).one() == (kept.id, writer.id)

    def test_tombstoned_copy_is_neither_kept_nor_dropped(self, db: Session) -> None:
        legacy, writer = self._apple_writer_pair()
        tombstone = _workout(legacy, deleted_at=DELETED_AT)
        live = _workout(writer)

        result = merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        assert result["duplicate_events_removed"] == 0
        assert _scalar(db, "SELECT deleted_at FROM event_record WHERE id = :e", e=tombstone.id) == DELETED_AT
        assert _scalar(db, "SELECT deleted_at FROM event_record WHERE id = :e", e=live.id) is None


class TestStravaSources:
    def test_empty_device_model_is_renamed_in_place_with_its_rows(self, db: Session) -> None:
        user = UserFactory()
        blank = DataSourceFactory(user=user, provider=ProviderName.STRAVA, device_model="", source="strava")
        activity = _workout(blank, external_id="9001")
        generation = _owned_detail(activity)
        receipt = _strava_receipt(db, user.id, activity, "refresh-1")
        before = _owned_detail_totals(db)

        result = merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        assert result["renamed_sources"] == 1
        assert result["merged_sources"] == 0
        assert _scalar(db, "SELECT device_model FROM data_source WHERE id = :d", d=blank.id) is None
        assert _event_ids(db, blank.id) == {activity.id}
        assert _scalar(db, "SELECT event_record_id FROM workout_detail_generation WHERE id = :g", g=generation.id) == (
            activity.id
        )
        assert (
            _scalar(db, "SELECT event_record_id FROM strava_activity_refresh WHERE id = :r", r=receipt.id)
            == activity.id
        )
        assert _owned_detail_totals(db) == before

    def test_blank_and_null_device_model_cannot_both_exist(self, db: Session) -> None:
        """Why the '' -> NULL change is a rename and never a merge: uq_data_source_identity folds them."""
        user = UserFactory()
        DataSourceFactory(user=user, provider=ProviderName.STRAVA, device_model="", source="strava")

        with pytest.raises(IntegrityError), db.begin_nested():
            DataSourceFactory(user=user, provider=ProviderName.STRAVA, device_model=None, source="strava")

    def test_receipts_of_a_dropped_duplicate_follow_the_kept_activity(self, db: Session) -> None:
        user = UserFactory()
        named = DataSourceFactory(
            user=user, provider=ProviderName.STRAVA, device_model="Forerunner 965", source="strava"
        )
        unnamed = DataSourceFactory(user=user, provider=ProviderName.STRAVA, device_model=None, source="strava")
        kept = _workout(named, external_id="9002")
        dropped = _workout(unnamed, external_id="9002")
        receipt = _strava_receipt(db, user.id, dropped, "refresh-2")
        generation = _owned_detail(dropped, published=False)
        before = _owned_detail_totals(db)

        result = merge_duplicate_data_sources(db, dry_run=False)
        db.expire_all()

        assert result["duplicate_events_removed"] == 1
        assert _event_ids(db, unnamed.id) == set()
        assert _scalar(db, "SELECT event_record_id FROM strava_activity_refresh WHERE id = :r", r=receipt.id) == kept.id
        assert _scalar(db, "SELECT event_record_id FROM workout_detail_generation WHERE id = :g", g=generation.id) == (
            kept.id
        )
        assert _owned_detail_totals(db) == before
