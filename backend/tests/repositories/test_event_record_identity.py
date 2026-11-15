"""The (data_source, external_id) identity index and the data fix that precedes it."""

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models import DataTypeCoverage, EventRecord, User
from app.repositories.data_type_coverage_repository import _HELD_EVENT_SPANS, data_type_coverage_repository
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.telemetry_repository import TelemetryRepository
from app.repositories.user_repository import UserRepository
from app.schemas.enums import TimelineBucket
from app.schemas.model_crud.activities import EventRecordCreate, EventRecordQueryParams
from app.schemas.sync_status import DataTypeKind
from app.soft_delete import INCLUDE_DELETED
from tests.factories import DataSourceFactory

MIGRATION = (
    Path(__file__).resolve().parents[2]
    / "migrations"
    / "versions"
    / "2026_09_08_1000-event_record_identity_tombstone.py"
)
INDEX = "uq_event_record_source_external_id"
INDEX_SQL = text(
    f"CREATE UNIQUE INDEX {INDEX} ON event_record (data_source_id, external_id) WHERE external_id IS NOT NULL"
)


def _dedupe_statement() -> object:
    spec = importlib.util.spec_from_file_location("event_record_identity_migration", MIGRATION)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.DEDUPE_DUPLICATE_EXTERNAL_IDS


def _record(
    db: Session,
    data_source_id: object,
    external_id: str | None,
    created_at: datetime,
    start: datetime = datetime(2025, 3, 25, 17, 27, tzinfo=timezone.utc),
) -> EventRecord:
    record = EventRecord(
        id=uuid4(),
        external_id=external_id,
        data_source_id=data_source_id,
        category="workout",
        type="running",
        source_name="Apple Watch",
        duration_seconds=600,
        start_datetime=start,
        end_datetime=start + timedelta(minutes=10),
        created_at=created_at,
    )
    db.add(record)
    return record


class TestExternalIdIsUnique:
    def test_two_rows_cannot_share_one_external_id_on_a_data_source(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        _record(db, data_source.id, "SHARED-UUID", datetime(2025, 3, 25, tzinfo=timezone.utc))
        db.flush()

        duplicate = EventRecord(
            id=uuid4(),
            external_id="SHARED-UUID",
            data_source_id=data_source.id,
            category="workout",
            type="running",
            source_name="Apple Watch",
            duration_seconds=600,
            start_datetime=datetime(2025, 3, 26, 17, 27, tzinfo=timezone.utc),
            end_datetime=datetime(2025, 3, 26, 17, 37, tzinfo=timezone.utc),
        )
        db.add(duplicate)
        with pytest.raises(IntegrityError):
            db.flush()
        db.rollback()

    def test_rows_without_an_external_id_are_unconstrained(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        for offset in (0, 1):
            db.add(
                EventRecord(
                    id=uuid4(),
                    external_id=None,
                    data_source_id=data_source.id,
                    category="workout",
                    type="running",
                    source_name="Apple Watch",
                    duration_seconds=600,
                    start_datetime=datetime(2025, 3, 25 + offset, 17, 27, tzinfo=timezone.utc),
                    end_datetime=datetime(2025, 3, 25 + offset, 17, 37, tzinfo=timezone.utc),
                )
            )
        db.flush()


class TestMigrationDedupe:
    """The index cannot be created on a database that already holds duplicates."""

    def test_dedupe_keeps_the_oldest_row_and_lets_the_index_build(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        db.execute(text(f"DROP INDEX IF EXISTS {INDEX}"))

        oldest = _record(db, data_source.id, "DUP", datetime(2025, 3, 1, tzinfo=timezone.utc))
        newer = EventRecord(
            id=uuid4(),
            external_id="DUP",
            data_source_id=data_source.id,
            category="workout",
            type="running",
            source_name="Apple Watch",
            duration_seconds=600,
            start_datetime=datetime(2025, 3, 26, 17, 27, tzinfo=timezone.utc),
            end_datetime=datetime(2025, 3, 26, 17, 37, tzinfo=timezone.utc),
            created_at=datetime(2025, 3, 9, tzinfo=timezone.utc),
        )
        db.add(newer)
        db.flush()

        db.execute(_dedupe_statement())
        db.execute(INDEX_SQL)
        # The dedupe runs as raw SQL, so the identity map still holds the values
        # loaded before it; read the database, not the stale in-memory copies.
        db.expire_all()

        survivors = db.query(EventRecord).filter(EventRecord.external_id == "DUP").all()
        assert [record.id for record in survivors] == [oldest.id]

        tombstoned = (
            db.query(EventRecord).filter(EventRecord.id == newer.id).execution_options(**{INCLUDE_DELETED: True}).one()
        )
        assert tombstoned.deleted_at is not None, "a duplicate is tombstoned, never destroyed"
        assert tombstoned.external_id is None, "identity belongs to the surviving row"


class TestInBatchDuplicates:
    """Two rows in one batch that are the same workout must not reach one INSERT twice.

    Postgres refuses an ``ON CONFLICT DO UPDATE`` that would touch the same row
    twice, so an unguarded batch fails outright rather than deduplicating.
    """

    def _creator(
        self,
        data_source: object,
        external_id: str | None,
        start: datetime,
        *,
        record_id: UUID | None = None,
        duration_seconds: int = 600,
    ) -> EventRecordCreate:
        return EventRecordCreate(
            id=record_id or uuid4(),
            external_id=external_id,
            user_id=data_source.user_id,  # ty:ignore[unresolved-attribute]
            provider="apple",
            source=data_source.source,  # ty:ignore[unresolved-attribute]
            device_model=data_source.device_model,  # ty:ignore[unresolved-attribute]
            category="workout",
            type="running",
            source_name="Apple Watch",
            duration_seconds=duration_seconds,
            start_datetime=start,
            end_datetime=start + timedelta(minutes=10),
        )

    def test_the_same_workout_uuid_twice_in_one_batch_writes_one_row(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        repository = EventRecordRepository(EventRecord)
        start = datetime(2025, 4, 1, 6, 0, tzinfo=timezone.utc)

        first = self._creator(data_source, "HK-UUID-DUP", start)
        # The later occurrence is the newer version of the same session.
        second = self._creator(data_source, "HK-UUID-DUP", start, duration_seconds=900)

        result = repository.bulk_create(db, [first, second])
        db.flush()

        assert len(result.inserted_ids) == 1
        surviving_id = result.inserted_ids[0]
        assert surviving_id == first.id
        # Both detail payloads have to be able to find the row that was written.
        assert result.id_map[second.id] == surviving_id

        rows = db.query(EventRecord).filter_by(data_source_id=data_source.id).all()  # ty:ignore[unresolved-attribute]
        assert len(rows) == 1
        assert rows[0].duration_seconds == 900, "the last occurrence's values win"

    def test_three_duplicates_of_an_existing_record_insert_nothing_and_all_map(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        repository = EventRecordRepository(EventRecord)
        start = datetime(2025, 4, 2, 6, 0, tzinfo=timezone.utc)

        existing = _record(db, data_source.id, "HK-UUID-EXISTS", datetime(2025, 4, 2, tzinfo=timezone.utc), start=start)
        db.flush()

        creators = [self._creator(data_source, "HK-UUID-EXISTS", start) for _ in range(3)]
        result = repository.bulk_create(db, creators)
        db.flush()

        assert result.inserted_ids == []
        assert {*result.updated_ids, *result.unchanged_ids} == {existing.id}
        assert {creator.id: result.id_map.get(creator.id) for creator in creators} == {
            creator.id: existing.id for creator in creators
        }
        assert db.query(EventRecord).filter_by(data_source_id=data_source.id).count() == 1

    def test_the_same_window_twice_without_an_external_id_writes_one_row(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        repository = EventRecordRepository(EventRecord)
        start = datetime(2025, 4, 3, 6, 0, tzinfo=timezone.utc)

        first = self._creator(data_source, None, start)
        second = self._creator(data_source, None, start, duration_seconds=900)

        result = repository.bulk_create(db, [first, second])
        db.flush()

        assert len(result.inserted_ids) == 1
        assert result.id_map[second.id] == first.id
        assert db.query(EventRecord).filter_by(data_source_id=data_source.id).count() == 1

    @pytest.mark.parametrize("race_backstop", [False, True])
    @pytest.mark.parametrize("provider", ["apple", "strava"])
    def test_precision_replay_is_apple_only_even_at_the_insert_race_backstop(
        self, db: Session, race_backstop: bool, provider: str
    ) -> None:
        source = DataSourceFactory(provider=provider, source=provider)
        repository = EventRecordRepository(EventRecord)
        start = datetime(2026, 8, 16, 13, tzinfo=timezone.utc)
        record = _record(db, source.id, "PROVIDER-OBJECT", start, start=start)
        precise_end = record.end_datetime + timedelta(milliseconds=422)
        record.end_datetime = precise_end
        record.duration_seconds = 900
        db.flush()
        incoming = self._creator(source, "PROVIDER-OBJECT", start, duration_seconds=900).model_copy(
            update={"provider": provider}
        )
        if race_backstop:
            # Simulate the row becoming visible only at ON CONFLICT.
            with patch("app.repositories.event_record_identity_repository.resolve_existing_records", return_value={}):
                repository.bulk_create(db, [incoming])
        else:
            repository.bulk_create(db, [incoming])
        db.expire_all()
        expected_end = precise_end if provider == "apple" else incoming.end_datetime
        assert db.get(EventRecord, record.id).end_datetime == expected_end
        assert db.query(EventRecord).filter_by(data_source_id=source.id).count() == 1


class TestCorrectedWindowOwnedByAnotherRecord:
    """A writer that re-exports one session under a fresh UUID leaves two rows.

    Garmin Connect did this through HealthKit: the second copy landed with a
    millisecond end time, so the window key did not catch it. A later upload of
    that copy with the truncated end time would move it onto the first copy's
    window and fail the whole SDK batch on ``ix_event_record_source_time``.
    """

    def test_update_onto_a_window_owned_by_another_record_keeps_its_own_window(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        repository = EventRecordRepository(EventRecord)
        start = datetime(2026, 9, 12, 8, 0, 12, tzinfo=timezone.utc)
        end = start + timedelta(minutes=10)
        created_at = datetime(2026, 9, 12, tzinfo=timezone.utc)

        original = _record(db, data_source.id, "HK-UUID-ORIGINAL", created_at, start=start)
        reexport = _record(db, data_source.id, "HK-UUID-REEXPORT", created_at, start=start)
        reexport.end_datetime = end + timedelta(milliseconds=174)
        db.flush()

        incoming = EventRecordCreate(
            id=uuid4(),
            external_id="HK-UUID-REEXPORT",
            user_id=data_source.user_id,  # ty:ignore[unresolved-attribute]
            provider="apple",
            source=data_source.source,  # ty:ignore[unresolved-attribute]
            device_model=data_source.device_model,  # ty:ignore[unresolved-attribute]
            category="workout",
            type="running",
            source_name="Apple Watch",
            duration_seconds=900,
            start_datetime=start,
            end_datetime=end,
        )

        result = repository.bulk_create(db, [incoming])
        db.flush()

        assert result.inserted_ids == []
        assert result.id_map[incoming.id] == reexport.id
        db.expire_all()
        rows = {row.id: row for row in db.query(EventRecord).filter_by(data_source_id=data_source.id).all()}  # ty:ignore[unresolved-attribute]
        assert set(rows) == {original.id, reexport.id}
        assert rows[reexport.id].end_datetime == end + timedelta(milliseconds=174)
        assert rows[reexport.id].duration_seconds == 900, "non-window corrections still apply"
        assert rows[original.id].end_datetime == end


class TestTombstonedRecordsStayHiddenFromReaders:
    """Every event_record reader added upstream must skip ``deleted_at`` tombstones.

    ORM readers inherit the SoftDeletable loader criterion; raw-SQL readers carry
    an explicit ``deleted_at IS NULL``. Both are pinned here so a new reader that
    bypasses either shows up as a failure instead of a resurrected workout.
    """

    START = datetime(2026, 5, 4, 7, 0, tzinfo=timezone.utc)

    def _live_and_tombstoned(self, db: Session) -> tuple[object, EventRecord, EventRecord]:
        data_source = DataSourceFactory(source="apple")
        live = _record(db, data_source.id, "HK-LIVE", self.START, start=self.START)
        gone = _record(db, data_source.id, "HK-GONE", self.START, start=self.START + timedelta(days=1))
        gone.type = "cycling"
        gone.duration_seconds = 7200
        gone.deleted_at = self.START + timedelta(days=2)
        db.flush()
        return data_source, live, gone

    def test_aggregate_and_listing_readers_skip_tombstones(self, db: Session) -> None:
        data_source, live, _ = self._live_and_tombstoned(db)
        user_id = data_source.user_id  # ty:ignore[unresolved-attribute]
        repository = EventRecordRepository(EventRecord)
        params = EventRecordQueryParams(category="workout")

        count, duration, _, _ = repository.get_workout_totals(db, params, str(user_id))
        assert (count, duration) == (1, live.duration_seconds)

        records, total = repository.get_records_with_filters(db, params, str(user_id))
        assert total == 1
        assert [record.id for record, _ in records] == [live.id]

        assert repository.get_distinct_workout_types(db, user_id) == ["running"]
        assert sum(row[3] for row in repository.get_user_event_counts_by_provider(db, user_id)) == 1
        timeline = repository.get_user_workout_timeline_counts(db, user_id, TimelineBucket.DAY)
        assert [(key, count) for key, _, count in timeline] == [("running", 1)]

        live_workouts = db.execute(
            text("SELECT count(*) FROM event_record WHERE category = 'workout' AND deleted_at IS NULL")
        ).scalar_one()
        assert dict(repository.get_category_counts(db))["workout"] == live_workouts

    def test_select_from_and_correlated_subquery_readers_skip_tombstones(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        user_id = data_source.user_id  # ty:ignore[unresolved-attribute]
        cycle = _record(db, data_source.id, "HK-CYCLE", self.START, start=self.START)
        cycle.category = "menstrual_cycle"
        cycle.deleted_at = self.START
        db.flush()

        row = UserRepository(User).get_with_connection_summary(db, user_id)
        assert row is not None
        assert row.has_womens_health_data is False

        counts = TelemetryRepository._count_by_provider(db, EventRecord, category="menstrual_cycle")
        live_cycles = db.execute(
            text(
                "SELECT count(*) FROM event_record er JOIN data_source ds ON ds.id = er.data_source_id "
                "WHERE er.category = 'menstrual_cycle' AND er.deleted_at IS NULL AND ds.provider = 'apple'"
            )
        ).scalar_one()
        assert counts.get("apple", 0) == live_cycles

    def test_coverage_refresh_and_backfill_skip_tombstones(self, db: Session) -> None:
        data_source, live, gone = self._live_and_tombstoned(db)
        user_id = data_source.user_id  # ty:ignore[unresolved-attribute]
        db.add(
            DataTypeCoverage(
                user_id=user_id,
                provider="apple",
                data_type="workout",
                kind=DataTypeKind.EVENT,
                coverage_start=live.start_datetime,
                coverage_end=gone.end_datetime,
                last_written_at=gone.end_datetime,
            )
        )
        db.flush()

        data_type_coverage_repository.refresh_events(db, [(user_id, "apple", "workout")])
        db.expire_all()
        coverage = db.get(DataTypeCoverage, (user_id, "apple", "workout", DataTypeKind.EVENT))
        assert coverage is not None
        assert (coverage.coverage_start, coverage.coverage_end) == (live.start_datetime, live.end_datetime)

        held = db.execute(
            text(f"SELECT coverage_end FROM ({_HELD_EVENT_SPANS}) spans WHERE user_id = :user_id"),
            {"event": DataTypeKind.EVENT, "after": UUID(int=0), "upto": UUID(int=2**128 - 1), "user_id": user_id},
        ).scalar_one()
        assert held == live.end_datetime


class TestMealsKeepTheirOwnIdentity:
    """Meals share windows freely, so a window is never a meal's identity for a non-meal upsert."""

    def test_a_workout_on_a_meals_window_inserts_beside_the_meal(self, db: Session) -> None:
        data_source = DataSourceFactory(source="apple")
        start = datetime(2026, 6, 1, 12, 0, tzinfo=timezone.utc)
        meal = _record(db, data_source.id, "MEAL-1", start, start=start)
        meal.category = "meal"
        meal.type = "lunch"
        db.flush()

        incoming = TestInBatchDuplicates()._creator(data_source, None, start)
        result = EventRecordRepository(EventRecord).bulk_create(db, [incoming])
        db.flush()

        assert result.inserted_ids == [incoming.id]
        db.expire_all()
        assert db.get(EventRecord, meal.id).category == "meal"
        assert db.query(EventRecord).filter_by(data_source_id=data_source.id).count() == 2  # ty:ignore[unresolved-attribute]
