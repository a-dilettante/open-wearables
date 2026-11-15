"""Circle fork: the SoftDeletable listener under SQLAlchemy 2.1 (R9).

``app.database._exclude_soft_deleted`` adds ``deleted_at IS NULL`` to every ORM SELECT through
``with_loader_criteria``. These tests pin each way an ORM read can reach ``event_record`` - a
plain select, the legacy Query, ``Session.get``, lazy, select-in and joined relationship loads, a
column-only select and a subquery - plus the ``INCLUDE_DELETED`` opt-in, and record that Core
(table-level) statements bypass the listener, which is why raw-SQL readers state the filter.
"""

from datetime import datetime, timezone
from uuid import UUID

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session, joinedload, selectinload

from app.models import DataSource, EventRecord, WorkoutDetails
from app.soft_delete import INCLUDE_DELETED
from tests.factories import DataSourceFactory, EventRecordFactory

TOMBSTONED_AT = datetime(2026, 5, 6, tzinfo=timezone.utc)


@pytest.fixture
def source_with_tombstone(db: Session) -> tuple[DataSource, EventRecord, EventRecord]:
    """A data source holding one live workout and one tombstoned workout, flushed and evicted from the session."""
    source = DataSourceFactory()
    live = EventRecordFactory(data_source=source, start_datetime=datetime(2026, 5, 4, 7, tzinfo=timezone.utc))
    gone = EventRecordFactory(data_source=source, start_datetime=datetime(2026, 5, 5, 7, tzinfo=timezone.utc))
    gone.deleted_at = TOMBSTONED_AT
    db.add(WorkoutDetails(record_id=gone.id, heart_rate_max=180))
    db.flush()
    db.expunge_all()
    return source, live, gone


def _ids(records: list[EventRecord]) -> set[UUID]:
    return {record.id for record in records}


class TestOrmReadsSkipTombstones:
    def test_select_and_query(
        self, db: Session, source_with_tombstone: tuple[DataSource, EventRecord, EventRecord]
    ) -> None:
        source, live, _ = source_with_tombstone

        selected = db.execute(select(EventRecord).where(EventRecord.data_source_id == source.id)).scalars().all()
        queried = db.query(EventRecord).filter(EventRecord.data_source_id == source.id).all()

        assert _ids(selected) == {live.id}
        assert _ids(queried) == {live.id}

    def test_session_get_of_an_evicted_tombstone_is_none(
        self, db: Session, source_with_tombstone: tuple[DataSource, EventRecord, EventRecord]
    ) -> None:
        _, live, gone = source_with_tombstone

        assert db.get(EventRecord, live.id) is not None
        assert db.get(EventRecord, gone.id) is None

    def test_column_select_count_and_subquery(
        self, db: Session, source_with_tombstone: tuple[DataSource, EventRecord, EventRecord]
    ) -> None:
        source, live, _ = source_with_tombstone

        ids = db.execute(select(EventRecord.id).where(EventRecord.data_source_id == source.id)).scalars().all()
        count = db.execute(
            select(func.count()).select_from(EventRecord).where(EventRecord.data_source_id == source.id)
        ).scalar_one()
        in_subquery = (
            db.execute(
                select(DataSource.id).where(
                    DataSource.id == source.id,
                    DataSource.id.in_(select(EventRecord.data_source_id).where(EventRecord.type == "running")),
                )
            )
            .scalars()
            .all()
        )
        # The detail of the tombstoned workout, reached through a join to its record.
        joined_details = (
            db.query(WorkoutDetails)
            .join(EventRecord, EventRecord.id == WorkoutDetails.record_id)
            .filter(EventRecord.data_source_id == source.id)
            .all()
        )

        assert set(ids) == {live.id}
        assert count == 1
        assert in_subquery == [source.id]
        assert joined_details == []

    def test_relationship_loads(
        self, db: Session, source_with_tombstone: tuple[DataSource, EventRecord, EventRecord]
    ) -> None:
        source, live, _ = source_with_tombstone

        lazy = db.get(DataSource, source.id)
        assert lazy is not None
        assert _ids(lazy.event_records) == {live.id}
        db.expunge_all()

        by_selectin = db.execute(
            select(DataSource).where(DataSource.id == source.id).options(selectinload(DataSource.event_records))
        ).scalar_one()
        assert _ids(by_selectin.event_records) == {live.id}
        db.expunge_all()

        by_join = (
            db.execute(
                select(DataSource).where(DataSource.id == source.id).options(joinedload(DataSource.event_records))
            )
            .unique()
            .scalar_one()
        )
        assert _ids(by_join.event_records) == {live.id}

    def test_include_deleted_opts_in(
        self, db: Session, source_with_tombstone: tuple[DataSource, EventRecord, EventRecord]
    ) -> None:
        source, live, gone = source_with_tombstone

        everything = (
            db.execute(
                select(EventRecord)
                .where(EventRecord.data_source_id == source.id)
                .execution_options(**{INCLUDE_DELETED: True})
            )
            .scalars()
            .all()
        )

        assert _ids(everything) == {live.id, gone.id}


class TestCoreStatementsBypassTheListener:
    def test_a_table_level_select_sees_the_tombstone(
        self, db: Session, source_with_tombstone: tuple[DataSource, EventRecord, EventRecord]
    ) -> None:
        """Why raw-SQL and Core readers must say ``deleted_at IS NULL`` themselves."""
        source, live, gone = source_with_tombstone
        table = EventRecord.__table__

        rows = db.execute(select(table.c.id).where(table.c.data_source_id == source.id)).scalars().all()

        assert set(rows) == {live.id, gone.id}
