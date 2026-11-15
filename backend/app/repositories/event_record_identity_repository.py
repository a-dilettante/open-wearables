"""Circle fork: source-owned event record identity, tombstones and the identity-aware upsert.

Upstream's ``EventRecordRepository.bulk_create`` inserts with ``ON CONFLICT DO NOTHING`` on the
(data_source, start, end) window and hands back only the ids it inserted. A HealthKit workout,
however, has an identity of its own (its UUID, stored as ``external_id`` and guarded by the
partial unique index ``uq_event_record_source_external_id``) that survives a corrected window,
and its id is referenced by details, owned-detail generations and delivered webhooks. So the
fork resolves every incoming row onto the workout it is a new version of, corrects that row in
place (reviving a tombstone), and inserts only what is genuinely new.

``EventRecordRepository`` calls into this module from ``_fetch_existing`` and ``bulk_create``;
everything else here is fork-only.
"""

from collections.abc import Mapping, Sequence
from datetime import datetime
from types import MappingProxyType
from typing import Any, NamedTuple
from uuid import UUID

from sqlalchemy import ColumnElement, and_, case, func, literal_column, text, tuple_
from sqlalchemy import update as sa_update
from sqlalchemy.dialects.postgresql import insert

from app.database import DbSession
from app.models import DataSource, EventRecord, WorkoutSourceIdentity
from app.schemas.enums import EventCategory
from app.soft_delete import INCLUDE_DELETED

# Columns a later version of the same workout is allowed to correct. The
# primary key is deliberately absent: everything downstream references it.
EVENT_RECORD_UPSERT_COLUMNS = (
    "external_id",
    "category",
    "type",
    "source_name",
    "duration_seconds",
    "start_datetime",
    "end_datetime",
    "zone_offset",
)

WINDOW_COLUMNS = ("start_datetime", "end_datetime")

# PostgreSQL caps a statement at 65535 parameters; an event_record row binds 10 (11 with headroom).
INSERT_CHUNK_SIZE = 5_900

type RowValues = dict[str, Any]
type WindowKey = tuple[UUID, datetime, datetime]


class EventRecordUpsertResult(NamedTuple):
    """What a bulk upsert did, split by outcome so callers can react per row.

    ``unchanged_ids`` matters as much as the other two: a replayed batch must
    not announce a workout that nothing about has changed.
    """

    inserted_ids: list[UUID]
    updated_ids: list[UUID]
    unchanged_ids: list[UUID]
    # Requested id -> persisted id, for rows that resolved onto an existing
    # workout. Children (details, session values) must follow the persisted id.
    id_map: dict[UUID, UUID]
    # Persisted id -> the ``deleted_at`` the upsert cleared, for the workouts this
    # batch brought back from a tombstone. A subset of ``updated_ids``. A row a
    # concurrent writer revived under the ON CONFLICT backstop is not listed:
    # that statement cannot report what it overwrote.
    revived: Mapping[UUID, datetime] = MappingProxyType({})

    @classmethod
    def empty(cls) -> "EventRecordUpsertResult":
        return cls([], [], [], {})

    @property
    def persisted_ids(self) -> list[UUID]:
        return [*self.inserted_ids, *self.updated_ids, *self.unchanged_ids]

    @property
    def written_ids(self) -> set[UUID]:
        """Rows whose stored columns this batch wrote (inserted or corrected)."""
        return {*self.inserted_ids, *self.updated_ids}

    def persisted_id(self, requested_id: UUID) -> UUID:
        return self.id_map.get(requested_id, requested_id)


def fetch_existing(db_session: DbSession, data_source_id: UUID, creation: EventRecord) -> EventRecord | None:
    """The row a losing INSERT collided with, on either unique index.

    Tombstoned rows count: they still hold the identity, and a caller that
    just tried to write the same workout is looking at the same one.
    """
    window = (
        db_session.query(EventRecord)
        .filter(
            EventRecord.data_source_id == data_source_id,
            EventRecord.category != EventCategory.MEAL,
            EventRecord.start_datetime == creation.start_datetime,
            EventRecord.end_datetime == creation.end_datetime,
        )
        .execution_options(**{INCLUDE_DELETED: True})
        .one_or_none()
    )
    if window is not None or creation.external_id is None:
        return window
    return (
        db_session.query(EventRecord)
        .filter(EventRecord.data_source_id == data_source_id, EventRecord.external_id == creation.external_id)
        .execution_options(**{INCLUDE_DELETED: True})
        .one_or_none()
    )


def get_with_data_source(
    db_session: DbSession, record_id: UUID, include_deleted: bool = False
) -> tuple[EventRecord, DataSource] | None:
    """One record joined to the data source that produced it.

    ``include_deleted`` is what a lifecycle announcement needs: a tombstoned
    workout still has to be describable when its deletion is published.
    """
    query = db_session.query(EventRecord, DataSource).join(DataSource, EventRecord.data_source_id == DataSource.id)
    if include_deleted:
        query = query.execution_options(**{INCLUDE_DELETED: True})
    row = query.filter(EventRecord.id == record_id).one_or_none()
    return (row[0], row[1]) if row is not None else None


def get_many_with_data_source(
    db_session: DbSession, record_ids: Sequence[UUID]
) -> list[tuple[EventRecord, DataSource]]:
    """Batch variant of ``get_with_data_source``: one round trip for many records.

    A record whose data source is missing is simply absent from the result,
    the same way the single-record join returns ``None``.
    """
    if not record_ids:
        return []
    rows = (
        db_session.query(EventRecord, DataSource)
        .join(DataSource, EventRecord.data_source_id == DataSource.id)
        .filter(EventRecord.id.in_(record_ids))
        .all()
    )
    return [(record, data_source) for record, data_source in rows]


class _Resolution:
    """Assigns each pending row to the existing record it is a new version of, strongest identity first."""

    def __init__(self, db_session: DbSession, values_list: list[RowValues]) -> None:
        self.db_session = db_session
        self.resolved: dict[int, EventRecord] = {}
        self.claimed: set[UUID] = set()
        self.records_by_id: dict[UUID, EventRecord] = {}
        self.by_external: dict[tuple[UUID, str], list[int]] = {}
        self.by_window: dict[WindowKey, list[int]] = {}
        for index, values in enumerate(values_list):
            if values["external_id"]:
                self.by_external.setdefault((values["data_source_id"], values["external_id"]), []).append(index)
            self.by_window.setdefault(
                (values["data_source_id"], values["start_datetime"], values["end_datetime"]), []
            ).append(index)

    def claim(self, indexes: list[int], record: EventRecord) -> None:
        if record.id in self.claimed:
            return
        # Every index here shares one identity key, so they are in-batch
        # duplicates of the same workout and all of them resolve onto the
        # existing row. Claiming only the first would leave the rest to be
        # inserted, colliding on the very unique index this resolution
        # exists to avoid.
        unresolved = [index for index in indexes if index not in self.resolved]
        if not unresolved:
            return
        for index in unresolved:
            self.resolved[index] = record
        self.claimed.add(record.id)

    def _load(self, record_ids: set[UUID]) -> None:
        missing = record_ids - self.records_by_id.keys()
        if not missing:
            return
        rows = (
            self.db_session.query(EventRecord)
            .filter(EventRecord.id.in_(missing))
            .execution_options(**{INCLUDE_DELETED: True})
            .all()
        )
        self.records_by_id.update({row.id: row for row in rows})

    def by_source_identity(self) -> None:
        """1. ``workout_source_identity`` (data_source, HealthKit workout UUID): survives a corrected window."""
        if not self.by_external:
            return
        identity_rows = (
            self.db_session.query(WorkoutSourceIdentity)
            .filter(
                tuple_(WorkoutSourceIdentity.data_source_id, WorkoutSourceIdentity.healthkit_workout_uuid).in_(
                    list(self.by_external.keys())
                )
            )
            .all()
        )
        self._load({row.event_record_id for row in identity_rows})
        for row in identity_rows:
            record = self.records_by_id.get(row.event_record_id)
            key = (row.data_source_id, row.healthkit_workout_uuid)
            if record is not None and key in self.by_external:
                self.claim(self.by_external[key], record)

    def by_external_id(self) -> None:
        """2. ``event_record`` (data_source, external_id): the UUID stored on the record itself."""
        if not self.by_external:
            return
        matches = (
            self.db_session.query(EventRecord)
            .filter(tuple_(EventRecord.data_source_id, EventRecord.external_id).in_(list(self.by_external.keys())))
            .execution_options(**{INCLUDE_DELETED: True})
            .all()
        )
        for record in matches:
            self.claim(self.by_external[(record.data_source_id, record.external_id)], record)

    def by_window_key(self) -> None:
        """3. ``event_record`` (data_source, start, end): catches a re-export of one session under a fresh UUID."""
        unresolved = [
            key for key, indexes in self.by_window.items() if any(index not in self.resolved for index in indexes)
        ]
        if not unresolved:
            return
        matches = (
            self.db_session.query(EventRecord)
            .filter(
                tuple_(EventRecord.data_source_id, EventRecord.start_datetime, EventRecord.end_datetime).in_(
                    unresolved
                ),
                # Meals share windows freely (ix_event_record_source_time excludes them),
                # so a window is never a meal's identity.
                EventRecord.category != EventCategory.MEAL,
            )
            .execution_options(**{INCLUDE_DELETED: True})
            .all()
        )
        for record in matches:
            self.claim(self.by_window[(record.data_source_id, record.start_datetime, record.end_datetime)], record)


def resolve_existing_records(db_session: DbSession, values_list: list[RowValues]) -> dict[int, EventRecord]:
    """Map each pending row onto the workout it is a new version of, if any.

    Tombstoned rows are included on purpose: a re-upload of a workout the
    source previously deleted revives that row rather than minting a new id.
    """
    resolution = _Resolution(db_session, values_list)
    resolution.by_source_identity()
    resolution.by_external_id()
    resolution.by_window_key()
    return resolution.resolved


def _window_is_owned_by_another_record(
    db_session: DbSession, existing: EventRecord, values: RowValues, changes: RowValues
) -> bool:
    """Whether moving ``existing`` onto the incoming window would hit another row's window key."""
    if not any(column in changes for column in WINDOW_COLUMNS):
        return False
    owner = (
        db_session.query(EventRecord.id)
        .filter(
            EventRecord.data_source_id == existing.data_source_id,
            EventRecord.start_datetime == values["start_datetime"],
            EventRecord.end_datetime == values["end_datetime"],
            EventRecord.id != existing.id,
        )
        .execution_options(**{INCLUDE_DELETED: True})
        .first()
    )
    return owner is not None


def _end_preserving_apple_precision(
    apple_source_ids: set[UUID], external_id: Any, start: Any, end: Any
) -> ColumnElement[datetime]:
    """Keep a precise Apple end when the same object replays its truncated summary.

    Evaluated against the UPDATE target, including the INSERT race backstop,
    so a concurrent detail publication cannot lose its precision.
    """
    return case(
        (
            and_(
                EventRecord.data_source_id.in_(apple_source_ids),
                EventRecord.category == EventCategory.WORKOUT,
                EventRecord.external_id.is_not(None),
                EventRecord.external_id == external_id,
                EventRecord.start_datetime == start,
                func.date_trunc("second", EventRecord.end_datetime) == end,
            ),
            EventRecord.end_datetime,
        ),
        else_=end,
    )


def _is_truncated_apple_replay(existing: EventRecord, values: RowValues, apple_source_ids: set[UUID]) -> bool:
    return (
        existing.data_source_id in apple_source_ids
        and existing.category == EventCategory.WORKOUT
        and existing.external_id is not None
        and existing.external_id == values["external_id"]
        and existing.start_datetime == values["start_datetime"]
        and existing.end_datetime.replace(microsecond=0) == values["end_datetime"]
    )


def _dedupe_pending_inserts(pending_inserts: list[RowValues], id_map: dict[UUID, UUID]) -> list[RowValues]:
    """Collapse rows that would land on the same unique index inside one INSERT.

    Postgres refuses an ``ON CONFLICT DO UPDATE`` that touches the same row
    twice, so two rows carrying the same ``(data_source, external_id)`` -
    the same HealthKit workout sent twice in one payload - would fail the
    whole batch. They are one workout: the last occurrence's field values
    win (it is the newer version of the same session), the first
    occurrence's minted id survives, and every collapsed id is mapped onto
    it so details follow the row that is actually written.
    """
    surviving: dict[tuple[Any, ...], RowValues] = {}
    order: list[tuple[Any, ...]] = []
    for values in pending_inserts:
        if values["external_id"]:
            key: tuple[Any, ...] = ("external", values["data_source_id"], values["external_id"])
        else:
            key = ("window", values["data_source_id"], values["start_datetime"], values["end_datetime"])

        first = surviving.get(key)
        if first is None:
            surviving[key] = values
            order.append(key)
            continue

        minted = values["id"]
        surviving[key] = {**values, "id": first["id"]}
        if minted != first["id"]:
            id_map[minted] = first["id"]

    return [surviving[key] for key in order]


class _UpsertState:
    def __init__(self) -> None:
        self.inserted_ids: list[UUID] = []
        self.updated_ids: list[UUID] = []
        self.unchanged_ids: list[UUID] = []
        self.id_map: dict[UUID, UUID] = {}
        self.revived: dict[UUID, datetime] = {}

    def result(self) -> EventRecordUpsertResult:
        return EventRecordUpsertResult(
            self.inserted_ids, self.updated_ids, self.unchanged_ids, self.id_map, MappingProxyType(self.revived)
        )


def _update_existing(
    db_session: DbSession,
    state: _UpsertState,
    existing: EventRecord,
    values: RowValues,
    apple_source_ids: set[UUID],
) -> None:
    """Correct (or revive) one resolved record in place, keeping its id."""
    if values["id"] != existing.id:
        state.id_map[values["id"]] = existing.id

    changes = {
        column: values[column] for column in EVENT_RECORD_UPSERT_COLUMNS if values[column] != getattr(existing, column)
    }
    if _is_truncated_apple_replay(existing, values, apple_source_ids):
        changes.pop("end_datetime", None)
    if _window_is_owned_by_another_record(db_session, existing, values, changes):
        # The source re-exported one session under a fresh UUID, so the
        # corrected window already belongs to the other copy. Keep this
        # row's window rather than failing the whole upload on
        # ix_event_record_source_time.
        changes = {column: value for column, value in changes.items() if column not in WINDOW_COLUMNS}

    is_revived = existing.deleted_at is not None
    if not changes and not is_revived:
        state.unchanged_ids.append(existing.id)
        return
    if is_revived:
        state.revived[existing.id] = existing.deleted_at

    if "end_datetime" in changes and apple_source_ids:
        changes["end_datetime"] = _end_preserving_apple_precision(
            apple_source_ids, values["external_id"], values["start_datetime"], values["end_datetime"]
        )
    db_session.execute(sa_update(EventRecord).where(EventRecord.id == existing.id).values(**changes, deleted_at=None))
    state.updated_ids.append(existing.id)


def _insert_with_external_ids(
    db_session: DbSession, state: _UpsertState, rows: list[RowValues], apple_source_ids: set[UUID]
) -> None:
    """INSERT rows carrying a source identity; ON CONFLICT is the race backstop on that identity."""
    minted_by_external = {(values["data_source_id"], values["external_id"]): values["id"] for values in rows}
    stmt = insert(EventRecord).values(rows)
    stmt = stmt.on_conflict_do_update(
        index_elements=["data_source_id", "external_id"],
        index_where=text("external_id IS NOT NULL"),
        set_={
            **{column: stmt.excluded[column] for column in EVENT_RECORD_UPSERT_COLUMNS},
            "end_datetime": _end_preserving_apple_precision(
                apple_source_ids, stmt.excluded.external_id, stmt.excluded.start_datetime, stmt.excluded.end_datetime
            ),
            "deleted_at": None,
        },
    )
    result = db_session.execute(
        stmt.returning(
            EventRecord.id,
            EventRecord.data_source_id,
            EventRecord.external_id,
            literal_column("xmax = 0").label("was_inserted"),
        )
    )
    for record_id, data_source_id, external_id, was_inserted in result.fetchall():
        (state.inserted_ids if was_inserted else state.updated_ids).append(record_id)
        minted = minted_by_external.get((data_source_id, external_id))
        if minted is not None and minted != record_id:
            state.id_map[minted] = record_id


def _insert_by_window(db_session: DbSession, state: _UpsertState, rows: list[RowValues]) -> None:
    """INSERT rows without a source identity, keyed on their window as upstream does."""
    minted_by_window: dict[WindowKey, UUID] = {
        (values["data_source_id"], values["start_datetime"], values["end_datetime"]): values["id"] for values in rows
    }
    stmt = (
        insert(EventRecord)
        .values(rows)
        .on_conflict_do_nothing(
            index_elements=["data_source_id", "start_datetime", "end_datetime"],
            index_where=text(f"category <> '{EventCategory.MEAL}'"),
        )
    )
    result = db_session.execute(
        stmt.returning(EventRecord.id, EventRecord.data_source_id, EventRecord.start_datetime, EventRecord.end_datetime)
    )
    returned_windows: set[WindowKey] = set()
    for record_id, data_source_id, start_datetime, end_datetime in result.fetchall():
        state.inserted_ids.append(record_id)
        returned_windows.add((data_source_id, start_datetime, end_datetime))

    # DO NOTHING returns nothing for a row a concurrent writer inserted
    # between the identity resolution and this statement. Without this
    # lookup the minted id would be handed back to the caller and its
    # details would be written against a row that does not exist.
    unmapped = [key for key in minted_by_window if key not in returned_windows]
    if not unmapped:
        return
    existing_rows = (
        db_session.query(
            EventRecord.id, EventRecord.data_source_id, EventRecord.start_datetime, EventRecord.end_datetime
        )
        .filter(
            tuple_(EventRecord.data_source_id, EventRecord.start_datetime, EventRecord.end_datetime).in_(unmapped),
            EventRecord.category != EventCategory.MEAL,
        )
        .execution_options(**{INCLUDE_DELETED: True})
        .all()
    )
    for record_id, data_source_id, start_datetime, end_datetime in existing_rows:
        minted = minted_by_window.get((data_source_id, start_datetime, end_datetime))
        if minted is None:
            continue
        state.unchanged_ids.append(record_id)
        if minted != record_id:
            state.id_map[minted] = record_id


def upsert_event_records(
    db_session: DbSession, values_list: list[RowValues], apple_source_ids: set[UUID]
) -> EventRecordUpsertResult:
    """Insert new non-meal records and correct the ones that already exist, keeping their ids.

    An event record id is referenced by its detail row, its owned-detail
    generations and its outgoing webhooks, so a corrected or replayed upload
    must never re-mint one. ``apple_source_ids`` are the data sources whose
    HealthKit end precision must survive a truncated replay.
    """
    state = _UpsertState()
    # Resolve identity first so an existing workout is updated in place
    # rather than colliding on one of the two unique indexes.
    existing_by_index = resolve_existing_records(db_session, values_list)

    pending_inserts: list[RowValues] = []
    for index, values in enumerate(values_list):
        existing = existing_by_index.get(index)
        if existing is None:
            pending_inserts.append(values)
        else:
            _update_existing(db_session, state, existing, values, apple_source_ids)

    pending_inserts = _dedupe_pending_inserts(pending_inserts, state.id_map)
    for i in range(0, len(pending_inserts), INSERT_CHUNK_SIZE):
        chunk = pending_inserts[i : i + INSERT_CHUNK_SIZE]
        with_external = [values for values in chunk if values["external_id"]]
        without_external = [values for values in chunk if not values["external_id"]]
        if with_external:
            _insert_with_external_ids(db_session, state, with_external, apple_source_ids)
        if without_external:
            _insert_by_window(db_session, state, without_external)

    return state.result()
