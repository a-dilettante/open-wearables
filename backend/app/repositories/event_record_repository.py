import contextlib
from collections.abc import Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, NamedTuple
from uuid import UUID

from sqlalchemy import UUID as SQL_UUID
from sqlalchemy import (
    ColumnElement,
    Date,
    Integer,
    Interval,
    String,
    and_,
    asc,
    case,
    cast,
    delete,
    desc,
    func,
    lateral,
    literal,
    literal_column,
    or_,
    select,
    text,
    true,
    tuple_,
)
from sqlalchemy import update as sa_update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import InstrumentedAttribute, Query, selectinload

from app.database import INCLUDE_DELETED, DbSession
from app.models import (
    DataPointSeries,
    DataSource,
    EventRecord,
    SleepDetails,
    WorkoutDetails,
    WorkoutSourceIdentity,
)
from app.repositories.data_source_repository import DATA_SOURCE_FIELDS, DataSourceIdentity, DataSourceRepository
from app.repositories.data_type_coverage_repository import data_type_coverage_repository
from app.repositories.repositories import (
    CrudRepository,
    exclude_unreceipted_strava_source,
    source_filter_conditions,
    source_priority_order,
    utc_bucket_start,
)
from app.schemas.data_type_coverage import CoverageSpan
from app.schemas.enums import DeviceType, ProviderName, SeriesType, TimelineBucket, get_series_type_id
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordQueryParams,
    EventRecordUpdate,
)
from app.schemas.sync_status import DataTypeKind
from app.utils.exceptions import handle_exceptions
from app.utils.pagination import decode_cursor


def _nap_condition(is_nap: bool) -> ColumnElement[bool]:
    """Match sleep records by nap flag; a missing detail row or NULL flag counts as main sleep."""
    flagged_nap = EventRecord.sleep_detail.has(SleepDetails.is_nap.is_(True))
    return flagged_nap if is_nap else ~flagged_nap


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


class EventRecordUpsertResult(NamedTuple):
    """What a bulk upsert did, split by outcome so callers can react per row.

    ``unchanged_ids`` matters as much as the other two: a replayed batch must
    not announce a workout that nothing about has changed.
    """

    inserted_ids: list[UUID]
    updated_ids: list[UUID]
    unchanged_ids: list[UUID]
    # Requested id -> persisted id, for rows that resolved onto an existing
    # workout. Children (details) must follow the persisted id.
    id_map: dict[UUID, UUID]

    @property
    def persisted_ids(self) -> list[UUID]:
        return [*self.inserted_ids, *self.updated_ids, *self.unchanged_ids]


# Event columns the workout responses mask for Strava (see ``EventRecordService``). Filtering,
# sorting or grouping on the stored value would disclose what the response withholds.
_STRAVA_MASKED_SORT_COLUMNS = frozenset({"type", "duration_seconds"})


def _served_event_column(column: InstrumentedAttribute) -> ColumnElement:
    """``column`` as a workout read serves it: NULL for Strava rows. Assumes ``DataSource`` is joined."""
    return case((DataSource.provider == ProviderName.STRAVA, None), else_=column)


class EventRecordRepository(
    CrudRepository[EventRecord, EventRecordCreate, EventRecordUpdate],
):
    def __init__(self, model: type[EventRecord]):
        super().__init__(model)
        self.data_source_repo = DataSourceRepository()

    def _build_creation(
        self, db_session: DbSession, creator: EventRecordCreate
    ) -> tuple[UUID, ProviderName, EventRecord]:
        """Resolve the data source and build the ORM object without touching the session."""
        provider = self.data_source_repo.provider_of(creator)
        if creator.data_source_id:
            data_source_id = creator.data_source_id
            # The referenced source decides the provider, whatever the payload claims:
            # it is what the record is filed under, so coverage must agree with it.
            existing = db_session.get(DataSource, data_source_id)
            if existing is not None:
                # Loaded as a plain str: the column is String, not an enum type.
                with contextlib.suppress(ValueError):
                    provider = ProviderName(existing.provider)
        else:
            data_source = self.data_source_repo.ensure_for_creator(
                db_session, creator, original_source_name=creator.source
            )
            data_source_id = data_source.id

        creation_data = creator.model_dump(exclude=set(DATA_SOURCE_FIELDS))
        creation_data["data_source_id"] = data_source_id
        return data_source_id, provider, self.model(**creation_data)

    def _fetch_existing(self, db_session: DbSession, data_source_id: UUID, creation: EventRecord) -> EventRecord | None:
        """The row a losing INSERT collided with, on either unique index.

        Tombstoned rows count: they still hold the identity, and a caller that
        just tried to write the same workout is looking at the same one.
        """
        window = (
            db_session.query(self.model)
            .filter(
                self.model.data_source_id == data_source_id,
                self.model.category != "meal",
                self.model.start_datetime == creation.start_datetime,
                self.model.end_datetime == creation.end_datetime,
            )
            .execution_options(**{INCLUDE_DELETED: True})
            .one_or_none()
        )
        if window is not None or creation.external_id is None:
            return window
        return (
            db_session.query(self.model)
            .filter(
                self.model.data_source_id == data_source_id,
                self.model.external_id == creation.external_id,
            )
            .execution_options(**{INCLUDE_DELETED: True})
            .one_or_none()
        )

    def get_by_external_id(
        self,
        db_session: DbSession,
        user_id: UUID,
        external_id: str,
        source: str | None = None,
        provider: str | None = None,
    ) -> EventRecord | None:
        """Find a single EventRecord by its provider-assigned external_id."""
        query = (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user_id, self.model.external_id == external_id)
        )
        if source is not None:
            query = query.filter(DataSource.source == source)
        if provider is not None:
            query = query.filter(DataSource.provider == provider)
        return query.one_or_none()

    def delete_by_external_id(
        self,
        db_session: DbSession,
        user_id: UUID,
        external_id: str,
        source: str | None = None,
        provider: str | None = None,
    ) -> int:
        """Delete EventRecord(s) matching external_id for a user in a single query.

        Returns the number of rows deleted.
        """
        source_ids_query = db_session.query(DataSource.id).filter(DataSource.user_id == user_id)
        if source is not None:
            source_ids_query = source_ids_query.filter(DataSource.source == source)
        if provider is not None:
            source_ids_query = source_ids_query.filter(DataSource.provider == provider)

        deleted = db_session.execute(
            delete(self.model)
            .where(
                self.model.external_id == external_id,
                self.model.data_source_id.in_(source_ids_query.scalar_subquery()),
            )
            .returning(self.model.data_source_id, self.model.category)
        ).all()
        if deleted:
            providers = {
                source_id: provider
                for source_id, provider in db_session.execute(
                    select(DataSource.id, DataSource.provider).where(
                        DataSource.id.in_({row.data_source_id for row in deleted})
                    )
                )
            }
            data_type_coverage_repository.refresh_events(
                db_session, [(user_id, providers[row.data_source_id], row.category) for row in deleted]
            )
        db_session.commit()
        return len(deleted)

    @handle_exceptions
    def create(self, db_session: DbSession, creator: EventRecordCreate) -> EventRecord:
        data_source_id, provider, creation = self._build_creation(db_session, creator)
        try:
            db_session.add(creation)
            self._record_coverage(db_session, [(creator, provider)])
            db_session.commit()
            db_session.refresh(creation)
            return creation
        except IntegrityError:
            db_session.rollback()
            if existing := self._fetch_existing(db_session, data_source_id, creation):
                return existing
            raise

    def create_and_flush(self, db_session: DbSession, creator: EventRecordCreate) -> EventRecord:
        """Like create() but flushes instead of committing; caller is responsible for the commit.

        Uses a savepoint for IntegrityError handling so a conflict rolls back only
        the INSERT and leaves the outer transaction intact.
        """
        data_source_id, provider, creation = self._build_creation(db_session, creator)
        nested = db_session.begin_nested()
        try:
            db_session.add(creation)
            db_session.flush()
            nested.commit()
        except IntegrityError:
            nested.rollback()
            if existing := self._fetch_existing(db_session, data_source_id, creation):
                return existing
            raise
        self._record_coverage(db_session, [(creator, provider)])
        return creation

    def _resolve_existing_records(
        self,
        db_session: DbSession,
        values_list: list[dict[str, Any]],
    ) -> dict[int, EventRecord]:
        """Map each pending row onto the workout it is a new version of, if any.

        Precedence, strongest identity first:

        1. ``workout_source_identity`` (data_source, HealthKit workout UUID) -
           the identity the source itself owns, which survives a corrected time
           window.
        2. ``event_record`` (data_source, external_id) - the same UUID as stored
           on the record before identities were captured separately.
        3. ``event_record`` (data_source, start, end) - the legacy window key,
           which is what catches a writer that re-exports the same session under
           a fresh UUID.

        Tombstoned rows are included on purpose: a re-upload of a workout the
        source previously deleted revives that row rather than minting a new id.
        """
        by_external: dict[tuple[UUID, str | None], list[int]] = {}
        by_window: dict[tuple[UUID, datetime, datetime], list[int]] = {}
        for index, values in enumerate(values_list):
            if values["external_id"]:
                by_external.setdefault((values["data_source_id"], values["external_id"]), []).append(index)
            by_window.setdefault(
                (values["data_source_id"], values["start_datetime"], values["end_datetime"]), []
            ).append(index)

        resolved: dict[int, EventRecord] = {}
        claimed: set[UUID] = set()

        def claim(indexes: list[int], record: EventRecord) -> None:
            if record.id in claimed:
                return
            # Every index here shares one identity key, so they are in-batch
            # duplicates of the same workout and all of them resolve onto the
            # existing row. Claiming only the first would leave the rest to be
            # inserted, colliding on the very unique index this resolution
            # exists to avoid.
            unresolved = [index for index in indexes if index not in resolved]
            if not unresolved:
                return
            for index in unresolved:
                resolved[index] = record
            claimed.add(record.id)

        records_by_id: dict[UUID, EventRecord] = {}

        def load(record_ids: set[UUID]) -> None:
            missing = record_ids - records_by_id.keys()
            if not missing:
                return
            rows = (
                db_session.query(self.model)
                .filter(self.model.id.in_(missing))
                .execution_options(**{INCLUDE_DELETED: True})
                .all()
            )
            records_by_id.update({row.id: row for row in rows})

        if by_external:
            identity_rows = (
                db_session.query(WorkoutSourceIdentity)
                .filter(
                    tuple_(WorkoutSourceIdentity.data_source_id, WorkoutSourceIdentity.healthkit_workout_uuid).in_(
                        list(by_external.keys())
                    )
                )
                .all()
            )
            load({row.event_record_id for row in identity_rows})
            for row in identity_rows:
                record = records_by_id.get(row.event_record_id)
                key = (row.data_source_id, row.healthkit_workout_uuid)
                if record is not None and key in by_external:
                    claim(by_external[key], record)

            external_matches = (
                db_session.query(self.model)
                .filter(tuple_(self.model.data_source_id, self.model.external_id).in_(list(by_external.keys())))
                .execution_options(**{INCLUDE_DELETED: True})
                .all()
            )
            for record in external_matches:
                claim(by_external[(record.data_source_id, record.external_id)], record)

        unresolved_windows = [
            key for key, indexes in by_window.items() if any(index not in resolved for index in indexes)
        ]
        if unresolved_windows:
            window_matches = (
                db_session.query(self.model)
                .filter(
                    tuple_(self.model.data_source_id, self.model.start_datetime, self.model.end_datetime).in_(
                        unresolved_windows
                    ),
                    # Meals share windows freely (ix_event_record_source_time excludes them),
                    # so a window is never a meal's identity.
                    self.model.category != "meal",
                )
                .execution_options(**{INCLUDE_DELETED: True})
                .all()
            )
            for record in window_matches:
                claim(by_window[(record.data_source_id, record.start_datetime, record.end_datetime)], record)

        return resolved

    def _window_is_owned_by_another_record(
        self,
        db_session: DbSession,
        existing: EventRecord,
        values: dict[str, Any],
        changes: dict[str, Any],
    ) -> bool:
        """Whether moving ``existing`` onto the incoming window would hit another row's window key."""
        if not any(column in changes for column in WINDOW_COLUMNS):
            return False
        owner = (
            db_session.query(self.model.id)
            .filter(
                self.model.data_source_id == existing.data_source_id,
                self.model.start_datetime == values["start_datetime"],
                self.model.end_datetime == values["end_datetime"],
                self.model.id != existing.id,
            )
            .execution_options(**{INCLUDE_DELETED: True})
            .first()
        )
        return owner is not None

    def _end_preserving_apple_precision(
        self,
        apple_source_ids: set[UUID],
        external_id: Any,
        start: Any,
        end: Any,
    ) -> ColumnElement[datetime]:
        """Keep a precise Apple end when the same object replays its truncated summary.

        Evaluate against the UPDATE target, including the INSERT race backstop,
        so a concurrent detail publication cannot lose its precision.
        """
        return case(
            (
                and_(
                    self.model.data_source_id.in_(apple_source_ids),
                    self.model.category == "workout",
                    self.model.external_id.is_not(None),
                    self.model.external_id == external_id,
                    self.model.start_datetime == start,
                    func.date_trunc("second", self.model.end_datetime) == end,
                ),
                self.model.end_datetime,
            ),
            else_=end,
        )

    @staticmethod
    def _dedupe_pending_inserts(
        pending_inserts: list[dict[str, Any]],
        id_map: dict[UUID, UUID],
    ) -> list[dict[str, Any]]:
        """Collapse rows that would land on the same unique index inside one INSERT.

        Postgres refuses an ``ON CONFLICT DO UPDATE`` that touches the same row
        twice, so two rows carrying the same ``(data_source, external_id)`` -
        the same HealthKit workout sent twice in one payload - would fail the
        whole batch. They are one workout: the last occurrence's field values
        win (it is the newer version of the same session), the first
        occurrence's minted id survives, and every collapsed id is mapped onto
        it so details follow the row that is actually written.
        """
        surviving: dict[tuple[Any, ...], dict[str, Any]] = {}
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

    def _resolve_values(self, db_session: DbSession, creators: list[EventRecordCreate]) -> list[dict]:
        """Resolve data sources in batch and build event_record row values."""
        identity_to_source_id = self.data_source_repo.resolve_creators(db_session, creators)

        values_list: list[dict[str, Any]] = []
        for creator in creators:
            source_id = identity_to_source_id.get(DataSourceIdentity.of(creator))

            if not source_id:
                continue

            values_list.append(
                {
                    "id": creator.id,
                    "external_id": creator.external_id,
                    "data_source_id": source_id,
                    "category": creator.category,
                    "type": creator.type,
                    "source_name": creator.source_name,
                    "duration_seconds": creator.duration_seconds,
                    "start_datetime": creator.start_datetime,
                    "end_datetime": creator.end_datetime,
                    "zone_offset": creator.zone_offset,
                }
            )
        return values_list

    @handle_exceptions
    def bulk_create(
        self,
        db_session: DbSession,
        creators: list[EventRecordCreate],
    ) -> EventRecordUpsertResult:
        """Insert new non-meal records and update the ones that already exist, keeping their ids.

        An event record id is referenced by its detail row, its owned-detail
        generations and its outgoing webhooks, so a corrected or replayed upload
        must never re-mint one. Meals go through ``bulk_upsert_meals``.
        """
        if not creators:
            return EventRecordUpsertResult([], [], [], {})

        values_list = self._resolve_values(db_session, creators)
        if not values_list:
            return EventRecordUpsertResult([], [], [], {})

        # HealthKit end-precision preservation applies only to Apple sources.
        apple_creator_ids = {c.id for c in creators if self.data_source_repo.provider_of(c) == ProviderName.APPLE}
        apple_source_ids = {values["data_source_id"] for values in values_list if values["id"] in apple_creator_ids}

        # Resolve identity first so an existing workout is updated in place
        #    rather than colliding on one of the two unique indexes.
        existing_by_index = self._resolve_existing_records(db_session, values_list)

        updated_ids: list[UUID] = []
        unchanged_ids: list[UUID] = []
        id_map: dict[UUID, UUID] = {}
        pending_inserts: list[dict[str, Any]] = []
        for index, values in enumerate(values_list):
            existing = existing_by_index.get(index)
            if existing is None:
                pending_inserts.append(values)
                continue

            if values["id"] != existing.id:
                id_map[values["id"]] = existing.id

            changes = {
                column: values[column]
                for column in EVENT_RECORD_UPSERT_COLUMNS
                if values[column] != getattr(existing, column)
            }
            if (
                existing.data_source_id in apple_source_ids
                and existing.category == "workout"
                and existing.external_id is not None
                and existing.external_id == values["external_id"]
                and existing.start_datetime == values["start_datetime"]
                and existing.end_datetime.replace(microsecond=0) == values["end_datetime"]
            ):
                changes.pop("end_datetime", None)
            if self._window_is_owned_by_another_record(db_session, existing, values, changes):
                # The source re-exported one session under a fresh UUID, so the
                # corrected window already belongs to the other copy. Keep this
                # row's window rather than failing the whole upload on
                # ix_event_record_source_time.
                changes = {column: value for column, value in changes.items() if column not in WINDOW_COLUMNS}

            revived = existing.deleted_at is not None
            if not changes and not revived:
                unchanged_ids.append(existing.id)
                continue

            if "end_datetime" in changes and apple_source_ids:
                changes["end_datetime"] = self._end_preserving_apple_precision(
                    apple_source_ids, values["external_id"], values["start_datetime"], values["end_datetime"]
                )
            db_session.execute(
                sa_update(self.model).where(self.model.id == existing.id).values(**changes, deleted_at=None)
            )
            updated_ids.append(existing.id)

        # Batch insert. ON CONFLICT is the race backstop only - a conflict
        #    here means a concurrent writer inserted the same workout between the
        #    resolution above and this statement, so the winner's row is updated
        #    and its id (not the one we minted) is what the caller must use.
        pending_inserts = self._dedupe_pending_inserts(pending_inserts, id_map)

        # Chunk to stay under PostgreSQL's 65535 parameter limit (11 params/row → max ~5957 rows)
        chunk_size = 5_900
        inserted_ids: list[UUID] = []
        for i in range(0, len(pending_inserts), chunk_size):
            chunk = pending_inserts[i : i + chunk_size]
            with_external = [values for values in chunk if values["external_id"]]
            without_external = [values for values in chunk if not values["external_id"]]

            minted_by_external = {(values["data_source_id"], values["external_id"]): values["id"] for values in chunk}

            if with_external:
                stmt = insert(self.model).values(with_external)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["data_source_id", "external_id"],
                    index_where=text("external_id IS NOT NULL"),
                    set_={
                        **{column: stmt.excluded[column] for column in EVENT_RECORD_UPSERT_COLUMNS},
                        "end_datetime": self._end_preserving_apple_precision(
                            apple_source_ids,
                            stmt.excluded.external_id,
                            stmt.excluded.start_datetime,
                            stmt.excluded.end_datetime,
                        ),
                        "deleted_at": None,
                    },
                )
                result = db_session.execute(
                    stmt.returning(
                        self.model.id,
                        self.model.data_source_id,
                        self.model.external_id,
                        literal_column("xmax = 0").label("was_inserted"),
                    )
                )
                for record_id, data_source_id, external_id, was_inserted in result.fetchall():
                    (inserted_ids if was_inserted else updated_ids).append(record_id)
                    minted = minted_by_external.get((data_source_id, external_id))
                    if minted is not None and minted != record_id:
                        id_map[minted] = record_id

            if without_external:
                minted_by_window = {
                    (values["data_source_id"], values["start_datetime"], values["end_datetime"]): values["id"]
                    for values in without_external
                }
                stmt = (
                    insert(self.model)
                    .values(without_external)
                    .on_conflict_do_nothing(
                        index_elements=["data_source_id", "start_datetime", "end_datetime"],
                        index_where=text("category <> 'meal'"),
                    )
                )
                result = db_session.execute(
                    stmt.returning(
                        self.model.id,
                        self.model.data_source_id,
                        self.model.start_datetime,
                        self.model.end_datetime,
                    )
                )
                returned_windows: set[tuple[UUID, datetime, datetime]] = set()
                for record_id, data_source_id, start_datetime, end_datetime in result.fetchall():
                    inserted_ids.append(record_id)
                    returned_windows.add((data_source_id, start_datetime, end_datetime))

                # DO NOTHING returns nothing for a row a concurrent writer inserted
                # between the identity resolution above and this statement. Without
                # this lookup the minted id would be handed back to the caller and
                # its details would be written against a row that does not exist.
                unmapped = [key for key in minted_by_window if key not in returned_windows]
                if unmapped:
                    existing_rows = (
                        db_session.query(
                            self.model.id,
                            self.model.data_source_id,
                            self.model.start_datetime,
                            self.model.end_datetime,
                        )
                        .filter(
                            tuple_(
                                self.model.data_source_id,
                                self.model.start_datetime,
                                self.model.end_datetime,
                            ).in_(unmapped),
                            self.model.category != "meal",
                        )
                        .execution_options(**{INCLUDE_DELETED: True})
                        .all()
                    )
                    for record_id, data_source_id, start_datetime, end_datetime in existing_rows:
                        minted = minted_by_window.get((data_source_id, start_datetime, end_datetime))
                        if minted is None:
                            continue
                        unchanged_ids.append(record_id)
                        if minted != record_id:
                            id_map[minted] = record_id

        # Widen coverage for every row whose stored window this batch wrote; an
        # updated workout may have moved its window.
        written = {*inserted_ids, *updated_ids}
        self._record_coverage(
            db_session,
            [(c, self.data_source_repo.provider_of(c)) for c in creators if id_map.get(c.id, c.id) in written],
        )
        # NOTE: Caller should commit - allows batching multiple operations

        return EventRecordUpsertResult(inserted_ids, updated_ids, unchanged_ids, id_map)

    def get_with_data_source(
        self,
        db_session: DbSession,
        record_id: UUID,
        include_deleted: bool = False,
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
        self,
        db_session: DbSession,
        record_ids: Sequence[UUID],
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

    @staticmethod
    def _record_coverage(db_session: DbSession, records: list[tuple[EventRecordCreate, ProviderName]]) -> None:
        """Widen what we hold per event category, in the caller's transaction."""
        data_type_coverage_repository.record(
            db_session,
            (
                CoverageSpan(
                    user_id=creator.user_id,
                    provider=provider.value,
                    data_type=creator.category,
                    kind=DataTypeKind.EVENT,
                    start=creator.start_datetime,
                    end=creator.end_datetime,
                )
                for creator, provider in records
                if creator.category
            ),
        )

    @handle_exceptions
    def bulk_upsert_meals(
        self,
        db_session: DbSession,
        creators: list[EventRecordCreate],
    ) -> dict[UUID, tuple[UUID, bool]]:
        """Insert or update meals by (data source, external_id). Returns {creator id: (record id, is_inserted)}."""
        values_by_key: dict[tuple[UUID, str], tuple[EventRecordCreate, dict]] = {}
        resolved = self._resolve_values(db_session, [c for c in creators if c.external_id])
        creators_by_id = {c.id: c for c in creators}
        for values in resolved:
            values_by_key[(values["data_source_id"], values["external_id"])] = (creators_by_id[values["id"]], values)
        if not values_by_key:
            return {}

        result: dict[UUID, tuple[UUID, bool]] = {}
        entries = list(values_by_key.values())
        chunk_size = 6_500
        for i in range(0, len(entries), chunk_size):
            chunk = entries[i : i + chunk_size]
            stmt = insert(self.model).values([values for _, values in chunk])
            stmt = stmt.on_conflict_do_update(
                index_elements=["data_source_id", "external_id"],
                index_where=text("category = 'meal'"),
                set_={
                    column: stmt.excluded[column]
                    for column in (
                        "type",
                        "source_name",
                        "duration_seconds",
                        "start_datetime",
                        "end_datetime",
                        "zone_offset",
                    )
                },
            ).returning(
                self.model.id,
                self.model.data_source_id,
                self.model.external_id,
                literal_column("xmax = 0").label("is_inserted"),
            )
            stored = {
                (row.data_source_id, row.external_id): (row.id, row.is_inserted)
                for row in db_session.execute(stmt).fetchall()
            }
            for creator, values in chunk:
                result[creator.id] = stored[(values["data_source_id"], values["external_id"])]
        db_session.flush()
        upserted = [creators_by_id[creator_id] for creator_id in result]
        self._record_coverage(db_session, [(c, self.data_source_repo.provider_of(c)) for c in upserted])
        return result

    def get_record_with_details(
        self,
        db_session: DbSession,
        record_id: UUID,
        category: str,
    ) -> EventRecord | None:
        return (
            db_session.query(EventRecord)
            .options(*[selectinload(r) for r in EventRecord.detail_relationship(category)])
            .filter(EventRecord.id == record_id, EventRecord.category == category)
            .first()
        )

    @staticmethod
    def _record_filters(
        query_params: EventRecordQueryParams,
        user_id: str,
        restrict_to_record_ids: Query | None = None,
    ) -> list[ColumnElement[bool]]:
        """The WHERE clause a record listing applies, shared so a total counts the same records."""
        filters: list[ColumnElement[bool]] = [DataSource.user_id == UUID(user_id)]

        # Optional allow-list of record ids as a subquery (e.g. priority-deduplicated
        # sleep sessions). Inlined as `id IN (<subquery>)` before count/cursor/limit so
        # pagination operates on the restricted set in a single statement.
        if restrict_to_record_ids is not None:
            filters.append(EventRecord.id.in_(restrict_to_record_ids))

        if query_params.category:
            filters.append(EventRecord.category == query_params.category)

        if query_params.record_type:
            filters.append(EventRecord.type.ilike(f"%{query_params.record_type}%"))

        if query_params.workout_type:
            filters.append(EventRecord.type == query_params.workout_type)

        if query_params.source_name:
            filters.append(EventRecord.source_name.ilike(f"%{query_params.source_name}%"))

        if query_params.is_nap is not None:
            filters.append(_nap_condition(query_params.is_nap))

        filters.extend(source_filter_conditions(query_params, EventRecord.data_source_id))

        if query_params.start_datetime:
            filters.append(EventRecord.start_datetime >= query_params.start_datetime)

        if query_params.end_datetime:
            filters.append(EventRecord.end_datetime < query_params.end_datetime)

        if query_params.min_duration is not None:
            filters.append(EventRecord.duration_seconds >= query_params.min_duration)

        if query_params.max_duration is not None:
            filters.append(EventRecord.duration_seconds <= query_params.max_duration)

        # Strava rows are served with type and duration masked, so they cannot match a filter on
        # either: matching on the stored value would disclose it through inclusion.
        if (
            query_params.record_type
            or query_params.workout_type
            or query_params.min_duration is not None
            or query_params.max_duration is not None
        ):
            filters.append(exclude_unreceipted_strava_source())
        return filters

    def get_records_with_filters(
        self,
        db_session: DbSession,
        query_params: EventRecordQueryParams,
        user_id: str,
        restrict_to_record_ids: Query | None = None,
    ) -> tuple[list[tuple[EventRecord, DataSource]], int]:
        query: Query = (
            db_session.query(EventRecord, DataSource)
            .join(
                DataSource,
                EventRecord.data_source_id == DataSource.id,
            )
            .options(*[selectinload(r) for r in EventRecord.detail_relationship(query_params.category)])
        )

        filters = self._record_filters(query_params, user_id, restrict_to_record_ids)

        if filters:
            query = query.filter(and_(*filters))

        # Determine sort column and direction
        sort_by = query_params.sort_by or "start_datetime"
        sort_column = getattr(EventRecord, sort_by)
        if sort_by in _STRAVA_MASKED_SORT_COLUMNS:
            sort_column = _served_event_column(sort_column)
        is_asc = query_params.sort_order == "asc"

        # Calculate total count BEFORE applying cursor filters
        # This gives us the total matching records (after all other filters)
        total_count = query.count()

        # Cursor pagination (keyset)
        if query_params.cursor:
            cursor_ts, cursor_id, direction = decode_cursor(query_params.cursor)

            if direction == "prev":
                # Backward pagination: get items BEFORE cursor
                if sort_by == "start_datetime":
                    comparison = (
                        tuple_(EventRecord.start_datetime, EventRecord.id) < (cursor_ts, cursor_id)
                        if is_asc
                        else tuple_(EventRecord.start_datetime, EventRecord.id) > (cursor_ts, cursor_id)
                    )
                    query = query.filter(comparison)
                else:
                    query = query.filter(EventRecord.id < cursor_id if is_asc else EventRecord.id > cursor_id)

                # Reverse sort order for backward pagination
                sort_order = desc if is_asc else asc
                query = query.order_by(sort_order(sort_column), sort_order(EventRecord.id))

                # Limit + 1 to check for previous page
                limit = query_params.limit or 20
                results = query.limit(limit + 1).all()
                # Reverse to get correct order
                return list(reversed(results)), total_count  # ty:ignore[invalid-return-type]

            # Forward pagination: get items AFTER cursor
            if sort_by == "start_datetime":
                comparison = (
                    tuple_(EventRecord.start_datetime, EventRecord.id) > (cursor_ts, cursor_id)
                    if is_asc
                    else tuple_(EventRecord.start_datetime, EventRecord.id) < (cursor_ts, cursor_id)
                )
                query = query.filter(comparison)
            else:
                query = query.filter(EventRecord.id > cursor_id if is_asc else EventRecord.id < cursor_id)

        # Apply ordering (ID as secondary sort for deterministic pagination)
        sort_order = asc if is_asc else desc
        query = query.order_by(sort_order(sort_column), sort_order(EventRecord.id))

        # Limit + 1 to check for next page (cursor pagination)
        limit = query_params.limit or 20

        # When using cursor, we don't use offset (keyset pagination)
        if not query_params.cursor and query_params.offset:
            query = query.offset(query_params.offset)

        return query.limit(limit + 1).all(), total_count  # ty:ignore[invalid-return-type]

    def get_workout_totals(
        self, db_session: DbSession, query_params: EventRecordQueryParams, user_id: str
    ) -> tuple[int, int, Decimal | None, Decimal | None]:
        """Count, duration, energy and distance of the matching workouts, in one aggregate."""
        filters = self._record_filters(query_params.model_copy(update={"category": "workout"}), user_id)
        # Strava workouts count, as the list returns them, but their duration and details are
        # masked there and so are left out of the sums.
        served = exclude_unreceipted_strava_source()
        row = (
            db_session.query(
                func.count(EventRecord.id),
                func.coalesce(func.sum(EventRecord.duration_seconds).filter(served), 0),
                func.sum(WorkoutDetails.energy_burned).filter(served),
                func.sum(WorkoutDetails.distance).filter(served),
            )
            .select_from(EventRecord)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(WorkoutDetails, WorkoutDetails.record_id == EventRecord.id)
            .filter(and_(*filters))
            .one()
        )
        return int(row[0]), int(row[1]), row[2], row[3]

    def get_sleep_totals(
        self,
        db_session: DbSession,
        query_params: EventRecordQueryParams,
        user_id: str,
        restrict_to_record_ids: Query | None = None,
    ) -> tuple[int, int, int, int, Decimal | None]:
        """Sessions, naps, asleep and in-bed seconds, and mean efficiency, in one aggregate."""
        filters = self._record_filters(
            query_params.model_copy(update={"category": "sleep"}), user_id, restrict_to_record_ids
        )
        row = (
            db_session.query(
                func.count(EventRecord.id),
                func.count(EventRecord.id).filter(SleepDetails.is_nap.is_(True)),
                func.coalesce(func.sum(SleepDetails.sleep_total_duration_minutes), 0) * 60,
                # The list falls back the same way: a span stands in for time in bed.
                func.coalesce(
                    func.sum(
                        func.coalesce(SleepDetails.sleep_time_in_bed_minutes * 60, EventRecord.duration_seconds, 0)
                    ),
                    0,
                ),
                func.avg(SleepDetails.sleep_efficiency_score),
            )
            .select_from(EventRecord)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(and_(*filters))
            .one()
        )
        return int(row[0]), int(row[1]), int(row[2]), int(row[3]), row[4]

    def winning_sleep_record_ids(
        self,
        db_session: DbSession,
        user_id: str,
        query_params: EventRecordQueryParams,
        provider_order: dict,
        device_type_order: dict,
    ) -> Query:
        """Subquery of sleep record ids belonging to the top-priority source per night.

        For each local sleep date, sources are ranked by provider priority, then
        device-type priority, then device_model (lower value = higher priority;
        anything absent from the order dicts falls through to 99 — matching the
        priority service). The winning source's sessions (dense_rank == 1, so all of
        its rows for that night, naps included) are returned.

        Returned as an unexecuted Query so callers can inline it as `id IN (...)`
        and keep dedup + pagination in a single SQL statement.
        """
        local_sleep_date = cast(
            EventRecord.end_datetime + cast(func.coalesce(EventRecord.zone_offset, "+00:00"), Interval),
            Date,
        )
        filters = [
            DataSource.user_id == UUID(user_id),
            EventRecord.category == "sleep",
        ]
        if query_params.start_datetime:
            filters.append(EventRecord.start_datetime >= query_params.start_datetime)
        if query_params.end_datetime:
            filters.append(EventRecord.end_datetime < query_params.end_datetime)
        if query_params.is_nap is not None:
            filters.append(_nap_condition(query_params.is_nap))

        ranked = (
            db_session.query(
                EventRecord.id.label("record_id"),
                func.dense_rank()
                .over(
                    partition_by=local_sleep_date,
                    order_by=source_priority_order(provider_order, device_type_order),
                )
                .label("source_rank"),
            )
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .filter(and_(*filters))
            .subquery()
        )
        return db_session.query(ranked.c.record_id).filter(ranked.c.source_rank == 1)

    def get_user_event_counts_by_provider(
        self,
        db_session: DbSession,
        user_id: UUID,
        start_datetime: datetime | None = None,
        end_datetime: datetime | None = None,
    ) -> list[tuple[str, str, str | None, int]]:
        """Get event record counts for a user grouped by provider, category, and type.

        When ``start_datetime`` and/or ``end_datetime`` are provided, only events whose
        ``start_datetime`` falls in the half-open interval ``[start, end)`` are counted. When both
        are omitted, all-time counts are returned (unchanged behaviour).

        Returns list of (provider, category, type, count) tuples ordered by provider, then count descending.
        """
        event_type = _served_event_column(self.model.type).label("type")
        query = (
            db_session.query(
                DataSource.provider,
                self.model.category,
                event_type,
                func.count(self.model.id).label("count"),
            )
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user_id)
        )
        if start_datetime is not None:
            query = query.filter(self.model.start_datetime >= start_datetime)
        if end_datetime is not None:
            query = query.filter(self.model.start_datetime < end_datetime)

        results = (
            query.group_by(DataSource.provider, self.model.category, event_type)
            .order_by(DataSource.provider, func.count(self.model.id).desc())
            .all()
        )
        return [(provider, category, event_type, count) for provider, category, event_type, count in results]

    def get_user_workout_timeline_counts(
        self,
        db_session: DbSession,
        user_id: UUID,
        bucket: TimelineBucket,
        start_datetime: datetime | None = None,
        end_datetime: datetime | None = None,
        provider: ProviderName | None = None,
    ) -> list[tuple[str, date, int]]:
        """Workout counts for a user, bucketed by time and keyed by workout type.

        Windowed on ``start_datetime`` so a workout lands in the bucket it started in, matching
        how the data summary counts them. Returns (key, bucket_start, count) for non-empty
        buckets only.
        """
        bucket_start = utc_bucket_start(bucket, self.model.start_datetime)
        key_column = func.coalesce(_served_event_column(self.model.type), "unknown")

        query = (
            db_session.query(key_column, bucket_start, func.count(self.model.id).label("count"))
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(DataSource.user_id == user_id, self.model.category == "workout")
        )
        if provider is not None:
            query = query.filter(DataSource.provider == provider)
        if start_datetime is not None:
            query = query.filter(self.model.start_datetime >= start_datetime)
        if end_datetime is not None:
            query = query.filter(self.model.start_datetime < end_datetime)

        rows = query.group_by(key_column, bucket_start).order_by(key_column, bucket_start).all()
        return [(workout_type, bucket_start_value, count) for workout_type, bucket_start_value, count in rows]

    def get_category_counts(self, db_session: DbSession) -> list[tuple[str, int]]:
        """Count event records grouped by category (workout, sleep, menstrual_cycle, ...).

        Cheap: ``event_record`` is a small table, so this is a quick aggregate (no big scan).
        Returns list of (category, count) tuples.
        """
        results = (
            db_session.query(self.model.category, func.count(self.model.id).label("count"))
            .group_by(self.model.category)
            .all()
        )
        return [(category, count) for category, count in results]

    def get_distinct_workout_types(self, db_session: DbSession, user_id: UUID) -> list[str]:
        """Workout types this user actually has, so a client can offer only those.

        Grouped rather than DISTINCT so the planner reuses ``ix_event_record_source_category``;
        rows with no type are skipped instead of surfacing as an empty option.
        """
        results = (
            db_session.query(self.model.type)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                exclude_unreceipted_strava_source(),
                self.model.category == "workout",
                self.model.type.isnot(None),
            )
            .group_by(self.model.type)
            .order_by(self.model.type)
            .all()
        )
        return [workout_type for (workout_type,) in results]

    def get_sleep_stage_stats_via_json(self, db_session: DbSession, record_id: UUID) -> list[dict]:
        """
        Calculates sleep stage statistics directly from the JSONB column using SQL/JSON standard.
        Demonstrates the power of PostgreSQL 17+ JSON_TABLE for analytic queries without application-side processing.
        """
        # Using JSON_TABLE to expand the array and aggregate in SQL
        # This requires PostgreSQL 17+ (or 16 with extensions, but we target 18 per instructions)
        stmt = text("""
            SELECT
                jt.stage,
                count(*) as segment_count,
                sum(extract(epoch from (jt.end_time - jt.start_time))) as total_seconds
            FROM sleep_details sd,
            JSON_TABLE(
                sd.sleep_stages, '$[*]'
                COLUMNS (
                    stage text PATH '$.stage',
                    start_time timestamp PATH '$.start_time',
                    end_time timestamp PATH '$.end_time'
                )
            ) jt
            WHERE sd.record_id = :record_id
            GROUP BY jt.stage
        """)

        try:
            result = db_session.execute(stmt, {"record_id": record_id}).fetchall()
            return [
                {"stage": row.stage, "segment_count": row.segment_count, "total_seconds": row.total_seconds}
                for row in result
            ]
        except Exception:
            # Fallback for older PG versions or tests running on sqlite/older docker images
            return []

    def get_records_containing_stage(self, db_session: DbSession, user_id: UUID, stage_name: str) -> list[EventRecord]:
        """
        Finds all sleep records that contain at least one occurrence of the specified stage.
        Uses the highly efficient JSONB containment operator (@>).
        """
        # Efficient checking: SleepDetails.sleep_stages @> '[{"stage": "deep"}]'
        # SQLAlchemy expr: SleepDetails.sleep_stages.contains([{'stage': stage_name}])
        return (
            db_session.query(EventRecord)
            .join(EventRecord.sleep_detail)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == "sleep",
                SleepDetails.sleep_stages.contains([{"stage": stage_name}]),
            )
            .order_by(desc(EventRecord.start_datetime))
            .limit(10)
            .all()
        )

    def get_sleep_summaries(
        self,
        db_session: DbSession,
        user_id: UUID,
        start_date: datetime,
        end_date: datetime,
        cursor: str | None,
        limit: int,
        provider_order: dict[ProviderName, int],
        device_type_order: dict[DeviceType, int],
    ) -> list[dict]:
        """Get daily sleep summaries: per date, the aggregate of its highest-priority source.

        The source is picked before pagination, so a page holds `limit` dates however many
        sources recorded each night.

        Returns list of dicts with keys:
        - sleep_date, min_start_time, max_end_time, total_duration_minutes
        - provider, source, device_model, device_type, record_id
        - time_in_bed_minutes, efficiency_percent
        - deep_minutes, light_minutes, rem_minutes, awake_minutes
        - nap_count, nap_duration_minutes
        """
        # Helper: condition for "is NOT a nap" (main sleep)
        # is_nap can be True, False, or NULL - we treat NULL as "not a nap"
        is_main_sleep = func.coalesce(SleepDetails.is_nap, False) == False  # noqa: E712

        # Local calendar date the session ended (wake-up date) — mirrors score
        # date logic in fill_missing_sleep_scores_task so chart, score, and
        # session list all key on the same date.
        local_sleep_date = cast(
            EventRecord.end_datetime + cast(func.coalesce(EventRecord.zone_offset, "+00:00"), Interval),
            Date,
        )

        # Build base aggregated query as subquery
        # Join with SleepDetails to get sleep stage data
        # Cast UUID to text for min() since PostgreSQL doesn't support min() on UUID directly
        subquery = (
            db_session.query(
                local_sleep_date.label("sleep_date"),
                # Main sleep times (exclude naps)
                func.min(case((is_main_sleep, EventRecord.start_datetime), else_=None)).label("min_start_time"),
                func.max(case((is_main_sleep, EventRecord.end_datetime), else_=None)).label("max_end_time"),
                # Main sleep duration (exclude naps) — prefer net sleep time over
                # wall-clock duration.  Oura (and some other providers) store
                # time_in_bed in duration_seconds; sleep_total_duration_minutes
                # holds the actual sleep time and should be used when available.
                func.sum(
                    case(
                        (
                            is_main_sleep,
                            func.coalesce(
                                SleepDetails.sleep_total_duration_minutes * 60,
                                EventRecord.duration_seconds,
                                0,
                            ),
                        ),
                        else_=0,
                    )
                ).label("total_duration"),
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                # Functionally dependent on the three columns above (uq_data_source_identity),
                # so grouping by it as well cannot change the number of groups.
                DataSource.device_type,
                func.min(cast(EventRecord.id, String)).label("record_id_text"),
                func.row_number()
                .over(
                    partition_by=local_sleep_date,
                    order_by=(
                        *source_priority_order(provider_order, device_type_order),
                        func.min(cast(EventRecord.id, String)),
                    ),
                )
                .label("source_rank"),
                # Sleep details aggregations - main sleep only (minutes stored, convert to seconds later)
                func.sum(case((is_main_sleep, SleepDetails.sleep_time_in_bed_minutes), else_=None)).label(
                    "time_in_bed_minutes"
                ),
                func.sum(case((is_main_sleep, SleepDetails.sleep_deep_minutes), else_=None)).label("deep_minutes"),
                func.sum(case((is_main_sleep, SleepDetails.sleep_light_minutes), else_=None)).label("light_minutes"),
                func.sum(case((is_main_sleep, SleepDetails.sleep_rem_minutes), else_=None)).label("rem_minutes"),
                func.sum(case((is_main_sleep, SleepDetails.sleep_awake_minutes), else_=None)).label("awake_minutes"),
                # Weighted average for efficiency - main sleep only (weight by duration)
                func.sum(
                    case(
                        (is_main_sleep, SleepDetails.sleep_efficiency_score * EventRecord.duration_seconds),
                        else_=None,
                    )
                ).label("efficiency_weighted_sum"),
                func.sum(
                    case(
                        (
                            and_(is_main_sleep, SleepDetails.sleep_efficiency_score != None),  # noqa: E711
                            EventRecord.duration_seconds,
                        ),
                        else_=0,
                    )
                ).label("efficiency_duration_sum"),
                # Nap aggregations
                func.sum(
                    cast(SleepDetails.is_nap == True, Integer)  # noqa: E712
                ).label("nap_count"),
                func.sum(
                    case((SleepDetails.is_nap == True, EventRecord.duration_seconds), else_=0)  # noqa: E712
                ).label("nap_duration"),
            )
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == "sleep",
                EventRecord.end_datetime >= start_date - timedelta(days=1),
                local_sleep_date >= cast(start_date, Date),
                local_sleep_date < cast(end_date, Date),
            )
            .group_by(
                local_sleep_date,
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                DataSource.device_type,
            )
        ).subquery()

        hr_id = get_series_type_id(SeriesType.heart_rate)
        sdnn_id = get_series_type_id(SeriesType.heart_rate_variability_sdnn)
        rmssd_id = get_series_type_id(SeriesType.heart_rate_variability_rmssd)
        resp_id = get_series_type_id(SeriesType.respiratory_rate)
        spo2_id = get_series_type_id(SeriesType.oxygen_saturation)

        # Lateral subquery: for each sleep row, average physio data within
        # [min_start_time, max_end_time) — exact window, no date-grouping mismatch.
        physio_lateral = lateral(
            select(
                func.avg(case((DataPointSeries.series_type_definition_id == hr_id, DataPointSeries.value))).label(
                    "avg_hr"
                ),
                func.avg(case((DataPointSeries.series_type_definition_id == sdnn_id, DataPointSeries.value))).label(
                    "avg_hrv_sdnn"
                ),
                func.avg(case((DataPointSeries.series_type_definition_id == rmssd_id, DataPointSeries.value))).label(
                    "avg_hrv_rmssd"
                ),
                func.avg(case((DataPointSeries.series_type_definition_id == resp_id, DataPointSeries.value))).label(
                    "avg_resp"
                ),
                func.avg(case((DataPointSeries.series_type_definition_id == spo2_id, DataPointSeries.value))).label(
                    "avg_spo2"
                ),
            )
            .join(DataSource, DataPointSeries.data_source_id == DataSource.id)
            .where(
                DataSource.user_id == user_id,
                exclude_unreceipted_strava_source(),
                DataPointSeries.series_type_definition_id.in_([hr_id, sdnn_id, rmssd_id, resp_id, spo2_id]),
                DataPointSeries.recorded_at >= subquery.c.min_start_time,
                DataPointSeries.recorded_at < subquery.c.max_end_time,
            )
        )

        # Build main query from subquery, casting record_id back to UUID
        record_id_col = cast(subquery.c.record_id_text, SQL_UUID).label("record_id")
        query = db_session.query(
            subquery.c.sleep_date,
            subquery.c.min_start_time,
            subquery.c.max_end_time,
            subquery.c.total_duration,
            subquery.c.provider,
            subquery.c.source,
            subquery.c.device_model,
            subquery.c.device_type,
            record_id_col,
            subquery.c.time_in_bed_minutes,
            subquery.c.deep_minutes,
            subquery.c.light_minutes,
            subquery.c.rem_minutes,
            subquery.c.awake_minutes,
            subquery.c.efficiency_weighted_sum,
            subquery.c.efficiency_duration_sum,
            subquery.c.nap_count,
            subquery.c.nap_duration,
            physio_lateral.c.avg_hr,
            physio_lateral.c.avg_hrv_sdnn,
            physio_lateral.c.avg_hrv_rmssd,
            physio_lateral.c.avg_resp,
            physio_lateral.c.avg_spo2,
        ).outerjoin(physio_lateral, true())
        query = query.filter(subquery.c.source_rank == 1)

        # Handle cursor pagination
        if cursor:
            cursor_ts, cursor_id, direction = decode_cursor(cursor)
            cursor_date = cursor_ts.date()

            if direction == "prev":
                # Backward pagination: get items BEFORE cursor
                query = query.filter(tuple_(subquery.c.sleep_date, record_id_col) < (cursor_date, cursor_id))
                query = query.order_by(desc(subquery.c.sleep_date), desc(record_id_col))
            else:
                # Forward pagination: get items AFTER cursor
                query = query.filter(tuple_(subquery.c.sleep_date, record_id_col) > (cursor_date, cursor_id))
                query = query.order_by(asc(subquery.c.sleep_date), asc(record_id_col))
        else:
            # No cursor: default ordering
            query = query.order_by(asc(subquery.c.sleep_date), asc(record_id_col))

        # Limit + 1 to check for has_more
        results = query.limit(limit + 1).all()

        # Transform results to dict format
        summaries = []
        for row in results:
            # Calculate weighted average efficiency
            efficiency_percent = None
            if row.efficiency_duration_sum and row.efficiency_duration_sum > 0:
                efficiency_percent = float(row.efficiency_weighted_sum) / float(row.efficiency_duration_sum)

            summaries.append(
                {
                    "sleep_date": row.sleep_date,
                    "min_start_time": row.min_start_time,
                    "max_end_time": row.max_end_time,
                    "total_duration_minutes": int(row.total_duration or 0) // 60,
                    "provider": row.provider,
                    "source": row.source,
                    "device_model": row.device_model,
                    "device_type": row.device_type,
                    "record_id": row.record_id,
                    "time_in_bed_minutes": int(row.time_in_bed_minutes)
                    if row.time_in_bed_minutes is not None
                    else None,
                    "deep_minutes": int(row.deep_minutes) if row.deep_minutes is not None else None,
                    "light_minutes": int(row.light_minutes) if row.light_minutes is not None else None,
                    "rem_minutes": int(row.rem_minutes) if row.rem_minutes is not None else None,
                    "awake_minutes": int(row.awake_minutes) if row.awake_minutes is not None else None,
                    "efficiency_percent": efficiency_percent,
                    # Nap tracking
                    "nap_count": int(row.nap_count) if row.nap_count is not None else None,
                    "nap_duration_minutes": int(row.nap_duration) // 60 if row.nap_duration is not None else None,
                    # Physio averages from data_point_series
                    "avg_hr": float(row.avg_hr) if row.avg_hr is not None else None,
                    "avg_hrv_sdnn": float(row.avg_hrv_sdnn) if row.avg_hrv_sdnn is not None else None,
                    "avg_hrv_rmssd": float(row.avg_hrv_rmssd) if row.avg_hrv_rmssd is not None else None,
                    "avg_resp": float(row.avg_resp) if row.avg_resp is not None else None,
                    "avg_spo2": float(row.avg_spo2) if row.avg_spo2 is not None else None,
                }
            )

        # Attach per-session breakdown (individual sleep/nap records) for each summary,
        # keyed by the same (date, provider, source, device_model) grouping identity.
        sessions_by_key = self._get_sleep_sessions(db_session, user_id, start_date, end_date)
        for summary in summaries:
            key = (
                summary["sleep_date"],
                summary["provider"],
                summary["source"],
                summary["device_model"],
            )
            summary["sessions"] = sessions_by_key.get(key, [])

        return summaries

    def _get_sleep_sessions(
        self,
        db_session: DbSession,
        user_id: UUID,
        start_date: datetime,
        end_date: datetime,
    ) -> dict[tuple, list[dict]]:
        """Get individual sleep/nap sessions keyed by (sleep_date, provider, source, device_model).

        Mirrors the date filter and grouping identity of ``get_sleep_summaries`` but returns one
        entry per underlying EventRecord instead of collapsing them. Per-session duration prefers
        net sleep time (SleepDetails.sleep_total_duration_minutes) and falls back to wall-clock
        duration, matching the aggregate duration logic. Sessions are sorted by start time.
        """
        local_sleep_date = cast(
            EventRecord.end_datetime + cast(func.coalesce(EventRecord.zone_offset, "+00:00"), Interval),
            Date,
        )
        is_nap_expr = func.coalesce(SleepDetails.is_nap, False)
        duration_seconds = case(
            (is_nap_expr, EventRecord.duration_seconds),
            else_=func.coalesce(
                SleepDetails.sleep_total_duration_minutes * 60,
                EventRecord.duration_seconds,
                0,
            ),
        )

        rows = (
            db_session.query(
                local_sleep_date.label("sleep_date"),
                EventRecord.start_datetime.label("start_time"),
                EventRecord.end_datetime.label("end_time"),
                EventRecord.zone_offset.label("zone_offset"),
                duration_seconds.label("duration_seconds"),
                func.coalesce(SleepDetails.is_nap, False).label("is_nap"),
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
            )
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == "sleep",
                EventRecord.end_datetime >= start_date - timedelta(days=1),
                local_sleep_date >= cast(start_date, Date),
                local_sleep_date < cast(end_date, Date),
            )
            .order_by(asc(local_sleep_date), asc(EventRecord.start_datetime))
            .all()
        )

        sessions_by_key: dict[tuple, list[dict]] = {}
        for row in rows:
            key = (row.sleep_date, row.provider, row.source, row.device_model)
            sessions_by_key.setdefault(key, []).append(
                {
                    "start_time": row.start_time,
                    "end_time": row.end_time,
                    "zone_offset": row.zone_offset,
                    "duration_minutes": int(row.duration_seconds) // 60 if row.duration_seconds is not None else None,
                    "is_nap": bool(row.is_nap),
                }
            )
        return sessions_by_key

    def _source_samples_exist_clause(self, user_id: UUID, source: str, series_type_id: int | None) -> Any:
        """Correlated EXISTS: this workout's window holds a ``source`` sample for the user.

        ``series_type_id`` narrows the check to one series; ``None`` matches any series.

        Scoped to the workout's **own** data source, not merely to any source of
        the same name for the user: a reconnected provider mints a fresh
        ``DataSource``, and matching across them would let a newer connection's
        samples mask a workout that never received its streams.
        """
        sample_source = DataSource.__table__.alias(f"sample_source_{series_type_id if series_type_id else 'any'}")
        conditions = [
            sample_source.c.id == self.model.data_source_id,
            sample_source.c.user_id == user_id,
            sample_source.c.source == source,
            DataPointSeries.recorded_at >= self.model.start_datetime,
            DataPointSeries.recorded_at <= self.model.end_datetime,
        ]
        if series_type_id is not None:
            conditions.append(DataPointSeries.series_type_definition_id == series_type_id)
        return (
            select(literal(1))
            .select_from(DataPointSeries)
            .join(sample_source, DataPointSeries.data_source_id == sample_source.c.id)
            .where(*conditions)
            .exists()
        )

    def get_workouts_missing_source_samples(
        self,
        db_session: DbSession,
        user_id: UUID,
        source: str,
        since: datetime,
        series_type_ids: Sequence[int] | None = None,
    ) -> list[EventRecord]:
        """Workouts from ``source`` starting at/after ``since`` that are missing its samples.

        By default a workout counts as "missing samples" when the user has no
        ``DataPointSeries`` row written by the same ``source`` inside the workout
        window. Pass ``series_type_ids`` to instead select workouts missing **any**
        of those specific series — how a back-fill finds workouts ingested before a
        provider started requesting a stream. Ordered oldest first so a bounded
        caller back-fills in arrival order.
        """
        if series_type_ids:
            missing = or_(*(~self._source_samples_exist_clause(user_id, source, sid) for sid in series_type_ids))
        else:
            missing = ~self._source_samples_exist_clause(user_id, source, None)
        return self._source_workouts_query(db_session, user_id, source, since).filter(missing).all()

    def get_workouts_from_source(
        self,
        db_session: DbSession,
        user_id: UUID,
        source: str,
        since: datetime,
    ) -> list[EventRecord]:
        """Every workout from ``source`` starting at/after ``since``, oldest first.

        The unfiltered counterpart of ``get_workouts_missing_source_samples``: a
        forced re-ingest revisits workouts whose samples exist but were stored
        wrongly, which the "missing" predicate by definition never selects.
        """
        return self._source_workouts_query(db_session, user_id, source, since).all()

    def _source_workouts_query(self, db_session: DbSession, user_id: UUID, source: str, since: datetime) -> Query:
        """Base query both back-fill selections share: one user's ``source`` workouts since a cut-off."""
        return (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .filter(
                DataSource.user_id == user_id,
                DataSource.source == source,
                self.model.category == "workout",
                self.model.start_datetime >= since,
            )
            .order_by(asc(self.model.start_datetime))
        )

    def get_daily_workout_aggregates(
        self,
        db_session: DbSession,
        user_id: UUID,
        start_date: datetime,
        end_date: datetime,
    ) -> list[dict]:
        """Get daily workout aggregates including elevation, distance, and energy.

        Aggregates WorkoutDetails data by date for activity summaries.

        Returns list of dicts with keys:
        - workout_date, provider, source, device_model, device_type
        - elevation_meters, distance_meters, energy_burned_kcal
        """
        local_workout_date = cast(
            self.model.end_datetime + cast(func.coalesce(self.model.zone_offset, "+00:00"), Interval),
            Date,
        )

        results = (
            db_session.query(
                local_workout_date.label("workout_date"),
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                DataSource.device_type,
                # Sum elevation gain for all workouts on that day
                func.sum(WorkoutDetails.total_elevation_gain).label("elevation_sum"),
                # Sum distance for all workouts
                func.sum(WorkoutDetails.distance).label("distance_sum"),
                # Sum energy burned
                func.sum(WorkoutDetails.energy_burned).label("energy_sum"),
            )
            .join(DataSource, self.model.data_source_id == DataSource.id)
            # Use outerjoin since WorkoutDetails is optional - some workouts may not have details
            .outerjoin(WorkoutDetails, self.model.id == WorkoutDetails.record_id)
            .filter(
                DataSource.user_id == user_id,
                # Strava workout details are masked on every workout read, so they do not feed
                # daily activity summaries or add workout-only days either.
                exclude_unreceipted_strava_source(),
                self.model.category == "workout",
                self.model.end_datetime >= start_date - timedelta(days=1),
                local_workout_date >= cast(start_date, Date),
                local_workout_date < cast(end_date, Date),
            )
            .group_by(
                local_workout_date,
                DataSource.provider,
                DataSource.source,
                DataSource.device_model,
                DataSource.device_type,
            )
            .order_by(asc(local_workout_date))
            .all()
        )

        aggregates = []
        for row in results:
            aggregates.append(
                {
                    "workout_date": row.workout_date,
                    "provider": row.provider,
                    "source": row.source,
                    "device_model": row.device_model,
                    "device_type": row.device_type,
                    "elevation_meters": float(row.elevation_sum) if row.elevation_sum is not None else None,
                    "distance_meters": float(row.distance_sum) if row.distance_sum is not None else None,
                    "energy_burned_kcal": float(row.energy_sum) if row.energy_sum is not None else None,
                }
            )
        return aggregates

    @handle_exceptions
    def find_adjacent_sleep_record(
        self,
        db_session: DbSession,
        user_id: UUID,
        start_time: datetime,
        end_time: datetime,
        threshold_minutes: int,
        source: str | None = None,
        provider: str | None = None,
    ) -> EventRecord | None:
        """Return the most-recent sleep session adjacent to [start_time, end_time].

        A record is adjacent when its window overlaps or is within
        *threshold_minutes* of the candidate window.  The detail relationship
        is eagerly loaded so callers can read ``sleep_stages`` without an extra
        query.

        When *provider* is provided the query is restricted to records whose
        DataSource has the same provider, preventing cross-provider merges
        (e.g. Oura sessions being merged with Garmin sessions).
        When *source* is provided an additional filter on DataSource.source is applied.
        """
        threshold = timedelta(minutes=threshold_minutes)
        filters = [
            DataSource.user_id == user_id,
            self.model.category == "sleep",
            self.model.type == "sleep_session",
            self.model.start_datetime <= end_time + threshold,
            self.model.end_datetime >= start_time - threshold,
        ]
        if provider is not None:
            filters.append(DataSource.provider == provider)
        if source is not None:
            filters.append(DataSource.source == source)
        return (
            db_session.query(self.model)
            .join(DataSource, self.model.data_source_id == DataSource.id)
            .options(selectinload(self.model.sleep_detail))
            .filter(*filters)
            .order_by(self.model.start_datetime.desc())
            .with_for_update()
            .first()
        )

    def get_sleep_records_with_details(
        self,
        db_session: DbSession,
        user_id: UUID,
        start_dt: datetime,
        end_dt: datetime,
    ) -> list[tuple[EventRecord, SleepDetails | None]]:
        """Return sleep EventRecords with their SleepDetails that overlap [start_dt, end_dt).

        Uses an outerjoin so sessions with no stage data are still included.
        """
        rows = (
            db_session.query(EventRecord, SleepDetails)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .outerjoin(SleepDetails, SleepDetails.record_id == EventRecord.id)
            .filter(
                DataSource.user_id == user_id,
                EventRecord.category == "sleep",
                EventRecord.end_datetime >= start_dt,
                EventRecord.start_datetime < end_dt,
            )
            .all()
        )
        return [(event_record, sleep_details) for event_record, sleep_details in rows]
