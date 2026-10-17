import contextlib
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any, NamedTuple
from uuid import UUID

from sqlalchemy import UUID as SQL_UUID
from sqlalchemy import (
    Date,
    Integer,
    Interval,
    String,
    and_,
    asc,
    case,
    cast,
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
from sqlalchemy.orm import Query, selectinload
from sqlalchemy.sql.elements import ColumnElement

from app.database import INCLUDE_DELETED, DbSession
from app.models import (
    DataPointSeries,
    DataSource,
    EventRecord,
    SleepDetails,
    WorkoutDetails,
    WorkoutSourceIdentity,
)
from app.repositories.data_source_repository import DataSourceRepository
from app.repositories.repositories import CrudRepository
from app.schemas.enums import ProviderName, SeriesType, get_series_type_id
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordQueryParams,
    EventRecordUpdate,
)
from app.utils.exceptions import handle_exceptions
from app.utils.pagination import decode_cursor

# Identity tuple: (user_id, device_model, source)
DataSourceIdentity = tuple[UUID, str | None, str | None]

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


class EventRecordRepository(
    CrudRepository[EventRecord, EventRecordCreate, EventRecordUpdate],
):
    def __init__(self, model: type[EventRecord]):
        super().__init__(model)
        self.data_source_repo = DataSourceRepository()

    def _build_creation(self, db_session: DbSession, creator: EventRecordCreate) -> tuple[UUID, EventRecord]:
        """Resolve the data source and build the ORM object without touching the session."""
        if creator.data_source_id:
            data_source_id = creator.data_source_id
        else:
            provider = self.data_source_repo.infer_provider_from_source(creator.source)
            if creator.provider:
                with contextlib.suppress(ValueError):
                    provider = ProviderName(creator.provider)
            data_source = self.data_source_repo.ensure_data_source(
                db_session,
                user_id=creator.user_id,
                provider=provider,
                user_connection_id=creator.user_connection_id,
                device_model=creator.device_model,
                source=creator.source,
                software_version=creator.software_version,
                original_source_name=creator.source,
            )
            data_source_id = data_source.id

        creation_data = creator.model_dump()
        creation_data["data_source_id"] = data_source_id
        for redundant_key in (
            "user_id",
            "source",
            "device_model",
            "provider",
            "user_connection_id",
            "software_version",
        ):
            creation_data.pop(redundant_key, None)
        return data_source_id, self.model(**creation_data)

    def _fetch_existing(self, db_session: DbSession, data_source_id: UUID, creation: EventRecord) -> EventRecord | None:
        """The row a losing INSERT collided with, on either unique index.

        Tombstoned rows count: they still hold the identity, and a caller that
        just tried to write the same workout is looking at the same one.
        """
        window = (
            db_session.query(self.model)
            .filter(
                self.model.data_source_id == data_source_id,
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

        deleted = (
            db_session.query(self.model)
            .filter(
                self.model.external_id == external_id,
                self.model.data_source_id.in_(source_ids_query.scalar_subquery()),
            )
            .delete(synchronize_session=False)
        )
        db_session.commit()
        return deleted

    @handle_exceptions
    def create(self, db_session: DbSession, creator: EventRecordCreate) -> EventRecord:
        data_source_id, creation = self._build_creation(db_session, creator)
        try:
            db_session.add(creation)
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
        data_source_id, creation = self._build_creation(db_session, creator)
        nested = db_session.begin_nested()
        try:
            db_session.add(creation)
            db_session.flush()
            nested.commit()
            return creation
        except IntegrityError:
            nested.rollback()
            if existing := self._fetch_existing(db_session, data_source_id, creation):
                return existing
            raise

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
                    )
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

    @handle_exceptions
    def bulk_create(
        self,
        db_session: DbSession,
        creators: list[EventRecordCreate],
    ) -> EventRecordUpsertResult:
        """Insert new workouts and update the ones that already exist, keeping their ids.

        An event record id is referenced by its detail row, its owned-detail
        generations and its outgoing webhooks, so a corrected or replayed upload
        must never re-mint one.
        """
        if not creators:
            return EventRecordUpsertResult([], [], [], {})

        # Group by provider for batch processing
        by_provider: dict[ProviderName, list[EventRecordCreate]] = {}
        for c in creators:
            provider = self.data_source_repo.infer_provider_from_source(c.source)
            if c.provider:
                with contextlib.suppress(ValueError):
                    provider = ProviderName(c.provider)
            by_provider.setdefault(provider, []).append(c)

        identity_to_source_id: dict[DataSourceIdentity, UUID] = {}
        apple_source_ids: set[UUID] = set()

        for provider, provider_creators in by_provider.items():
            unique_identities: set[DataSourceIdentity] = set()
            user_connection_id = provider_creators[0].user_connection_id if provider_creators else None
            for c in provider_creators:
                unique_identities.add((c.user_id, c.device_model, c.source))

            batch_result = self.data_source_repo.batch_ensure_data_sources(
                db_session, provider, user_connection_id, unique_identities
            )
            identity_to_source_id.update(batch_result)
            if provider == ProviderName.APPLE:
                apple_source_ids.update(batch_result.values())

        values_list: list[dict[str, Any]] = []
        for creator in creators:
            identity: DataSourceIdentity = (creator.user_id, creator.device_model, creator.source)
            source_id = identity_to_source_id.get(identity)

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

        if not values_list:
            return EventRecordUpsertResult([], [], [], {})

        # 3. Resolve identity first so an existing workout is updated in place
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

        # 4. Batch insert. ON CONFLICT is the race backstop only - a conflict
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
                    .on_conflict_do_nothing(index_elements=["data_source_id", "start_datetime", "end_datetime"])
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
                            ).in_(unmapped)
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
        return query.filter(EventRecord.id == record_id).one_or_none()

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
        return (
            db_session.query(EventRecord, DataSource)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .filter(EventRecord.id.in_(record_ids))
            .all()
        )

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

        filters = [DataSource.user_id == UUID(user_id)]

        # Optional allow-list of record ids as a subquery (e.g. priority-deduplicated
        # sleep sessions). Inlined as `id IN (<subquery>)` before count/cursor/limit so
        # pagination operates on the restricted set in a single statement.
        if restrict_to_record_ids is not None:
            filters.append(EventRecord.id.in_(restrict_to_record_ids))

        if query_params.category:
            filters.append(EventRecord.category == query_params.category)

        if query_params.record_type:
            filters.append(EventRecord.type.ilike(f"%{query_params.record_type}%"))

        if query_params.source_name:
            filters.append(EventRecord.source_name.ilike(f"%{query_params.source_name}%"))

        if query_params.device_model:
            filters.append(DataSource.device_model == query_params.device_model)

        if getattr(query_params, "source", None):
            filters.append(DataSource.source == query_params.source)

        if getattr(query_params, "data_source_id", None):
            filters.append(EventRecord.data_source_id == query_params.data_source_id)

        if query_params.start_datetime:
            filters.append(EventRecord.start_datetime >= query_params.start_datetime)

        if query_params.end_datetime:
            filters.append(EventRecord.end_datetime < query_params.end_datetime)

        if query_params.min_duration is not None:
            filters.append(EventRecord.duration_seconds >= query_params.min_duration)

        if query_params.max_duration is not None:
            filters.append(EventRecord.duration_seconds <= query_params.max_duration)

        if filters:
            query = query.filter(and_(*filters))

        # Determine sort column and direction
        sort_by = query_params.sort_by or "start_datetime"
        sort_column = getattr(EventRecord, sort_by)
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
        provider_rank = (
            case(*[(DataSource.provider == p, r) for p, r in provider_order.items()], else_=99)
            if provider_order
            else literal(99)
        )
        device_rank = (
            case(*[(DataSource.device_type == dt.value, r) for dt, r in device_type_order.items()], else_=99)
            if device_type_order
            else literal(99)
        )

        filters = [
            DataSource.user_id == UUID(user_id),
            EventRecord.category == "sleep",
        ]
        if query_params.start_datetime:
            filters.append(EventRecord.start_datetime >= query_params.start_datetime)
        if query_params.end_datetime:
            filters.append(EventRecord.end_datetime < query_params.end_datetime)

        ranked = (
            db_session.query(
                EventRecord.id.label("record_id"),
                func.dense_rank()
                .over(
                    partition_by=local_sleep_date,
                    order_by=(provider_rank, device_rank, func.coalesce(DataSource.device_model, "")),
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
        query = (
            db_session.query(
                DataSource.provider,
                self.model.category,
                self.model.type,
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
            query.group_by(DataSource.provider, self.model.category, self.model.type)
            .order_by(DataSource.provider, func.count(self.model.id).desc())
            .all()
        )
        return [(provider, category, event_type, count) for provider, category, event_type, count in results]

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
    ) -> list[dict]:
        """Get daily sleep summaries aggregated by date, source, and device_model.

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
                DataSource.provider != ProviderName.STRAVA,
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
        - workout_date, source, device_model
        - elevation_meters, distance_meters, energy_burned_kcal
        """
        local_workout_date = cast(
            self.model.end_datetime + cast(func.coalesce(self.model.zone_offset, "+00:00"), Interval),
            Date,
        )

        results = (
            db_session.query(
                local_workout_date.label("workout_date"),
                DataSource.source,
                DataSource.device_model,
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
                self.model.category == "workout",
                self.model.end_datetime >= start_date - timedelta(days=1),
                local_workout_date >= cast(start_date, Date),
                local_workout_date < cast(end_date, Date),
            )
            .group_by(
                local_workout_date,
                DataSource.source,
                DataSource.device_model,
            )
            .order_by(asc(local_workout_date))
            .all()
        )

        aggregates = []
        for row in results:
            aggregates.append(
                {
                    "workout_date": row.workout_date,
                    "source": row.source,
                    "device_model": row.device_model,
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
