from dataclasses import dataclass, field
from typing import cast
from uuid import UUID, uuid4

from sqlalchemy import CursorResult, and_, asc, delete
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.sql.elements import ColumnElement

from app.database import DbSession
from app.models import DataSource, HealthScore, ProviderPriority
from app.repositories.provider_priority_repository import ProviderPriorityRepository
from app.repositories.repositories import CrudRepository
from app.schemas.enums import DeviceType, ProviderName, infer_device_type_from_model, infer_device_type_from_source_name
from app.schemas.model_crud.data_priority import DataSourceCreate, DataSourceUpdate
from app.utils.source_identity import build_upstream_source_key


@dataclass(frozen=True)
class DataSourceIdentity:
    user_id: UUID
    source_key: str
    writer_id: str | None = field(default=None, compare=False)
    source: str | None = field(default=None, compare=False)
    device_id: str | None = field(default=None, compare=False)
    device_model: str | None = field(default=None, compare=False)
    device_type: str | None = field(default=None, compare=False)
    original_source_name: str | None = field(default=None, compare=False)
    recording_method: str | None = field(default=None, compare=False)
    software_version: str | None = field(default=None, compare=False)
    user_connection_id: UUID | None = field(default=None, compare=False)


class DataSourceRepository(
    CrudRepository[DataSource, DataSourceCreate, DataSourceUpdate],
):
    def __init__(self, model: type[DataSource] = DataSource):
        super().__init__(model)

    def _build_identity_filter(
        self,
        user_id: UUID,
        provider: ProviderName,
        source_key: str,
    ) -> ColumnElement[bool]:
        return and_(
            self.model.user_id == user_id,
            self.model.provider == provider,
            self.model.source_key == source_key,
        )

    def get_by_identity(
        self,
        db_session: DbSession,
        user_id: UUID,
        provider: ProviderName,
        source_key: str,
    ) -> DataSource | None:
        return (
            db_session.query(self.model)
            .filter(self._build_identity_filter(user_id, provider, source_key))
            .one_or_none()
        )

    def ensure_data_source(
        self,
        db_session: DbSession,
        user_id: UUID,
        provider: ProviderName,
        user_connection_id: UUID | None = None,
        source_key: str | None = None,
        writer_id: str | None = None,
        device_id: str | None = None,
        device_model: str | None = None,
        device_type: str | None = None,
        software_version: str | None = None,
        source: str | None = None,
        original_source_name: str | None = None,
        recording_method: str | None = None,
    ) -> DataSource:
        resolved_device_type = self._infer_device_type(device_type, device_model, original_source_name)
        resolved_source_key = source_key or build_upstream_source_key(
            provider=provider,
            writer_id=writer_id or source,
            device_id=device_id,
            device_model=device_model,
            device_type=resolved_device_type.value if resolved_device_type != DeviceType.UNKNOWN else None,
        )
        existing = self.get_by_identity(db_session, user_id, provider, resolved_source_key)
        if existing:
            updated = False
            if user_connection_id and existing.user_connection_id is None:
                object.__setattr__(existing, "user_connection_id", user_connection_id)
                updated = True
            if software_version and existing.software_version != software_version:
                object.__setattr__(existing, "software_version", software_version)
                updated = True
            if original_source_name and existing.original_source_name != original_source_name:
                object.__setattr__(existing, "original_source_name", original_source_name)
                updated = True
            if recording_method and existing.recording_method != recording_method:
                object.__setattr__(existing, "recording_method", recording_method)
                updated = True
            if existing.device_type is None and resolved_device_type != DeviceType.UNKNOWN:
                object.__setattr__(existing, "device_type", resolved_device_type.value)
                updated = True
            if updated:
                db_session.flush()
            return existing

        provider_priority_repo = ProviderPriorityRepository(ProviderPriority)
        provider_priority_repo.ensure_provider_exists(db_session, provider)

        create_payload = DataSourceCreate(
            id=uuid4(),
            user_id=user_id,
            provider=provider,
            user_connection_id=user_connection_id,
            source_key=resolved_source_key,
            writer_id=writer_id or source,
            device_id=device_id,
            device_model=device_model,
            software_version=software_version,
            source=source,
            device_type=resolved_device_type.value if resolved_device_type != DeviceType.UNKNOWN else None,
            original_source_name=original_source_name,
            recording_method=recording_method,
        )
        result = self.create(db_session, create_payload)
        assert result is not None
        return result

    def _infer_device_type(
        self,
        explicit_device_type: str | None,
        device_model: str | None,
        original_source_name: str | None,
    ) -> DeviceType:
        if explicit_device_type:
            try:
                return DeviceType(explicit_device_type)
            except ValueError:
                pass
        dt = infer_device_type_from_model(device_model)
        if dt != DeviceType.UNKNOWN:
            return dt
        return infer_device_type_from_source_name(original_source_name)

    def batch_ensure_data_sources(
        self,
        db_session: DbSession,
        provider: ProviderName,
        identities: set[DataSourceIdentity],
    ) -> dict[DataSourceIdentity, UUID]:
        if not identities:
            return {}

        identities_list = list(identities)
        source_keys_by_user: dict[UUID, set[str]] = {}
        for identity in identities_list:
            source_keys_by_user.setdefault(identity.user_id, set()).add(identity.source_key)
        existing = []
        for user_id, source_keys in source_keys_by_user.items():
            existing.extend(
                db_session.query(self.model)
                .filter(
                    self.model.user_id == user_id,
                    self.model.provider == provider,
                    self.model.source_key.in_(source_keys),
                )
                .all()
            )

        identity_by_key = {(identity.user_id, identity.source_key): identity for identity in identities_list}
        result: dict[DataSourceIdentity, UUID] = {}
        for ds in existing:
            if ds.source_key is None:
                continue
            identity = identity_by_key[(ds.user_id, ds.source_key)]
            changed = False
            for field_name, value in (
                ("user_connection_id", identity.user_connection_id),
                ("writer_id", identity.writer_id),
                ("source", identity.source),
                ("device_id", identity.device_id),
                ("device_model", identity.device_model),
                ("software_version", identity.software_version),
                ("original_source_name", identity.original_source_name),
                ("recording_method", identity.recording_method),
            ):
                if value is not None and getattr(ds, field_name) != value:
                    object.__setattr__(ds, field_name, value)
                    changed = True
            if ds.device_type is None:
                resolved_device_type = self._infer_device_type(
                    identity.device_type,
                    identity.device_model,
                    identity.original_source_name,
                )
                if resolved_device_type != DeviceType.UNKNOWN:
                    object.__setattr__(ds, "device_type", resolved_device_type.value)
                    changed = True
            if changed:
                db_session.flush()
            result[identity] = ds.id

        missing = [i for i in identities_list if i not in result]

        if missing:
            values = []
            for identity in missing:
                resolved_device_type = self._infer_device_type(
                    identity.device_type,
                    identity.device_model,
                    identity.original_source_name,
                )
                values.append(
                    {
                        "id": uuid4(),
                        "user_id": identity.user_id,
                        "provider": provider,
                        "user_connection_id": identity.user_connection_id,
                        "source_key": identity.source_key,
                        "writer_id": identity.writer_id,
                        "device_id": identity.device_id,
                        "device_model": identity.device_model,
                        "software_version": identity.software_version,
                        "source": identity.source,
                        "device_type": (
                            resolved_device_type.value if resolved_device_type != DeviceType.UNKNOWN else None
                        ),
                        "original_source_name": identity.original_source_name,
                        "recording_method": identity.recording_method,
                    }
                )
            stmt = insert(self.model).values(values).on_conflict_do_nothing()
            db_session.execute(stmt)
            db_session.flush()

            missing_keys_by_user: dict[UUID, set[str]] = {}
            for identity in missing:
                missing_keys_by_user.setdefault(identity.user_id, set()).add(identity.source_key)
            newly_inserted = []
            for user_id, source_keys in missing_keys_by_user.items():
                newly_inserted.extend(
                    db_session.query(self.model)
                    .filter(
                        self.model.user_id == user_id,
                        self.model.provider == provider,
                        self.model.source_key.in_(source_keys),
                    )
                    .all()
                )
            for ds in newly_inserted:
                if ds.source_key is None:
                    continue
                result[identity_by_key[(ds.user_id, ds.source_key)]] = ds.id

        return result

    def get_user_data_sources(
        self,
        db_session: DbSession,
        user_id: UUID,
    ) -> list[DataSource]:
        return (
            db_session.query(self.model)
            .filter(self.model.user_id == user_id)
            .order_by(asc(self.model.provider), asc(self.model.device_model))
            .all()
        )

    def delete_user_provider_data(
        self,
        db_session: DbSession,
        user_id: UUID,
        provider: ProviderName,
    ) -> int:
        """Delete all of a user's data for a single provider.

        Deletes the user's health_score rows for the provider (some are not linked to
        a data_source), then the data_source rows. ON DELETE CASCADE on the data_source
        FK removes every dependent row - event_records, data_point_series (+ archive),
        event/sleep/workout/menstrual details and health_scores linked via data_source
        or event_record. Returns the number of data_source rows deleted.
        """
        db_session.execute(
            delete(HealthScore).where(
                and_(HealthScore.user_id == user_id, HealthScore.provider == provider),
            ),
        )
        result = cast(
            CursorResult,
            db_session.execute(
                delete(self.model).where(
                    and_(self.model.user_id == user_id, self.model.provider == provider),
                ),
            ),
        )
        db_session.commit()
        return result.rowcount

    def infer_provider_from_source(self, source: str | None) -> ProviderName:
        """Infer provider from source string.

        Deprecated: Use ProviderName.from_source_string() directly instead.
        This method is kept for backward compatibility.
        """
        return ProviderName.from_source_string(source)
