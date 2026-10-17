from collections.abc import AsyncGenerator, Iterator
from datetime import date, datetime
from typing import Annotated
from uuid import UUID

from fastapi import Depends
from sqlalchemy import UUID as SQL_UUID
from sqlalchemy import Date, DateTime, Engine, String, Text, create_engine, event, func, inspect
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    ORMExecuteState,
    Session,
    declared_attr,
    mapped_column,
    sessionmaker,
    with_loader_criteria,
)

from app.config import settings
from app.schemas.auth import ConnectionStatus, LiveSyncMode, SDKTokenOrigin, TokenType
from app.schemas.enums import AggregationMethod, DataGranularity, HealthScoreCategory, ProviderName
from app.schemas.model_crud.user_management import InvitationStatus
from app.schemas.sync_status import SyncScope, SyncSource, SyncStatus
from app.utils.mappings_meta import AutoRelMeta

engine = create_engine(
    settings.db_uri,
    pool_pre_ping=True,
    pool_size=20,
    max_overflow=30,
    pool_timeout=30,
    pool_recycle=3600,
)
async_engine = create_async_engine(settings.db_uri)


def _prepare_sessionmaker(engine: Engine) -> sessionmaker:
    return sessionmaker(autocommit=False, autoflush=False, bind=engine)


def _prepare_async_sessionmaker(engine: AsyncEngine) -> async_sessionmaker:
    return async_sessionmaker(engine, expire_on_commit=False)


class BaseDbModel(DeclarativeBase, metaclass=AutoRelMeta):
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())

    @declared_attr.directive
    def __tablename__(self) -> str:
        return self.__name__.lower()

    @property
    def id_str(self) -> str:
        return f"{inspect(self).identity[0]}"

    def __repr__(self) -> str:
        mapper = inspect(self.__class__)
        fields = [f"{col.key}={repr(getattr(self, col.key, None))}" for col in mapper.columns]
        return f"<{self.__class__.__name__}({', '.join(fields)})>"

    type_annotation_map = {
        str: Text,
        UUID: SQL_UUID,
        date: Date,
        datetime: DateTime(timezone=True),
        ConnectionStatus: String(64),
        LiveSyncMode: String(32),
        DataGranularity: String(32),
        InvitationStatus: String(50),
        ProviderName: String(50),
        HealthScoreCategory: String(32),
        TokenType: String(64),
        SDKTokenOrigin: String(32),
        AggregationMethod: String(32),
        SyncSource: String(32),
        SyncScope: String(32),
        SyncStatus: String(32),
    }


INCLUDE_DELETED = "include_deleted"


class SoftDeletable:
    """Mixin for rows that are tombstoned rather than destroyed.

    A source that says a record is gone must not take the record's identity with
    it: a later correction has to resolve back onto the same row, and every child
    the row owns (detail, generations, identity) has to survive the announcement.
    ``deleted_at`` therefore replaces the DELETE, and the listener below filters
    every ORM read so a tombstoned row is invisible without each call site
    remembering to say so. A read that deliberately needs the tombstone -
    identity resolution, revival - opts in with
    ``.execution_options(**{INCLUDE_DELETED: True})``.
    """

    deleted_at: Mapped[datetime | None] = mapped_column(default=None)


@event.listens_for(Session, "do_orm_execute")
def _exclude_soft_deleted(execute_state: ORMExecuteState) -> None:
    """Add ``deleted_at IS NULL`` to every ORM SELECT touching a SoftDeletable entity."""
    if (
        not execute_state.is_select
        or execute_state.is_column_load
        or execute_state.is_relationship_load
        or execute_state.execution_options.get(INCLUDE_DELETED, False)
    ):
        return
    execute_state.statement = execute_state.statement.options(
        with_loader_criteria(
            SoftDeletable,
            lambda cls: cls.deleted_at.is_(None),
            include_aliases=True,
        )
    )


SessionLocal = _prepare_sessionmaker(engine)
AsyncSessionLocal = _prepare_async_sessionmaker(async_engine)


def _get_db_dependency() -> Iterator[Session]:
    db = SessionLocal()
    try:
        yield db
    except Exception as exc:
        db.rollback()
        raise exc
    finally:
        db.close()


async def _get_async_db_dependency() -> AsyncGenerator[AsyncSession, None]:
    async with AsyncSessionLocal() as session:
        yield session


DbSession = Annotated[Session, Depends(_get_db_dependency)]
AsyncDbSession = Annotated[AsyncSession, Depends(_get_async_db_dependency)]
