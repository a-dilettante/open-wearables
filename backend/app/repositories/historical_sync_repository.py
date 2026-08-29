"""Database operations for durable historical sync sessions and batches."""

from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import or_

from app.database import DbSession
from app.models.historical_sync_batch import HistoricalSyncBatch
from app.models.historical_sync_outbox import HistoricalSyncOutbox
from app.models.historical_sync_session import HistoricalSyncSession


class HistoricalSyncSessionRepository:
    def get(self, db_session: DbSession, session_id: UUID, *, for_update: bool = False) -> HistoricalSyncSession | None:
        query = db_session.query(HistoricalSyncSession).filter(HistoricalSyncSession.id == session_id)
        if for_update:
            query = query.with_for_update()
        return query.one_or_none()

    def get_by_idempotency(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: str,
        source_installation_id: str,
        idempotency_key: str,
    ) -> HistoricalSyncSession | None:
        return (
            db_session.query(HistoricalSyncSession)
            .filter(
                HistoricalSyncSession.user_id == user_id,
                HistoricalSyncSession.provider == provider,
                HistoricalSyncSession.source_installation_id == source_installation_id,
                HistoricalSyncSession.idempotency_key == idempotency_key,
            )
            .one_or_none()
        )

    def get_by_range(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: str,
        source_installation_id: str,
        requested_from: datetime,
        requested_to: datetime,
    ) -> HistoricalSyncSession | None:
        return (
            db_session.query(HistoricalSyncSession)
            .filter(
                HistoricalSyncSession.user_id == user_id,
                HistoricalSyncSession.provider == provider,
                HistoricalSyncSession.source_installation_id == source_installation_id,
                HistoricalSyncSession.requested_from == requested_from,
                HistoricalSyncSession.requested_to == requested_to,
                HistoricalSyncSession.state.in_(("accepted", "processing", "persisted", "paused")),
            )
            .one_or_none()
        )

    def get_latest_active(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: str,
        source_installation_id: str,
    ) -> HistoricalSyncSession | None:
        return (
            db_session.query(HistoricalSyncSession)
            .filter(
                HistoricalSyncSession.user_id == user_id,
                HistoricalSyncSession.provider == provider,
                HistoricalSyncSession.source_installation_id == source_installation_id,
                HistoricalSyncSession.state.in_(("accepted", "processing", "persisted")),
            )
            .order_by(HistoricalSyncSession.updated_at.desc())
            .first()
        )


class HistoricalSyncBatchRepository:
    def get(self, db_session: DbSession, batch_id: UUID, *, for_update: bool = False) -> HistoricalSyncBatch | None:
        query = db_session.query(HistoricalSyncBatch).filter(HistoricalSyncBatch.id == batch_id)
        if for_update:
            query = query.with_for_update()
        return query.one_or_none()

    def list_for_session(self, db_session: DbSession, session_id: UUID) -> list[HistoricalSyncBatch]:
        return (
            db_session.query(HistoricalSyncBatch)
            .filter(HistoricalSyncBatch.session_id == session_id)
            .order_by(HistoricalSyncBatch.ordinal.asc())
            .all()
        )

    def get_by_idempotency(
        self, db_session: DbSession, session_id: UUID, idempotency_key: str
    ) -> HistoricalSyncBatch | None:
        return (
            db_session.query(HistoricalSyncBatch)
            .filter(
                HistoricalSyncBatch.session_id == session_id,
                HistoricalSyncBatch.idempotency_key == idempotency_key,
            )
            .one_or_none()
        )

    def get_by_ordinal(self, db_session: DbSession, session_id: UUID, ordinal: int) -> HistoricalSyncBatch | None:
        return (
            db_session.query(HistoricalSyncBatch)
            .filter(HistoricalSyncBatch.session_id == session_id, HistoricalSyncBatch.ordinal == ordinal)
            .one_or_none()
        )

    def claim_available(
        self,
        db_session: DbSession,
        *,
        now: datetime | None = None,
        limit: int = 1,
    ) -> list[HistoricalSyncBatch]:
        """Lock available or expired work without blocking concurrent workers."""
        current = now or datetime.now(timezone.utc)
        return (
            db_session.query(HistoricalSyncBatch)
            .join(
                HistoricalSyncSession,
                HistoricalSyncSession.id == HistoricalSyncBatch.session_id,
            )
            .filter(
                HistoricalSyncSession.state.in_(("accepted", "processing", "persisted")),
                HistoricalSyncBatch.available_at <= current,
                or_(
                    HistoricalSyncBatch.state == "accepted",
                    ((HistoricalSyncBatch.state == "processing") & (HistoricalSyncBatch.lease_expires_at <= current)),
                ),
            )
            .order_by(
                HistoricalSyncBatch.priority.asc(),
                HistoricalSyncBatch.available_at.asc(),
                HistoricalSyncBatch.accepted_at.asc(),
            )
            .with_for_update(skip_locked=True)
            .limit(limit)
            .all()
        )


class HistoricalSyncOutboxRepository:
    def get_by_id(self, db_session: DbSession, delivery_id: UUID) -> HistoricalSyncOutbox | None:
        return db_session.query(HistoricalSyncOutbox).filter(HistoricalSyncOutbox.id == delivery_id).one_or_none()

    def get_by_batch(
        self, db_session: DbSession, batch_id: UUID, *, for_update: bool = False
    ) -> HistoricalSyncOutbox | None:
        query = db_session.query(HistoricalSyncOutbox).filter(HistoricalSyncOutbox.batch_id == batch_id)
        if for_update:
            query = query.with_for_update()
        return query.one_or_none()

    def claim_available(self, db_session: DbSession, *, now: datetime, limit: int) -> list[HistoricalSyncOutbox]:
        return (
            db_session.query(HistoricalSyncOutbox)
            .filter(
                HistoricalSyncOutbox.available_at <= now,
                or_(
                    HistoricalSyncOutbox.state == "pending",
                    ((HistoricalSyncOutbox.state == "delivering") & (HistoricalSyncOutbox.lease_expires_at <= now)),
                ),
            )
            .order_by(HistoricalSyncOutbox.available_at.asc(), HistoricalSyncOutbox.created_at.asc())
            .with_for_update(skip_locked=True)
            .limit(limit)
            .all()
        )
