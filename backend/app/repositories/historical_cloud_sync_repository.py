"""Database-only access for durable cloud historical request evidence."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import and_, or_

from app.database import DbSession
from app.models.historical_callback_item import HistoricalCallbackItem
from app.models.historical_callback_receipt import HistoricalCallbackReceipt
from app.models.historical_provider_request import HistoricalProviderRequest


class HistoricalProviderRequestRepository:
    ACTIVE_STATES = ("pending", "provider_accepted", "receiving", "paused")

    def get(
        self, db_session: DbSession, request_id: UUID, *, for_update: bool = False
    ) -> HistoricalProviderRequest | None:
        query = db_session.query(HistoricalProviderRequest).filter(HistoricalProviderRequest.id == request_id)
        if for_update:
            query = query.with_for_update()
        return query.one_or_none()

    def get_by_idempotency(
        self, db_session: DbSession, *, user_id: UUID, provider: str, idempotency_key: str
    ) -> HistoricalProviderRequest | None:
        return (
            db_session.query(HistoricalProviderRequest)
            .filter(
                HistoricalProviderRequest.user_id == user_id,
                HistoricalProviderRequest.provider == provider,
                HistoricalProviderRequest.idempotency_key == idempotency_key,
            )
            .one_or_none()
        )

    def get_by_provider_request_id(
        self, db_session: DbSession, *, provider: str, provider_request_id: str
    ) -> HistoricalProviderRequest | None:
        return (
            db_session.query(HistoricalProviderRequest)
            .filter(
                HistoricalProviderRequest.provider == provider,
                HistoricalProviderRequest.provider_request_id == provider_request_id,
            )
            .one_or_none()
        )

    def list_for_session(self, db_session: DbSession, session_id: UUID) -> list[HistoricalProviderRequest]:
        return (
            db_session.query(HistoricalProviderRequest)
            .filter(HistoricalProviderRequest.session_id == session_id)
            .order_by(HistoricalProviderRequest.created_at.asc())
            .all()
        )

    def get_active(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: str,
        provider_user_id: str,
        request_type: str,
        for_update: bool = False,
    ) -> HistoricalProviderRequest | None:
        query = db_session.query(HistoricalProviderRequest).filter(
            HistoricalProviderRequest.user_id == user_id,
            HistoricalProviderRequest.provider == provider,
            HistoricalProviderRequest.provider_user_id == provider_user_id,
            HistoricalProviderRequest.request_type == request_type,
            HistoricalProviderRequest.state.in_(self.ACTIVE_STATES),
        )
        if for_update:
            query = query.with_for_update()
        return query.one_or_none()


class HistoricalCallbackReceiptRepository:
    def get(
        self, db_session: DbSession, receipt_id: UUID, *, for_update: bool = False
    ) -> HistoricalCallbackReceipt | None:
        query = db_session.query(HistoricalCallbackReceipt).filter(HistoricalCallbackReceipt.id == receipt_id)
        if for_update:
            query = query.with_for_update()
        return query.one_or_none()

    def get_by_identity(
        self,
        db_session: DbSession,
        *,
        provider_request_id: UUID,
        callback_identity: str,
    ) -> HistoricalCallbackReceipt | None:
        return (
            db_session.query(HistoricalCallbackReceipt)
            .filter(
                HistoricalCallbackReceipt.provider_request_id == provider_request_id,
                HistoricalCallbackReceipt.callback_identity == callback_identity,
            )
            .one_or_none()
        )

    def list_for_request(self, db_session: DbSession, provider_request_id: UUID) -> list[HistoricalCallbackReceipt]:
        return (
            db_session.query(HistoricalCallbackReceipt)
            .filter(HistoricalCallbackReceipt.provider_request_id == provider_request_id)
            .order_by(HistoricalCallbackReceipt.received_at.asc())
            .all()
        )

    def list_available(
        self,
        db_session: DbSession,
        *,
        now: datetime,
        limit: int,
    ) -> list[HistoricalCallbackReceipt]:
        """Return bounded receipts whose initial or expired lease can be claimed."""
        return (
            db_session.query(HistoricalCallbackReceipt)
            .filter(
                or_(
                    and_(
                        HistoricalCallbackReceipt.state == "received",
                        HistoricalCallbackReceipt.available_at <= now,
                    ),
                    and_(
                        HistoricalCallbackReceipt.state == "processing",
                        HistoricalCallbackReceipt.lease_expires_at.is_not(None),
                        HistoricalCallbackReceipt.lease_expires_at <= now,
                    ),
                )
            )
            .order_by(HistoricalCallbackReceipt.available_at.asc(), HistoricalCallbackReceipt.received_at.asc())
            .limit(limit)
            .all()
        )


class HistoricalCallbackItemRepository:
    def get_by_key(
        self,
        db_session: DbSession,
        *,
        callback_receipt_id: UUID,
        item_key: str,
        for_update: bool = False,
    ) -> HistoricalCallbackItem | None:
        query = db_session.query(HistoricalCallbackItem).filter(
            HistoricalCallbackItem.callback_receipt_id == callback_receipt_id,
            HistoricalCallbackItem.item_key == item_key,
        )
        if for_update:
            query = query.with_for_update()
        return query.one_or_none()

    def list_for_receipt(self, db_session: DbSession, callback_receipt_id: UUID) -> list[HistoricalCallbackItem]:
        return (
            db_session.query(HistoricalCallbackItem)
            .filter(HistoricalCallbackItem.callback_receipt_id == callback_receipt_id)
            .order_by(HistoricalCallbackItem.original_index.asc())
            .all()
        )
