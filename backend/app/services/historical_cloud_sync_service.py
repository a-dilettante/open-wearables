"""Transactional authority for cloud historical requests and callback evidence."""

import hashlib
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError

from app.database import DbSession
from app.models.historical_callback_item import HistoricalCallbackItem
from app.models.historical_callback_receipt import HistoricalCallbackReceipt
from app.models.historical_provider_request import HistoricalProviderRequest
from app.repositories.historical_cloud_sync_repository import (
    HistoricalCallbackItemRepository,
    HistoricalCallbackReceiptRepository,
    HistoricalProviderRequestRepository,
)
from app.repositories.historical_sync_repository import HistoricalSyncSessionRepository
from app.schemas.historical_cloud_sync import (
    HistoricalCallbackDisposition,
    HistoricalCallbackItemDispositionUpdate,
    HistoricalCallbackReceiptCreate,
    HistoricalCallbackReceiptResult,
    HistoricalCallbackReceiptState,
    HistoricalProviderCorrelationMode,
    HistoricalProviderRequestCreate,
    HistoricalProviderRequestState,
)


class HistoricalCloudSyncError(Exception):
    pass


class HistoricalCloudSyncNotFoundError(HistoricalCloudSyncError):
    pass


class HistoricalCloudSyncConflictError(HistoricalCloudSyncError):
    pass


class HistoricalCloudSyncTransitionError(HistoricalCloudSyncError):
    pass


class HistoricalCloudSyncService:
    _ACTIVE_REQUEST_STATES = {
        HistoricalProviderRequestState.PENDING.value,
        HistoricalProviderRequestState.PROVIDER_ACCEPTED.value,
        HistoricalProviderRequestState.RECEIVING.value,
        HistoricalProviderRequestState.PAUSED.value,
    }
    _REQUEST_TRANSITIONS = {
        HistoricalProviderRequestState.PENDING.value: {
            HistoricalProviderRequestState.PROVIDER_ACCEPTED.value,
            HistoricalProviderRequestState.FAILED.value,
            HistoricalProviderRequestState.CANCELLED.value,
            HistoricalProviderRequestState.EXPIRED.value,
        },
        HistoricalProviderRequestState.PROVIDER_ACCEPTED.value: {
            HistoricalProviderRequestState.RECEIVING.value,
            HistoricalProviderRequestState.PAUSED.value,
            HistoricalProviderRequestState.PARTIAL.value,
            HistoricalProviderRequestState.FAILED.value,
            HistoricalProviderRequestState.CANCELLED.value,
            HistoricalProviderRequestState.EXPIRED.value,
        },
        HistoricalProviderRequestState.RECEIVING.value: {
            HistoricalProviderRequestState.PAUSED.value,
            HistoricalProviderRequestState.COMPLETED.value,
            HistoricalProviderRequestState.PARTIAL.value,
            HistoricalProviderRequestState.FAILED.value,
            HistoricalProviderRequestState.CANCELLED.value,
            HistoricalProviderRequestState.EXPIRED.value,
        },
        HistoricalProviderRequestState.PAUSED.value: {
            HistoricalProviderRequestState.RECEIVING.value,
            HistoricalProviderRequestState.PARTIAL.value,
            HistoricalProviderRequestState.FAILED.value,
            HistoricalProviderRequestState.CANCELLED.value,
            HistoricalProviderRequestState.EXPIRED.value,
        },
        HistoricalProviderRequestState.COMPLETED.value: set(),
        HistoricalProviderRequestState.PARTIAL.value: set(),
        HistoricalProviderRequestState.FAILED.value: set(),
        HistoricalProviderRequestState.CANCELLED.value: set(),
        HistoricalProviderRequestState.EXPIRED.value: set(),
    }

    def __init__(self) -> None:
        self.sessions = HistoricalSyncSessionRepository()
        self.requests = HistoricalProviderRequestRepository()
        self.receipts = HistoricalCallbackReceiptRepository()
        self.items = HistoricalCallbackItemRepository()

    @staticmethod
    def _request_matches(request: HistoricalProviderRequest, creator: HistoricalProviderRequestCreate) -> bool:
        return (
            request.session_id == creator.session_id
            and request.provider == creator.provider
            and request.provider_user_id == creator.provider_user_id
            and request.request_type == creator.request_type
            and request.correlation_mode == creator.correlation_mode.value
            and (creator.provider_request_id is None or request.provider_request_id == creator.provider_request_id)
            and request.requested_from == creator.requested_from
            and request.requested_to == creator.requested_to
            and request.deadline_at == creator.deadline_at
        )

    def create_request(
        self, db_session: DbSession, user_id: UUID, creator: HistoricalProviderRequestCreate
    ) -> HistoricalProviderRequest:
        session = self.sessions.get(db_session, creator.session_id)
        if session is None or session.user_id != user_id:
            raise HistoricalCloudSyncNotFoundError("Historical sync session not found")
        if session.provider != creator.provider:
            raise HistoricalCloudSyncConflictError("Provider request must match its historical session")

        existing = self.requests.get_by_idempotency(
            db_session,
            user_id=user_id,
            provider=creator.provider,
            idempotency_key=creator.idempotency_key,
        )
        if existing is not None:
            if not self._request_matches(existing, creator):
                raise HistoricalCloudSyncConflictError("Idempotency key was reused for a different provider request")
            return existing

        active = self.requests.get_active(
            db_session,
            user_id=user_id,
            provider=creator.provider,
            provider_user_id=creator.provider_user_id,
            request_type=creator.request_type,
        )
        if active is not None:
            raise HistoricalCloudSyncConflictError("An active request already owns this provider type")

        now = datetime.now(timezone.utc)
        request = HistoricalProviderRequest(
            id=uuid4(),
            session_id=creator.session_id,
            user_id=user_id,
            provider=creator.provider,
            provider_user_id=creator.provider_user_id,
            request_type=creator.request_type,
            idempotency_key=creator.idempotency_key,
            correlation_mode=creator.correlation_mode.value,
            provider_request_id=creator.provider_request_id,
            requested_from=creator.requested_from,
            requested_to=creator.requested_to,
            state=HistoricalProviderRequestState.PENDING.value,
            attempt_count=0,
            deadline_at=creator.deadline_at,
            last_attempt_at=None,
            provider_accepted_at=None,
            terminal_at=None,
            error_code=None,
            updated_at=now,
        )
        nested = db_session.begin_nested()
        try:
            db_session.add(request)
            db_session.flush()
            nested.commit()
        except IntegrityError as exc:
            nested.rollback()
            raise HistoricalCloudSyncConflictError("Provider request conflicts with durable request state") from exc
        db_session.commit()
        db_session.refresh(request)
        return request

    def mark_provider_accepted(
        self,
        db_session: DbSession,
        request_id: UUID,
        *,
        provider_request_id: str | None = None,
    ) -> HistoricalProviderRequest:
        request = self.requests.get(db_session, request_id, for_update=True)
        if request is None:
            raise HistoricalCloudSyncNotFoundError("Historical provider request not found")
        if request.state == HistoricalProviderRequestState.PROVIDER_ACCEPTED.value:
            if provider_request_id is not None and request.provider_request_id != provider_request_id:
                raise HistoricalCloudSyncConflictError("Provider acceptance identity conflicts with the receipt")
            return request
        if request.state != HistoricalProviderRequestState.PENDING.value:
            raise HistoricalCloudSyncTransitionError(f"Cannot accept a provider request in {request.state}")
        if request.correlation_mode == HistoricalProviderCorrelationMode.PROVIDER_REQUEST_ID.value:
            if not provider_request_id:
                raise HistoricalCloudSyncConflictError("Provider acceptance omitted its correlation identity")
            request.provider_request_id = provider_request_id
        elif provider_request_id is not None:
            request.provider_request_id = provider_request_id
        now = datetime.now(timezone.utc)
        request.state = HistoricalProviderRequestState.PROVIDER_ACCEPTED.value
        # Older callers may transition directly from pending to accepted. New
        # orchestration records an attempt before the external call, so avoid
        # counting the same call twice.
        if request.last_attempt_at is None:
            request.attempt_count += 1
            request.last_attempt_at = now
        request.provider_accepted_at = now
        request.updated_at = now
        db_session.commit()
        db_session.refresh(request)
        return request

    def claim_pull_request(self, db_session: DbSession, request_id: UUID) -> bool:
        """Atomically claim one pending REST pull; duplicate deliveries return false."""
        request = self.requests.get(db_session, request_id, for_update=True)
        if request is None:
            raise HistoricalCloudSyncNotFoundError("Historical provider request not found")
        if request.request_type != "historical_pull":
            raise HistoricalCloudSyncConflictError("Request is not a historical pull")
        if request.state != HistoricalProviderRequestState.PENDING.value:
            db_session.rollback()
            return False
        now = datetime.now(timezone.utc)
        request.state = HistoricalProviderRequestState.PROVIDER_ACCEPTED.value
        request.attempt_count += 1
        request.last_attempt_at = now
        request.provider_accepted_at = now
        request.updated_at = now
        db_session.commit()
        return True

    def mark_provider_attempted(self, db_session: DbSession, request_id: UUID) -> HistoricalProviderRequest:
        """Durably record an outbound provider call before it is made."""
        request = self.requests.get(db_session, request_id, for_update=True)
        if request is None:
            raise HistoricalCloudSyncNotFoundError("Historical provider request not found")
        if request.state != HistoricalProviderRequestState.PENDING.value:
            raise HistoricalCloudSyncTransitionError(f"Cannot attempt a provider request in {request.state}")
        now = datetime.now(timezone.utc)
        request.attempt_count += 1
        request.last_attempt_at = now
        request.updated_at = now
        db_session.commit()
        db_session.refresh(request)
        return request

    def _correlate_request(
        self,
        db_session: DbSession,
        user_id: UUID,
        callback: HistoricalCallbackReceiptCreate,
    ) -> HistoricalProviderRequest:
        if callback.provider_request_id is not None:
            request = self.requests.get_by_provider_request_id(
                db_session,
                provider=callback.provider,
                provider_request_id=callback.provider_request_id,
            )
            if (
                request is None
                or request.user_id != user_id
                or request.provider_user_id != callback.provider_user_id
                or request.request_type != callback.request_type
                or request.state not in self._ACTIVE_REQUEST_STATES
            ):
                raise HistoricalCloudSyncNotFoundError("No active provider request matches the callback identity")
            return request
        request = self.requests.get_active(
            db_session,
            user_id=user_id,
            provider=callback.provider,
            provider_user_id=callback.provider_user_id,
            request_type=callback.request_type,
            for_update=True,
        )
        if request is None:
            raise HistoricalCloudSyncNotFoundError("No unambiguous active provider request matches the callback")
        return request

    def record_callback(
        self,
        db_session: DbSession,
        user_id: UUID,
        callback: HistoricalCallbackReceiptCreate,
    ) -> HistoricalCallbackReceiptResult:
        checksum = hashlib.sha256(callback.raw_body).hexdigest()
        request = self._correlate_request(db_session, user_id, callback)
        existing = self.receipts.get_by_identity(
            db_session,
            provider_request_id=request.id,
            callback_identity=callback.callback_identity,
        )
        if existing is not None:
            if existing.payload_checksum != checksum:
                raise HistoricalCloudSyncConflictError("Callback identity was replayed with different bytes")
            return HistoricalCallbackReceiptResult(receipt=existing, replayed=True)

        now = datetime.now(timezone.utc)
        nested = db_session.begin_nested()
        receipt = HistoricalCallbackReceipt(
            id=uuid4(),
            provider_request_id=request.id,
            user_id=user_id,
            provider=callback.provider,
            provider_user_id=callback.provider_user_id,
            request_type=callback.request_type,
            callback_identity=callback.callback_identity,
            payload_checksum=checksum,
            payload=callback.payload,
            state=HistoricalCallbackReceiptState.RECEIVED.value,
            attempt_count=0,
            available_at=now,
            lease_expires_at=None,
            received_at=now,
            processed_at=None,
            error_code=None,
        )
        db_session.add(receipt)
        request.state = HistoricalProviderRequestState.RECEIVING.value
        request.updated_at = now
        try:
            db_session.flush()
            for callback_item in callback.items:
                db_session.add(
                    HistoricalCallbackItem(
                        id=uuid4(),
                        callback_receipt_id=receipt.id,
                        request_type=callback.request_type,
                        original_index=callback_item.original_index,
                        item_key=f"{callback.request_type}:{callback_item.original_index}",
                        provider_item_id=callback_item.provider_item_id,
                        original_payload=callback_item.original_payload,
                        disposition=HistoricalCallbackDisposition.PENDING.value,
                        drop_reason=None,
                        drop_detail=None,
                        canonical_workout_ids=[],
                        canonical_metric_ids=[],
                        canonical_sleep_ids=[],
                        normalized_values={},
                    )
                )
            db_session.flush()
            nested.commit()
        except IntegrityError as exc:
            nested.rollback()
            concurrent = self.receipts.get_by_identity(
                db_session,
                provider_request_id=request.id,
                callback_identity=callback.callback_identity,
            )
            if concurrent is not None and concurrent.payload_checksum == checksum:
                return HistoricalCallbackReceiptResult(receipt=concurrent, replayed=True)
            raise HistoricalCloudSyncConflictError("Callback receipt conflicts with durable callback state") from exc
        db_session.commit()
        db_session.refresh(receipt)
        return HistoricalCallbackReceiptResult(receipt=receipt, replayed=False)

    def record_item_disposition(
        self,
        db_session: DbSession,
        receipt_id: UUID,
        item_key: str,
        update: HistoricalCallbackItemDispositionUpdate,
        *,
        commit: bool = True,
    ) -> HistoricalCallbackItem:
        item = self.items.get_by_key(
            db_session,
            callback_receipt_id=receipt_id,
            item_key=item_key,
            for_update=True,
        )
        if item is None:
            raise HistoricalCloudSyncNotFoundError("Historical callback item not found")
        values = {
            "disposition": update.disposition.value,
            "drop_reason": update.drop_reason.value if update.drop_reason else None,
            "drop_detail": update.drop_detail,
            "canonical_workout_ids": [str(value) for value in update.canonical_workout_ids],
            "canonical_metric_ids": [str(value) for value in update.canonical_metric_ids],
            "canonical_sleep_ids": [str(value) for value in update.canonical_sleep_ids],
            "normalized_values": update.normalized_values,
        }
        if item.disposition != HistoricalCallbackDisposition.PENDING.value:
            if any(getattr(item, key) != value for key, value in values.items()):
                raise HistoricalCloudSyncConflictError("Callback item already has a different disposition")
            return item
        for key, value in values.items():
            setattr(item, key, value)
        if commit:
            db_session.commit()
            db_session.refresh(item)
        else:
            db_session.flush()
        return item

    def mark_callback_materialized(
        self, db_session: DbSession, receipt_id: UUID, *, commit: bool = True
    ) -> HistoricalCallbackReceipt:
        receipt = self.receipts.get(db_session, receipt_id, for_update=True)
        if receipt is None:
            raise HistoricalCloudSyncNotFoundError("Historical callback receipt not found")
        if receipt.state == HistoricalCallbackReceiptState.MATERIALIZED.value:
            return receipt
        if receipt.state not in {
            HistoricalCallbackReceiptState.RECEIVED.value,
            HistoricalCallbackReceiptState.PROCESSING.value,
        }:
            raise HistoricalCloudSyncTransitionError(f"Cannot materialize a callback in {receipt.state}")
        if any(
            item.disposition == HistoricalCallbackDisposition.PENDING.value
            for item in self.items.list_for_receipt(db_session, receipt.id)
        ):
            raise HistoricalCloudSyncTransitionError("Every callback item needs a final disposition")
        receipt.state = HistoricalCallbackReceiptState.MATERIALIZED.value
        receipt.processed_at = datetime.now(timezone.utc)
        receipt.lease_expires_at = None
        if commit:
            db_session.commit()
            db_session.refresh(receipt)
        else:
            db_session.flush()
        return receipt

    def claim_callback(
        self,
        db_session: DbSession,
        receipt_id: UUID,
        *,
        lease_seconds: int = 300,
        now: datetime | None = None,
    ) -> HistoricalCallbackReceipt | None:
        """Lease one durable receipt; expired processing leases are recoverable."""
        current = now or datetime.now(timezone.utc)
        receipt = self.receipts.get(db_session, receipt_id, for_update=True)
        if receipt is None or receipt.state == HistoricalCallbackReceiptState.MATERIALIZED.value:
            return receipt
        if receipt.state == HistoricalCallbackReceiptState.PROCESSING.value and (
            receipt.lease_expires_at is None or receipt.lease_expires_at > current
        ):
            return None
        if receipt.state == HistoricalCallbackReceiptState.RECEIVED.value and receipt.available_at > current:
            return None
        if receipt.state not in {
            HistoricalCallbackReceiptState.RECEIVED.value,
            HistoricalCallbackReceiptState.PROCESSING.value,
        }:
            return None
        receipt.state = HistoricalCallbackReceiptState.PROCESSING.value
        receipt.attempt_count += 1
        receipt.lease_expires_at = current + timedelta(seconds=lease_seconds)
        db_session.commit()
        db_session.refresh(receipt)
        return receipt

    def fail_callback(
        self,
        db_session: DbSession,
        receipt_id: UUID,
        *,
        error_code: str,
        retryable: bool,
        max_attempts: int = 3,
        retry_delay_seconds: int = 30,
    ) -> HistoricalCallbackReceipt:
        """Release or dead-letter a failed callback lease without losing its payload."""
        receipt = self.receipts.get(db_session, receipt_id, for_update=True)
        if receipt is None:
            raise HistoricalCloudSyncNotFoundError("Historical callback receipt not found")
        if receipt.state == HistoricalCallbackReceiptState.MATERIALIZED.value:
            return receipt
        now = datetime.now(timezone.utc)
        can_retry = retryable and receipt.attempt_count < max_attempts
        receipt.state = (
            HistoricalCallbackReceiptState.RECEIVED.value
            if can_retry
            else HistoricalCallbackReceiptState.DEAD_LETTER.value
        )
        receipt.available_at = now + timedelta(seconds=retry_delay_seconds) if can_retry else now
        receipt.lease_expires_at = None
        receipt.error_code = error_code
        db_session.commit()
        db_session.refresh(receipt)
        return receipt

    def transition_request(
        self,
        db_session: DbSession,
        request_id: UUID,
        target: HistoricalProviderRequestState,
        *,
        error_code: str | None = None,
        commit: bool = True,
    ) -> HistoricalProviderRequest:
        request = self.requests.get(db_session, request_id, for_update=True)
        if request is None:
            raise HistoricalCloudSyncNotFoundError("Historical provider request not found")
        if request.state == target.value:
            if request.error_code != error_code:
                raise HistoricalCloudSyncConflictError("Request terminal replay has a different outcome")
            return request
        if target.value not in self._REQUEST_TRANSITIONS[request.state]:
            raise HistoricalCloudSyncTransitionError(
                f"Cannot transition request from {request.state} to {target.value}"
            )
        if target == HistoricalProviderRequestState.COMPLETED:
            receipts = self.receipts.list_for_request(db_session, request.id)
            requires_callbacks = request.request_type != "historical_pull"
            if requires_callbacks and (
                not receipts
                or any(receipt.state != HistoricalCallbackReceiptState.MATERIALIZED.value for receipt in receipts)
            ):
                raise HistoricalCloudSyncTransitionError(
                    "A completed request requires durable materialization for every callback"
                )
        now = datetime.now(timezone.utc)
        request.state = target.value
        request.error_code = error_code
        request.updated_at = now
        if target.value not in self._ACTIVE_REQUEST_STATES:
            request.terminal_at = now
        if request.request_type == "historical_pull":
            session = self.sessions.get(db_session, request.session_id, for_update=True)
            if session is None:
                raise HistoricalCloudSyncNotFoundError("Historical sync session not found")
            if target == HistoricalProviderRequestState.RECEIVING and session.state == "accepted":
                session.state = "processing"
            elif target in {
                HistoricalProviderRequestState.COMPLETED,
                HistoricalProviderRequestState.PARTIAL,
            }:
                session.state = "complete"
                session.terminal_at = now
            elif target in {
                HistoricalProviderRequestState.FAILED,
                HistoricalProviderRequestState.CANCELLED,
                HistoricalProviderRequestState.EXPIRED,
            }:
                session.state = "failed"
                session.terminal_at = now
                session.error_code = error_code
            session.updated_at = now
            session.revision += 1
        if commit:
            db_session.commit()
            db_session.refresh(request)
        else:
            db_session.flush()
        return request


historical_cloud_sync_service = HistoricalCloudSyncService()
