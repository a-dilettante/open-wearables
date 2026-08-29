"""Database authority for Garmin historical backfill orchestration.

Redis remains useful for waking the legacy chain and displaying progress, but a
provider call is always represented by a committed request row first.  Workers
therefore receive a request id and recover the window, type, user and
correlation identity from Postgres.
"""

from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from app.database import DbSession
from app.models.historical_provider_request import HistoricalProviderRequest
from app.models.historical_sync_session import HistoricalSyncSession
from app.schemas.enums import ProviderName
from app.schemas.historical_cloud_sync import (
    HistoricalProviderCorrelationMode,
    HistoricalProviderRequestCreate,
    HistoricalProviderRequestState,
)
from app.schemas.historical_sync import HistoricalSyncSessionCreate, HistoricalSyncSessionState
from app.services.historical_cloud_sync_service import historical_cloud_sync_service
from app.services.historical_sync_service import historical_sync_service
from app.services.providers.garmin.backfill_config import MAX_BACKFILL_DAYS, TRIGGERED_TIMEOUT_SECONDS


def create_or_resume_cloud_session(
    db: DbSession,
    *,
    user_id: UUID,
    provider_user_id: str,
    requested_to: datetime | None = None,
) -> HistoricalSyncSession:
    """Return a dispatchable Garmin session, never silently reviving a paused one."""
    existing = historical_sync_service.sessions.get_latest_active(
        db,
        user_id=user_id,
        provider="garmin",
        source_installation_id=provider_user_id,
    )
    if existing is not None:
        return existing

    end = (requested_to or datetime.now(timezone.utc)).astimezone(timezone.utc)
    start = end - timedelta(days=MAX_BACKFILL_DAYS)
    correlation_id = str(uuid4())
    return historical_sync_service.create_or_resume(
        db,
        user_id,
        HistoricalSyncSessionCreate(
            provider=ProviderName.GARMIN,
            source_installation_id=provider_user_id,
            request_id=f"garmin-cloud:{correlation_id}",
            idempotency_key=f"garmin-cloud:{correlation_id}",
            requested_from=start,
            requested_to=end,
        ),
    )


def create_window_request(
    db: DbSession,
    *,
    session: HistoricalSyncSession,
    provider_user_id: str,
    data_type: str,
    requested_from: datetime,
    requested_to: datetime,
    window_index: int,
) -> HistoricalProviderRequest:
    """Commit the per-window/type authority before a provider call is queued."""
    base_key = f"garmin:{session.id}:window:{window_index}:type:{data_type}"
    matching = [
        request
        for request in historical_cloud_sync_service.requests.list_for_session(db, session.id)
        if request.idempotency_key == base_key or request.idempotency_key.startswith(f"{base_key}:retry:")
    ]
    active_states = {
        HistoricalProviderRequestState.PENDING.value,
        HistoricalProviderRequestState.PROVIDER_ACCEPTED.value,
        HistoricalProviderRequestState.RECEIVING.value,
        HistoricalProviderRequestState.PAUSED.value,
    }
    active = next(
        (
            request
            for request in reversed(matching)
            if request.state in active_states
        ),
        None,
    )
    if active is not None:
        return active
    idempotency_key = base_key if not matching else f"{base_key}:retry:{len(matching)}"
    return historical_cloud_sync_service.create_request(
        db,
        session.user_id,
        HistoricalProviderRequestCreate(
            session_id=session.id,
            provider="garmin",
            provider_user_id=provider_user_id,
            request_type=data_type,
            idempotency_key=idempotency_key,
            correlation_mode=HistoricalProviderCorrelationMode.ACTIVE_REQUEST,
            requested_from=requested_from,
            requested_to=requested_to,
            deadline_at=datetime.now(timezone.utc) + timedelta(seconds=TRIGGERED_TIMEOUT_SECONDS),
        ),
    )


def replace_rejected_range_with_retry(
    db: DbSession,
    *,
    request: HistoricalProviderRequest,
    requested_from: datetime,
    requested_to: datetime,
    window_index: int,
) -> HistoricalProviderRequest:
    """Terminalize a rejected range and commit a distinct exact-range retry.

    Garmin can reject a window because its minimum available timestamp is newer
    than the requested start. A late callback for the rejected request must no
    longer be eligible for correlation before the narrowed request is sent.
    """
    if request.state != HistoricalProviderRequestState.PENDING.value:
        raise ValueError("Only a pending provider request can be retried with a narrower range")
    if requested_to != request.requested_to or requested_from <= request.requested_from:
        raise ValueError("Fallback retry must be a strictly narrower request ending at the same time")

    historical_cloud_sync_service.transition_request(
        db,
        request.id,
        HistoricalProviderRequestState.FAILED,
        error_code="provider_range_rejected",
    )
    session = historical_sync_service.sessions.get(db, request.session_id)
    if session is None:
        raise ValueError("Historical sync session not found for provider request")
    return create_window_request(
        db,
        session=session,
        provider_user_id=request.provider_user_id,
        data_type=request.request_type,
        requested_from=requested_from,
        requested_to=requested_to,
        window_index=window_index,
    )


def load_request(db: DbSession, request_id: UUID) -> HistoricalProviderRequest | None:
    return historical_cloud_sync_service.requests.get(db, request_id)


def fail_request(db: DbSession, request: HistoricalProviderRequest, error_code: str) -> None:
    if request.state in {
        HistoricalProviderRequestState.PENDING.value,
        HistoricalProviderRequestState.PROVIDER_ACCEPTED.value,
        HistoricalProviderRequestState.RECEIVING.value,
        HistoricalProviderRequestState.PAUSED.value,
    }:
        historical_cloud_sync_service.transition_request(
            db, request.id, HistoricalProviderRequestState.FAILED, error_code=error_code
        )
        session = historical_sync_service.sessions.get(db, request.session_id)
        if session is not None and session.state in {
            HistoricalSyncSessionState.ACCEPTED.value,
            HistoricalSyncSessionState.PROCESSING.value,
            HistoricalSyncSessionState.PERSISTED.value,
        }:
            historical_sync_service.transition_session(
                db,
                session.id,
                HistoricalSyncSessionState.PAUSED,
                error_code=error_code,
            )


def timeout_request(db: DbSession, request: HistoricalProviderRequest) -> HistoricalProviderRequest:
    """Record absence of callback evidence without inventing coverage."""
    target = (
        HistoricalProviderRequestState.PARTIAL
        if request.state == HistoricalProviderRequestState.RECEIVING.value
        else HistoricalProviderRequestState.FAILED
    )
    updated = historical_cloud_sync_service.transition_request(
        db, request.id, target, error_code="provider_callback_timeout"
    )
    session = historical_sync_service.sessions.get(db, request.session_id)
    if session is not None and session.state in {
        HistoricalSyncSessionState.ACCEPTED.value,
        HistoricalSyncSessionState.PROCESSING.value,
        HistoricalSyncSessionState.PERSISTED.value,
    }:
        historical_sync_service.transition_session(
            db,
            session.id,
            HistoricalSyncSessionState.PAUSED,
            error_code="provider_callback_timeout",
        )
    return updated
