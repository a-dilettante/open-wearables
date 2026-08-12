"""Authenticated durable historical-sync session endpoints for mobile SDKs."""

from contextlib import suppress
from threading import Thread
from uuid import UUID

from fastapi import APIRouter, HTTPException, status

from app.database import DbSession
from app.integrations.celery.tasks.historical_sync_task import (
    drain_historical_sync_batches,
    drain_historical_sync_outbox,
)
from app.schemas.historical_sync import (
    HistoricalSyncBatchCreate,
    HistoricalSyncBatchProjection,
    HistoricalSyncBatchReceipt,
    HistoricalSyncBatchResumeProjection,
    HistoricalSyncCheckpointCreate,
    HistoricalSyncCircleAcknowledgement,
    HistoricalSyncDiscoveryUpdate,
    HistoricalSyncSessionCoverageAcknowledgement,
    HistoricalSyncSessionCreate,
    HistoricalSyncSessionProjection,
    HistoricalSyncTerminalUpdate,
    HistoricalSyncTypeOutcomesUpdate,
)
from app.services import ApiKeyDep, user_connection_service
from app.services.historical_sync_events import emit_historical_session_revision
from app.services.historical_sync_service import (
    HistoricalSyncConflictError,
    HistoricalSyncNotFoundError,
    HistoricalSyncTransitionError,
    historical_sync_service,
)
from app.utils.auth import SDKAuthDep

router = APIRouter()


def _wake_historical_drainer() -> None:
    with suppress(Exception):
        drain_historical_sync_batches.delay()


def _wake_historical_outbox() -> None:
    with suppress(Exception):
        drain_historical_sync_outbox.delay()


def _authorize_user(user_id: UUID, auth: SDKAuthDep) -> None:
    if auth.auth_type == "sdk_token" and (auth.user_id is None or auth.user_id != user_id):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Token does not match user_id")


def _translate_error(exc: Exception) -> HTTPException:
    if isinstance(exc, HistoricalSyncNotFoundError):
        return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(exc))
    if isinstance(exc, (HistoricalSyncConflictError, HistoricalSyncTransitionError)):
        return HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(exc))
    raise exc


@router.post(
    "/sdk/users/{user_id}/historical-sync-sessions",
    status_code=status.HTTP_200_OK,
)
def create_or_resume_historical_sync_session(
    user_id: UUID,
    payload: HistoricalSyncSessionCreate,
    db: DbSession,
    auth: SDKAuthDep,
) -> HistoricalSyncSessionProjection:
    _authorize_user(user_id, auth)
    try:
        session = historical_sync_service.create_or_resume(db, user_id, payload)
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError) as exc:
        raise _translate_error(exc) from exc
    if payload.provider.value == "apple":
        user_connection_service.ensure_sdk_connection(db, user_id, payload.provider.value)
    emit_historical_session_revision(session)
    return HistoricalSyncSessionProjection.model_validate(session)


@router.get(
    "/sdk/users/{user_id}/historical-sync-sessions/{session_id}",
    status_code=status.HTTP_200_OK,
)
def get_historical_sync_session(
    user_id: UUID,
    session_id: UUID,
    db: DbSession,
    auth: SDKAuthDep,
) -> HistoricalSyncSessionProjection:
    _authorize_user(user_id, auth)
    try:
        session = historical_sync_service.get_for_user(db, user_id, session_id)
    except HistoricalSyncNotFoundError as exc:
        raise _translate_error(exc) from exc
    return HistoricalSyncSessionProjection.model_validate(session)


@router.get(
    "/sdk/users/{user_id}/historical-sync-sessions/{session_id}/batches",
    status_code=status.HTTP_200_OK,
)
def list_historical_sync_batches_for_resume(
    user_id: UUID,
    session_id: UUID,
    db: DbSession,
    auth: SDKAuthDep,
) -> list[HistoricalSyncBatchResumeProjection]:
    """Return authoritative stable receipts so a reconnect can fill ordinal holes."""
    _authorize_user(user_id, auth)
    try:
        session = historical_sync_service.get_for_user(db, user_id, session_id)
    except HistoricalSyncNotFoundError as exc:
        raise _translate_error(exc) from exc
    return [
        HistoricalSyncBatchResumeProjection.model_validate(batch)
        for batch in historical_sync_service.batches.list_for_session(db, session.id)
    ]


@router.post(
    "/sdk/users/{user_id}/historical-sync-sessions/{session_id}/discovery",
    status_code=status.HTTP_200_OK,
)
def record_historical_sync_discovery(
    user_id: UUID,
    session_id: UUID,
    payload: HistoricalSyncDiscoveryUpdate,
    db: DbSession,
    auth: SDKAuthDep,
) -> HistoricalSyncSessionProjection:
    _authorize_user(user_id, auth)
    try:
        session = historical_sync_service.record_discovery(db, user_id, session_id, payload)
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError, HistoricalSyncTransitionError) as exc:
        raise _translate_error(exc) from exc
    emit_historical_session_revision(session)
    Thread(target=_wake_historical_outbox, daemon=True).start()
    return HistoricalSyncSessionProjection.model_validate(session)


@router.put(
    "/sdk/users/{user_id}/historical-sync-sessions/{session_id}/type-outcomes",
    status_code=status.HTTP_200_OK,
)
def record_historical_sync_type_outcomes(
    user_id: UUID,
    session_id: UUID,
    payload: HistoricalSyncTypeOutcomesUpdate,
    db: DbSession,
    auth: SDKAuthDep,
) -> HistoricalSyncSessionProjection:
    _authorize_user(user_id, auth)
    try:
        session = historical_sync_service.record_type_outcomes(db, user_id, session_id, payload)
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError, HistoricalSyncTransitionError) as exc:
        raise _translate_error(exc) from exc
    emit_historical_session_revision(session)
    return HistoricalSyncSessionProjection.model_validate(session)


@router.post(
    "/sdk/users/{user_id}/historical-sync-sessions/{session_id}/checkpoints",
    status_code=status.HTTP_200_OK,
)
def record_historical_sync_checkpoint(
    user_id: UUID,
    session_id: UUID,
    payload: HistoricalSyncCheckpointCreate,
    db: DbSession,
    auth: SDKAuthDep,
) -> HistoricalSyncSessionProjection:
    _authorize_user(user_id, auth)
    try:
        session = historical_sync_service.record_checkpoint(db, user_id, session_id, payload)
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError, HistoricalSyncTransitionError) as exc:
        raise _translate_error(exc) from exc
    emit_historical_session_revision(session)
    return HistoricalSyncSessionProjection.model_validate(session)


@router.post(
    "/sdk/users/{user_id}/historical-sync-sessions/{session_id}/batches",
    status_code=status.HTTP_202_ACCEPTED,
)
def accept_historical_sync_batch(
    user_id: UUID,
    session_id: UUID,
    payload: HistoricalSyncBatchCreate,
    db: DbSession,
    auth: SDKAuthDep,
) -> HistoricalSyncBatchReceipt:
    _authorize_user(user_id, auth)
    try:
        receipt = historical_sync_service.accept_batch(db, user_id, session_id, payload)
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError, HistoricalSyncTransitionError) as exc:
        raise _translate_error(exc) from exc
    session = historical_sync_service.get_for_user(db, user_id, session_id)
    emit_historical_session_revision(session)
    Thread(target=_wake_historical_drainer, daemon=True).start()
    return receipt


@router.post(
    "/sdk/users/{user_id}/historical-sync-sessions/{session_id}/terminal",
    status_code=status.HTTP_200_OK,
)
def record_historical_sync_terminal(
    user_id: UUID,
    session_id: UUID,
    payload: HistoricalSyncTerminalUpdate,
    db: DbSession,
    auth: SDKAuthDep,
) -> HistoricalSyncSessionProjection:
    _authorize_user(user_id, auth)
    try:
        session = historical_sync_service.get_for_user(db, user_id, session_id)
        session = historical_sync_service.transition_session(
            db, session.id, payload.state, error_code=payload.error_code
        )
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError, HistoricalSyncTransitionError) as exc:
        raise _translate_error(exc) from exc
    emit_historical_session_revision(session)
    Thread(target=_wake_historical_outbox, daemon=True).start()
    return HistoricalSyncSessionProjection.model_validate(session)


@router.post(
    "/historical-sync-sessions/{session_id}/batches/{batch_id}/circle-acknowledgement",
    status_code=status.HTTP_200_OK,
)
def acknowledge_historical_batch_materialization(
    session_id: UUID,
    batch_id: UUID,
    payload: HistoricalSyncCircleAcknowledgement,
    db: DbSession,
    _api_key: ApiKeyDep,
) -> HistoricalSyncBatchProjection:
    try:
        batch = historical_sync_service.acknowledge_circle_materialization(
            db,
            batch_id,
            session_id=session_id,
            materialized_items=payload.materialized_items,
        )
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError, HistoricalSyncTransitionError) as exc:
        raise _translate_error(exc) from exc
    return HistoricalSyncBatchProjection.model_validate(batch)


@router.post(
    "/historical-sync-sessions/{session_id}/circle-coverage-acknowledgement",
    status_code=status.HTTP_200_OK,
)
def acknowledge_historical_session_coverage(
    session_id: UUID,
    payload: HistoricalSyncSessionCoverageAcknowledgement,
    db: DbSession,
    _api_key: ApiKeyDep,
) -> HistoricalSyncSessionProjection:
    try:
        session = historical_sync_service.acknowledge_session_coverage(
            db,
            session_id,
            covered_from=payload.covered_from,
            covered_through=payload.covered_through,
        )
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError, HistoricalSyncTransitionError) as exc:
        raise _translate_error(exc) from exc
    return HistoricalSyncSessionProjection.model_validate(session)


@router.post(
    "/historical-sync-sessions/{session_id}/empty-circle-acknowledgement",
    status_code=status.HTTP_200_OK,
)
def acknowledge_empty_historical_session(
    session_id: UUID,
    payload: HistoricalSyncCircleAcknowledgement,
    db: DbSession,
    _api_key: ApiKeyDep,
) -> HistoricalSyncSessionProjection:
    if payload.materialized_items != 0:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Empty session cannot materialize items")
    try:
        session = historical_sync_service.acknowledge_empty_session(
            db,
            session_id,
            covered_from=payload.covered_from,
            covered_through=payload.covered_through,
        )
    except (HistoricalSyncNotFoundError, HistoricalSyncConflictError, HistoricalSyncTransitionError) as exc:
        raise _translate_error(exc) from exc
    return HistoricalSyncSessionProjection.model_validate(session)
