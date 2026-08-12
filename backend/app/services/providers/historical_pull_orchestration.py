"""Durable orchestration for pull-provider historical synchronization."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from uuid import UUID

from celery import current_app as celery_app

from app.database import DbSession
from app.models.historical_provider_request import HistoricalProviderRequest
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import ProviderName
from app.schemas.historical_cloud_sync import (
    HistoricalProviderCorrelationMode,
    HistoricalProviderRequestCreate,
)
from app.schemas.historical_sync import HistoricalSyncSessionCreate, HistoricalSyncSessionState
from app.services.historical_cloud_sync_service import (
    HistoricalCloudSyncConflictError,
    historical_cloud_sync_service,
)
from app.services.historical_sync_service import historical_sync_service

PULL_REQUEST_TYPE = "historical_pull"
REQUEST_DEADLINE_DAYS = 2


def historical_pull_run_id(request_id: UUID) -> str:
    return f"pull_{request_id.hex}"


@dataclass(frozen=True)
class HistoricalPullDispatch:
    request: HistoricalProviderRequest
    replayed: bool
    coalesced: bool

    @property
    def run_id(self) -> str:
        return historical_pull_run_id(self.request.id)


def _active_request(db: DbSession, *, user_id: UUID, provider: str) -> HistoricalProviderRequest | None:
    return historical_cloud_sync_service.requests.get_active(
        db,
        user_id=user_id,
        provider=provider,
        provider_user_id=_provider_identity(db, user_id=user_id, provider=provider),
        request_type=PULL_REQUEST_TYPE,
    )


def _provider_identity(db: DbSession, *, user_id: UUID, provider: str) -> str:
    connection = UserConnectionRepository().get_active_connection(db, user_id, provider)
    if connection is None:
        raise ValueError(f"No {provider} connection")
    return connection.provider_user_id or f"user:{user_id}"


def create_or_join_historical_pull(
    db: DbSession,
    *,
    user_id: UUID,
    provider: ProviderName,
    circle_request_id: UUID,
    days: int,
) -> HistoricalPullDispatch:
    provider_value = provider.value
    identity = _provider_identity(db, user_id=user_id, provider=provider_value)
    idempotency_key = f"circle:{circle_request_id}"

    existing_session = historical_sync_service.sessions.get_by_idempotency(
        db,
        user_id=user_id,
        provider=provider_value,
        source_installation_id=identity,
        idempotency_key=idempotency_key,
    )
    if existing_session is not None:
        recorded_days = int((existing_session.requested_to - existing_session.requested_from).total_seconds() // 86400)
        if recorded_days != days:
            raise HistoricalCloudSyncConflictError("Circle request ID was reused with a different historical window")
        requests = historical_cloud_sync_service.requests.list_for_session(db, existing_session.id)
        if not requests:
            raise HistoricalCloudSyncConflictError("Historical session has no provider request")
        request = requests[-1]
        if request.state == "pending" and request.attempt_count == 0:
            _enqueue(request)
        return HistoricalPullDispatch(request=request, replayed=True, coalesced=False)

    requested_to = datetime.now(timezone.utc)
    requested_from = requested_to - timedelta(days=days)
    active = _active_request(db, user_id=user_id, provider=provider_value)
    if active is not None:
        raise HistoricalCloudSyncConflictError("A different historical request is already active")

    session = historical_sync_service.create_or_resume(
        db,
        user_id,
        HistoricalSyncSessionCreate(
            provider=provider,
            source_installation_id=identity,
            request_id=str(circle_request_id),
            idempotency_key=idempotency_key,
            requested_from=requested_from,
            requested_to=requested_to,
        ),
    )
    try:
        request = historical_cloud_sync_service.create_request(
            db,
            user_id,
            HistoricalProviderRequestCreate(
                session_id=session.id,
                provider=provider_value,
                provider_user_id=identity,
                request_type=PULL_REQUEST_TYPE,
                idempotency_key=idempotency_key,
                correlation_mode=HistoricalProviderCorrelationMode.ACTIVE_REQUEST,
                provider_request_id=None,
                requested_from=requested_from,
                requested_to=requested_to,
                deadline_at=requested_to + timedelta(days=REQUEST_DEADLINE_DAYS),
            ),
        )
    except HistoricalCloudSyncConflictError:
        historical_sync_service.transition_session(
            db,
            session.id,
            HistoricalSyncSessionState.CANCELLED,
            error_code="provider_request_conflict",
        )
        raise

    _enqueue(request)
    return HistoricalPullDispatch(request=request, replayed=False, coalesced=False)


def _enqueue(request: HistoricalProviderRequest) -> None:
    run_id = historical_pull_run_id(request.id)
    celery_app.send_task(
        "app.integrations.celery.tasks.sync_vendor_data_task.sync_vendor_data",
        task_id=run_id,
        kwargs={
            "user_id": str(request.user_id),
            "start_date": request.requested_from.isoformat(),
            "end_date": request.requested_to.isoformat(),
            "providers": [request.provider],
            "is_historical": True,
            "run_id": run_id,
            "historical_request_id": str(request.id),
        },
    )
