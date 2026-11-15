"""Private owner-only Garmin Personal connection, archive and progress."""

from datetime import date
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, Response

from app.database import DbSession
from app.schemas.providers.garmin.personal import (
    PersonalCoverage,
    PersonalRecordRead,
    PersonalRecordsRead,
    PersonalStatus,
    PersonalSyncQueued,
    PersonalSyncRequest,
)
from app.services import ApiKeyDep
from app.services.providers.garmin.personal_service import personal_service

router = APIRouter()
_BASE = "/users/{user_id}/garmin/personal"


def private_response(response: Response) -> None:
    response.headers["Cache-Control"] = "private, no-store"


@router.get(f"{_BASE}/status")
def get_status(user_id: UUID, response: Response, db: DbSession, _api_key: ApiKeyDep) -> PersonalStatus:
    private_response(response)
    return personal_service.status(db, user_id)


@router.post(f"{_BASE}/connect")
def connect(user_id: UUID, response: Response, db: DbSession, _api_key: ApiKeyDep) -> PersonalStatus:
    private_response(response)
    return personal_service.connect(db, user_id)


@router.post(f"{_BASE}/sync", status_code=202)
def sync(
    user_id: UUID, payload: PersonalSyncRequest, response: Response, db: DbSession, _api_key: ApiKeyDep
) -> PersonalSyncQueued:
    private_response(response)
    if payload.retry_endpoints is not None:
        return personal_service.retry_failed(db, user_id, payload.historical, payload.retry_endpoints)
    return personal_service.enqueue(db, user_id, payload.historical)


@router.get(f"{_BASE}/coverage")
def coverage(user_id: UUID, response: Response, db: DbSession, _api_key: ApiKeyDep) -> PersonalCoverage:
    private_response(response)
    return personal_service.coverage(db, user_id)


@router.get(f"{_BASE}/records")
def records(
    user_id: UUID,
    response: Response,
    db: DbSession,
    _api_key: ApiKeyDep,
    endpoint: str | None = None,
    domain: str | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> PersonalRecordsRead:
    private_response(response)
    return personal_service.records(db, user_id, endpoint, domain, start_date, end_date, limit, offset)


@router.get(f"{_BASE}/records/{{record_id}}")
def record(
    user_id: UUID, record_id: UUID, response: Response, db: DbSession, _api_key: ApiKeyDep
) -> PersonalRecordRead:
    private_response(response)
    return personal_service.record(db, user_id, record_id)
