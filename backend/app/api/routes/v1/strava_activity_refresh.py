"""Owner-scoped Strava activity refetch and durable receipt lookup."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, Response, status

from app.database import DbSession
from app.schemas.providers.strava.refresh import StravaActivityRefreshReceipt
from app.services import ApiKeyDep
from app.services.strava_activity_refresh_service import strava_activity_refresh_service

router = APIRouter()
_BASE = "/strava/users/{user_id}/workouts/{activity_id}/refresh"


@router.post(
    _BASE,
    status_code=status.HTTP_200_OK,
    responses={
        status.HTTP_202_ACCEPTED: {
            "model": StravaActivityRefreshReceipt,
            "description": "The same idempotency key is still running; retry or read its receipt.",
        },
        status.HTTP_409_CONFLICT: {
            "description": "Another refresh for this owner/activity holds a live lease.",
            "headers": {
                "Retry-After": {
                    "description": "Seconds until the active source-refresh lease expires.",
                    "schema": {"type": "string"},
                }
            },
        },
    },
)
def refresh_strava_activity(
    user_id: UUID,
    activity_id: str,
    response: Response,
    db: DbSession,
    _api_key: ApiKeyDep,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
) -> StravaActivityRefreshReceipt:
    """Fetch current Strava detail and streams for one exact activity.

    Completed receipts are replayed for the same idempotency key. A live attempt
    with that key returns 202 and its running receipt; a different key receives
    409 with Retry-After while the owner/activity lease is live. Neither path
    starts a second network call for the same owner/activity.
    """
    result = strava_activity_refresh_service.refresh(db, user_id, activity_id, idempotency_key)
    response.headers["Cache-Control"] = "private, no-store"
    if result.status == "running":
        response.status_code = status.HTTP_202_ACCEPTED
    return result


@router.get(f"{_BASE}/{{refresh_id}}")
def get_strava_activity_refresh_receipt(
    user_id: UUID,
    activity_id: str,
    refresh_id: str,
    response: Response,
    db: DbSession,
    _api_key: ApiKeyDep,
) -> StravaActivityRefreshReceipt:
    """Resolve an OW response timeout without starting another Strava fetch."""
    response.headers["Cache-Control"] = "private, no-store"
    return strava_activity_refresh_service.get_receipt(db, user_id, activity_id, refresh_id)


__all__ = ["router"]
