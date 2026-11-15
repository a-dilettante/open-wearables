"""Replayable workout changes; all provider transports share this feed."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query

from app.database import DbSession
from app.schemas.workout_changes import WorkoutChangePage
from app.services import ApiKeyDep
from app.services.workout_changes import list_workout_changes

router = APIRouter()


@router.get("/users/{user_id}/workout-changes")
def workout_changes(
    user_id: UUID,
    db: DbSession,
    _api_key: ApiKeyDep,
    cursor: str | None = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> WorkoutChangePage:
    return list_workout_changes(db, user_id, cursor, limit)
