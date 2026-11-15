"""Owner-bound cursors for changes, including old workouts corrected today."""

import base64
import binascii
from uuid import UUID

from fastapi import HTTPException
from sqlalchemy.orm import Session

from app.repositories.workout_change_repository import workout_change_repository
from app.schemas.workout_changes import WorkoutChangePage, WorkoutChangeRead


def encode_cursor(user_id: UUID, revision: int) -> str:
    return base64.urlsafe_b64encode(f"v1:{user_id}:{revision}".encode()).decode()


def decode_cursor(user_id: UUID, cursor: str | None) -> int:
    if cursor is None:
        return 0
    try:
        version, owner, value = base64.b64decode(cursor, altchars=b"-_", validate=True).decode().split(":")
        revision = int(value)
        if version != "v1" or UUID(owner) != user_id or revision < 0 or revision > 2**63 - 1:
            raise ValueError("invalid cursor")
        return revision
    except (ValueError, UnicodeError, binascii.Error):
        raise HTTPException(422, "Invalid workout change cursor") from None


def list_workout_changes(db: Session, user_id: UUID, cursor: str | None, limit: int) -> WorkoutChangePage:
    after = decode_cursor(user_id, cursor)
    rows = workout_change_repository.page(db, user_id, after, limit + 1)
    selected = rows[:limit]
    return WorkoutChangePage(
        items=[
            WorkoutChangeRead(
                revision=row.revision,
                event_record_id=row.event_record_id,
                event_type=row.event_type,
                published_at=row.created_at,
                payload=row.payload,
            )
            for row in selected
        ],
        next_cursor=encode_cursor(user_id, selected[-1].revision if selected else after),
        has_more=len(rows) > limit,
    )
