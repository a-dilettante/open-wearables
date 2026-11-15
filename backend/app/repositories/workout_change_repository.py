"""Bounded change-feed reads. Owner clock locks serialize commit order."""

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.workout_change import WorkoutChange


class WorkoutChangeRepository:
    def page(self, db: Session, user_id: UUID, after: int, limit: int) -> list[WorkoutChange]:
        return list(
            db.scalars(
                select(WorkoutChange)
                .where(
                    WorkoutChange.user_id == user_id,
                    WorkoutChange.revision > after,
                )
                .order_by(WorkoutChange.revision)
                .limit(limit)
            )
        )


workout_change_repository = WorkoutChangeRepository()
