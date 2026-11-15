"""Committed workout changes, ordered per owner rather than by recording time.

Circle fork. Rows are written only by the ``workout_change_feed`` migration's triggers on
``event_record``, ``workout_details``, ``workout_source_identity`` and ``data_source``, inside the
transaction that changed the workout; ``create_all`` creates the tables but not the triggers.
"""

from datetime import datetime
from uuid import UUID

from sqlalchemy import Index, func, text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import FKUser, json_object
from app.mappings_fork import big_int


class WorkoutChangeClock(BaseDbModel):
    __tablename__ = "workout_change_clock"
    user_id: Mapped[FKUser] = mapped_column(primary_key=True)
    revision: Mapped[big_int] = mapped_column(default=0, server_default=text("0"))


class WorkoutChange(BaseDbModel):
    __tablename__ = "workout_change"
    __table_args__ = (
        Index("ix_workout_change_delivery", "delivered_at", "next_attempt_at"),
        Index("ix_workout_change_record", "event_record_id"),
    )
    user_id: Mapped[FKUser] = mapped_column(primary_key=True)
    revision: Mapped[big_int] = mapped_column(primary_key=True)
    event_record_id: Mapped[UUID]
    event_type: Mapped[str]
    payload: Mapped[json_object]
    delivered_at: Mapped[datetime | None]
    attempts: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    next_attempt_at: Mapped[datetime] = mapped_column(server_default=func.now())
