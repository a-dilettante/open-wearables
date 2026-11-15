"""Committed workout changes, ordered per owner rather than by recording time."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import BigInteger, ForeignKey, Index, text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import json_object


class WorkoutChangeClock(BaseDbModel):
    __tablename__ = "workout_change_clock"
    user_id: Mapped[UUID] = mapped_column(ForeignKey("user.id", ondelete="CASCADE"), primary_key=True)
    revision: Mapped[int] = mapped_column(BigInteger, default=0)


class WorkoutChange(BaseDbModel):
    __tablename__ = "workout_change"
    __table_args__ = (
        Index("ix_workout_change_delivery", "delivered_at", "next_attempt_at"),
        Index("ix_workout_change_record", "event_record_id"),
    )
    user_id: Mapped[UUID] = mapped_column(ForeignKey("user.id", ondelete="CASCADE"), primary_key=True)
    revision: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    event_record_id: Mapped[UUID]
    event_type: Mapped[str]
    payload: Mapped[json_object]
    delivered_at: Mapped[datetime | None]
    attempts: Mapped[int] = mapped_column(default=0, server_default="0")
    next_attempt_at: Mapped[datetime] = mapped_column(server_default=text("CURRENT_TIMESTAMP"))
