"""Identifiers and summary transport for durable OW workout discovery."""

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field


class WorkoutChangeRead(BaseModel):
    revision: int
    event_record_id: UUID
    event_type: Literal["workout.created", "workout.updated", "workout.deleted"]
    published_at: datetime
    payload: dict[str, Any]


class WorkoutChangePage(BaseModel):
    items: list[WorkoutChangeRead] = Field(default_factory=list)
    next_cursor: str
    has_more: bool
