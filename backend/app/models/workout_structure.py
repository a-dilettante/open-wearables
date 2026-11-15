from datetime import datetime
from uuid import UUID

from sqlalchemy import UniqueConstraint
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import (
    PrimaryKey,
    json_object,
    str_32,
    str_50,
    str_64,
    str_100,
)
from app.mappings_fork import (
    FKWorkoutDetailGeneration,
    big_int,
)


class WorkoutEventEntry(BaseDbModel):
    """One ``HKWorkoutEvent`` of a published generation, in recorder order.

    ``event_type`` keeps the exact native type - pause, resume, automatic_pause,
    automatic_resume, lap, segment or marker. Laps and segments are not
    interchangeable: laps normally do not overlap while segments may, and legacy
    lap events can be zero-duration markers, which is why ``end_timestamp`` and
    ``end_elapsed_us`` stay nullable instead of being back-filled.

    ``content_id`` is the stable native identifier when the source exposes one,
    otherwise a deterministic content id, so a replayed export converges instead
    of duplicating events.
    """

    __tablename__ = "workout_event_entry"
    __table_args__ = (
        UniqueConstraint(
            "generation_id",
            "event_index",
            name="uq_workout_event_entry_generation_index",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    generation_id: Mapped[FKWorkoutDetailGeneration]

    event_index: Mapped[int]
    event_type: Mapped[str_32]

    start_timestamp: Mapped[datetime]
    end_timestamp: Mapped[datetime | None]
    start_elapsed_us: Mapped[big_int]
    end_elapsed_us: Mapped[big_int | None]

    source_metadata: Mapped[json_object | None]
    content_id: Mapped[str_64]


class WorkoutActivityEntry(BaseDbModel):
    """One ``HKWorkoutActivity`` of a published generation, in recorder order.

    Workout activities (iOS 16+) partition a workout into multisport legs,
    transitions and explicitly recorded interval activities. They are not laps
    or segments and are stored separately so a default whole-workout activity
    is never displayed as though the recorder created an interval session.
    """

    __tablename__ = "workout_activity_entry"
    __table_args__ = (
        UniqueConstraint(
            "generation_id",
            "position",
            name="uq_workout_activity_entry_generation_position",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    generation_id: Mapped[FKWorkoutDetailGeneration]

    position: Mapped[int]
    activity_uuid: Mapped[str_100 | None]
    activity_type: Mapped[str_50]

    start_timestamp: Mapped[datetime]
    end_timestamp: Mapped[datetime | None]
    start_elapsed_us: Mapped[big_int]
    end_elapsed_us: Mapped[big_int | None]

    statistics: Mapped[json_object | None]
    configuration: Mapped[json_object | None]

    content_hash: Mapped[str_64]
