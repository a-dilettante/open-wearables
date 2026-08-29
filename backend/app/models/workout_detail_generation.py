from datetime import datetime
from uuid import UUID

from sqlalchemy import Index, UniqueConstraint, text
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import FKEventRecordRef, PrimaryKey, str_64


class WorkoutDetailGeneration(BaseDbModel):
    """One immutable workout-detail generation owned by a workout event record.

    Every enrichment stages a new generation; publication is a single atomic
    flip of ``is_published``. Readers therefore never observe half a route or a
    partially uploaded stream: an unpublished generation is invisible to the
    read path, and the previous published generation stays authoritative until
    the flip commits.

    ``generation_number`` is server-assigned and monotonic per workout, so a
    client revision counter (which resets on reinstall) never orders anything.
    ``source_sync_version`` records the HealthKit sync version when the source
    supplied a trustworthy one; it orders corrections only within a single sync
    identifier and is never compared across identities.
    """

    __tablename__ = "workout_detail_generation"
    __table_args__ = (
        UniqueConstraint(
            "event_record_id",
            "generation_number",
            name="uq_workout_detail_generation_number",
        ),
        # Exactly one published generation per workout. Publishing is then a
        # single UPDATE pair inside one transaction: the database rejects any
        # interleaving that would expose two published generations at once.
        Index(
            "uq_workout_detail_generation_published",
            "event_record_id",
            unique=True,
            postgresql_where=text("is_published"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    event_record_id: Mapped[FKEventRecordRef]

    generation_number: Mapped[int]
    root_content_hash: Mapped[str_64]
    schema_version: Mapped[int]
    source_sync_version: Mapped[int | None]

    is_published: Mapped[bool]
    published_at: Mapped[datetime | None]
