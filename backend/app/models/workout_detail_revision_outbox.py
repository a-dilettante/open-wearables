from datetime import datetime
from uuid import UUID

from sqlalchemy import Index, text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import (
    PrimaryKey,
    json_object,
    str_32,
)
from app.mappings_fork import (
    FKEventRecordRefSetNull,
    FKWorkoutDetailGenerationSetNull,
)


class WorkoutDetailRevisionOutbox(BaseDbModel):
    """Transactional outbox for workout-detail revision events.

    The row is written in the same transaction that publishes the generation, so
    a published generation and its notification either both commit or neither
    does. A separate relay marks ``delivered_at`` after the consumer acknowledges,
    which makes delivery at-least-once and lets the consumer deduplicate on
    (event_record_id, generation_id).

    This is deliberately not the existing Svix path: outgoing webhooks are
    dispatched with ``emit_webhook_event.delay(...)`` after the commit, so a lost
    enqueue silently drops the event. Svix remains a fine transport for the relay
    to call - it just cannot be the durability boundary.

    ``payload`` carries identifiers, generation numbers and content hashes only.
    Route points, coordinates and samples never enter it.

    Both foreign keys are nullable with ON DELETE SET NULL. A deletion event has
    to survive the cascade it is reporting: cascading would let the row that
    announces "this workout was removed" be destroyed by that very removal, and
    the consumer would never learn to purge its projection. Deletion events are
    therefore written with null keys and resolved from ``payload``; publication
    events keep both keys populated.
    """

    __tablename__ = "workout_detail_revision_outbox"
    __table_args__ = (
        # The relay's only hot query: oldest undelivered rows first.
        Index(
            "ix_workout_detail_revision_outbox_undelivered",
            "created_at",
            postgresql_where=text("delivered_at IS NULL"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    event_record_id: Mapped[FKEventRecordRefSetNull]
    generation_id: Mapped[FKWorkoutDetailGenerationSetNull]

    # published | deleted
    event_type: Mapped[str_32]
    payload: Mapped[json_object]

    delivered_at: Mapped[datetime | None]
    attempts: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    next_attempt_at: Mapped[datetime] = mapped_column(server_default=text("CURRENT_TIMESTAMP"))
