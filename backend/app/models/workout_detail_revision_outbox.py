from datetime import datetime
from uuid import UUID

from sqlalchemy import CheckConstraint, DateTime, Index, String, func, text
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import (
    FKEventRecordRefSetNull,
    FKWorkoutDetailGenerationSetNull,
    PrimaryKey,
    json_object,
    str_32,
)


class WorkoutDetailRevisionOutbox(BaseDbModel):
    """Transactional outbox for workout-detail revision events.

    The row is written in the same transaction that publishes the generation, so
    a published generation and its notification either both commit or neither
    does. A leased relay marks ``delivered_at`` only after Svix accepts durable
    custody. A crash before that mark can submit the row again, so the outbox UUID
    is also the Svix event id and the consumer's idempotency key.

    This does not use the ordinary post-commit Celery enqueue as its durability
    boundary: Celery only wakes the relay, while PostgreSQL retains pending work.
    The relay still publishes through the existing Svix transport so endpoint
    signatures, subscriptions and downstream retry behavior stay unchanged.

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
        CheckConstraint(
            "state IN ('pending', 'delivering', 'delivered', 'dead_letter')",
            name="ck_workout_detail_revision_outbox_state",
        ),
        CheckConstraint(
            "event_type IN ('published', 'deleted')",
            name="ck_workout_detail_revision_outbox_event_type",
        ),
        # The relay's only hot query: due pending work and expired leases.
        Index(
            "ix_workout_detail_revision_outbox_delivery",
            "state",
            "available_at",
            postgresql_where=text("state IN ('pending', 'delivering')"),
        ),
        # PostgreSQL does not index foreign keys automatically. These retained
        # outbox rows would otherwise be fully scanned whenever an event or
        # generation applies its ON DELETE SET NULL action.
        Index(
            "ix_workout_detail_revision_outbox_event_record_id",
            "event_record_id",
            postgresql_where=text("event_record_id IS NOT NULL"),
        ),
        Index(
            "ix_workout_detail_revision_outbox_generation_id",
            "generation_id",
            postgresql_where=text("generation_id IS NOT NULL"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    event_record_id: Mapped[FKEventRecordRefSetNull]
    generation_id: Mapped[FKWorkoutDetailGenerationSetNull]

    # published | deleted. Provider/account revocation remains the existing
    # connection.revoked authority rather than a record-level detail event.
    event_type: Mapped[str_32]
    payload: Mapped[json_object]

    state: Mapped[str] = mapped_column(String(32), default="pending", server_default=text("'pending'"))
    available_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    delivered_at: Mapped[datetime | None]
    attempts: Mapped[int] = mapped_column(default=0, server_default=text("0"))
    error_code: Mapped[str | None] = mapped_column(String(64))
