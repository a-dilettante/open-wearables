"""Database operations for the leased workout-detail revision outbox."""

from datetime import datetime
from uuid import UUID

from sqlalchemy import or_, update

from app.database import DbSession
from app.models import WorkoutDetailRevisionOutbox


class WorkoutDetailRevisionOutboxRepository:
    def get_by_id(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        for_update: bool = False,
    ) -> WorkoutDetailRevisionOutbox | None:
        query = db_session.query(WorkoutDetailRevisionOutbox).filter(WorkoutDetailRevisionOutbox.id == delivery_id)
        if for_update:
            query = query.with_for_update()
        # A relay session may already have this row in its identity map from an
        # expired claim. Row locking does not refresh an identity-mapped object;
        # force the database state so diagnostics can never inspect stale lease
        # state or an earlier attempt number.
        return query.populate_existing().one_or_none()

    def claim_available(
        self,
        db_session: DbSession,
        *,
        now: datetime,
        limit: int,
    ) -> list[WorkoutDetailRevisionOutbox]:
        """Lock due pending rows and expired leases without blocking peers."""
        return (
            db_session.query(WorkoutDetailRevisionOutbox)
            .filter(
                WorkoutDetailRevisionOutbox.available_at <= now,
                or_(
                    WorkoutDetailRevisionOutbox.state == "pending",
                    (
                        (WorkoutDetailRevisionOutbox.state == "delivering")
                        & (WorkoutDetailRevisionOutbox.lease_expires_at <= now)
                    ),
                ),
            )
            .order_by(
                WorkoutDetailRevisionOutbox.available_at.asc(),
                WorkoutDetailRevisionOutbox.created_at.asc(),
                WorkoutDetailRevisionOutbox.id.asc(),
            )
            # FOR UPDATE serializes database rows but does not overwrite an
            # instance cached by this Session from an earlier lease. Claiming
            # from that stale object could reuse an attempt token.
            .populate_existing()
            .with_for_update(skip_locked=True)
            .limit(limit)
            .all()
        )

    def complete_claim(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        expected_attempt: int,
        delivered_at: datetime,
    ) -> bool:
        """Monotonically record verified custody from any delivery attempt.

        The payload and Svix event id are immutable. A success ACK that arrives
        after its lease expired is still authoritative, even if a newer worker
        already moved the row back to pending or dead letter. Failure is attempt
        fenced; proven custody deliberately dominates it.
        """
        result = db_session.execute(
            update(WorkoutDetailRevisionOutbox)
            .where(
                WorkoutDetailRevisionOutbox.id == delivery_id,
                WorkoutDetailRevisionOutbox.state != "delivered",
                WorkoutDetailRevisionOutbox.attempts >= expected_attempt,
            )
            .values(
                state="delivered",
                delivered_at=delivered_at,
                lease_expires_at=None,
                error_code=None,
            )
            .returning(WorkoutDetailRevisionOutbox.id)
            .execution_options(synchronize_session=False)
        )
        return result.scalar_one_or_none() is not None

    def fail_claim(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        expected_attempt: int,
        state: str,
        error_code: str,
        available_at: datetime | None,
    ) -> bool:
        """Atomically fail only the exact delivering claim attempt."""
        values: dict[str, object] = {
            "state": state,
            "error_code": error_code,
            "lease_expires_at": None,
        }
        if available_at is not None:
            values["available_at"] = available_at
        result = db_session.execute(
            update(WorkoutDetailRevisionOutbox)
            .where(
                WorkoutDetailRevisionOutbox.id == delivery_id,
                WorkoutDetailRevisionOutbox.state == "delivering",
                WorkoutDetailRevisionOutbox.attempts == expected_attempt,
            )
            .values(**values)
            .returning(WorkoutDetailRevisionOutbox.id)
            .execution_options(synchronize_session=False)
        )
        return result.scalar_one_or_none() is not None


__all__ = ["WorkoutDetailRevisionOutboxRepository"]
