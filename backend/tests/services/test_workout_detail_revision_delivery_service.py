"""State-machine tests for the leased workout-detail revision outbox."""

from collections.abc import Generator
from datetime import datetime, timedelta, timezone
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import delete
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecord, User, WorkoutDetailGeneration, WorkoutDetailRevisionOutbox
from app.repositories.workout_detail_revision_outbox_repository import WorkoutDetailRevisionOutboxRepository
from app.schemas.enums import ProviderName
from app.services.workout_detail_revision_delivery_service import (
    WorkoutDetailRevisionDeliveryStaleClaimError,
    WorkoutDetailRevisionDeliveryTransitionError,
    workout_detail_revision_delivery_service,
)
from tests.factories import WorkoutDetailRevisionOutboxFactory


def _outbox(**kwargs: object) -> WorkoutDetailRevisionOutbox:
    return cast(WorkoutDetailRevisionOutbox, WorkoutDetailRevisionOutboxFactory(**kwargs))


@pytest.fixture
def committed_delivery(session_factory: Any) -> Generator[UUID, None, None]:
    """A real committed outbox row visible to independent DB sessions."""
    user_id = uuid4()
    source_id = uuid4()
    event_record_id = uuid4()
    generation_id = uuid4()
    delivery_id = uuid4()
    start = datetime(2026, 8, 29, 10, tzinfo=timezone.utc)

    with session_factory() as setup:
        setup.add(User(id=user_id, email=f"delivery-{user_id}@example.test"))
        setup.flush()
        setup.add(
            DataSource(
                id=source_id,
                user_id=user_id,
                provider=ProviderName.APPLE,
                user_connection_id=None,
                device_model=None,
                software_version=None,
                source=None,
                device_type=None,
                original_source_name=None,
            )
        )
        setup.flush()
        setup.add(
            EventRecord(
                id=event_record_id,
                external_id=str(uuid4()),
                data_source_id=source_id,
                category="workout",
                type="running",
                source_name="test",
                duration_seconds=60,
                start_datetime=start,
                end_datetime=start + timedelta(minutes=1),
                zone_offset="+00:00",
            )
        )
        setup.flush()
        setup.add(
            WorkoutDetailGeneration(
                id=generation_id,
                event_record_id=event_record_id,
                generation_number=1,
                root_content_hash="a" * 64,
                schema_version=1,
                source_sync_version=None,
                is_published=True,
                published_at=start,
            )
        )
        setup.flush()
        setup.add(
            WorkoutDetailRevisionOutbox(
                id=delivery_id,
                event_record_id=event_record_id,
                generation_id=generation_id,
                event_type="published",
                payload={
                    "event_record_id": str(event_record_id),
                    "generation_id": str(generation_id),
                    "generation_number": 1,
                    "root_content_hash": "a" * 64,
                    "schema_version": 1,
                },
                state="pending",
                available_at=start,
                lease_expires_at=None,
                delivered_at=None,
                attempts=0,
                error_code=None,
            )
        )
        setup.commit()

    yield delivery_id

    with session_factory() as teardown:
        teardown.execute(delete(WorkoutDetailRevisionOutbox).where(WorkoutDetailRevisionOutbox.id == delivery_id))
        teardown.execute(delete(User).where(User.id == user_id))
        teardown.commit()


def test_claim_leases_due_rows_and_increments_attempts(db: Session) -> None:
    now = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    row = _outbox(available_at=now - timedelta(seconds=1))
    db.flush()

    claimed = workout_detail_revision_delivery_service.claim(
        db,
        now=now,
        lease_seconds=60,
    )

    assert [delivery.id for delivery in claimed] == [row.id]
    assert claimed[0].expected_attempt == 1
    assert claimed[0].lease_expires_at == now + timedelta(seconds=60)
    assert row.state == "delivering"
    assert row.attempts == 1
    assert row.lease_expires_at == now + timedelta(seconds=60)
    assert row.delivered_at is None


def test_expired_lease_is_reclaimed_but_live_lease_is_not(db: Session) -> None:
    now = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    expired = _outbox(
        state="delivering",
        attempts=1,
        available_at=now - timedelta(minutes=5),
        lease_expires_at=now - timedelta(seconds=1),
    )
    live = _outbox(
        state="delivering",
        attempts=1,
        available_at=now - timedelta(minutes=5),
        lease_expires_at=now + timedelta(seconds=1),
    )
    db.flush()

    claimed = workout_detail_revision_delivery_service.claim(db, now=now)

    assert [delivery.id for delivery in claimed] == [expired.id]
    assert expired.attempts == 2
    assert live.attempts == 1


def test_complete_marks_delivered_only_from_a_live_claim_and_is_idempotent(db: Session) -> None:
    now = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    row = _outbox(available_at=now)
    db.flush()
    claim = workout_detail_revision_delivery_service.claim(db, now=now)[0]

    delivered = workout_detail_revision_delivery_service.complete(
        db,
        row.id,
        expected_attempt=claim.expected_attempt,
        now=now + timedelta(seconds=2),
    )

    assert delivered.state == "delivered"
    assert delivered.delivered_at == now + timedelta(seconds=2)
    assert delivered.lease_expires_at is None
    assert delivered.error_code is None
    assert (
        workout_detail_revision_delivery_service.complete(
            db,
            row.id,
            expected_attempt=claim.expected_attempt,
        ).state
        == "delivered"
    )


def test_complete_refuses_an_unclaimed_row(db: Session) -> None:
    row = _outbox()
    db.flush()

    with pytest.raises(WorkoutDetailRevisionDeliveryTransitionError):
        workout_detail_revision_delivery_service.complete(db, row.id, expected_attempt=0)


def test_retryable_failure_releases_the_lease_with_a_delay(db: Session) -> None:
    now = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    row = _outbox(available_at=now)
    db.flush()
    claim = workout_detail_revision_delivery_service.claim(db, now=now)[0]

    failed = workout_detail_revision_delivery_service.fail(
        db,
        row.id,
        error_code="svix_unavailable",
        retryable=True,
        expected_attempt=claim.expected_attempt,
        retry_delay_seconds=30,
        now=now,
    )

    assert failed.state == "pending"
    assert failed.available_at == now + timedelta(seconds=30)
    assert failed.lease_expires_at is None
    assert failed.delivered_at is None
    assert failed.error_code == "svix_unavailable"


def test_nonretryable_or_exhausted_failure_is_dead_lettered(db: Session) -> None:
    now = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    rejected = _outbox(available_at=now)
    exhausted = _outbox(available_at=now)
    db.flush()
    claims = workout_detail_revision_delivery_service.claim(db, now=now)
    claims_by_id = {claim.id: claim for claim in claims}

    assert (
        workout_detail_revision_delivery_service.fail(
            db,
            rejected.id,
            error_code="svix_rejected",
            retryable=False,
            expected_attempt=claims_by_id[rejected.id].expected_attempt,
            now=now,
        ).state
        == "dead_letter"
    )
    assert (
        workout_detail_revision_delivery_service.fail(
            db,
            exhausted.id,
            error_code="svix_unavailable",
            retryable=True,
            expected_attempt=claims_by_id[exhausted.id].expected_attempt,
            max_attempts=1,
            now=now,
        ).state
        == "dead_letter"
    )


def test_build_envelope_exposes_only_stable_revision_authority(db: Session) -> None:
    row = _outbox()
    db.flush()
    claim = workout_detail_revision_delivery_service.claim(db)[0]

    payload = workout_detail_revision_delivery_service.build_envelope(claim).model_dump(mode="json")

    assert payload["data"]["event_id"] == str(row.id)
    assert payload["data"]["event_record_id"] == row.payload["event_record_id"]
    assert payload["data"]["generation_id"] == row.payload["generation_id"]
    serialized = str(payload)
    assert "user_id" not in serialized
    assert "provider" not in serialized
    assert "samples" not in serialized
    assert "coordinates" not in serialized

    with pytest.raises(TypeError):
        cast(dict[str, object], claim.payload)["event_record_id"] = "mutated"


def test_build_deleted_envelope_nulls_generation_identity(db: Session) -> None:
    event_record_id = uuid4()
    row = WorkoutDetailRevisionOutbox(
        id=uuid4(),
        event_record_id=None,
        generation_id=None,
        event_type="deleted",
        payload={
            "event_record_id": str(event_record_id),
            "generation_number": 4,
            "schema_version": 1,
        },
        state="pending",
        available_at=datetime(2026, 8, 29, 12, tzinfo=timezone.utc),
        lease_expires_at=None,
        delivered_at=None,
        attempts=0,
        error_code=None,
    )
    db.add(row)
    db.flush()
    claim = workout_detail_revision_delivery_service.claim(db)[0]

    data = workout_detail_revision_delivery_service.build_envelope(claim).model_dump(mode="json")["data"]

    assert data["event_type"] == "deleted"
    assert data["event_record_id"] == str(event_record_id)
    assert data["generation_number"] == 4
    assert data["generation_id"] is None
    assert data["root_content_hash"] is None


def test_expired_worker_cannot_fail_a_reclaimed_lease(db: Session) -> None:
    first_claimed_at = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    row = _outbox(available_at=first_claimed_at)
    db.flush()
    first_claim = workout_detail_revision_delivery_service.claim(
        db,
        now=first_claimed_at,
        lease_seconds=30,
    )[0]
    expired_attempt = first_claim.expected_attempt

    reclaimed_at = first_claimed_at + timedelta(seconds=31)
    current_claim = workout_detail_revision_delivery_service.claim(db, now=reclaimed_at)[0]
    current_attempt = current_claim.expected_attempt
    current_lease = row.lease_expires_at

    with pytest.raises(WorkoutDetailRevisionDeliveryStaleClaimError):
        workout_detail_revision_delivery_service.fail(
            db,
            row.id,
            error_code="stale_worker_failure",
            retryable=True,
            expected_attempt=expired_attempt,
            now=reclaimed_at,
        )

    db.refresh(row)
    assert row.state == "delivering"
    assert row.attempts == current_attempt == expired_attempt + 1
    assert row.lease_expires_at == current_lease
    assert row.error_code is None
    assert (
        workout_detail_revision_delivery_service.complete(
            db,
            row.id,
            expected_attempt=current_attempt,
            now=reclaimed_at + timedelta(seconds=1),
        ).state
        == "delivered"
    )


def test_expired_success_ack_completes_a_reclaimed_lease(db: Session) -> None:
    first_claimed_at = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    row = _outbox(available_at=first_claimed_at)
    db.flush()
    first_claim = workout_detail_revision_delivery_service.claim(
        db,
        now=first_claimed_at,
        lease_seconds=30,
    )[0]
    expired_attempt = first_claim.expected_attempt

    reclaimed_at = first_claimed_at + timedelta(seconds=31)
    current_claim = workout_detail_revision_delivery_service.claim(db, now=reclaimed_at)[0]
    current_attempt = current_claim.expected_attempt
    current_lease = row.lease_expires_at

    delivered = workout_detail_revision_delivery_service.complete(
        db,
        row.id,
        expected_attempt=expired_attempt,
        now=reclaimed_at,
    )

    assert delivered.state == "delivered"
    assert row.attempts == current_attempt == expired_attempt + 1
    assert delivered.lease_expires_at is None
    assert delivered.delivered_at == reclaimed_at
    assert (
        workout_detail_revision_delivery_service.fail(
            db,
            row.id,
            error_code="superseded_failure",
            retryable=True,
            expected_attempt=current_attempt,
            now=reclaimed_at + timedelta(seconds=1),
        ).state
        == "delivered"
    )
    assert current_lease == current_claim.lease_expires_at


def test_two_sessions_fence_stale_failure_after_reclaim(
    session_factory: Any,
    committed_delivery: UUID,
) -> None:
    """A cached attempt-one object cannot fail attempt two in PostgreSQL."""
    repository = WorkoutDetailRevisionOutboxRepository()
    first_at = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    reclaimed_at = first_at + timedelta(seconds=31)

    with session_factory() as stale_session, session_factory() as current_session:
        stale_claim = workout_detail_revision_delivery_service.claim(
            stale_session,
            now=first_at,
            lease_seconds=30,
        )[0]
        cached = repository.get_by_id(stale_session, committed_delivery)
        assert cached is not None
        assert cached.attempts == stale_claim.expected_attempt == 1

        current_claim = workout_detail_revision_delivery_service.claim(
            current_session,
            now=reclaimed_at,
            lease_seconds=60,
        )[0]
        assert current_claim.expected_attempt == 2

        with pytest.raises(WorkoutDetailRevisionDeliveryStaleClaimError):
            workout_detail_revision_delivery_service.fail(
                stale_session,
                committed_delivery,
                error_code="stale_worker_failure",
                retryable=True,
                expected_attempt=stale_claim.expected_attempt,
                now=reclaimed_at,
            )

        # Diagnostic loading is forced fresh too; the stale identity-map object
        # now reflects the winner rather than masking it.
        assert cached.attempts == current_claim.expected_attempt
        assert cached.state == "delivering"
        assert cached.lease_expires_at == current_claim.lease_expires_at
        assert cached.delivered_at is None
        assert cached.error_code is None

    with session_factory() as probe:
        persisted = probe.get(WorkoutDetailRevisionOutbox, committed_delivery)
        assert persisted is not None
        assert persisted.state == "delivering"
        assert persisted.attempts == 2
        assert persisted.lease_expires_at == current_claim.lease_expires_at
        assert persisted.delivered_at is None
        assert persisted.error_code is None


@pytest.mark.parametrize(
    ("retryable", "settled_state"),
    [(True, "pending"), (False, "dead_letter")],
)
def test_two_sessions_delayed_success_ack_dominates_newer_failure(
    session_factory: Any,
    committed_delivery: UUID,
    retryable: bool,
    settled_state: str,
) -> None:
    """Verified immutable-event custody wins over pending and dead letter."""
    first_at = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    reclaimed_at = first_at + timedelta(seconds=31)
    acknowledged_at = reclaimed_at + timedelta(seconds=1)

    with session_factory() as stale_session:
        stale_claim = workout_detail_revision_delivery_service.claim(
            stale_session,
            now=first_at,
            lease_seconds=30,
        )[0]

        with session_factory() as current_session:
            current_claim = workout_detail_revision_delivery_service.claim(
                current_session,
                now=reclaimed_at,
                lease_seconds=60,
            )[0]
            failed = workout_detail_revision_delivery_service.fail(
                current_session,
                committed_delivery,
                error_code="newer_worker_failure",
                retryable=retryable,
                expected_attempt=current_claim.expected_attempt,
                retry_delay_seconds=30,
                now=reclaimed_at,
            )
            assert failed.state == settled_state

        delivered = workout_detail_revision_delivery_service.complete(
            stale_session,
            committed_delivery,
            expected_attempt=stale_claim.expected_attempt,
            now=acknowledged_at,
        )

        assert stale_claim.expected_attempt == 1
        assert current_claim.expected_attempt == 2
        assert delivered.state == "delivered"
        assert delivered.attempts == 2
        assert delivered.delivered_at == acknowledged_at
        assert delivered.lease_expires_at is None
        assert delivered.error_code is None

    with session_factory() as probe:
        persisted = probe.get(WorkoutDetailRevisionOutbox, committed_delivery)
        assert persisted is not None
        assert persisted.state == "delivered"
        assert persisted.attempts == 2
        assert persisted.delivered_at == acknowledged_at
        assert persisted.lease_expires_at is None
        assert persisted.error_code is None


def test_two_sessions_reclaim_refreshes_cached_attempt_before_increment(
    session_factory: Any,
    committed_delivery: UUID,
) -> None:
    """A stale identity map cannot reuse an old attempt number on claim."""
    repository = WorkoutDetailRevisionOutboxRepository()
    first_at = datetime(2026, 8, 29, 12, tzinfo=timezone.utc)
    reclaimed_at = first_at + timedelta(seconds=31)
    due_again_at = reclaimed_at + timedelta(seconds=6)

    with session_factory() as stale_session:
        first_claim = workout_detail_revision_delivery_service.claim(
            stale_session,
            now=first_at,
            lease_seconds=30,
        )[0]
        cached = repository.get_by_id(stale_session, committed_delivery)
        assert cached is not None
        assert cached.attempts == first_claim.expected_attempt == 1

        with session_factory() as current_session:
            current_claim = workout_detail_revision_delivery_service.claim(
                current_session,
                now=reclaimed_at,
                lease_seconds=30,
            )[0]
            workout_detail_revision_delivery_service.fail(
                current_session,
                committed_delivery,
                error_code="temporary_failure",
                retryable=True,
                expected_attempt=current_claim.expected_attempt,
                retry_delay_seconds=5,
                now=reclaimed_at,
            )

        next_claim = workout_detail_revision_delivery_service.claim(
            stale_session,
            now=due_again_at,
            lease_seconds=30,
        )[0]

        assert current_claim.expected_attempt == 2
        assert next_claim.expected_attempt == 3
        assert cached.attempts == 3
        assert cached.state == "delivering"
