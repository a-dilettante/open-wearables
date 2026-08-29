"""Durability and state-machine tests for historical synchronization."""

from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError
from sqlalchemy.orm import Session

from app.integrations.celery.tasks import historical_sync_task
from app.integrations.celery.tasks.historical_sync_task import _persist_claimed_batch
from app.models import DataPointSeries, HistoricalSyncOutbox
from app.schemas.enums import ProviderName
from app.schemas.historical_sync import (
    APPLE_COACHING_V1_TYPE_MANIFEST,
    HistoricalSyncBatchCreate,
    HistoricalSyncCheckpointCreate,
    HistoricalSyncDiscoveryUpdate,
    HistoricalSyncMaterializationEnvelope,
    HistoricalSyncSessionCreate,
    HistoricalSyncSessionOutcome,
    HistoricalSyncSessionState,
    HistoricalSyncTypeOutcome,
    HistoricalSyncTypeOutcomesUpdate,
)
from app.services.historical_sync_service import (
    HistoricalSyncConflictError,
    HistoricalSyncTransitionError,
    historical_sync_batch_payload_checksum,
    historical_sync_service,
)
from tests.factories import UserFactory

START = datetime(2026, 5, 12, tzinfo=timezone.utc)
END = datetime(2026, 8, 10, tzinfo=timezone.utc)


def test_batch_checksum_preserves_unicode_as_utf8() -> None:
    payload = {
        "ordinal": 0,
        "source_from": "2026-08-03T00:00:00.000+00:00",
        "source_to": "2026-08-10T00:00:00.000+00:00",
        "data": {
            "records": [{"metadata": {"name": "Café 🏃"}}],
            "sleep": [],
            "workouts": [],
        },
    }

    assert historical_sync_batch_payload_checksum(payload) == (
        "ec79b3a25d89db2cac656f5138eb85262e887a4b218afe2a588eb94612e91e5e"
    )


def _session_request(**updates: object) -> HistoricalSyncSessionCreate:
    values: dict[str, object] = {
        "provider": ProviderName.APPLE,
        "source_installation_id": "installation-1",
        "request_id": "request-1",
        "idempotency_key": "session-key-1",
        "requested_from": START,
        "requested_to": END,
        "discovered_items": 0,
        "scope_id": "apple_coaching_v1",
        "requested_type_manifest": list(APPLE_COACHING_V1_TYPE_MANIFEST),
        "sdk_version": "1.0.0",
        "platform_version": "ios-26.0",
    }
    values.update(updates)
    if values["provider"] != ProviderName.APPLE:
        for key in ("scope_id", "requested_type_manifest", "sdk_version", "platform_version"):
            values.pop(key, None)
    return HistoricalSyncSessionCreate.model_validate(values)


def _batch_request(ordinal: int, key: str, *, with_item: bool = False, **updates: object) -> HistoricalSyncBatchCreate:
    values: dict[str, object] = {
        "ordinal": ordinal,
        "idempotency_key": key,
        "source_from": START,
        "source_to": END,
        "data": {
            "records": (
                [
                    {
                        "id": f"record-{ordinal}",
                        "type": "HKQuantityTypeIdentifierStepCount",
                        "startDate": "2026-08-09T12:00:00Z",
                        "endDate": "2026-08-09T12:01:00Z",
                        "value": 10,
                        "unit": "count",
                    }
                ]
                if with_item
                else []
            )
        },
    }
    values.update(updates)
    return HistoricalSyncBatchCreate.model_validate(values)


def _checkpoint(days: int, requested_to: datetime = END) -> HistoricalSyncCheckpointCreate:
    covered_from = requested_to - timedelta(days=days)
    return HistoricalSyncCheckpointCreate(
        milestone_days=days,
        covered_from=covered_from,
        covered_through=requested_to,
        type_outcomes=[
            HistoricalSyncTypeOutcome(
                type_identifier=identifier,
                state="queried_no_readable_samples",
                completed_from=covered_from,
                completed_through=requested_to,
            )
            for identifier in APPLE_COACHING_V1_TYPE_MANIFEST
        ],
        discovered_items=0,
        final_batch_ordinal=None,
        batch_receipts=[],
    )


def test_one_empty_session_advances_progressive_coverage_checkpoints(db: Session) -> None:
    user = UserFactory()
    requested_from = END - timedelta(days=365)
    session = historical_sync_service.create_or_resume(
        db,
        user.id,
        _session_request(requested_from=requested_from, requested_to=END),
    )

    for days in (7, 28, 90, 365):
        checkpoint = _checkpoint(days)
        historical_sync_service.record_checkpoint(db, user.id, session.id, checkpoint)
        db.refresh(session)
        assert session.checkpoints[-1]["state"] == "candidate_delivered"
        historical_sync_service.acknowledge_session_coverage(
            db,
            session.id,
            covered_from=checkpoint.covered_from,
            covered_through=checkpoint.covered_through,
        )
        db.refresh(session)
        assert session.checkpoints[-1]["state"] == "acknowledged"
        assert session.covered_from == checkpoint.covered_from

    assert session.state == HistoricalSyncSessionState.COMPLETE.value
    assert session.coverage_proven is True


def test_missing_workout_or_retryable_type_blocks_checkpoint(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(
        db,
        user.id,
        _session_request(requested_from=END - timedelta(days=365), requested_to=END),
    )
    missing_workout = _checkpoint(7).model_copy(
        update={"type_outcomes": _checkpoint(7).type_outcomes[1:]}
    )
    with pytest.raises(HistoricalSyncConflictError):
        historical_sync_service.record_checkpoint(db, user.id, session.id, missing_workout)

    failed = _checkpoint(7)
    failed.type_outcomes[0] = failed.type_outcomes[0].model_copy(
        update={"state": "retryable_failure", "error_code": "healthkit_query_failed"}
    )
    with pytest.raises(HistoricalSyncConflictError):
        historical_sync_service.record_checkpoint(db, user.id, session.id, failed)


def test_retryable_type_outcome_can_be_replaced_by_success_for_same_milestone(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(
        db,
        user.id,
        _session_request(requested_from=END - timedelta(days=365), requested_to=END),
    )
    milestone_from = END - timedelta(days=7)
    failure = HistoricalSyncTypeOutcome(
        type_identifier=APPLE_COACHING_V1_TYPE_MANIFEST[0],
        state="retryable_failure",
        completed_from=milestone_from,
        completed_through=END,
        error_code="healthkit_query_failed",
    )

    paused = historical_sync_service.record_type_outcomes(
        db,
        user.id,
        session.id,
        HistoricalSyncTypeOutcomesUpdate(outcomes=[failure]),
    )
    assert paused.state == HistoricalSyncSessionState.PAUSED.value

    success = failure.model_copy(
        update={"state": "queried_no_readable_samples", "error_code": None}
    )
    resumed = historical_sync_service.record_type_outcomes(
        db,
        user.id,
        session.id,
        HistoricalSyncTypeOutcomesUpdate(outcomes=[success]),
    )
    assert resumed.state == HistoricalSyncSessionState.PROCESSING.value
    assert datetime.fromisoformat(resumed.type_outcomes[0]["completed_from"]) == milestone_from


def test_create_or_resume_is_idempotent_and_conflicting_reuse_is_rejected(db: Session) -> None:
    user = UserFactory()
    request = _session_request()

    first = historical_sync_service.create_or_resume(db, user.id, request)
    replay = historical_sync_service.create_or_resume(db, user.id, request)

    assert replay.id == first.id
    assert replay.revision == 1
    historical_sync_service.record_discovery(
        db, user.id, first.id, HistoricalSyncDiscoveryUpdate(discovered_items=0)
    )
    progressed_replay = historical_sync_service.create_or_resume(db, user.id, request)
    assert progressed_replay.id == first.id
    assert progressed_replay.discovery_complete is True
    with pytest.raises(HistoricalSyncConflictError):
        historical_sync_service.create_or_resume(db, user.id, _session_request(request_id="different"))


def test_failed_range_allows_fresh_session_but_active_range_deduplicates(db: Session) -> None:
    user = UserFactory()
    first = historical_sync_service.create_or_resume(db, user.id, _session_request())
    replay = historical_sync_service.create_or_resume(db, user.id, _session_request())
    assert replay.id == first.id

    historical_sync_service.transition_session(db, first.id, HistoricalSyncSessionState.FAILED)
    retry = historical_sync_service.create_or_resume(
        db,
        user.id,
        _session_request(request_id="retry", idempotency_key="session-key-retry"),
    )
    assert retry.id != first.id


def test_empty_outcome_is_revisioned_and_acknowledged_atomically(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request())
    historical_sync_service.record_discovery(
        db, user.id, session.id, HistoricalSyncDiscoveryUpdate(discovered_items=0)
    )
    historical_sync_service.transition_session(db, session.id, HistoricalSyncSessionState.EMPTY)
    delivery = db.query(HistoricalSyncOutbox).filter_by(delivery_kind="session_outcome").one()
    outcome = HistoricalSyncSessionOutcome.model_validate(delivery.payload)
    assert outcome.state == "empty"
    assert outcome.discovered_items == 0
    assert outcome.session_revision == session.revision

    historical_sync_service.claim_materialization_outbox(db)
    historical_sync_service.complete_session_outcome_delivery(
        db,
        delivery.id,
        sync_session_id=session.id,
        session_revision=outcome.session_revision,
        materialized_items=0,
        covered_from=START,
        covered_through=END,
        replayed=False,
    )
    db.refresh(session)
    db.refresh(delivery)
    assert delivery.state == "delivered"
    assert session.state == HistoricalSyncSessionState.ACCEPTED.value


def test_same_range_resumes_even_with_a_new_transport_key(db: Session) -> None:
    user = UserFactory()
    first = historical_sync_service.create_or_resume(db, user.id, _session_request())
    replay = historical_sync_service.create_or_resume(
        db, user.id, _session_request(idempotency_key="replacement-transport-key")
    )
    assert replay.id == first.id


def test_batch_replay_returns_original_receipt_and_changed_payload_conflicts(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request())
    request = _batch_request(0, "batch-key")

    first = historical_sync_service.accept_batch(db, user.id, session.id, request)
    replay = historical_sync_service.accept_batch(db, user.id, session.id, request)

    assert replay == first
    assert replay.session_revision == 2
    with pytest.raises(HistoricalSyncConflictError):
        historical_sync_service.accept_batch(
            db,
            user.id,
            session.id,
            _batch_request(1, "batch-key", source_from=START + timedelta(days=1)),
        )


def test_reordered_ordinals_are_accepted_but_an_ordinal_cannot_be_reused(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request())

    historical_sync_service.accept_batch(db, user.id, session.id, _batch_request(2, "batch-2"))
    historical_sync_service.accept_batch(db, user.id, session.id, _batch_request(0, "batch-0"))
    db.refresh(session)

    assert session.last_batch_ordinal == 2
    assert session.revision == 3
    with pytest.raises(HistoricalSyncConflictError):
        historical_sync_service.accept_batch(db, user.id, session.id, _batch_request(0, "other-key"))


def test_batch_must_remain_inside_requested_range(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request())
    with pytest.raises(HistoricalSyncConflictError):
        historical_sync_service.accept_batch(
            db,
            user.id,
            session.id,
            _batch_request(0, "outside", source_from=START - timedelta(seconds=1)),
        )


def test_ranges_are_half_open_ordered_and_limited_to_365_days() -> None:
    with pytest.raises(ValidationError):
        _session_request(requested_from=END, requested_to=START)
    with pytest.raises(ValidationError):
        _session_request(requested_from=START, requested_to=START + timedelta(days=366))
    with pytest.raises(ValidationError):
        _batch_request(0, "bad", source_from=END, source_to=START)


def test_empty_and_capped_are_truthful_terminal_outcomes(db: Session) -> None:
    user = UserFactory()
    empty = historical_sync_service.create_or_resume(db, user.id, _session_request())
    historical_sync_service.record_discovery(
        db, user.id, empty.id, HistoricalSyncDiscoveryUpdate(discovered_items=0)
    )
    historical_sync_service.transition_session(db, empty.id, HistoricalSyncSessionState.EMPTY)
    assert empty.state == HistoricalSyncSessionState.ACCEPTED.value
    assert empty.reported_terminal_state == HistoricalSyncSessionState.EMPTY.value
    assert empty.terminal_at is None
    with pytest.raises(HistoricalSyncTransitionError):
        historical_sync_service.accept_batch(db, user.id, empty.id, _batch_request(0, "too-late"))
    historical_sync_service.acknowledge_empty_session(
        db, empty.id, covered_from=START, covered_through=END
    )
    assert empty.state == HistoricalSyncSessionState.EMPTY.value
    assert empty.terminal_at is not None

    capped = historical_sync_service.create_or_resume(
        db,
        user.id,
        _session_request(
            provider=ProviderName.GARMIN,
            source_installation_id="cloud-garmin",
            request_id="request-capped",
            idempotency_key="session-capped",
            provider_available_from=END - timedelta(days=30),
        ),
    )
    historical_sync_service.record_discovery(
        db, user.id, capped.id, HistoricalSyncDiscoveryUpdate(discovered_items=0)
    )
    historical_sync_service.transition_session(db, capped.id, HistoricalSyncSessionState.CAPPED)
    assert capped.state == HistoricalSyncSessionState.ACCEPTED.value
    assert capped.reported_terminal_state == HistoricalSyncSessionState.CAPPED.value
    assert capped.terminal_at is None
    historical_sync_service.acknowledge_empty_session(
        db,
        capped.id,
        covered_from=END - timedelta(days=30),
        covered_through=END,
    )
    assert capped.state == HistoricalSyncSessionState.CAPPED.value
    assert capped.terminal_at is not None


def test_session_completes_only_after_persistence_and_explicit_circle_ack(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request(discovered_items=1))
    receipt = historical_sync_service.accept_batch(
        db, user.id, session.id, _batch_request(0, "batch", with_item=True)
    )
    historical_sync_service.record_discovery(
        db,
        user.id,
        session.id,
        HistoricalSyncDiscoveryUpdate(discovered_items=1, final_batch_ordinal=0),
    )

    with pytest.raises(HistoricalSyncTransitionError):
        historical_sync_service.transition_session(db, session.id, HistoricalSyncSessionState.COMPLETE)

    claimed = historical_sync_service.claim_available(db)
    assert [batch.id for batch in claimed] == [receipt.batch_id]
    historical_sync_service.mark_batch_persisted(db, receipt.batch_id, persisted_items=0, rejected_items=1)
    historical_sync_service.acknowledge_circle_materialization(
        db,
        receipt.batch_id,
        materialized_items=0,
    )
    db.refresh(session)
    assert session.state == HistoricalSyncSessionState.PERSISTED.value
    assert session.materialized_items == 0
    assert session.rejected_items == 1
    assert session.covered_through is None
    delayed_replay = historical_sync_service.accept_batch(
        db, user.id, session.id, _batch_request(0, "batch", with_item=True)
    )
    assert delayed_replay == receipt


def test_late_empty_ack_cannot_replace_failure(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request())
    historical_sync_service.record_discovery(
        db, user.id, session.id, HistoricalSyncDiscoveryUpdate(discovered_items=0)
    )
    historical_sync_service.transition_session(db, session.id, HistoricalSyncSessionState.EMPTY)
    historical_sync_service.transition_session(db, session.id, HistoricalSyncSessionState.FAILED)

    with pytest.raises(HistoricalSyncTransitionError):
        historical_sync_service.acknowledge_empty_session(
            db, session.id, covered_from=START, covered_through=END
        )
    db.refresh(session)
    assert session.state == HistoricalSyncSessionState.FAILED.value


def test_final_manifest_prevents_completion_before_every_expected_ordinal(db: Session) -> None:
    user = UserFactory()
    midpoint = START + (END - START) / 2
    session = historical_sync_service.create_or_resume(
        db, user.id, _session_request(discovered_items=2)
    )
    first = historical_sync_service.accept_batch(
        db,
        user.id,
        session.id,
        _batch_request(0, "first", with_item=True, source_to=midpoint),
    )
    historical_sync_service.record_discovery(
        db,
        user.id,
        session.id,
        HistoricalSyncDiscoveryUpdate(discovered_items=2, final_batch_ordinal=1),
    )
    historical_sync_service.claim_available(db)
    historical_sync_service.mark_batch_persisted(
        db, first.batch_id, persisted_items=1, rejected_items=0
    )
    historical_sync_service.acknowledge_circle_materialization(
        db,
        first.batch_id,
        materialized_items=1,
    )
    db.refresh(session)
    assert session.state == HistoricalSyncSessionState.PROCESSING.value

    second = historical_sync_service.accept_batch(
        db,
        user.id,
        session.id,
        _batch_request(1, "second", with_item=True, source_from=midpoint),
    )
    historical_sync_service.claim_available(db)
    historical_sync_service.mark_batch_persisted(
        db, second.batch_id, persisted_items=1, rejected_items=0
    )
    historical_sync_service.acknowledge_circle_materialization(
        db,
        second.batch_id,
        materialized_items=1,
    )
    db.refresh(session)
    assert session.state == HistoricalSyncSessionState.PERSISTED.value


def test_expired_processing_lease_is_reclaimed_without_a_second_batch(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request())
    receipt = historical_sync_service.accept_batch(db, user.id, session.id, _batch_request(0, "lease"))
    now = datetime.now(timezone.utc)

    first = historical_sync_service.claim_available(db, now=now, lease_seconds=1)
    second = historical_sync_service.claim_available(db, now=now + timedelta(seconds=2), lease_seconds=1)

    assert [batch.id for batch in first] == [receipt.batch_id]
    assert [batch.id for batch in second] == [receipt.batch_id]
    assert second[0].attempt_count == 2


def test_terminal_session_does_not_claim_new_work_but_still_replays_receipt(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request())
    request = _batch_request(0, "cancelled-replay")
    receipt = historical_sync_service.accept_batch(db, user.id, session.id, request)
    historical_sync_service.transition_session(
        db, session.id, HistoricalSyncSessionState.CANCELLED
    )

    assert historical_sync_service.claim_available(db) == []
    assert historical_sync_service.accept_batch(db, user.id, session.id, request) == receipt


def test_failed_claim_retries_then_dead_letters(db: Session) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(db, user.id, _session_request())
    receipt = historical_sync_service.accept_batch(db, user.id, session.id, _batch_request(0, "retry"))
    historical_sync_service.claim_available(db)

    retried = historical_sync_service.fail_batch(
        db, receipt.batch_id, error_code="transient", max_attempts=2, retry_delay_seconds=0
    )
    assert retried.state == "accepted"
    historical_sync_service.claim_available(db)
    dead = historical_sync_service.fail_batch(db, receipt.batch_id, error_code="again", max_attempts=2)
    db.refresh(session)
    assert dead.state == "dead_letter"
    assert session.state == HistoricalSyncSessionState.FAILED.value


def test_canonical_import_and_ledger_rollback_and_retry_atomically(
    db: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    user = UserFactory()
    session = historical_sync_service.create_or_resume(
        db, user.id, _session_request(discovered_items=1)
    )
    receipt = historical_sync_service.accept_batch(
        db, user.id, session.id, _batch_request(0, "atomic", with_item=True)
    )
    historical_sync_service.record_discovery(
        db,
        user.id,
        session.id,
        HistoricalSyncDiscoveryUpdate(discovered_items=1, final_batch_ordinal=0),
    )
    claimed = historical_sync_service.claim_available(db)[0]
    baseline_points = db.query(DataPointSeries).count()

    _persist_claimed_batch(db, receipt.batch_id)

    def fail_commit() -> None:
        raise RuntimeError("injected commit failure")

    with monkeypatch.context() as patcher:
        patcher.setattr(db, "commit", fail_commit)
        with pytest.raises(RuntimeError, match="injected commit failure"):
            db.commit()
    db.rollback()
    db.expire_all()

    rolled_back_batch = historical_sync_service.batches.get(db, receipt.batch_id)
    db.refresh(session)
    assert rolled_back_batch is not None
    assert rolled_back_batch.state == "processing"
    assert session.persisted_items == 0
    assert db.query(DataPointSeries).count() == baseline_points
    assert db.query(HistoricalSyncOutbox).count() == 0

    assert claimed.lease_expires_at is not None
    recovered = historical_sync_service.claim_available(
        db, now=claimed.lease_expires_at + timedelta(seconds=1)
    )
    assert [batch.id for batch in recovered] == [receipt.batch_id]
    _persist_claimed_batch(db, receipt.batch_id)
    db.commit()
    _persist_claimed_batch(db, receipt.batch_id)
    db.commit()
    db.refresh(session)

    assert db.query(DataPointSeries).count() == baseline_points + 1
    outbox = db.query(HistoricalSyncOutbox).one()
    envelope = HistoricalSyncMaterializationEnvelope.model_validate(outbox.payload)
    assert envelope.canonical.metrics[0].input_item_keys == ["records:0"]
    assert envelope.delivery_checksum == outbox.delivery_idempotency_key
    assert session.persisted_items == 1
    assert session.rejected_items == 0

    delivery_now = datetime.now(timezone.utc)
    first_delivery = historical_sync_service.claim_materialization_outbox(
        db, now=delivery_now, lease_seconds=1
    )
    recovered_delivery = historical_sync_service.claim_materialization_outbox(
        db, now=delivery_now + timedelta(seconds=2), lease_seconds=1
    )
    assert [delivery.id for delivery in first_delivery] == [outbox.id]
    assert [delivery.id for delivery in recovered_delivery] == [outbox.id]
    historical_sync_service.complete_materialization_delivery(
        db,
        outbox.id,
        sync_session_id=session.id,
        batch_id=receipt.batch_id,
        materialized_items=1,
        covered_from=None,
        covered_through=None,
    )
    db.refresh(outbox)
    db.refresh(session)
    assert outbox.state == "delivered"
    assert session.state == HistoricalSyncSessionState.PERSISTED.value


def test_unproven_materialization_does_not_advance_coverage_or_complete(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Persist canonical counts while withholding an unproven source range."""
    user = UserFactory()
    session = historical_sync_service.create_or_resume(
        db, user.id, _session_request(discovered_items=1)
    )
    receipt = historical_sync_service.accept_batch(
        db, user.id, session.id, _batch_request(0, "unproven", with_item=True)
    )
    historical_sync_service.record_discovery(
        db,
        user.id,
        session.id,
        HistoricalSyncDiscoveryUpdate(discovered_items=1, final_batch_ordinal=0),
    )
    historical_sync_service.claim_available(db)
    original_load_data = historical_sync_task.sdk_import_service.load_data

    def load_unproven(*args: object, **kwargs: object) -> dict[str, object]:
        result = original_load_data(*args, **kwargs)
        return {**result, "coverage_proven": False}

    monkeypatch.setattr(
        historical_sync_task.sdk_import_service,
        "load_data",
        load_unproven,
    )
    _persist_claimed_batch(db, receipt.batch_id)
    db.commit()

    batch = historical_sync_service.batches.get(db, receipt.batch_id)
    outbox = db.query(HistoricalSyncOutbox).one()
    envelope = HistoricalSyncMaterializationEnvelope.model_validate(outbox.payload)
    assert batch is not None
    assert batch.coverage_proven is False
    assert envelope.coverage_proven is False

    historical_sync_service.claim_materialization_outbox(db)
    historical_sync_service.complete_materialization_delivery(
        db,
        outbox.id,
        sync_session_id=session.id,
        batch_id=receipt.batch_id,
        materialized_items=1,
        covered_from=START,
        covered_through=END,
    )
    db.refresh(batch)
    db.refresh(session)
    db.refresh(outbox)

    assert batch.materialized_items == 1
    assert batch.circle_acknowledged_at is not None
    assert batch.circle_covered_from is None
    assert batch.circle_covered_through is None
    assert session.materialized_items == 1
    assert session.covered_from is None
    assert session.covered_through is None
    assert session.state == HistoricalSyncSessionState.PERSISTED.value
    assert outbox.state == "delivered"
    assert db.query(HistoricalSyncOutbox).count() == 1
