"""Transactional state machine for durable SDK historical synchronization."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError

from app.database import DbSession
from app.models import User
from app.models.historical_sync_batch import HistoricalSyncBatch
from app.models.historical_sync_outbox import HistoricalSyncOutbox
from app.models.historical_sync_session import HistoricalSyncSession
from app.repositories.historical_sync_repository import (
    HistoricalSyncBatchRepository,
    HistoricalSyncOutboxRepository,
    HistoricalSyncSessionRepository,
)
from app.schemas.historical_sync import (
    HistoricalSyncBatchCreate,
    HistoricalSyncBatchReceipt,
    HistoricalSyncBatchState,
    HistoricalSyncCheckpointCreate,
    HistoricalSyncDiscoveryUpdate,
    HistoricalSyncMaterializationEnvelope,
    HistoricalSyncSessionCreate,
    HistoricalSyncSessionOutcome,
    HistoricalSyncSessionState,
    HistoricalSyncTypeOutcomeState,
    HistoricalSyncTypeOutcomesUpdate,
    historical_materialization_delivery_checksum,
)


def historical_sync_batch_payload_checksum(payload: dict[str, Any]) -> str:
    """Hash compact, sorted UTF-8 JSON while preserving literal Unicode."""
    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class HistoricalSyncError(Exception):
    pass


class HistoricalSyncNotFoundError(HistoricalSyncError):
    pass


class HistoricalSyncConflictError(HistoricalSyncError):
    pass


class HistoricalSyncTransitionError(HistoricalSyncError):
    pass


class HistoricalSyncService:
    _DEFAULT_PRIORITY = 50
    _TERMINAL_SESSION_STATES = {
        HistoricalSyncSessionState.FAILED.value,
        HistoricalSyncSessionState.COMPLETE.value,
        HistoricalSyncSessionState.EMPTY.value,
        HistoricalSyncSessionState.CAPPED.value,
        HistoricalSyncSessionState.CANCELLED.value,
        HistoricalSyncSessionState.EXPIRED.value,
    }
    _SESSION_TRANSITIONS = {
        HistoricalSyncSessionState.ACCEPTED.value: {
            HistoricalSyncSessionState.PROCESSING.value,
            HistoricalSyncSessionState.FAILED.value,
            HistoricalSyncSessionState.EMPTY.value,
            HistoricalSyncSessionState.CAPPED.value,
            HistoricalSyncSessionState.CANCELLED.value,
            HistoricalSyncSessionState.PAUSED.value,
            HistoricalSyncSessionState.EXPIRED.value,
        },
        HistoricalSyncSessionState.PROCESSING.value: {
            HistoricalSyncSessionState.PERSISTED.value,
            HistoricalSyncSessionState.FAILED.value,
            HistoricalSyncSessionState.CAPPED.value,
            HistoricalSyncSessionState.CANCELLED.value,
            HistoricalSyncSessionState.PAUSED.value,
            HistoricalSyncSessionState.EXPIRED.value,
        },
        HistoricalSyncSessionState.PERSISTED.value: {
            HistoricalSyncSessionState.PROCESSING.value,
            HistoricalSyncSessionState.COMPLETE.value,
            HistoricalSyncSessionState.FAILED.value,
            HistoricalSyncSessionState.CAPPED.value,
            HistoricalSyncSessionState.CANCELLED.value,
            HistoricalSyncSessionState.PAUSED.value,
            HistoricalSyncSessionState.EXPIRED.value,
        },
        HistoricalSyncSessionState.PAUSED.value: {
            HistoricalSyncSessionState.PROCESSING.value,
            HistoricalSyncSessionState.CANCELLED.value,
            HistoricalSyncSessionState.EXPIRED.value,
            HistoricalSyncSessionState.FAILED.value,
        },
        HistoricalSyncSessionState.FAILED.value: set(),
        HistoricalSyncSessionState.COMPLETE.value: set(),
        HistoricalSyncSessionState.EMPTY.value: set(),
        HistoricalSyncSessionState.CAPPED.value: set(),
        HistoricalSyncSessionState.CANCELLED.value: set(),
        HistoricalSyncSessionState.EXPIRED.value: set(),
    }

    def __init__(self) -> None:
        self.sessions = HistoricalSyncSessionRepository()
        self.batches = HistoricalSyncBatchRepository()
        self.outbox = HistoricalSyncOutboxRepository()

    def _enqueue_session_outcome(
        self,
        db_session: DbSession,
        session: HistoricalSyncSession,
        state: str,
        *,
        covered_from: datetime | None = None,
        covered_through: datetime | None = None,
        coverage_proven: bool | None = None,
    ) -> HistoricalSyncOutbox:
        idempotency_key = f"historical-session:{session.id}:revision:{session.revision}"
        checkpoint = next(
            (
                item
                for item in reversed(session.checkpoints)
                if covered_from is not None
                and datetime.fromisoformat(str(item["covered_from"]).replace("Z", "+00:00"))
                == covered_from
                and covered_through is not None
                and datetime.fromisoformat(str(item["covered_through"]).replace("Z", "+00:00"))
                == covered_through
            ),
            None,
        )
        checkpoint_batches = (
            {
                batch.ordinal: batch
                for batch in self.batches.list_for_session(db_session, session.id)
            }
            if checkpoint is not None
            else {}
        )
        checkpoint_ordinals = (
            [receipt["ordinal"] for receipt in checkpoint["batch_receipts"]]
            if checkpoint is not None
            else []
        )
        payload: dict[str, Any] = {
            "ow_user_id": session.user_id,
            "sync_session_id": session.id,
            "correlation_id": session.request_id,
            "idempotency_key": idempotency_key,
            "session_revision": session.revision,
            "provider": session.provider,
            "scope_id": session.scope_id,
            "requested_type_manifest": session.requested_type_manifest,
            "sdk_version": session.sdk_version,
            "platform_version": session.platform_version,
            "type_outcomes": (
                checkpoint["type_outcomes"] if checkpoint is not None else session.type_outcomes
            ),
            "milestone_days": checkpoint["milestone_days"] if checkpoint is not None else None,
            "batch_receipts": [
                {
                    "batch_id": checkpoint_batches[item].id,
                    "payload_checksum": checkpoint_batches[item].payload_checksum,
                    "persisted_items": checkpoint_batches[item].persisted_items,
                }
                for item in checkpoint_ordinals
            ],
            "coverage_proven": session.coverage_proven if coverage_proven is None else coverage_proven,
            "state": state,
            "requested_from": session.requested_from,
            "requested_to": session.requested_to,
            "provider_available_from": session.provider_available_from,
            "discovered_items": (
                checkpoint["discovered_items"] if checkpoint is not None else session.discovered_items or 0
            ),
            "accepted_items": (
                sum(checkpoint_batches[item].accepted_items for item in checkpoint_ordinals)
                if checkpoint is not None
                else session.accepted_items
            ),
            "persisted_items": (
                sum(checkpoint_batches[item].persisted_items for item in checkpoint_ordinals)
                if checkpoint is not None
                else session.persisted_items
            ),
            "covered_from": session.covered_from if covered_from is None else covered_from,
            "covered_through": session.covered_through if covered_through is None else covered_through,
            "occurred_at": session.updated_at,
        }
        checksum = historical_materialization_delivery_checksum(
            HistoricalSyncSessionOutcome.model_construct(
                **payload, delivery_checksum=""
            ).model_dump(mode="json", exclude={"delivery_checksum"})
        )
        outcome = HistoricalSyncSessionOutcome.model_validate(
            {**payload, "delivery_checksum": checksum}
        )
        existing = (
            db_session.query(HistoricalSyncOutbox)
            .filter(HistoricalSyncOutbox.delivery_idempotency_key == checksum)
            .one_or_none()
        )
        if existing is not None:
            return existing
        delivery = HistoricalSyncOutbox(
            id=uuid4(),
            session_id=session.id,
            batch_id=None,
            delivery_kind="session_outcome",
            delivery_idempotency_key=checksum,
            payload=outcome.model_dump(mode="json"),
            state="pending",
            attempt_count=0,
            available_at=session.updated_at,
            lease_expires_at=None,
            delivered_at=None,
            error_code=None,
        )
        db_session.add(delivery)
        return delivery

    @staticmethod
    def _session_matches(session: HistoricalSyncSession, request: HistoricalSyncSessionCreate) -> bool:
        return (
            session.provider == request.provider.value
            and session.source_installation_id == request.source_installation_id
            and session.request_id == request.request_id
            and session.scope_id == (request.scope_id.value if request.scope_id else None)
            and session.requested_type_manifest == request.requested_type_manifest
            and session.sdk_version == request.sdk_version
            and session.platform_version == request.platform_version
            and session.requested_from == request.requested_from
            and session.requested_to == request.requested_to
        )

    def create_or_resume(
        self, db_session: DbSession, user_id: UUID, request: HistoricalSyncSessionCreate
    ) -> HistoricalSyncSession:
        if db_session.query(User.id).filter(User.id == user_id).scalar() is None:
            raise HistoricalSyncNotFoundError("User not found")
        by_key = self.sessions.get_by_idempotency(
            db_session,
            user_id=user_id,
            provider=request.provider.value,
            source_installation_id=request.source_installation_id,
            idempotency_key=request.idempotency_key,
        )
        if by_key is not None:
            if not self._session_matches(by_key, request):
                raise HistoricalSyncConflictError("Idempotency key was already used for a different request")
            return by_key

        by_range = self.sessions.get_by_range(
            db_session,
            user_id=user_id,
            provider=request.provider.value,
            source_installation_id=request.source_installation_id,
            requested_from=request.requested_from,
            requested_to=request.requested_to,
        )
        if by_range is not None:
            if not self._session_matches(by_range, request):
                raise HistoricalSyncConflictError("Requested range already has different session metadata")
            return by_range

        now = datetime.now(timezone.utc)
        session = HistoricalSyncSession(
            id=uuid4(),
            user_id=user_id,
            provider=request.provider.value,
            source_installation_id=request.source_installation_id,
            request_id=request.request_id,
            scope_id=request.scope_id.value if request.scope_id else None,
            requested_type_manifest=request.requested_type_manifest,
            sdk_version=request.sdk_version,
            platform_version=request.platform_version,
            type_outcomes=[],
            checkpoints=[],
            coverage_proven=False,
            # Legacy columns remain private storage details while the shared
            # Garmin migration is retired independently. They are deliberately
            # absent from the Apple/public session contract.
            pass_kind="custom",
            overlap_mode="none",
            predecessor_session_id=None,
            priority=self._DEFAULT_PRIORITY,
            idempotency_key=request.idempotency_key,
            requested_from=request.requested_from,
            requested_to=request.requested_to,
            provider_available_from=request.provider_available_from,
            state=HistoricalSyncSessionState.ACCEPTED.value,
            reported_terminal_state=None,
            discovered_items=request.discovered_items,
            discovery_complete=False,
            final_batch_ordinal=None,
            accepted_items=0,
            persisted_items=0,
            materialized_items=0,
            rejected_items=0,
            covered_from=None,
            covered_through=None,
            last_batch_ordinal=None,
            started_at=now,
            updated_at=now,
            terminal_at=None,
            error_code=None,
            revision=1,
        )
        nested = db_session.begin_nested()
        try:
            db_session.add(session)
            db_session.flush()
            nested.commit()
        except IntegrityError:
            nested.rollback()
            concurrent = self.sessions.get_by_range(
                db_session,
                user_id=user_id,
                provider=request.provider.value,
                source_installation_id=request.source_installation_id,
                requested_from=request.requested_from,
                requested_to=request.requested_to,
            )
            if concurrent is None or not self._session_matches(concurrent, request):
                raise HistoricalSyncConflictError("Concurrent session conflicts with this request")
            return concurrent
        db_session.commit()
        db_session.refresh(session)
        return session

    def get_for_user(self, db_session: DbSession, user_id: UUID, session_id: UUID) -> HistoricalSyncSession:
        session = self.sessions.get(db_session, session_id)
        if session is None or session.user_id != user_id:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        return session

    def record_discovery(
        self,
        db_session: DbSession,
        user_id: UUID,
        session_id: UUID,
        update: HistoricalSyncDiscoveryUpdate,
    ) -> HistoricalSyncSession:
        session = self.sessions.get(db_session, session_id, for_update=True)
        if session is None or session.user_id != user_id:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        provider_available_from = update.provider_available_from or session.provider_available_from
        if session.discovery_complete:
            if (
                session.discovered_items != update.discovered_items
                or session.final_batch_ordinal != update.final_batch_ordinal
                or session.provider_available_from != provider_available_from
            ):
                raise HistoricalSyncConflictError("Discovery manifest conflicts with the recorded manifest")
            return session
        if session.state in self._TERMINAL_SESSION_STATES:
            raise HistoricalSyncTransitionError("Cannot discover records for a terminal session")
        if session.accepted_items > update.discovered_items:
            raise HistoricalSyncConflictError("Discovered item count cannot be below already accepted items")
        if session.last_batch_ordinal is not None and (
            update.final_batch_ordinal is None or session.last_batch_ordinal > update.final_batch_ordinal
        ):
            raise HistoricalSyncConflictError("Final ordinal cannot be below an already accepted ordinal")
        session.discovered_items = update.discovered_items
        session.final_batch_ordinal = update.final_batch_ordinal
        session.provider_available_from = provider_available_from
        session.discovery_complete = True
        session.revision += 1
        session.updated_at = datetime.now(timezone.utc)
        db_session.flush()
        if session.state not in self._TERMINAL_SESSION_STATES and self._has_all_expected_batches_persisted(
            db_session, session
        ):
            session.state = HistoricalSyncSessionState.PERSISTED.value
        self._advance_checkpoint_candidates(db_session, session)
        db_session.commit()
        db_session.refresh(session)
        return session

    def record_type_outcomes(
        self,
        db_session: DbSession,
        user_id: UUID,
        session_id: UUID,
        update: HistoricalSyncTypeOutcomesUpdate,
    ) -> HistoricalSyncSession:
        session = self.sessions.get(db_session, session_id, for_update=True)
        if session is None or session.user_id != user_id:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        if session.provider != "apple" or session.scope_id != "apple_coaching_v1":
            raise HistoricalSyncConflictError("Type outcomes apply only to apple_coaching_v1")
        manifest = session.requested_type_manifest
        outcome_by_type = {outcome.type_identifier: outcome for outcome in update.outcomes}
        if set(outcome_by_type) - set(manifest):
            raise HistoricalSyncConflictError("Type outcome is outside the frozen requested manifest")
        for outcome in update.outcomes:
            if outcome.completed_from < session.requested_from or outcome.completed_through > session.requested_to:
                raise HistoricalSyncConflictError("Type outcome range must be within the requested range")
        existing = {
            item["type_identifier"]: item for item in session.type_outcomes
        }
        for identifier, outcome in outcome_by_type.items():
            prior = existing.get(identifier)
            value = outcome.model_dump(mode="json")
            if prior == value:
                continue
            if prior is not None and (
                outcome.completed_from > datetime.fromisoformat(str(prior["completed_from"]))
                or outcome.completed_through < datetime.fromisoformat(str(prior["completed_through"]))
            ):
                raise HistoricalSyncConflictError("Type completed range cannot shrink")
            existing[identifier] = value
        session.type_outcomes = [existing[key] for key in manifest if key in existing]
        session.revision += 1
        session.updated_at = datetime.now(timezone.utc)
        has_retryable_failure = any(
            item["state"] == HistoricalSyncTypeOutcomeState.RETRYABLE_FAILURE.value
            for item in session.type_outcomes
        )
        if has_retryable_failure:
            session.state = HistoricalSyncSessionState.PAUSED.value
            session.coverage_proven = False
            self._enqueue_session_outcome(
                db_session, session, HistoricalSyncSessionState.PAUSED.value
            )
        elif session.state == HistoricalSyncSessionState.PAUSED.value:
            session.state = HistoricalSyncSessionState.PROCESSING.value
        db_session.commit()
        db_session.refresh(session)
        return session

    def record_checkpoint(
        self,
        db_session: DbSession,
        user_id: UUID,
        session_id: UUID,
        checkpoint: HistoricalSyncCheckpointCreate,
    ) -> HistoricalSyncSession:
        session = self.sessions.get(db_session, session_id, for_update=True)
        if session is None or session.user_id != user_id:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        if session.provider != "apple" or session.scope_id != "apple_coaching_v1":
            raise HistoricalSyncConflictError("Checkpoints apply only to apple_coaching_v1")
        if checkpoint.covered_from < session.requested_from or checkpoint.covered_through > session.requested_to:
            raise HistoricalSyncConflictError("Checkpoint must be within the requested range")
        outcomes = {item.type_identifier: item for item in checkpoint.type_outcomes}
        if set(outcomes) != set(session.requested_type_manifest):
            raise HistoricalSyncConflictError("Checkpoint requires every type in the frozen manifest")
        if any(item.state == HistoricalSyncTypeOutcomeState.RETRYABLE_FAILURE for item in outcomes.values()):
            raise HistoricalSyncConflictError("Retryable type failure blocks a checkpoint")
        if max(item.completed_from for item in outcomes.values()) > checkpoint.covered_from or min(
            item.completed_through for item in outcomes.values()
        ) < checkpoint.covered_through:
            raise HistoricalSyncConflictError("Checkpoint exceeds the completed type-range intersection")
        authoritative = {
            batch.ordinal: batch for batch in self.batches.list_for_session(db_session, session.id)
        }
        checkpoint_batches: list[HistoricalSyncBatch] = []
        for receipt in checkpoint.batch_receipts:
            batch = authoritative.get(receipt.ordinal)
            if batch is None or (
                batch.idempotency_key != receipt.idempotency_key
                or batch.payload_checksum != receipt.payload_checksum
            ):
                raise HistoricalSyncConflictError("Checkpoint receipt conflicts with OW authority")
            checkpoint_batches.append(batch)
        checkpoint_items = sum(
            authoritative[item.ordinal].accepted_items for item in checkpoint.batch_receipts
        )
        if checkpoint_items != checkpoint.discovered_items:
            raise HistoricalSyncConflictError("Checkpoint discovered count does not match authoritative receipts")
        value = {
            **checkpoint.model_dump(mode="json"),
            "state": "pending_persistence",
        }
        existing = next(
            (item for item in session.checkpoints if item["milestone_days"] == checkpoint.milestone_days),
            None,
        )
        if existing is not None:
            immutable_existing = {key: existing[key] for key in checkpoint.model_fields}
            if immutable_existing != checkpoint.model_dump(mode="json"):
                raise HistoricalSyncConflictError("Milestone checkpoint is immutable")
            return session
        if session.checkpoints and checkpoint.milestone_days <= session.checkpoints[-1]["milestone_days"]:
            raise HistoricalSyncConflictError("Milestone checkpoints must advance in order")
        session.checkpoints = [*session.checkpoints, value]
        session.type_outcomes = [item.model_dump(mode="json") for item in checkpoint.type_outcomes]
        session.revision += 1
        session.updated_at = datetime.now(timezone.utc)
        self._advance_checkpoint_candidates(db_session, session)
        db_session.commit()
        db_session.refresh(session)
        return session

    def _advance_checkpoint_candidates(
        self, db_session: DbSession, session: HistoricalSyncSession
    ) -> None:
        authoritative = {
            batch.ordinal: batch for batch in self.batches.list_for_session(db_session, session.id)
        }
        changed = False
        checkpoints: list[dict[str, Any]] = []
        prior_acknowledged = True
        for checkpoint in session.checkpoints:
            current = dict(checkpoint)
            if current["state"] in {"candidate_delivered", "acknowledged"}:
                checkpoints.append(current)
                prior_acknowledged = current["state"] == "acknowledged"
                continue
            batches = [authoritative[receipt["ordinal"]] for receipt in current["batch_receipts"]]
            if any(batch.state != HistoricalSyncBatchState.PERSISTED.value for batch in batches):
                current["state"] = "pending_persistence"
            elif any(batch.circle_acknowledged_at is None for batch in batches):
                current["state"] = "pending_circle"
            elif prior_acknowledged:
                current["state"] = "candidate_delivered"
                checkpoints.append(current)
                session.checkpoints = checkpoints + [
                    dict(item) for item in session.checkpoints[len(checkpoints) :]
                ]
                session.type_outcomes = list(current["type_outcomes"])
                db_session.flush()
                self._enqueue_session_outcome(
                    db_session,
                    session,
                    "coverage_candidate",
                    covered_from=datetime.fromisoformat(str(current["covered_from"])),
                    covered_through=datetime.fromisoformat(str(current["covered_through"])),
                    coverage_proven=False,
                )
                prior_acknowledged = False
                continue
            prior_acknowledged = current["state"] == "acknowledged"
            changed = changed or current != checkpoint
            checkpoints.append(current)
        if changed:
            session.checkpoints = checkpoints

    @staticmethod
    def _checksum(request: HistoricalSyncBatchCreate) -> str:
        return historical_sync_batch_payload_checksum(request.canonical_payload())

    @staticmethod
    def _receipt(batch: HistoricalSyncBatch) -> HistoricalSyncBatchReceipt:
        return HistoricalSyncBatchReceipt(
            sync_session_id=batch.session_id,
            batch_id=batch.id,
            task_id=batch.task_id,
            accepted_items=batch.accepted_items,
            payload_checksum=batch.payload_checksum,
            session_revision=batch.receipt_session_revision,
            state=HistoricalSyncBatchState.ACCEPTED,
        )

    def accept_batch(
        self,
        db_session: DbSession,
        user_id: UUID,
        session_id: UUID,
        request: HistoricalSyncBatchCreate,
    ) -> HistoricalSyncBatchReceipt:
        session = self.sessions.get(db_session, session_id, for_update=True)
        if session is None or session.user_id != user_id:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        checksum = self._checksum(request)
        existing = self.batches.get_by_idempotency(db_session, session.id, request.idempotency_key)
        if existing is not None:
            if existing.payload_checksum != checksum:
                raise HistoricalSyncConflictError("Idempotency key was reused with a different payload")
            return self._receipt(existing)

        if session.state in self._TERMINAL_SESSION_STATES or session.reported_terminal_state is not None:
            raise HistoricalSyncTransitionError("Cannot accept a batch for a terminal session")
        if session.provider not in {"apple", "google", "samsung"}:
            raise HistoricalSyncConflictError("This SDK batch contract supports only client-SDK providers")
        if request.source_from < session.requested_from or request.source_to > session.requested_to:
            raise HistoricalSyncConflictError("Batch source range must be contained by the session range")
        if session.discovery_complete:
            if session.final_batch_ordinal is None or request.ordinal > session.final_batch_ordinal:
                raise HistoricalSyncConflictError("Batch ordinal exceeds the final discovery manifest")
            if session.accepted_items + request.accepted_items > (session.discovered_items or 0):
                raise HistoricalSyncConflictError("Accepted item count exceeds the discovery manifest")

        ordinal_conflict = self.batches.get_by_ordinal(db_session, session.id, request.ordinal)
        if ordinal_conflict is not None:
            raise HistoricalSyncConflictError("Batch ordinal was already used")

        batch_id = uuid4()
        now = datetime.now(timezone.utc)
        batch = HistoricalSyncBatch(
            id=batch_id,
            session_id=session.id,
            idempotency_key=request.idempotency_key,
            ordinal=request.ordinal,
            priority=session.priority,
            source_from=request.source_from,
            source_to=request.source_to,
            payload=request.data.model_dump(mode="json", by_alias=True),
            payload_checksum=checksum,
            task_id=f"historical-batch-{batch_id}",
            receipt_session_revision=session.revision + 1,
            state=HistoricalSyncBatchState.ACCEPTED.value,
            accepted_items=request.accepted_items,
            persisted_items=0,
            materialized_items=0,
            rejected_items=0,
            coverage_proven=False,
            attempt_count=0,
            available_at=now,
            lease_expires_at=None,
            accepted_at=now,
            persisted_at=None,
            circle_acknowledged_at=None,
            circle_covered_from=None,
            circle_covered_through=None,
            error_code=None,
        )
        db_session.add(batch)
        session.accepted_items += batch.accepted_items
        session.last_batch_ordinal = max(session.last_batch_ordinal or request.ordinal, request.ordinal)
        session.revision += 1
        session.updated_at = now
        db_session.commit()
        db_session.refresh(batch)
        return self._receipt(batch)

    def claim_available(
        self,
        db_session: DbSession,
        *,
        limit: int = 1,
        lease_seconds: int = 300,
        now: datetime | None = None,
    ) -> list[HistoricalSyncBatch]:
        current = now or datetime.now(timezone.utc)
        claimed = self.batches.claim_available(db_session, now=current, limit=limit)
        for batch in claimed:
            batch.state = HistoricalSyncBatchState.PROCESSING.value
            batch.attempt_count += 1
            batch.lease_expires_at = current + timedelta(seconds=lease_seconds)
            session = self.sessions.get(db_session, batch.session_id, for_update=True)
            if session is not None:
                if session.state in (
                    HistoricalSyncSessionState.ACCEPTED.value,
                    HistoricalSyncSessionState.PERSISTED.value,
                ):
                    session.state = HistoricalSyncSessionState.PROCESSING.value
                session.revision += 1
                session.updated_at = current
        db_session.commit()
        return claimed

    def fail_batch(
        self,
        db_session: DbSession,
        batch_id: UUID,
        *,
        error_code: str,
        max_attempts: int = 3,
        retry_delay_seconds: int = 30,
    ) -> HistoricalSyncBatch:
        """Retry failed leased work, then dead-letter it after a bounded number of claims."""
        batch = self.batches.get(db_session, batch_id, for_update=True)
        if batch is None:
            raise HistoricalSyncNotFoundError("Historical sync batch not found")
        if batch.state != HistoricalSyncBatchState.PROCESSING.value:
            raise HistoricalSyncTransitionError(f"Cannot fail a batch in {batch.state} state")
        session = self.sessions.get(db_session, batch.session_id, for_update=True)
        if session is None:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        now = datetime.now(timezone.utc)
        batch.error_code = error_code
        batch.lease_expires_at = None
        if batch.attempt_count >= max_attempts:
            batch.state = HistoricalSyncBatchState.DEAD_LETTER.value
            session.state = HistoricalSyncSessionState.FAILED.value
            session.error_code = "batch_dead_lettered"
            session.terminal_at = now
        else:
            batch.state = HistoricalSyncBatchState.ACCEPTED.value
            batch.available_at = now + timedelta(seconds=retry_delay_seconds)
            session.state = HistoricalSyncSessionState.ACCEPTED.value
        session.revision += 1
        session.updated_at = now
        if session.state == HistoricalSyncSessionState.FAILED.value:
            self._enqueue_session_outcome(db_session, session, session.state)
        db_session.commit()
        db_session.refresh(batch)
        return batch

    def acknowledge_empty_session(
        self,
        db_session: DbSession,
        session_id: UUID,
        *,
        covered_from: datetime | None,
        covered_through: datetime | None,
        commit: bool = True,
    ) -> HistoricalSyncSession:
        """Explicitly acknowledge Circle's materialization of a queried empty range."""
        session = self.sessions.get(db_session, session_id, for_update=True)
        if session is None:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        if (
            session.state in self._TERMINAL_SESSION_STATES
            and session.state != session.reported_terminal_state
        ):
            raise HistoricalSyncTransitionError(
                "A Circle acknowledgement cannot replace a terminal session outcome"
            )
        if (
            session.reported_terminal_state
            not in {HistoricalSyncSessionState.EMPTY.value, HistoricalSyncSessionState.CAPPED.value}
            or not session.discovery_complete
            or session.discovered_items != 0
            or session.accepted_items != 0
        ):
            raise HistoricalSyncTransitionError(
                "Only a zero-discovery empty or capped outcome accepts a session acknowledgement"
            )
        effective_from = max(session.requested_from, session.provider_available_from or session.requested_from)
        if covered_from > effective_from or covered_through < session.requested_to:
            raise HistoricalSyncConflictError("Empty acknowledgement must cover the effective requested range")
        if session.covered_from is not None or session.covered_through is not None:
            if session.covered_from != covered_from or session.covered_through != covered_through:
                raise HistoricalSyncConflictError("Empty acknowledgement conflicts with recorded coverage")
            return session
        session.covered_from = covered_from
        session.covered_through = covered_through
        session.state = session.reported_terminal_state
        now = datetime.now(timezone.utc)
        session.terminal_at = now
        session.revision += 1
        session.updated_at = now
        if commit:
            db_session.commit()
            db_session.refresh(session)
        else:
            db_session.flush()
        return session

    def mark_batch_persisted(
        self,
        db_session: DbSession,
        batch_id: UUID,
        *,
        session_id: UUID | None = None,
        persisted_items: int,
        rejected_items: int = 0,
        commit: bool = True,
        materialization_envelope: HistoricalSyncMaterializationEnvelope | None = None,
    ) -> HistoricalSyncBatch:
        """Record OW persistence without making any Circle-readiness claim."""
        batch = self.batches.get(db_session, batch_id, for_update=True)
        if batch is None:
            raise HistoricalSyncNotFoundError("Historical sync batch not found")
        if session_id is not None and batch.session_id != session_id:
            raise HistoricalSyncNotFoundError("Historical sync batch not found")
        if batch.state == HistoricalSyncBatchState.PERSISTED.value:
            if batch.persisted_items != persisted_items or batch.rejected_items != rejected_items:
                raise HistoricalSyncConflictError("Persisted batch outcome conflicts with the recorded outcome")
            if (
                materialization_envelope is not None
                and batch.coverage_proven != materialization_envelope.coverage_proven
            ):
                raise HistoricalSyncConflictError(
                    "Persisted batch coverage authority conflicts with the recorded outcome"
                )
            return batch
        if batch.state != HistoricalSyncBatchState.PROCESSING.value:
            raise HistoricalSyncTransitionError(f"Cannot persist a batch in {batch.state} state")
        if persisted_items < 0 or rejected_items < 0 or persisted_items + rejected_items != batch.accepted_items:
            raise HistoricalSyncConflictError("Persisted and rejected counts must account for every accepted item")

        session = self.sessions.get(db_session, batch.session_id, for_update=True)
        if session is None:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        now = (
            materialization_envelope.persisted_at
            if materialization_envelope is not None
            else datetime.now(timezone.utc)
        )
        batch.state = HistoricalSyncBatchState.PERSISTED.value
        batch.persisted_items = persisted_items
        batch.rejected_items = rejected_items
        batch.coverage_proven = (
            False
        )
        batch.persisted_at = now
        batch.lease_expires_at = None
        session.persisted_items += persisted_items
        session.rejected_items += rejected_items
        session.revision += 1
        session.updated_at = now
        if materialization_envelope is not None:
            envelope_payload = materialization_envelope.model_dump(mode="json")
            if (
                materialization_envelope.batch_id != batch.id
                or materialization_envelope.sync_session_id != session.id
                or materialization_envelope.payload_checksum != batch.payload_checksum
                or materialization_envelope.persisted_items != persisted_items
                or materialization_envelope.session_revision != session.revision
            ):
                raise HistoricalSyncConflictError(
                    "Materialization envelope does not match the persisted batch outcome"
                )
            existing_outbox = self.outbox.get_by_batch(db_session, batch.id, for_update=True)
            if existing_outbox is None:
                db_session.add(
                    HistoricalSyncOutbox(
                        id=uuid4(),
                        session_id=session.id,
                        batch_id=batch.id,
                        delivery_kind="batch_materialization",
                        delivery_idempotency_key=materialization_envelope.delivery_checksum,
                        payload=envelope_payload,
                        state="pending",
                        attempt_count=0,
                        available_at=now,
                        lease_expires_at=None,
                        delivered_at=None,
                        error_code=None,
                    )
                )
            elif existing_outbox.payload != envelope_payload:
                raise HistoricalSyncConflictError(
                    "Materialization envelope conflicts with the durable outbox"
                )
        db_session.flush()
        if session.state not in self._TERMINAL_SESSION_STATES and self._has_all_expected_batches_persisted(
            db_session, session
        ):
            session.state = HistoricalSyncSessionState.PERSISTED.value
        if commit:
            db_session.commit()
            db_session.refresh(batch)
        else:
            db_session.flush()
        return batch

    def acknowledge_circle_materialization(
        self,
        db_session: DbSession,
        batch_id: UUID,
        *,
        session_id: UUID | None = None,
        materialized_items: int,
        commit: bool = True,
    ) -> HistoricalSyncBatch:
        """Apply an explicit, idempotent Circle acknowledgement for a persisted batch."""
        batch = self.batches.get(db_session, batch_id, for_update=True)
        if batch is None:
            raise HistoricalSyncNotFoundError("Historical sync batch not found")
        if session_id is not None and batch.session_id != session_id:
            raise HistoricalSyncNotFoundError("Historical sync batch not found")
        if batch.state != HistoricalSyncBatchState.PERSISTED.value:
            raise HistoricalSyncTransitionError("Circle cannot acknowledge a batch before OW persistence")
        if materialized_items < 0 or materialized_items > batch.persisted_items:
            raise HistoricalSyncConflictError("Materialized count cannot exceed OW-persisted items")
        if batch.circle_acknowledged_at is not None:
            if batch.materialized_items != materialized_items:
                raise HistoricalSyncConflictError("Circle acknowledgement conflicts with the recorded acknowledgement")
            return batch

        session = self.sessions.get(db_session, batch.session_id, for_update=True)
        if session is None:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        now = datetime.now(timezone.utc)
        batch.materialized_items = materialized_items
        batch.circle_acknowledged_at = now
        batch.circle_covered_from = None
        batch.circle_covered_through = None
        session.materialized_items += materialized_items
        session.revision += 1
        session.updated_at = now
        self._advance_checkpoint_candidates(db_session, session)
        db_session.flush()
        if session.state not in self._TERMINAL_SESSION_STATES and self._has_all_expected_batches_persisted(
            db_session, session
        ):
            session.state = HistoricalSyncSessionState.PERSISTED.value
        if commit:
            db_session.commit()
            db_session.refresh(batch)
        else:
            db_session.flush()
        return batch

    def acknowledge_session_coverage(
        self,
        db_session: DbSession,
        session_id: UUID,
        *,
        covered_from: datetime,
        covered_through: datetime,
        commit: bool = True,
    ) -> HistoricalSyncSession:
        """Advance proven coverage only after Circle acknowledges the complete session pipeline."""
        session = self.sessions.get(db_session, session_id, for_update=True)
        if session is None:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        if session.provider != "apple" or session.scope_id != "apple_coaching_v1":
            raise HistoricalSyncConflictError("Only apple_coaching_v1 establishes coaching coverage")
        batches = self.batches.list_for_session(db_session, session.id)
        checkpoint = next(
            (
                item
                for item in reversed(session.checkpoints)
                if datetime.fromisoformat(str(item["covered_from"]).replace("Z", "+00:00"))
                == covered_from
                and datetime.fromisoformat(str(item["covered_through"]).replace("Z", "+00:00"))
                == covered_through
            ),
            None,
        )
        if checkpoint is None:
            raise HistoricalSyncTransitionError("Circle acknowledgement requires an immutable SDK checkpoint")
        outcomes = {item["type_identifier"]: item for item in checkpoint["type_outcomes"]}
        if set(outcomes) != set(session.requested_type_manifest):
            raise HistoricalSyncTransitionError("Every scoped type requires a terminal outcome")
        if any(item["state"] == HistoricalSyncTypeOutcomeState.RETRYABLE_FAILURE.value for item in outcomes.values()):
            raise HistoricalSyncTransitionError("Retryable type failure blocks coverage")
        intersection_from = max(
            datetime.fromisoformat(str(item["completed_from"]).replace("Z", "+00:00"))
            for item in outcomes.values()
        )
        intersection_through = min(
            datetime.fromisoformat(str(item["completed_through"]).replace("Z", "+00:00"))
            for item in outcomes.values()
        )
        if covered_from < intersection_from or covered_through > intersection_through:
            raise HistoricalSyncConflictError("Acknowledged range exceeds the completed type-range intersection")
        authoritative = {batch.ordinal: batch for batch in batches}
        checkpoint_batches: list[HistoricalSyncBatch] = []
        for receipt in checkpoint["batch_receipts"]:
            batch = authoritative.get(receipt["ordinal"])
            if batch is None or (
                batch.idempotency_key != receipt["idempotency_key"]
                or batch.payload_checksum != receipt["payload_checksum"]
            ):
                raise HistoricalSyncConflictError("Checkpoint receipts no longer match OW authority")
            checkpoint_batches.append(batch)
        if sum(batch.accepted_items for batch in checkpoint_batches) != checkpoint["discovered_items"]:
            raise HistoricalSyncConflictError("Checkpoint receipt counts no longer match OW authority")
        if any(batch.state != HistoricalSyncBatchState.PERSISTED.value for batch in checkpoint_batches):
            raise HistoricalSyncTransitionError("All accepted batches in the range must be persisted")
        if any(batch.circle_acknowledged_at is None for batch in checkpoint_batches):
            raise HistoricalSyncTransitionError("Circle must account for every accepted batch in the range")
        if session.covered_from is not None and (
            covered_from > session.covered_from
            or covered_through < (session.covered_through or covered_through)
        ):
            raise HistoricalSyncConflictError("Acknowledged coverage cannot move or shrink")
        session.covered_from = covered_from
        session.covered_through = covered_through
        session.coverage_proven = True
        session.checkpoints = [
            {**item, "state": "acknowledged"}
            if item["milestone_days"] == checkpoint["milestone_days"]
            else item
            for item in session.checkpoints
        ]
        session.revision += 1
        session.updated_at = datetime.now(timezone.utc)
        db_session.flush()
        complete = covered_from <= session.requested_from and covered_through >= session.requested_to
        if complete:
            session.state = HistoricalSyncSessionState.COMPLETE.value
            session.terminal_at = session.updated_at
            self._enqueue_session_outcome(
                db_session,
                session,
                HistoricalSyncSessionState.COMPLETE.value,
            )
        else:
            self._advance_checkpoint_candidates(db_session, session)
        if commit:
            db_session.commit()
            db_session.refresh(session)
        else:
            db_session.flush()
        return session

    def claim_materialization_outbox(
        self,
        db_session: DbSession,
        *,
        limit: int = 10,
        lease_seconds: int = 300,
        now: datetime | None = None,
    ) -> list[HistoricalSyncOutbox]:
        current = now or datetime.now(timezone.utc)
        claimed = self.outbox.claim_available(db_session, now=current, limit=limit)
        for delivery in claimed:
            delivery.state = "delivering"
            delivery.attempt_count += 1
            delivery.lease_expires_at = current + timedelta(seconds=lease_seconds)
        db_session.commit()
        return claimed

    def fail_materialization_delivery(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        error_code: str,
        retryable: bool,
        max_attempts: int = 8,
        retry_delay_seconds: int = 30,
    ) -> HistoricalSyncOutbox:
        delivery = (
            db_session.query(HistoricalSyncOutbox)
            .filter(HistoricalSyncOutbox.id == delivery_id)
            .with_for_update()
            .one_or_none()
        )
        if delivery is None:
            raise HistoricalSyncNotFoundError("Historical materialization delivery not found")
        if delivery.state == "delivered":
            return delivery
        now = datetime.now(timezone.utc)
        delivery.error_code = error_code
        delivery.lease_expires_at = None
        if not retryable or delivery.attempt_count >= max_attempts:
            delivery.state = "dead_letter"
        else:
            delivery.state = "pending"
            delivery.available_at = now + timedelta(seconds=retry_delay_seconds)
        db_session.commit()
        db_session.refresh(delivery)
        return delivery

    def complete_materialization_delivery(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        sync_session_id: UUID,
        batch_id: UUID,
        materialized_items: int,
        covered_from: datetime,
        covered_through: datetime,
    ) -> HistoricalSyncOutbox:
        delivery = (
            db_session.query(HistoricalSyncOutbox)
            .filter(HistoricalSyncOutbox.id == delivery_id)
            .with_for_update()
            .one_or_none()
        )
        if delivery is None or delivery.batch_id != batch_id:
            raise HistoricalSyncNotFoundError("Historical materialization delivery not found")
        if delivery.state == "delivered":
            return delivery
        if delivery.state != "delivering":
            raise HistoricalSyncTransitionError(
                f"Cannot complete a materialization delivery in {delivery.state} state"
            )
        self.acknowledge_circle_materialization(
            db_session,
            batch_id,
            session_id=sync_session_id,
            materialized_items=materialized_items,
            commit=False,
        )
        session = self.sessions.get(db_session, sync_session_id, for_update=True)
        if session is not None and session.state == HistoricalSyncSessionState.COMPLETE.value:
            self._enqueue_session_outcome(db_session, session, session.state)
        now = datetime.now(timezone.utc)
        delivery.state = "delivered"
        delivery.delivered_at = now
        delivery.lease_expires_at = None
        delivery.error_code = None
        db_session.commit()
        db_session.refresh(delivery)
        return delivery

    def complete_session_outcome_delivery(
        self,
        db_session: DbSession,
        delivery_id: UUID,
        *,
        sync_session_id: UUID,
        session_revision: int,
        materialized_items: int,
        covered_from: datetime | None,
        covered_through: datetime | None,
        replayed: bool,
    ) -> HistoricalSyncOutbox:
        """Atomically record a committed Circle outcome receipt and local delivery."""
        delivery = (
            db_session.query(HistoricalSyncOutbox)
            .filter(HistoricalSyncOutbox.id == delivery_id)
            .with_for_update()
            .one_or_none()
        )
        if (
            delivery is None
            or delivery.session_id != sync_session_id
            or delivery.delivery_kind != "session_outcome"
        ):
            raise HistoricalSyncNotFoundError("Historical session outcome delivery not found")
        if delivery.state == "delivered":
            return delivery
        if delivery.state != "delivering":
            raise HistoricalSyncTransitionError(
                f"Cannot complete a session outcome delivery in {delivery.state} state"
            )
        outcome = HistoricalSyncSessionOutcome.model_validate(delivery.payload)
        if session_revision < outcome.session_revision or (
            session_revision > outcome.session_revision and not replayed
        ):
            raise HistoricalSyncConflictError("Circle outcome acknowledgement revision does not match")
        stale_projection = session_revision > outcome.session_revision
        if not stale_projection and outcome.state in {"empty", "capped"}:
            session = self.sessions.get(db_session, sync_session_id, for_update=True)
            if session is None:
                raise HistoricalSyncNotFoundError("Historical sync session not found")
            if session.provider != "apple":
                if covered_from is None or covered_through is None:
                    raise HistoricalSyncConflictError(
                        "Circle omitted coverage for a non-Apple empty or capped outcome"
                    )
                self.acknowledge_empty_session(
                    db_session,
                    sync_session_id,
                    covered_from=covered_from,
                    covered_through=covered_through,
                    commit=False,
                )
        if not stale_projection and outcome.state == "coverage_candidate":
            if covered_from is None or covered_through is None:
                raise HistoricalSyncConflictError("Circle omitted the checkpoint coverage range")
            self.acknowledge_session_coverage(
                db_session,
                sync_session_id,
                covered_from=covered_from,
                covered_through=covered_through,
                commit=False,
            )
        session = self.sessions.get(db_session, sync_session_id, for_update=True)
        if session is None or materialized_items > session.persisted_items:
            raise HistoricalSyncConflictError("Circle outcome acknowledgement has invalid materialized count")
        delivery.state = "delivered"
        delivery.delivered_at = datetime.now(timezone.utc)
        delivery.lease_expires_at = None
        delivery.error_code = None
        db_session.commit()
        db_session.refresh(delivery)
        return delivery

    def _has_all_expected_batches_persisted(
        self, db_session: DbSession, session: HistoricalSyncSession
    ) -> bool:
        if not session.discovery_complete or session.final_batch_ordinal is None:
            return False
        batches = self.batches.list_for_session(db_session, session.id)
        if {batch.ordinal for batch in batches} != set(range(session.final_batch_ordinal + 1)):
            return False
        return (
            sum(batch.accepted_items for batch in batches) == session.discovered_items
            and all(batch.state == HistoricalSyncBatchState.PERSISTED.value for batch in batches)
        )

    def _has_acknowledged_contiguous_coverage(
        self, db_session: DbSession, session: HistoricalSyncSession
    ) -> bool:
        batches = self.batches.list_for_session(db_session, session.id)
        if not session.discovery_complete:
            return False
        if not batches:
            return session.discovered_items == 0 and session.final_batch_ordinal is None
        if session.final_batch_ordinal is None:
            return False
        if {batch.ordinal for batch in batches} != set(range(session.final_batch_ordinal + 1)):
            return False
        if sum(batch.accepted_items for batch in batches) != session.discovered_items:
            return False
        contiguous = self._contiguous_acknowledged_coverage(db_session, session)
        return contiguous is not None and contiguous[1] >= session.requested_to

    def _contiguous_acknowledged_coverage(
        self, db_session: DbSession, session: HistoricalSyncSession
    ) -> tuple[datetime, datetime] | None:
        effective_from = max(session.requested_from, session.provider_available_from or session.requested_from)
        cursor = effective_from
        for batch in self.batches.list_for_session(db_session, session.id):
            if (
                batch.state != HistoricalSyncBatchState.PERSISTED.value
                or not batch.coverage_proven
                or batch.circle_acknowledged_at is None
                or batch.circle_covered_from is None
                or batch.circle_covered_through is None
            ):
                continue
            if batch.circle_covered_through <= cursor:
                continue
            if batch.circle_covered_from > cursor:
                break
            cursor = max(cursor, batch.circle_covered_through)
        return (effective_from, cursor) if cursor > effective_from else None

    def transition_session(
        self,
        db_session: DbSession,
        session_id: UUID,
        target: HistoricalSyncSessionState,
        *,
        error_code: str | None = None,
    ) -> HistoricalSyncSession:
        session = self.sessions.get(db_session, session_id, for_update=True)
        if session is None:
            raise HistoricalSyncNotFoundError("Historical sync session not found")
        if target.value == session.state:
            return session
        if target in (HistoricalSyncSessionState.EMPTY, HistoricalSyncSessionState.CAPPED):
            if session.reported_terminal_state == target.value:
                return session
            if session.reported_terminal_state is not None:
                raise HistoricalSyncTransitionError("A different transport outcome is already recorded")
            if not session.discovery_complete:
                raise HistoricalSyncTransitionError("A terminal transport outcome requires a final discovery manifest")
            if target == HistoricalSyncSessionState.EMPTY and (
                session.discovered_items != 0 or session.accepted_items != 0
            ):
                raise HistoricalSyncTransitionError("Only a zero-discovery session can report empty")
            if target == HistoricalSyncSessionState.CAPPED and session.provider_available_from is None:
                raise HistoricalSyncTransitionError("A capped outcome requires provider_available_from")
            session.reported_terminal_state = target.value
            session.revision += 1
            session.updated_at = datetime.now(timezone.utc)
            self._enqueue_session_outcome(db_session, session, target.value)
            db_session.commit()
            db_session.refresh(session)
            return session
        if target.value not in self._SESSION_TRANSITIONS[session.state]:
            raise HistoricalSyncTransitionError(f"Cannot transition session from {session.state} to {target.value}")
        if target == HistoricalSyncSessionState.COMPLETE and session.provider == "apple":
            raise HistoricalSyncTransitionError(
                "Apple completion advances only through an acknowledged coaching checkpoint"
            )
        if target == HistoricalSyncSessionState.COMPLETE and not self._has_acknowledged_contiguous_coverage(
            db_session, session
        ):
            raise HistoricalSyncTransitionError(
                "Session cannot complete before explicit Circle acknowledgement of contiguous coverage"
            )
        now = datetime.now(timezone.utc)
        session.state = target.value
        session.error_code = error_code
        session.revision += 1
        session.updated_at = now
        if target not in (
            HistoricalSyncSessionState.ACCEPTED,
            HistoricalSyncSessionState.PROCESSING,
            HistoricalSyncSessionState.PERSISTED,
            HistoricalSyncSessionState.PAUSED,
        ):
            session.terminal_at = now
        if target in {
            HistoricalSyncSessionState.FAILED,
            HistoricalSyncSessionState.COMPLETE,
            HistoricalSyncSessionState.CANCELLED,
            HistoricalSyncSessionState.PAUSED,
            HistoricalSyncSessionState.EXPIRED,
        }:
            self._enqueue_session_outcome(db_session, session, target.value)
        db_session.commit()
        db_session.refresh(session)
        return session


historical_sync_service = HistoricalSyncService()
