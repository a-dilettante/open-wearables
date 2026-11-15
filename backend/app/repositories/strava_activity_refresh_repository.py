"""Database operations for owner-scoped Strava demand-refresh attempts."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Literal
from uuid import UUID, uuid4

from fastapi import HTTPException
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.database import DbSession
from app.models import (
    DataSource,
    EventRecord,
    StravaActivityRefresh,
    UserConnection,
    WorkoutDetailRevisionOutbox,
)
from app.repositories.user_connection_repository import UserConnectionRepository
from app.repositories.workout_detail_generation_repository import WorkoutDetailGenerationRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import EventCategory, ProviderName
from app.schemas.providers.strava.refresh import STRAVA_REFRESH_TTL
from app.services.workout_owned_detail.strava_publication import (
    clock_matches_event,
    payload_hash,
    publish_strava_refresh_generation,
    validated_activity_clock,
)
from app.soft_delete import INCLUDE_DELETED
from app.utils.structured_logging import log_structured

logger = logging.getLogger(__name__)

ComponentStatus = Literal["ready", "empty", "failed", "unavailable"]

if TYPE_CHECKING:
    from app.services.providers.api_client_fork import AuthenticatedJsonResponse


class StravaActivityRefreshRepository:
    """Own receipt queries, leases, publication locks, and durable commits."""

    def __init__(self) -> None:
        self.connections = UserConnectionRepository()
        self.generations = WorkoutDetailGenerationRepository()

    def receipt_by_key(
        self,
        db: DbSession,
        user_id: UUID,
        activity_id: str,
        refresh_id: str,
        *,
        lock: bool = False,
    ) -> StravaActivityRefresh | None:
        statement = (
            select(StravaActivityRefresh)
            .where(
                StravaActivityRefresh.user_id == user_id,
                StravaActivityRefresh.provider_activity_id == activity_id,
                StravaActivityRefresh.idempotency_key == refresh_id,
            )
            .execution_options(populate_existing=True)
        )
        if lock:
            statement = statement.with_for_update()
        return db.scalar(statement)

    def find_activity(
        self, db: DbSession, user_id: UUID, activity_id: str
    ) -> tuple[EventRecord | None, DataSource | None]:
        matches = list(
            db.execute(
                select(EventRecord, DataSource)
                .join(DataSource, EventRecord.data_source_id == DataSource.id)
                .where(
                    EventRecord.external_id == activity_id,
                    EventRecord.category == EventCategory.WORKOUT,
                    DataSource.user_id == user_id,
                    DataSource.provider == ProviderName.STRAVA,
                )
                .execution_options(**{INCLUDE_DELETED: True})
            ).all()
        )
        if len(matches) > 1:
            raise HTTPException(status_code=409, detail="source_activity_identity_ambiguous")
        if not matches:
            return None, None
        record, source = matches[0]
        return record, source

    def connection_for_user(self, db: DbSession, user_id: UUID) -> UserConnection | None:
        return self.connections.get_by_user_and_provider(db, user_id, ProviderName.STRAVA.value)

    def claim(
        self,
        db: DbSession,
        record: EventRecord,
        connection: UserConnection,
        *,
        user_id: UUID,
        activity_id: str,
        idempotency_key: str,
        connection_revision: str,
        lease_seconds: int,
        prior: StravaActivityRefresh | None,
    ) -> tuple[StravaActivityRefresh, UUID | None, bool]:
        """Create or reclaim one persisted attempt before provider I/O."""
        now = datetime.now(timezone.utc)
        lease_token = uuid4()
        if prior is not None and prior.status == "running":
            prior.lease_token = lease_token
            prior.lease_expires_at = now + timedelta(seconds=lease_seconds)
            prior.attempt_count += 1
            prior.event_record_id = record.id
            prior.user_connection_id = connection.id
            prior.connection_revision = connection_revision
            prior.reason_code = None
            db.add(prior)
            db.commit()
            return prior, lease_token, True

        active = db.scalar(
            select(StravaActivityRefresh)
            .where(
                StravaActivityRefresh.user_id == user_id,
                StravaActivityRefresh.provider_activity_id == activity_id,
                StravaActivityRefresh.status == "running",
            )
            .with_for_update()
        )
        # The active-row lock may wait past its original lease deadline.
        now = datetime.now(timezone.utc)
        if active is not None and active.lease_expires_at and active.lease_expires_at > now:
            retry_after = max(1, int((active.lease_expires_at - now).total_seconds()))
            db.rollback()
            raise HTTPException(
                status_code=409,
                detail="source_refresh_in_progress",
                headers={"Retry-After": str(retry_after)},
            )
        if active is not None:
            self._terminalize_lease(active, now, "lease_expired")

        row = prior or StravaActivityRefresh(
            id=uuid4(),
            user_id=user_id,
            event_record_id=record.id,
            user_connection_id=connection.id,
            provider_activity_id=activity_id,
            idempotency_key=idempotency_key,
            connection_revision=connection_revision,
            status="running",
            requested_at=now,
            completed_at=None,
            lease_token=lease_token,
            lease_expires_at=now + timedelta(seconds=lease_seconds),
            attempt_count=1,
            retry_after_s=None,
            reason_code=None,
            detail_status="failed",
            detail_fetched_at=None,
            detail_expires_at=None,
            detail_generation_id=None,
            detail_content_hash=None,
            detail_payload=None,
            streams_status="failed",
            streams_fetched_at=None,
            streams_expires_at=None,
            streams_generation_id=None,
            streams_content_hash=None,
            streams_payload=None,
        )
        if prior is not None:
            prior.status = "running"
            prior.completed_at = None
            prior.lease_token = lease_token
            prior.lease_expires_at = now + timedelta(seconds=lease_seconds)
            prior.attempt_count += 1
            prior.event_record_id = record.id
            prior.user_connection_id = connection.id
            prior.connection_revision = connection_revision
            prior.reason_code = None
            prior.retry_after_s = None
            row = prior
        db.add(row)
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            committed_key = self.receipt_by_key(db, user_id, activity_id, idempotency_key)
            if committed_key is not None:
                return committed_key, None, False
            current = db.scalar(
                select(StravaActivityRefresh).where(
                    StravaActivityRefresh.user_id == user_id,
                    StravaActivityRefresh.provider_activity_id == activity_id,
                    StravaActivityRefresh.status == "running",
                )
            )
            if current is not None:
                retry_after = (
                    max(1, int((current.lease_expires_at - now).total_seconds()))
                    if current.lease_expires_at is not None
                    else 30
                )
                raise HTTPException(
                    status_code=409,
                    detail="source_refresh_in_progress",
                    headers={"Retry-After": str(retry_after)},
                )
            raise HTTPException(status_code=409, detail="source_refresh_conflict")
        return row, lease_token, True

    def commit_unavailable(
        self,
        db: DbSession,
        record: EventRecord,
        *,
        user_id: UUID,
        activity_id: str,
        idempotency_key: str,
        connection: UserConnection | None,
        connection_revision: str | None,
        reason: str,
        prior: StravaActivityRefresh | None,
    ) -> StravaActivityRefresh:
        now = datetime.now(timezone.utc)
        row = prior or StravaActivityRefresh(
            id=uuid4(),
            user_id=user_id,
            event_record_id=record.id,
            user_connection_id=connection.id if connection else None,
            provider_activity_id=activity_id,
            idempotency_key=idempotency_key,
            connection_revision=connection_revision,
            status="unavailable",
            requested_at=now,
            completed_at=now,
            lease_token=None,
            lease_expires_at=None,
            attempt_count=1,
            retry_after_s=None,
            reason_code=reason,
            detail_status="unavailable",
            detail_fetched_at=None,
            detail_expires_at=None,
            detail_generation_id=None,
            detail_content_hash=None,
            detail_payload=None,
            streams_status="unavailable",
            streams_fetched_at=None,
            streams_expires_at=None,
            streams_generation_id=None,
            streams_content_hash=None,
            streams_payload=None,
        )
        if prior is not None:
            prior.event_record_id = record.id
            prior.user_connection_id = connection.id if connection else prior.user_connection_id
            prior.connection_revision = connection_revision
            prior.status = "unavailable"
            prior.completed_at = now
            prior.lease_token = None
            prior.lease_expires_at = None
            prior.reason_code = reason
            prior.detail_status = "unavailable"
            prior.detail_payload = None
            prior.streams_status = "unavailable"
            prior.streams_payload = None
        db.add(row)
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            row = self.receipt_by_key(db, user_id, activity_id, idempotency_key)
            if row is None:
                raise
        return row

    def complete_unavailable(
        self,
        db: DbSession,
        row: StravaActivityRefresh,
        *,
        reason: str,
        connection_revision: str | None,
    ) -> StravaActivityRefresh:
        now = datetime.now(timezone.utc)
        row.status = "unavailable"
        row.completed_at = now
        row.lease_token = None
        row.lease_expires_at = None
        row.connection_revision = connection_revision
        row.reason_code = reason
        row.detail_status = "unavailable"
        row.detail_payload = None
        row.streams_status = "unavailable"
        row.streams_payload = None
        db.commit()
        return row

    def finish(
        self,
        db: DbSession,
        *,
        row_id: UUID,
        lease_token: UUID,
        user_id: UUID,
        activity_id: str,
        connection_id: UUID,
        connection_revision: str,
        detail: AuthenticatedJsonResponse | None,
        detail_failure: str | None,
        detail_retry_after: int | None,
        streams: AuthenticatedJsonResponse | None,
        streams_failure: str | None,
        streams_retry_after: int | None,
    ) -> tuple[StravaActivityRefresh, str | None]:
        """Fence and atomically publish generations, receipt, and outbox."""
        db.expire_all()
        row = db.scalar(select(StravaActivityRefresh).where(StravaActivityRefresh.id == row_id).with_for_update())
        if row is None:
            raise HTTPException(status_code=409, detail="source_refresh_lease_lost")
        now = datetime.now(timezone.utc)
        if row.status != "running" or row.lease_token != lease_token:
            db.rollback()
            current = db.get(StravaActivityRefresh, row_id)
            if current is None:
                raise HTTPException(status_code=409, detail="source_refresh_lease_lost")
            return current, self.authority_loss_reason(db, current)
        if row.lease_expires_at is None or row.lease_expires_at <= now:
            self._terminalize_lease(row, now, "lease_expired")
            db.commit()
            return row, self.authority_loss_reason(db, row)

        owner_row = db.execute(
            select(EventRecord, DataSource)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .where(
                EventRecord.id == row.event_record_id,
                EventRecord.external_id == activity_id,
                DataSource.user_id == user_id,
                DataSource.provider == ProviderName.STRAVA,
            )
            .execution_options(**{INCLUDE_DELETED: True, "populate_existing": True})
            .with_for_update(of=(EventRecord, DataSource))
        ).one_or_none()
        connection = db.scalar(
            select(UserConnection)
            .where(UserConnection.id == connection_id, UserConnection.user_id == user_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        # Row locks can outlast a lease; check the UTC clock only after all
        # identity and authorization fences are held.
        now = datetime.now(timezone.utc)
        if row.lease_expires_at is None or row.lease_expires_at <= now:
            self._terminalize_lease(row, now, "lease_expired")
            db.commit()
            return row, self.authority_loss_reason(db, row)
        if (
            owner_row is None
            or owner_row[0].deleted_at is not None
            or owner_row[1].user_connection_id != connection_id
            or connection is None
            or connection.status != ConnectionStatus.ACTIVE
            or self.connection_revision(connection) != connection_revision
        ):
            row.status = "unavailable"
            row.completed_at = now
            row.lease_token = None
            row.lease_expires_at = None
            row.reason_code = (
                "source_deleted"
                if owner_row is None or owner_row[0].deleted_at is not None
                else "connection_revoked"
                if connection is None or connection.status == ConnectionStatus.REVOKED
                else "authorization_required"
                if connection.status == ConnectionStatus.EXPIRED
                else "source_or_connection_changed"
            )
            row.detail_status = "unavailable"
            row.detail_payload = None
            row.streams_status = "unavailable"
            row.streams_payload = None
            row.retry_after_s = None
            db.commit()
            log_structured(
                logger,
                "warning",
                "Discarded Strava refresh after source authority changed",
                action="strava_refresh_fenced",
                refresh_id=str(row.id),
                user_id=str(user_id),
            )
            return row, self.authority_loss_reason(db, row)

        if detail is not None and not row.requested_at <= detail.received_at <= now:
            detail, detail_failure = None, "invalid_provider_response"
        if streams is not None and not row.requested_at <= streams.received_at <= now:
            streams, streams_failure = None, "invalid_provider_response"

        # The parent is locked above. A fresh detail hash cannot attest native
        # offsets anchored to a different or unproved event clock.
        if detail is not None:
            payload = detail.payload
            clock = (
                validated_activity_clock(payload.get("start_date"), payload.get("elapsed_time"))
                if isinstance(payload, dict)
                else None
            )
            if clock is None or not clock_matches_event(clock, owner_row[0]):
                failure = "invalid_provider_response" if clock is None else "source_clock_changed"
                detail, detail_failure = None, failure
                streams, streams_failure = None, failure
        elif streams is not None:
            streams, streams_failure = None, "native_clock_unproved"

        detail_status, detail_fetched, detail_expiry, detail_payload, detail_hash = self._component_values(
            detail, detail_failure, now, is_detail=True
        )
        streams_status, streams_fetched, streams_expiry, streams_payload, streams_hash = self._component_values(
            streams, streams_failure, now, is_detail=False
        )
        accepted = detail_status in {"ready", "empty"} or streams_status in {"ready", "empty"}
        retry_values = [value for value in (detail_retry_after, streams_retry_after) if value is not None]
        retry_after_s = max(retry_values) if retry_values else None

        all_success = detail_status in {"ready", "empty"} and streams_status in {"ready", "empty"}
        any_unavailable = detail_status == "unavailable" or streams_status == "unavailable"
        if all_success:
            status_value = "succeeded"
        elif accepted:
            status_value = "partial"
        elif any_unavailable:
            status_value = "unavailable"
        else:
            status_value = "failed"

        if accepted:
            generation = publish_strava_refresh_generation(
                db,
                self.generations,
                owner_row[0],
                user_id=user_id,
                refresh_id=row.idempotency_key,
                connection_revision=connection_revision,
                detail_content_hash=detail_hash,
                streams_payload=streams_payload if streams_status in {"ready", "empty"} else None,
                streams_fetched_at=streams_fetched,
                streams_expires_at=streams_expiry,
                streams_replaced=streams_status in {"ready", "empty"},
                now=now,
            )
            self.generations.add_outbox_event(
                db,
                WorkoutDetailRevisionOutbox(
                    id=uuid4(),
                    event_record_id=owner_row[0].id,
                    generation_id=generation.id,
                    event_type="published",
                    payload={
                        "user_id": str(user_id),
                        "event_record_id": str(owner_row[0].id),
                        "generation_id": str(generation.id),
                        "generation_number": generation.generation_number,
                        "root_content_hash": generation.root_content_hash,
                        "schema_version": generation.schema_version,
                        "provider": "strava",
                        "deleted": False,
                    },
                ),
            )
            row.detail_generation_id = generation.id if detail_status in {"ready", "empty"} else None
            row.streams_generation_id = generation.id if streams_status in {"ready", "empty"} else None

        row.status = status_value
        row.completed_at = now
        row.lease_token = None
        row.lease_expires_at = None
        row.retry_after_s = retry_after_s
        row.connection_revision = connection_revision
        row.reason_code = self._receipt_reason(detail_failure, streams_failure, accepted)
        row.detail_status = detail_status
        row.detail_fetched_at = detail_fetched
        row.detail_expires_at = detail_expiry
        row.detail_content_hash = detail_hash
        row.detail_payload = detail_payload
        row.streams_status = streams_status
        row.streams_fetched_at = streams_fetched
        row.streams_expires_at = streams_expiry
        row.streams_content_hash = streams_hash
        row.streams_payload = streams_payload
        db.commit()
        log_structured(
            logger,
            "info" if status_value in {"succeeded", "partial"} else "warning",
            "Committed Strava activity refresh receipt",
            action="strava_refresh_completed",
            refresh_id=str(row.id),
            user_id=str(user_id),
            status=status_value,
            detail_status=detail_status,
            streams_status=streams_status,
        )
        return row, self.authority_loss_reason(db, row)

    def receipt_state(
        self,
        db: DbSession,
        row: StravaActivityRefresh,
        *,
        release_lock: bool = False,
    ) -> tuple[StravaActivityRefresh, str | None]:
        """Return persisted receipt identity and current authorization loss."""
        db.refresh(row)
        authority_loss = self.authority_loss_reason(db, row)
        if release_lock:
            db.commit()
        return row, authority_loss

    def authority_loss_reason(self, db: DbSession, row: StravaActivityRefresh) -> str | None:
        """Return the current loss reason, or None while its source is valid."""
        if row.event_record_id is None:
            return "source_deleted"
        owner_row = db.execute(
            select(EventRecord, DataSource)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .where(
                EventRecord.id == row.event_record_id,
                EventRecord.external_id == row.provider_activity_id,
                DataSource.user_id == row.user_id,
                DataSource.provider == ProviderName.STRAVA,
            )
            .execution_options(**{INCLUDE_DELETED: True, "populate_existing": True})
        ).one_or_none()
        if owner_row is None or owner_row[0].deleted_at is not None:
            return "source_deleted"
        if row.status in {"succeeded", "partial"}:
            clock_values = db.execute(
                select(
                    StravaActivityRefresh.detail_payload["start_date"],
                    StravaActivityRefresh.detail_payload["elapsed_time"],
                ).where(StravaActivityRefresh.id == row.id)
            ).one()
            clock = validated_activity_clock(*clock_values)
            if row.detail_status != "ready" or clock is None:
                return "native_clock_unproved"
            if not clock_matches_event(clock, owner_row[0]):
                return "source_clock_changed"
            latest_clock_change = db.scalar(
                select(StravaActivityRefresh.completed_at)
                .where(
                    StravaActivityRefresh.user_id == row.user_id,
                    StravaActivityRefresh.event_record_id == row.event_record_id,
                    StravaActivityRefresh.provider_activity_id == row.provider_activity_id,
                    StravaActivityRefresh.reason_code == "source_clock_changed",
                    StravaActivityRefresh.completed_at.is_not(None),
                )
                .order_by(StravaActivityRefresh.completed_at.desc(), StravaActivityRefresh.id.desc())
                .limit(1)
            )
            if latest_clock_change is not None and (
                row.completed_at is None or row.completed_at <= latest_clock_change
            ):
                return "source_clock_changed"
        if row.user_connection_id is None:
            return "connection_revoked" if owner_row[1].user_connection_id is None else "source_or_connection_changed"
        if owner_row[1].user_connection_id != row.user_connection_id:
            return "source_or_connection_changed"
        connection = db.scalar(
            select(UserConnection)
            .where(
                UserConnection.id == row.user_connection_id,
                UserConnection.user_id == row.user_id,
            )
            .execution_options(populate_existing=True)
        )
        if connection is None or connection.status == ConnectionStatus.REVOKED:
            return "connection_revoked"
        if connection.status == ConnectionStatus.EXPIRED:
            return "authorization_required"
        if connection.status != ConnectionStatus.ACTIVE:
            return "authorization_required"
        if self.connection_revision(connection) == row.connection_revision:
            return None
        return "source_or_connection_changed"

    @staticmethod
    def connection_revision(connection: UserConnection | None) -> str | None:
        if connection is None:
            return None
        return f"{connection.id}:{connection.authorization_version}"

    @staticmethod
    def _terminalize_lease(row: StravaActivityRefresh, now: datetime, reason: str) -> None:
        row.status = "failed"
        row.completed_at = now
        row.lease_token = None
        row.lease_expires_at = None
        row.reason_code = reason
        row.detail_status = "failed"
        row.detail_payload = None
        row.streams_status = "failed"
        row.streams_payload = None

    @staticmethod
    def _component_values(
        response: AuthenticatedJsonResponse | None,
        failure: str | None,
        now: datetime,
        *,
        is_detail: bool,
    ) -> tuple[ComponentStatus, datetime | None, datetime | None, dict[str, Any] | None, str | None]:
        if response is not None and isinstance(response.payload, dict):
            fetched_at = response.received_at.astimezone(timezone.utc)
            expires_at = fetched_at + STRAVA_REFRESH_TTL
            payload = response.payload
            empty = not is_detail and not any(
                isinstance(value, dict)
                and isinstance(value.get("data"), list)
                and any(item is not None for item in value["data"])
                for key, value in payload.items()
                if key != "time"
            )
            return ("empty" if empty else "ready"), fetched_at, expires_at, payload, payload_hash(payload)
        status_value: ComponentStatus = (
            "unavailable"
            if failure
            in {
                "activity_unavailable",
                "authorization_required",
                "identity_mismatch",
                "source_deleted",
                "source_or_connection_changed",
            }
            else "failed"
        )
        return status_value, None, None, None, None

    @staticmethod
    def _receipt_reason(detail_failure: str | None, streams_failure: str | None, accepted: bool) -> str | None:
        failures = [failure for failure in (detail_failure, streams_failure) if failure]
        if not failures:
            return None
        if accepted:
            return (
                "component_unavailable"
                if any(
                    failure in {"activity_unavailable", "authorization_required", "identity_mismatch"}
                    for failure in failures
                )
                else "component_fetch_failed"
            )
        priority = (
            "identity_mismatch",
            "authorization_required",
            "activity_unavailable",
            "rate_limited",
            "provider_error",
        )
        return next((failure for failure in priority if failure in failures), failures[0])


__all__ = ["StravaActivityRefreshRepository"]
