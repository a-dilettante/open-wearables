"""Durable, owner-scoped refreshes for one exact Strava activity."""

from __future__ import annotations

import hashlib
import logging
import math
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import cast
from uuid import UUID

from fastapi import HTTPException

from app.database import DbSession
from app.models import StravaActivityRefresh, UserConnection
from app.repositories.strava_activity_refresh_repository import StravaActivityRefreshRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.providers.strava.activity_import import ActivityJSON
from app.schemas.providers.strava.refresh import (
    RefreshStatus,
    StravaActivityRefreshReceipt,
    StravaRefreshComponent,
    StravaRefreshComponents,
)
from app.services.providers.api_client_fork import AuthenticatedJsonResponse
from app.services.providers.strava.refresh_fetch import StravaRefreshFetcher
from app.services.providers.strava.strategy import StravaStrategy
from app.services.providers.strava.workouts import StravaWorkouts
from app.services.workout_owned_detail.strava_publication import (
    MAX_STREAM_POINTS,
    payload_hash,
    validated_activity_clock,
)
from app.utils.structured_logging import log_structured

logger = logging.getLogger(__name__)

LEASE_SECONDS = 85
DEFAULT_RETRY_AFTER_SECONDS = 30
MAX_RETRY_AFTER_SECONDS = 86_400

STRAVA_STREAM_KEYS = frozenset(
    {"time", "heartrate", "velocity_smooth", "cadence", "watts", "altitude", "distance", "grade_smooth", "latlng"}
)
NONNEGATIVE_STREAM_KEYS = frozenset({"velocity_smooth", "cadence", "watts", "distance"})


class StravaActivityRefreshService:
    """Fetch, receipt and publish Strava components without a network-held DB lock."""

    def __init__(self) -> None:
        self.repository = StravaActivityRefreshRepository()
        workouts = StravaStrategy().workouts
        if not isinstance(workouts, StravaWorkouts):
            raise TypeError("Strava strategy has no Strava workouts service")
        # The fetcher keeps the ``workouts`` name its tests patch: it is the Strava workouts service's
        # bounded refresh client.
        self.workouts = StravaRefreshFetcher(workouts)

    def refresh(
        self,
        db: DbSession,
        user_id: UUID,
        activity_id: str,
        idempotency_key: str,
    ) -> StravaActivityRefreshReceipt:
        """Return the committed receipt or execute a newly leased bounded fetch."""
        activity_id = activity_id.strip()
        idempotency_key = idempotency_key.strip()
        if not activity_id.isdecimal() or len(activity_id) > 100 or not idempotency_key:
            raise HTTPException(status_code=404, detail="source_activity_not_found")
        if len(idempotency_key) > 255:
            raise HTTPException(status_code=400, detail="idempotency_key_too_long")

        existing = self.repository.receipt_by_key(db, user_id, activity_id, idempotency_key, lock=True)
        if existing is not None:
            now = datetime.now(timezone.utc)
            if existing.status != "running" or (existing.lease_expires_at and existing.lease_expires_at > now):
                row, authority_loss = self.repository.receipt_state(db, existing, release_lock=True)
                return self._receipt_response(db, row, authority_loss)

        record, source = self.repository.find_activity(db, user_id, activity_id)
        if record is None or source is None:
            # A prior durable attempt is enough to report its source loss. A
            # never-seen id remains indistinguishable from another user's id.
            if existing is None:
                raise HTTPException(status_code=404, detail="source_activity_not_found")
            row = self.repository.complete_unavailable(
                db,
                existing,
                reason="source_deleted",
                connection_revision=existing.connection_revision,
            )
            return self._receipt_response(db, row, "source_deleted")
        if record.deleted_at is not None:
            row = self.repository.commit_unavailable(
                db,
                record,
                user_id=user_id,
                activity_id=activity_id,
                idempotency_key=idempotency_key,
                connection=None,
                connection_revision=None,
                reason="source_deleted",
                prior=existing,
            )
            return self._receipt_response(db, row, "source_deleted")

        connection = self.repository.connection_for_user(db, user_id)
        if (
            connection is None
            or connection.status != ConnectionStatus.ACTIVE
            or source.user_connection_id is None
            or source.user_connection_id != connection.id
        ):
            reason = (
                "connection_revoked"
                if connection is None or connection.status == ConnectionStatus.REVOKED
                else "authorization_required"
                if connection.status == ConnectionStatus.EXPIRED
                else "source_or_connection_changed"
            )
            row = self.repository.commit_unavailable(
                db,
                record,
                user_id=user_id,
                activity_id=activity_id,
                idempotency_key=idempotency_key,
                connection=connection,
                connection_revision=self._connection_revision(connection),
                reason=reason,
                prior=existing,
            )
            row, authority_loss = self.repository.receipt_state(db, row)
            return self._receipt_response(db, row, authority_loss or reason)

        claim_revision = f"{connection.id}:{connection.authorization_version}"
        row, lease_token, should_run = self.repository.claim(
            db,
            record,
            connection,
            user_id=user_id,
            activity_id=activity_id,
            idempotency_key=idempotency_key,
            connection_revision=claim_revision,
            lease_seconds=LEASE_SECONDS,
            prior=existing,
        )
        if not should_run or lease_token is None:
            row, authority_loss = self.repository.receipt_state(db, row)
            return self._receipt_response(db, row, authority_loss)

        # The claim is committed before either call. Provider I/O is deliberately
        # outside row locks; final publication locks and revalidates authority.
        claim_revision = row.connection_revision or claim_revision
        correlation_id = hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:16]
        detail, detail_failure, detail_retry_after = self._fetch_detail(
            db, user_id, activity_id, connection, correlation_id
        )
        if detail is None:
            streams, streams_failure, streams_retry_after = None, detail_failure, detail_retry_after
        else:
            streams, streams_failure, streams_retry_after = self._fetch_streams(
                db, user_id, activity_id, correlation_id
            )

        row, authority_loss = self.repository.finish(
            db,
            row_id=row.id,
            lease_token=lease_token,
            user_id=user_id,
            activity_id=activity_id,
            connection_id=connection.id,
            connection_revision=claim_revision,
            detail=detail,
            detail_failure=detail_failure,
            detail_retry_after=detail_retry_after,
            streams=streams,
            streams_failure=streams_failure,
            streams_retry_after=streams_retry_after,
        )
        return self._receipt_response(db, row, authority_loss)

    def get_receipt(
        self,
        db: DbSession,
        user_id: UUID,
        activity_id: str,
        refresh_id: str,
    ) -> StravaActivityRefreshReceipt:
        """Resolve one idempotency key for the same owner and exact activity."""
        row = self.repository.receipt_by_key(db, user_id, activity_id, refresh_id)
        if row is None:
            raise HTTPException(status_code=404, detail="source_refresh_not_found")
        row, authority_loss = self.repository.receipt_state(db, row)
        return self._receipt_response(db, row, authority_loss)

    @staticmethod
    def _connection_revision(connection: UserConnection | None) -> str | None:
        if connection is None:
            return None
        return f"{connection.id}:{connection.authorization_version}"

    def _fetch_detail(
        self,
        db: DbSession,
        user_id: UUID,
        activity_id: str,
        connection: UserConnection,
        correlation_id: str,
    ) -> tuple[AuthenticatedJsonResponse | None, str | None, int | None]:
        try:
            result = self.workouts.fetch_refresh_detail(db, user_id, activity_id)
        except HTTPException as exc:
            failure = self._failure_reason(exc)
            self._observe_provider_fetch("detail", correlation_id, failure)
            return None, failure, self._retry_after_header(exc)
        except Exception:
            self._observe_provider_fetch("detail", correlation_id, "provider_error")
            return None, "provider_error", None
        payload = result.payload
        if not isinstance(payload, dict):
            self._observe_provider_fetch("detail", correlation_id, "invalid_provider_response")
            return None, "invalid_provider_response", None
        provider_id = payload.get("id")
        if provider_id is None or str(provider_id) != activity_id:
            self._observe_provider_fetch("detail", correlation_id, "identity_mismatch")
            return None, "identity_mismatch", None
        athlete = payload.get("athlete")
        if (
            isinstance(athlete, dict)
            and athlete.get("id") is not None
            and connection.provider_user_id is not None
            and str(athlete["id"]) != str(connection.provider_user_id)
        ):
            self._observe_provider_fetch("detail", correlation_id, "identity_mismatch")
            return None, "identity_mismatch", None
        try:
            # Validate required fields before accepting a fresh detail epoch.
            ActivityJSON.model_validate(payload)
            if validated_activity_clock(payload.get("start_date"), payload.get("elapsed_time")) is None:
                raise ValueError("invalid_provider_clock")
            payload_hash(payload)
        except Exception:
            self._observe_provider_fetch("detail", correlation_id, "invalid_provider_response")
            return None, "invalid_provider_response", None
        self._observe_provider_fetch("detail", correlation_id, "ready")
        return result, None, None

    def _fetch_streams(
        self,
        db: DbSession,
        user_id: UUID,
        activity_id: str,
        correlation_id: str,
    ) -> tuple[AuthenticatedJsonResponse | None, str | None, int | None]:
        try:
            result = self.workouts.fetch_refresh_streams(db, user_id, activity_id)
        except HTTPException as exc:
            failure = self._failure_reason(exc)
            self._observe_provider_fetch("streams", correlation_id, failure)
            return None, failure, self._retry_after_header(exc)
        except Exception:
            self._observe_provider_fetch("streams", correlation_id, "provider_error")
            return None, "provider_error", None
        if not isinstance(result.payload, dict):
            self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
            return None, "invalid_provider_response", None
        has_measurements = False
        try:
            # JSON normalization rejects non-finite numbers and non-JSON values.
            payload_hash(result.payload)
            if any(not isinstance(key, str) or key not in STRAVA_STREAM_KEYS for key in result.payload):
                self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                return None, "invalid_provider_response", None
            time_stream = result.payload.get("time")
            has_measurements = any(
                isinstance(value, dict)
                and isinstance(value.get("data"), list)
                and any(item is not None for item in value["data"])
                for key, value in result.payload.items()
                if key != "time"
            )
            time_data = time_stream.get("data") if isinstance(time_stream, dict) else None
            if has_measurements and not isinstance(time_data, list):
                self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                return None, "invalid_provider_response", None
            if isinstance(time_data, list):
                if len(time_data) > MAX_STREAM_POINTS:
                    self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                    return None, "invalid_provider_response", None
                last = -1
                for raw_time in time_data:
                    value = (
                        float(raw_time)
                        if isinstance(raw_time, (int, float)) and not isinstance(raw_time, bool)
                        else -1.0
                    )
                    current = round(value * 1_000_000)
                    if not math.isfinite(value) or value < 0 or current < last:
                        self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                        return None, "invalid_provider_response", None
                    last = current
            for key, value in result.payload.items():
                if not isinstance(key, str) or not isinstance(value, dict) or not isinstance(value.get("data"), list):
                    self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                    return None, "invalid_provider_response", None
                data = value["data"]
                if len(data) > MAX_STREAM_POINTS:
                    self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                    return None, "invalid_provider_response", None
                if key != "time" and data and (not isinstance(time_data, list) or len(data) != len(time_data)):
                    self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                    return None, "invalid_provider_response", None
                for item in data:
                    if item is None:
                        continue
                    if isinstance(item, (list, tuple)):
                        if (
                            key != "latlng"
                            or len(item) != 2
                            or any(
                                not isinstance(part, (int, float))
                                or isinstance(part, bool)
                                or not math.isfinite(float(part))
                                for part in item
                            )
                        ):
                            self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                            return None, "invalid_provider_response", None
                        lat, lng = float(item[0]), float(item[1])
                        if not (-90 <= lat <= 90 and -180 <= lng <= 180):
                            self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                            return None, "invalid_provider_response", None
                    elif not isinstance(item, (int, float)) or isinstance(item, bool) or not math.isfinite(float(item)):
                        self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                        return None, "invalid_provider_response", None
                    elif key in NONNEGATIVE_STREAM_KEYS and float(item) < 0:
                        # The generation writer intentionally drops invalid
                        # negative values. Reject the whole component here so
                        # its receipt cannot advertise raw bytes that differ
                        # from the committed canonical generation.
                        self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
                        return None, "invalid_provider_response", None
        except Exception:
            self._observe_provider_fetch("streams", correlation_id, "invalid_provider_response")
            return None, "invalid_provider_response", None
        self._observe_provider_fetch("streams", correlation_id, "ready" if has_measurements else "empty")
        return result, None, None

    @staticmethod
    def _observe_provider_fetch(component: str, correlation_id: str, failure: str | None) -> None:
        if failure in {None, "ready", "empty"}:
            outcome = failure or "ready"
            reason_code = None
        elif failure == "identity_mismatch":
            outcome = "identity_mismatch"
            reason_code = failure
        elif failure == "invalid_provider_response":
            outcome = "invalid_response"
            reason_code = failure
        elif failure in {"authorization_required", "activity_unavailable"}:
            outcome = "unavailable"
            reason_code = failure
        else:
            outcome = "failed"
            reason_code = failure
        log_structured(
            logger,
            "info" if outcome in {"ready", "empty"} else "warning",
            "Strava refresh provider component fetch completed",
            provider="strava",
            action="strava_refresh_provider_fetch",
            component=component,
            outcome=outcome,
            correlation_id=correlation_id,
            **({"reason_code": reason_code} if reason_code is not None else {}),
        )

    @staticmethod
    def _failure_reason(exc: HTTPException) -> str:
        if exc.status_code == 429:
            return "rate_limited"
        if exc.status_code in {401, 403}:
            return "authorization_required"
        if exc.status_code == 404:
            return "activity_unavailable"
        if exc.status_code >= 500:
            return "provider_error"
        return "provider_request_failed"

    @staticmethod
    def _retry_after_header(error: HTTPException) -> int | None:
        raw = error.headers.get("Retry-After") if error.headers else None
        if raw is None:
            return DEFAULT_RETRY_AFTER_SECONDS if error.status_code == 429 else None
        try:
            seconds = int(raw)
        except ValueError:
            try:
                target = parsedate_to_datetime(raw)
                if target.tzinfo is None:
                    target = target.replace(tzinfo=timezone.utc)
                seconds = int((target - datetime.now(timezone.utc)).total_seconds())
            except (TypeError, ValueError, OverflowError):
                return DEFAULT_RETRY_AFTER_SECONDS if error.status_code == 429 else None
        return max(1, min(MAX_RETRY_AFTER_SECONDS, seconds))

    def _receipt_response(
        self,
        db: DbSession,
        row: StravaActivityRefresh,
        authority_loss: str | None,
    ) -> StravaActivityRefreshReceipt:
        """Build the wire receipt and redact it if current exact-source authority is lost."""
        receipt = self._to_receipt(row, datetime.now(timezone.utc))
        row, fresh_loss = self.repository.receipt_state(db, row)
        authority_loss = fresh_loss or authority_loss
        now = datetime.now(timezone.utc)
        if (
            str(row.user_id) != receipt.user_id
            or row.provider_activity_id != receipt.provider_activity_id
            or row.idempotency_key != receipt.refresh_id
            or (str(row.event_record_id) if row.event_record_id is not None else None) != receipt.event_record_id
            or row.connection_revision != receipt.connection_revision
            or row.status != receipt.status
            or row.completed_at != receipt.completed_at
        ):
            authority_loss = authority_loss or "source_or_connection_changed"
        components: dict[str, StravaRefreshComponent] = {}
        for prefix in ("detail", "streams"):
            component = getattr(receipt.components, prefix)
            generation_id = getattr(row, f"{prefix}_generation_id")
            expires_at = getattr(row, f"{prefix}_expires_at")
            changed = (
                getattr(row, f"{prefix}_status") != component.status
                or (str(generation_id) if generation_id is not None else None) != component.generation_id
                or getattr(row, f"{prefix}_content_hash") != component.content_hash
                or getattr(row, f"{prefix}_fetched_at") != component.fetched_at
                or expires_at != component.expires_at
            )
            if changed:
                authority_loss = authority_loss or "source_or_connection_changed"
            if expires_at is None or expires_at <= now or getattr(row, f"{prefix}_payload") is None:
                component = component.model_copy(update={"payload": None})
            components[prefix] = component
        receipt = receipt.model_copy(update={"components": StravaRefreshComponents(**components)})
        if authority_loss is None:
            return receipt
        detail = receipt.components.detail.model_copy(update={"status": "unavailable", "payload": None})
        streams = receipt.components.streams.model_copy(update={"status": "unavailable", "payload": None})
        return receipt.model_copy(
            update={
                "status": "unavailable",
                "reason_code": authority_loss,
                "components": StravaRefreshComponents(detail=detail, streams=streams),
            }
        )

    @staticmethod
    def _to_receipt(row: StravaActivityRefresh, now: datetime) -> StravaActivityRefreshReceipt:
        def component(prefix: str) -> StravaRefreshComponent:
            expires_at = getattr(row, f"{prefix}_expires_at")
            payload = getattr(row, f"{prefix}_payload")
            generation_id = getattr(row, f"{prefix}_generation_id")
            content_hash = getattr(row, f"{prefix}_content_hash")
            if (expires_at is not None and expires_at <= now) or (
                payload is not None and (generation_id is None or content_hash is None)
            ):
                payload = None
            return StravaRefreshComponent(
                status=getattr(row, f"{prefix}_status"),
                fetched_at=getattr(row, f"{prefix}_fetched_at"),
                expires_at=expires_at,
                generation_id=str(generation_id) if generation_id is not None else None,
                content_hash=content_hash,
                payload=payload,
            )

        return StravaActivityRefreshReceipt(
            refresh_id=row.idempotency_key,
            user_id=str(row.user_id),
            provider="strava",
            provider_activity_id=row.provider_activity_id,
            event_record_id=str(row.event_record_id) if row.event_record_id else None,
            connection_revision=row.connection_revision,
            status=cast(RefreshStatus, row.status),
            requested_at=row.requested_at,
            completed_at=row.completed_at,
            retry_after_s=row.retry_after_s,
            reason_code=row.reason_code,
            components=StravaRefreshComponents(detail=component("detail"), streams=component("streams")),
        )


strava_activity_refresh_service = StravaActivityRefreshService()

__all__ = ["StravaActivityRefreshService", "strava_activity_refresh_service"]
