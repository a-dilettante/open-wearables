"""Bounded, resumable owner-only Garmin Personal ingestion."""

from datetime import date, datetime, timedelta, timezone
from logging import getLogger
from math import isfinite
from time import monotonic
from uuid import UUID, uuid4

from celery import current_app as celery_app
from fastapi import HTTPException
from pydantic import ValidationError
from redis.exceptions import LockError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.config import settings
from app.constants.celery_tasks import CeleryQueue, CeleryTask
from app.integrations.redis_client import get_redis_client
from app.models import GarminPersonalCheckpoint, GarminPersonalRecord
from app.repositories.garmin_personal_repository import personal_repository
from app.schemas.auth import ConnectionStatus
from app.schemas.providers.garmin.personal import (
    PersonalBatchResult,
    PersonalCoverage,
    PersonalEndpointCoverage,
    PersonalRecordRead,
    PersonalRecordsRead,
    PersonalReplayFailure,
    PersonalReplayResult,
    PersonalStatus,
    PersonalSyncQueued,
)
from app.schemas.sync_status import SyncScope, SyncSource, SyncStatus
from app.services.outgoing_webhooks.events import on_connection_created
from app.services.providers.garmin.personal_auth import personal_access_token, personal_client, require_personal_owner
from app.services.providers.garmin.personal_client import (
    PERSONAL_ENDPOINT_BY_KEY,
    PERSONAL_ENDPOINTS,
    SYNCED_PERSONAL_ENDPOINTS,
    GarminPersonalError,
)
from app.services.providers.garmin.personal_errors import UnsupportedPersonalOriginalError
from app.services.providers.garmin.personal_normalizer import (
    NORMALIZER_VERSION,
    normalize_personal_fit,
    normalize_personal_page,
    personal_original_input_fingerprint,
    personal_projection_version,
    refresh_personal_activity_generations,
)
from app.services.sync_status_service import emit_sync_completed, new_run_id
from app.utils.sentry_helpers import log_and_capture_error

logger = getLogger(__name__)


class GarminPersonalService:
    def status(self, db: Session, user_id: UUID) -> PersonalStatus:
        require_personal_owner(user_id)
        connection = personal_repository.connection(db, user_id)
        personal = connection is not None and connection.auth_mode == "personal_api"
        return PersonalStatus(
            configured=True,
            key_configured=True,
            connected=personal and connection.status == ConnectionStatus.ACTIVE,
            auth_mode=connection.auth_mode if connection else None,
            history_start=settings.garmin_personal_history_start,
            token_expires_at=connection.token_expires_at if personal else None,
        )

    def connect(self, db: Session, user_id: UUID) -> PersonalStatus:
        require_personal_owner(user_id)
        redis = get_redis_client()
        try:
            with (
                redis.lock(f"garmin_personal_sync:{user_id}", timeout=900, blocking_timeout=10),
                redis.lock(f"token_refresh_lock:garmin:{user_id}", timeout=90, blocking_timeout=10),
            ):
                return self._connect_locked(db, user_id)
        except LockError:
            raise HTTPException(409, "Garmin sync is busy; retry connecting shortly") from None

    def _connect_locked(self, db: Session, user_id: UUID) -> PersonalStatus:
        require_personal_owner(user_id)
        try:
            token = personal_client(user_id).obtain_token()
        except GarminPersonalError as error:
            if error.status_code in {401, 403}:
                personal_repository.expire(db, user_id)
                raise HTTPException(400, "Garmin Personal key is invalid or expired") from None
            raise HTTPException(502, "Garmin Personal token service is unavailable") from None
        try:
            connection, created = personal_repository.connect(db, user_id, token.access_token, token.expires_at)
        except LookupError:
            raise HTTPException(404, "Garmin Personal owner does not exist") from None
        except ValueError:
            raise HTTPException(409, "Disconnect Garmin OAuth before connecting Personal API") from None
        if created:
            on_connection_created(
                user_id=user_id,
                provider="garmin",
                connection_id=connection.id,
                connected_at=connection.updated_at.isoformat(),
            )
        redis = get_redis_client()
        redis.delete(f"garmin_personal_queued:{user_id}:live", f"garmin_personal_queued:{user_id}:historical")
        self.prepare(db, user_id, historical=False, retry_failed=True)
        self.prepare(db, user_id, historical=True, retry_failed=True)
        self.enqueue(db, user_id, historical=False)
        self.enqueue(db, user_id, historical=True)
        return self.status(db, user_id)

    def enqueue(self, db: Session, user_id: UUID, historical: bool) -> PersonalSyncQueued:
        self._connected(db, user_id)
        redis = get_redis_client()
        gate = f"garmin_personal_queued:{user_id}:{'historical' if historical else 'live'}"
        job_id = str(uuid4())
        if not redis.set(gate, job_id, nx=True, ex=900):
            existing = redis.get(gate)
            if existing:
                return PersonalSyncQueued(task_id=existing.decode() if isinstance(existing, bytes) else str(existing))
            raise HTTPException(409, "Garmin sync scheduling changed; retry shortly")
        try:
            self.prepare(db, user_id, historical)
            task = celery_app.send_task(
                CeleryTask.GARMIN_PERSONAL_SYNC,
                kwargs={"user_id": str(user_id), "historical": historical, "job_id": job_id},
                task_id=job_id,
                queue=CeleryQueue.GARMIN_SYNC,
            )
        except Exception:
            redis.delete(gate)
            raise
        return PersonalSyncQueued(task_id=task.id)

    def retry_failed(self, db: Session, user_id: UUID, historical: bool, endpoints: list[str]) -> PersonalSyncQueued:
        self._connected(db, user_id)
        if not endpoints or set(endpoints) - {endpoint.key for endpoint in SYNCED_PERSONAL_ENDPOINTS}:
            raise HTTPException(422, "Select documented Garmin endpoint keys to retry")
        redis = get_redis_client()
        lane = "historical" if historical else "live"
        try:
            with redis.lock(f"garmin_personal_sync:{user_id}", timeout=900, blocking_timeout=10):
                self._connected(db, user_id)
                personal_repository.retry_failed(db, user_id, lane, endpoints)
                # Supersede the prior chain so a finishing worker cannot orphan
                # newly pending checkpoints by clearing its own queue gate.
                redis.delete(f"garmin_personal_queued:{user_id}:{lane}")
                return self.enqueue(db, user_id, historical)
        except LockError:
            raise HTTPException(409, "Garmin sync is busy; retry resuming shortly") from None

    def _connected(self, db: Session, user_id: UUID) -> None:
        require_personal_owner(user_id)
        connection = personal_repository.connection(db, user_id)
        if connection is not None:
            db.refresh(connection)
        if connection is None or connection.auth_mode != "personal_api" or connection.status != ConnectionStatus.ACTIVE:
            raise HTTPException(409, "Connect Garmin Personal API first")

    def prepare(self, db: Session, user_id: UUID, historical: bool, retry_failed: bool = False) -> None:
        today = datetime.now(timezone.utc).date()
        start = settings.garmin_personal_history_start if historical else today - timedelta(days=3)
        lane = "historical" if historical else "live"
        for endpoint in SYNCED_PERSONAL_ENDPOINTS:
            personal_repository.ensure_checkpoint(
                db, user_id, endpoint.key, lane, start, today, reset=not historical, retry_failed=retry_failed
            )
        # A retired endpoint's failed checkpoint would otherwise report the
        # whole history as partial forever. Its outcomes stay as the audit trail.
        personal_repository.drop_checkpoints(
            db, user_id, lane, [endpoint.key for endpoint in PERSONAL_ENDPOINTS if not endpoint.supported]
        )

    @staticmethod
    def _record(row: GarminPersonalRecord) -> PersonalRecordRead:
        receipt = personal_repository.projection_receipt(row) if row.endpoint == "activity_files" else None
        if receipt and (receipt.normalizer_version != NORMALIZER_VERSION or not receipt.source_activity_ids):
            receipt = None
        return PersonalRecordRead(
            id=row.id,
            endpoint=row.endpoint,
            request_key=row.request_key,
            observed_date=row.observed_date,
            fetched_at=row.fetched_at,
            has_binary=row.binary_payload is not None,
            payload=row.payload.get("data"),
            source_revision=f"garmin-personal:{receipt.normalizer_version}:{receipt.normalized_hash}"
            if receipt
            else None,
            source_revision_at=receipt.normalized_at if receipt else None,
            source_activity_ids=receipt.source_activity_ids if receipt else [],
        )

    def records(
        self,
        db: Session,
        user_id: UUID,
        endpoint: str | None = None,
        domain: str | None = None,
        start: date | None = None,
        end: date | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> PersonalRecordsRead:
        require_personal_owner(user_id)
        keys = [entry.key for entry in PERSONAL_ENDPOINTS if entry.domain == domain] if domain else None
        if domain and not keys:
            raise HTTPException(422, "Unknown Garmin data domain")
        rows, total = personal_repository.records(db, user_id, endpoint, start, end, limit, offset, keys)
        return PersonalRecordsRead(records=[self._record(row) for row in rows], total=total)

    def record(self, db: Session, user_id: UUID, record_id: UUID) -> PersonalRecordRead:
        require_personal_owner(user_id)
        row = personal_repository.record(db, user_id, record_id)
        if row is None:
            raise HTTPException(404, "Garmin record not found")
        return self._record(row)

    def coverage(self, db: Session, user_id: UUID) -> PersonalCoverage:
        require_personal_owner(user_id)
        aggregates = personal_repository.aggregates(db, user_id)
        outcomes = personal_repository.outcome_counts(db, user_id)
        endpoints = []
        for row in personal_repository.checkpoints(db, user_id):
            count, earliest, latest = aggregates.get(row.endpoint, (0, None, None))
            windows = outcomes.get((row.endpoint, row.lane), {})
            endpoints.append(
                PersonalEndpointCoverage(
                    endpoint=row.endpoint,
                    lane=row.lane,
                    status=row.status,
                    next_date=row.next_date,
                    cursor=row.cursor,
                    error_code=row.error_code,
                    updated_at=row.updated_at,
                    record_count=count,
                    earliest_date=earliest,
                    latest_date=latest,
                    successful_windows=windows.get("success", 0),
                    empty_windows=windows.get("empty", 0),
                    unavailable_windows=windows.get("unavailable", 0),
                    failed_windows=windows.get("failed", 0),
                    unsupported_windows=windows.get("unsupported", 0),
                )
            )
        in_flight = {entry.lane for entry in endpoints if entry.status in {"pending", "running"}}
        return PersonalCoverage(
            endpoints=endpoints,
            records=sum(value[0] for value in aggregates.values()),
            # History settles independently of the five-minute live pass; a
            # consumer waiting for history to finish must not see every live
            # poll as unfinished history.
            active="historical" in in_flight,
            live_active="live" in in_flight,
        )

    def run_batch(self, db: Session, user_id: UUID, historical: bool, budget: int = 5) -> PersonalBatchResult:
        self._connected(db, user_id)
        lane = "historical" if historical else "live"
        redis = get_redis_client()
        with redis.lock(f"garmin_personal_sync:{user_id}", timeout=900, blocking_timeout=1):
            rows = personal_repository.checkpoints(db, user_id, lane)
            # One request per endpoint per batch prevents expensive daily history starving other domains.
            rows.sort(key=lambda row: (row.endpoint != "activities", row.updated_at))
            result = PersonalBatchResult()
            total_projected = 0
            for row in rows:
                if result.processed >= budget:
                    break
                if row.status in {"complete", "unavailable", "failed"}:
                    continue
                endpoint = PERSONAL_ENDPOINT_BY_KEY[row.endpoint]
                if not endpoint.supported:
                    continue
                if endpoint.history_mode == "activity":
                    activity_scan = next((entry for entry in rows if entry.endpoint == "activities"), None)
                    if activity_scan and activity_scan.status in {"failed", "unavailable"}:
                        row.status, row.error_code = activity_scan.status, "dependency_activities"
                        personal_repository.save_checkpoint(db, row)
                        continue
                    if activity_scan and activity_scan.status != "complete":
                        continue
                result.processed += 1
                try:
                    total_projected += self._step(db, user_id, row) or 0
                except GarminPersonalError as error:
                    db.rollback()
                    row.error_code = f"http_{error.status_code}"
                    is_server_error = error.status_code >= 500
                    is_throttled = error.status_code == 429
                    if row.lane == "live" and (is_server_error or (is_throttled and self._live_window_superseded(row))):
                        # Retrying keeps the chain alive, and a running chain never
                        # starts the next live pass, so new activities wait behind
                        # one failing endpoint. Skip it for this pass instead: the
                        # next poll re-arms it. A throttle covers the whole account,
                        # so it still waits unless its window is already past.
                        row.status = "failed"
                        personal_repository.save_checkpoint(db, row)
                        continue
                    if error.status_code == 429 or error.status_code >= 500:
                        row.status = "pending"
                        try:
                            result.retry_after = min(max(int(error.retry_after or 60), 5), 3600)
                        except ValueError:
                            result.retry_after = 60
                        personal_repository.save_checkpoint(db, row)
                        break
                    if error.status_code in {404, 410} and endpoint.history_mode in {"date", "activity"}:
                        # A missing day/activity is a gap, never evidence that all older/newer history is absent.
                        self._advance_missing(db, user_id, row)
                        continue
                    if error.status_code == 401:
                        personal_repository.expire(db, user_id)
                        for pending in rows:
                            if pending.status in {"pending", "running"}:
                                pending.status, pending.error_code = "failed", "credential_expired"
                        row.status = "failed"
                        personal_repository.save_checkpoint(db, row)
                        break
                    row.status = "unavailable" if error.status_code in {403, 404, 410} else "failed"
                    personal_repository.save_checkpoint(db, row)
                except SQLAlchemyError:
                    db.rollback()
                    row.status, row.error_code = "pending", "database_unavailable"
                    personal_repository.save_checkpoint(db, row)
                    result.retry_after = 60
                    break
                except Exception as error:
                    db.rollback()
                    row.status, row.error_code = "failed", type(error).__name__
                    personal_repository.save_checkpoint(db, row)
            result.pending = any(row.status in {"pending", "running"} for row in rows)
            if not historical and total_projected > 0:
                try:
                    emit_sync_completed(
                        user_id,
                        "garmin",
                        SyncSource.PULL,
                        run_id=new_run_id(prefix="garmin_personal"),
                        scope=SyncScope.LIVE,
                        status=SyncStatus.SUCCESS,
                        message="Garmin personal live sync completed",
                        items_processed=total_projected,
                    )
                except Exception:
                    logger.warning("Garmin personal sync.completed emission failed", exc_info=True)
            return result

    @staticmethod
    def _live_window_superseded(row: GarminPersonalCheckpoint) -> bool:
        return row.lane == "live" and row.end_date < datetime.now(timezone.utc).date()

    def _advance_missing(self, db: Session, user_id: UUID, row: GarminPersonalCheckpoint) -> None:
        endpoint = PERSONAL_ENDPOINT_BY_KEY[row.endpoint]
        if endpoint.history_mode == "date":
            row.next_date = min(row.end_date, row.next_date + timedelta(days=endpoint.window_days - 1)) + timedelta(
                days=1
            )
            row.status = "complete" if row.next_date > row.end_date else "pending"
        else:
            # _step persisted the exact missing activity ID before raising.
            row.status = "pending"
        personal_repository.save_checkpoint(db, row)

    def _fence(self, db: Session, user_id: UUID, authorization_version: int) -> None:
        self._connected(db, user_id)
        connection = personal_repository.connection(db, user_id)
        if connection.authorization_version != authorization_version:
            raise HTTPException(409, "Garmin authorization changed during sync")

    def _project_rows(
        self,
        db: Session,
        user_id: UUID,
        endpoint: str,
        rows: list[GarminPersonalRecord],
        *,
        parse_timeout_seconds: float = 30,
    ) -> int:
        projection_version = personal_projection_version(endpoint)
        pending = []
        for row in rows:
            receipt = personal_repository.projection_receipt(row)
            stale = endpoint == "activity_files" and (
                receipt is None
                or not receipt.source_activity_ids
                or receipt.input_fingerprint != personal_original_input_fingerprint(db, user_id, row)
            )
            if stale or personal_repository.needs_projection(row, projection_version):
                pending.append(row)
        if not pending:
            return 0
        if endpoint == "activity_files":
            for row in pending:
                if row.activity_id is None or row.binary_payload is None:
                    raise ValueError("Archived Garmin original lacks its activity identity or bytes")
                targets: list[str] = []
                normalize_personal_fit(
                    db,
                    user_id,
                    str(row.activity_id),
                    row.binary_payload,
                    projected_activity_ids=targets,
                    parse_timeout_seconds=parse_timeout_seconds,
                )
                if not targets:
                    raise UnsupportedPersonalOriginalError("Garmin original has no exact owned workout target")
                personal_repository.mark_projected(
                    db,
                    [row],
                    projection_version,
                    source_activity_ids=targets,
                    input_fingerprint=personal_original_input_fingerprint(db, user_id, row),
                )
        else:
            normalize_personal_page(
                db,
                user_id,
                endpoint,
                [row.payload.get("data") for row in pending],
            )
            if endpoint in {"activity", "activity_workouts"}:
                refresh_personal_activity_generations(
                    db, user_id, [str(row.activity_id) for row in pending if row.activity_id]
                )
            personal_repository.mark_projected(db, pending, projection_version)
        return len(pending)

    def reproject_archived(self, db: Session, user_id: UUID, endpoint: str, *, dry_run: bool = False) -> int:
        """Re-project archived pages of a non-file ``endpoint`` whose receipt predates its projection version.

        Reads only the archive (no Garmin call). Returns how many rows are (or, with ``dry_run``, would be)
        re-projected; writes upsert samples in place, so corrected values replace the stale ones.
        """
        require_personal_owner(user_id)
        if endpoint not in PERSONAL_ENDPOINT_BY_KEY or endpoint == "activity_files":
            raise ValueError(f"{endpoint!r} is not a re-projectable Garmin Personal page endpoint")
        version = personal_projection_version(endpoint)

        def stale() -> list[GarminPersonalRecord]:
            rows = (
                db.query(GarminPersonalRecord)
                .filter_by(user_id=user_id, endpoint=endpoint)
                .order_by(GarminPersonalRecord.observed_date, GarminPersonalRecord.id)
                .all()
            )
            return [row for row in rows if personal_repository.needs_projection(row, version)]

        if dry_run:
            return len(stale())
        redis = get_redis_client()
        with redis.lock(f"garmin_personal_sync:{user_id}", timeout=300, blocking_timeout=10):
            return self._project_rows(db, user_id, endpoint, stale())

    def replay_saved_files(
        self,
        db: Session,
        user_id: UUID,
        limit: int = 100,
        after_id: UUID | None = None,
        *,
        retry_failed: bool = False,
        parse_timeout_seconds: float = 30,
    ) -> PersonalReplayResult:
        """Latest-first durable replay, yielding to queued foreground ingestion.

        No cursor is necessary to resume: terminal outcomes bind the exact saved
        bytes to the normalizer version. A cursor only narrows an explicit scan.
        Failed files remain visible and require an explicit operator retry.
        """
        self._connected(db, user_id)
        if not 1 <= limit <= 100:
            raise HTTPException(422, "Replay limit must be between 1 and 100")
        if not isfinite(parse_timeout_seconds) or not 1 <= parse_timeout_seconds <= 300:
            raise HTTPException(422, "Per-file parse timeout must be between 1 and 300 seconds")
        redis = get_redis_client()
        if redis.exists(f"garmin_personal_queued:{user_id}:live"):
            return PersonalReplayResult(deferred=True, has_more=True, retry_after=5)
        try:
            with redis.lock(
                f"garmin_personal_sync:{user_id}", timeout=max(120, int(parse_timeout_seconds) + 90), blocking_timeout=1
            ):
                self._connected(db, user_id)
                rows = personal_repository.saved_files(db, user_id, limit + 1, after_id)
                result = PersonalReplayResult(next_cursor=after_id)
                deadline = monotonic() + 45
                for row in rows[:limit]:
                    if monotonic() >= deadline or redis.exists(f"garmin_personal_queued:{user_id}:live"):
                        break
                    record_id, observed = row.id, row.observed_date
                    input_fingerprint = personal_original_input_fingerprint(db, user_id, row)
                    fingerprint = personal_repository.replay_key(row, NORMALIZER_VERSION, input_fingerprint)
                    prior = personal_repository.replay_outcome(db, user_id, fingerprint)
                    if prior is not None and (not retry_failed or prior.status in {"processed", "skipped"}):
                        if prior.status in {"processed", "skipped"}:
                            result.skipped += 1
                            result.oldest_processed_date = min(result.oldest_processed_date or observed, observed)
                        else:
                            result.unsupported += int(prior.status == "unsupported")
                            result.failed += int(prior.status != "unsupported")
                            result.failures.append(
                                PersonalReplayFailure(
                                    record_id=record_id,
                                    error_code=prior.error_code or prior.status,
                                )
                            )
                        result.next_cursor = record_id
                        continue
                    status, error_code = "processed", None
                    try:
                        projected = self._project_rows(
                            db, user_id, "activity_files", [row], parse_timeout_seconds=parse_timeout_seconds
                        )
                        result.processed += projected
                        result.skipped += int(projected == 0)
                        status = "processed" if projected else "skipped"
                        result.oldest_processed_date = min(result.oldest_processed_date or observed, observed)
                    except UnsupportedPersonalOriginalError:
                        db.rollback()
                        result.unsupported += 1
                        status, error_code = "unsupported", "UnsupportedPersonalOriginalError"
                        result.failures.append(PersonalReplayFailure(record_id=record_id, error_code=error_code))
                    except Exception as error:
                        db.rollback()
                        result.failed += 1
                        error_code = type(error).__name__
                        status = (
                            "timed_out"
                            if isinstance(error, TimeoutError)
                            else "malformed"
                            if isinstance(error, ValueError)
                            else "failed"
                        )
                        result.failures.append(PersonalReplayFailure(record_id=record_id, error_code=error_code))
                    if error_code and status != "unsupported":
                        # Unexpected validation errors can include provider
                        # measurements. Report category/identity without raw input.
                        log_and_capture_error(
                            RuntimeError("Garmin saved original replay failed"),
                            logger,
                            "Garmin saved original replay failed",
                            extra={"user_id": str(user_id), "record_id": str(record_id), "error_code": error_code},
                        )
                    personal_repository.outcome(
                        db,
                        user_id,
                        "activity_files",
                        "replay",
                        fingerprint,
                        status,
                        observed,
                        observed,
                        error_code=error_code,
                        record_count=int(status in {"processed", "skipped"}),
                    )
                    # Release the large private archive and parsed receipt before
                    # loading the next file. Metadata batches never contain bytes.
                    db.expire(row, ["binary_payload", "payload"])
                    result.next_cursor = record_id
                handled = result.processed + result.skipped + result.failed + result.unsupported
                result.has_more = len(rows) > handled
                return result
        except LockError:
            return PersonalReplayResult(deferred=True, has_more=True, retry_after=5)

    def fetch_missing_originals(self, db: Session, user_id: UUID, limit: int = 5) -> PersonalReplayResult:
        """Fill missing private originals from the existing all-history activity inventory.

        Archive first; replay handles projection separately. A missing Garmin
        original is a per-activity outcome and never ends the older-history scan.
        """
        self._connected(db, user_id)
        if not 1 <= limit <= 100:
            raise HTTPException(422, "Original fetch limit must be between 1 and 100")
        redis = get_redis_client()
        result = PersonalReplayResult()
        if redis.exists(f"garmin_personal_queued:{user_id}:live"):
            return PersonalReplayResult(deferred=True, has_more=True, retry_after=5)
        try:
            with redis.lock(f"garmin_personal_sync:{user_id}", timeout=120, blocking_timeout=1):
                self._connected(db, user_id)
                connection = personal_repository.connection(db, user_id)
                authorization_version = connection.authorization_version
                rows = personal_repository.missing_originals(db, user_id, NORMALIZER_VERSION, limit + 1)
                deadline = monotonic() + 45
                handled = 0
                for row in rows[:limit]:
                    if monotonic() >= deadline or redis.exists(f"garmin_personal_queued:{user_id}:live"):
                        break
                    activity_id, observed, record_id = str(row.activity_id), row.observed_date, row.id
                    key = f"{activity_id}:{NORMALIZER_VERSION}"
                    try:
                        binary = personal_client(user_id).download_activity(
                            activity_id, personal_access_token(db, user_id)
                        )
                        self._fence(db, user_id, authorization_version)
                        archived = personal_repository.archive(
                            db,
                            user_id,
                            "activity_files",
                            activity_id,
                            [{"activityId": activity_id, "format": "original_zip"}],
                            observed,
                            binary,
                        )
                        for original in archived:
                            db.expire(original, ["binary_payload", "payload"])
                        del binary, archived
                        result.downloaded += 1
                        status, code = "success", None
                    except GarminPersonalError as error:
                        db.rollback()
                        if error.status_code == 429 or error.status_code >= 500:
                            try:
                                result.retry_after = min(max(int(error.retry_after or 60), 5), 3600)
                            except ValueError:
                                result.retry_after = 60
                            break  # transient failures remain pending, without a terminal receipt
                        if error.status_code == 401:
                            personal_repository.expire(db, user_id)
                            raise HTTPException(409, "Garmin Personal authorization expired") from None
                        code = f"http_{error.status_code}"
                        status = "unavailable" if error.status_code in {403, 404, 410} else "failed"
                        result.unavailable += int(status == "unavailable")
                        result.failed += int(status == "failed")
                        result.failures.append(PersonalReplayFailure(record_id=record_id, error_code=code))
                    except HTTPException:
                        raise
                    except Exception as error:
                        db.rollback()
                        status, code = "failed", type(error).__name__
                        result.failed += 1
                        result.failures.append(PersonalReplayFailure(record_id=record_id, error_code=code))
                    if status == "failed":
                        log_and_capture_error(
                            RuntimeError("Garmin original download failed"),
                            logger,
                            "Garmin original download failed",
                            extra={"user_id": str(user_id), "record_id": str(record_id), "error_code": code},
                        )
                    personal_repository.outcome(
                        db,
                        user_id,
                        "activity_files",
                        "originals",
                        key,
                        status,
                        observed,
                        observed,
                        error_code=code,
                        record_count=int(status == "success"),
                    )
                    handled += 1
                result.has_more = len(rows) > handled
                return result
        except LockError:
            return PersonalReplayResult(deferred=True, has_more=True, retry_after=5)

    def _step(self, db: Session, user_id: UUID, row: GarminPersonalCheckpoint) -> int:
        endpoint = PERSONAL_ENDPOINT_BY_KEY[row.endpoint]
        start, end, cursor = row.next_date, row.end_date, row.cursor
        if endpoint.history_mode == "date":
            if start is None or start > end:
                row.status = "complete"
                personal_repository.save_checkpoint(db, row)
                return 0
            end = min(end, start + timedelta(days=endpoint.window_days - 1))
            request_key = f"{start}:{end}"
        elif endpoint.history_mode == "activity":
            activity_id = personal_repository.next_activity_id(
                db,
                user_id,
                cursor,
                row.next_date if row.lane == "live" else None,
                row.end_date if row.lane == "live" else None,
            )
            if activity_id is None:
                row.status = "complete"
                personal_repository.save_checkpoint(db, row)
                return 0
            cursor = activity_id
            request_key = cursor
        else:
            # Activity pagination exhausts all available history independently of the dated 2025 floor.
            if endpoint.history_mode == "list" and row.lane == "live":
                request_key = f"live:{start}:{end}:page:{cursor or '0'}"
            else:
                start, end = None, None
                request_key = f"page:{cursor or '0'}" if endpoint.history_mode == "list" else "snapshot"
        row.status = "running"
        personal_repository.save_checkpoint(db, row)
        connection = personal_repository.connection(db, user_id)
        authorization_version = connection.authorization_version
        token = personal_access_token(db, user_id)
        client = personal_client(user_id)
        try:
            if endpoint.key == "activity_files":
                binary = client.download_activity(cursor, token)
                self._fence(db, user_id, authorization_version)
                archived = personal_repository.archive(
                    db,
                    user_id,
                    endpoint.key,
                    request_key,
                    [{"activityId": cursor, "format": "original_zip"}],
                    start or row.end_date,
                    binary,
                )
                projected = self._project_rows(db, user_id, endpoint.key, archived)
                next_cursor = None
                record_count = 1
            else:
                page = client.fetch_page(endpoint, start, end, cursor, token)
                self._fence(db, user_id, authorization_version)
                archived = personal_repository.archive(
                    db, user_id, endpoint.key, request_key, page.records, start or row.end_date
                )
                projected = self._project_rows(db, user_id, endpoint.key, archived)
                next_cursor = page.next_cursor
                record_count = len(page.records)
        except UnsupportedPersonalOriginalError:
            db.rollback()
            personal_repository.outcome(
                db,
                user_id,
                row.endpoint,
                row.lane,
                request_key,
                "unsupported",
                start,
                end,
                error_code="UnsupportedPersonalOriginalError",
            )
            row.cursor, row.status, row.error_code = cursor, "pending", None
            personal_repository.save_checkpoint(db, row)
            return 0
        except GarminPersonalError as error:
            if error.status_code == 401 and row.error_code != "token_renewed":
                personal_access_token(db, user_id, force=True)
                row.status, row.error_code = "pending", "token_renewed"
                personal_repository.save_checkpoint(db, row)
                return 0
            personal_repository.outcome(
                db,
                user_id,
                row.endpoint,
                row.lane,
                request_key,
                "unavailable" if error.status_code in {403, 404, 410} else "failed",
                start,
                end,
                error_code=f"http_{error.status_code}",
            )
            if endpoint.history_mode == "activity" and error.status_code in {404, 410}:
                row.cursor = cursor
                personal_repository.save_checkpoint(db, row)
            raise
        except ValidationError as error:
            db.rollback()
            # Retain exact resource identity and safe field diagnostics. Inputs
            # can contain health data and must never be copied to logs.
            fields = [
                {"path": ".".join(str(part) for part in item["loc"]), "code": item["type"]}
                for item in error.errors(include_input=False, include_url=False)[:20]
            ]
            personal_repository.outcome(
                db, user_id, row.endpoint, row.lane, request_key, "failed", start, end, error_code="ValidationError"
            )
            logger.warning(
                "Garmin Personal record quarantined endpoint=%s resource=%s fields=%s",
                row.endpoint,
                request_key,
                fields,
            )
            if endpoint.history_mode != "activity":
                raise
            # A detail record is not an endpoint outage. Advance only this exact
            # resource; its failed outcome and archived bytes remain replayable.
            row.cursor, row.status, row.error_code = cursor, "pending", None
            personal_repository.save_checkpoint(db, row)
            return 0
        except Exception as error:
            db.rollback()
            personal_repository.outcome(
                db, user_id, row.endpoint, row.lane, request_key, "failed", start, end, error_code=type(error).__name__
            )
            raise
        personal_repository.outcome(
            db,
            user_id,
            row.endpoint,
            row.lane,
            request_key,
            "success" if record_count else "empty",
            start,
            end,
            record_count=record_count,
        )
        row.error_code = None
        if endpoint.history_mode == "date":
            row.next_date = end + timedelta(days=1)
            row.status = "complete" if row.next_date > row.end_date else "pending"
        elif endpoint.history_mode == "activity":
            row.cursor = cursor
            row.status = "pending"
        elif next_cursor is not None:
            row.cursor, row.status = next_cursor, "pending"
        else:
            row.status = "complete"
        personal_repository.save_checkpoint(db, row)
        return projected


personal_service = GarminPersonalService()
