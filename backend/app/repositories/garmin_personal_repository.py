"""Persistence for owner-only Garmin Personal imports."""

import hashlib
import json
from datetime import date, datetime, timezone
from typing import TypedDict
from uuid import UUID, uuid4

from pydantic import JsonValue, ValidationError
from sqlalchemy import String, cast, func, select, tuple_
from sqlalchemy.orm import Session, aliased, load_only
from sqlalchemy.sql.selectable import Exists

from app.models import GarminPersonalCheckpoint, GarminPersonalOutcome, GarminPersonalRecord, User, UserConnection
from app.schemas.auth import ConnectionStatus
from app.schemas.providers.garmin.personal import PersonalProjectionReceipt, PersonalReplayProgress
from app.utils.garmin_original import same_personal_fit


class OutcomeCounts(TypedDict):
    success: int
    empty: int
    unavailable: int
    failed: int
    unsupported: int


def _transient_failure(row: GarminPersonalCheckpoint) -> bool:
    code = row.error_code or ""
    is_permanent_client_error = code.startswith("http_4") and code != "http_429"
    return row.status == "failed" and not is_permanent_client_error


class GarminPersonalRepository:
    def connection(self, db: Session, user_id: UUID) -> UserConnection | None:
        return db.query(UserConnection).filter_by(user_id=user_id, provider="garmin").one_or_none()

    def connect(
        self, db: Session, user_id: UUID, access_token: str, expires_at: datetime
    ) -> tuple[UserConnection, bool]:
        if db.get(User, user_id) is None:
            raise LookupError("Owner does not exist")
        connection = self.connection(db, user_id)
        newly_connected = connection is None or connection.status != ConnectionStatus.ACTIVE
        now = datetime.now(timezone.utc)
        if connection is None:
            connection = UserConnection(
                id=uuid4(),
                user_id=user_id,
                provider="garmin",
                auth_mode="personal_api",
                status=ConnectionStatus.ACTIVE,
                created_at=now,
                updated_at=now,
                authorization_version=1,
            )
            db.add(connection)
        elif connection.auth_mode != "personal_api" and connection.status == ConnectionStatus.ACTIVE:
            raise ValueError("Disconnect the Garmin OAuth connection before connecting Personal API")
        else:
            connection.authorization_version += 1
        if connection.auth_mode != "personal_api":
            # Business webhooks route by provider_user_id. A Personal key is a
            # different authorization and must not inherit that association.
            connection.provider_user_id = None
            connection.provider_username = None
            connection.scope = None
        connection.auth_mode = "personal_api"
        connection.status = ConnectionStatus.ACTIVE
        connection.access_token = access_token
        connection.refresh_token = None
        connection.token_expires_at = expires_at
        connection.updated_at = now
        db.commit()
        return connection, newly_connected

    def stop(self, db: Session, user_id: UUID, error_code: str = "disconnected") -> None:
        db.query(GarminPersonalCheckpoint).filter(
            GarminPersonalCheckpoint.user_id == user_id,
            GarminPersonalCheckpoint.status.in_(["pending", "running"]),
        ).update({"status": "failed", "error_code": error_code, "updated_at": datetime.now(timezone.utc)})
        db.commit()

    def purge(self, db: Session, user_id: UUID) -> None:
        db.query(GarminPersonalOutcome).filter_by(user_id=user_id).delete()
        db.query(GarminPersonalRecord).filter_by(user_id=user_id).delete()
        db.query(GarminPersonalCheckpoint).filter_by(user_id=user_id).delete()
        db.commit()

    def checkpoints(self, db: Session, user_id: UUID, lane: str | None = None) -> list[GarminPersonalCheckpoint]:
        query = db.query(GarminPersonalCheckpoint).filter_by(user_id=user_id)
        if lane:
            query = query.filter_by(lane=lane)
        return query.order_by(GarminPersonalCheckpoint.endpoint).all()

    def ensure_checkpoint(
        self,
        db: Session,
        user_id: UUID,
        endpoint: str,
        lane: str,
        start: date,
        end: date,
        reset: bool = False,
        retry_failed: bool = False,
    ) -> GarminPersonalCheckpoint:
        row = db.get(GarminPersonalCheckpoint, (user_id, endpoint, lane))
        if row is None:
            row = GarminPersonalCheckpoint(
                user_id=user_id,
                endpoint=endpoint,
                lane=lane,
                status="pending",
                next_date=start,
                end_date=end,
                cursor=None,
                error_code=None,
                updated_at=datetime.now(timezone.utc),
            )
            db.add(row)
        elif retry_failed and row.status == "failed":
            row.status, row.error_code = "pending", None
        elif reset and (row.status in {"complete", "unavailable"} or _transient_failure(row)):
            # A live window abandoned to anything but a Garmin client error retries on the next window.
            row.status, row.next_date, row.end_date, row.cursor = "pending", start, end, None
            row.error_code = None
        db.commit()
        return row

    def drop_checkpoints(self, db: Session, user_id: UUID, lane: str, endpoints: list[str]) -> None:
        if not endpoints:
            return
        db.query(GarminPersonalCheckpoint).filter(
            GarminPersonalCheckpoint.user_id == user_id,
            GarminPersonalCheckpoint.lane == lane,
            GarminPersonalCheckpoint.endpoint.in_(endpoints),
        ).delete(synchronize_session=False)
        db.commit()

    def retry_failed(self, db: Session, user_id: UUID, lane: str, endpoints: list[str]) -> int:
        rows = (
            db.query(GarminPersonalCheckpoint)
            .filter(
                GarminPersonalCheckpoint.user_id == user_id,
                GarminPersonalCheckpoint.lane == lane,
                GarminPersonalCheckpoint.endpoint.in_(endpoints),
                GarminPersonalCheckpoint.status == "failed",
            )
            .all()
        )
        selected = [row.endpoint for row in rows]
        for row in rows:
            row.status, row.error_code = "pending", None
            row.updated_at = datetime.now(timezone.utc)
        # Retain historical errors as superseded attempts when an explicit operator
        # retries with the corrected request plan; new failures remain current.
        if selected:
            db.query(GarminPersonalOutcome).filter(
                GarminPersonalOutcome.user_id == user_id,
                GarminPersonalOutcome.lane == lane,
                GarminPersonalOutcome.endpoint.in_(selected),
                GarminPersonalOutcome.status == "failed",
            ).update({"status": "superseded"}, synchronize_session=False)
        db.commit()
        return len(rows)

    def save_checkpoint(self, db: Session, row: GarminPersonalCheckpoint) -> None:
        row.updated_at = datetime.now(timezone.utc)
        db.add(row)
        db.commit()

    def archive(
        self,
        db: Session,
        user_id: UUID,
        endpoint: str,
        request_key: str,
        records: list[JsonValue],
        observed_date: date,
        binary: bytes | None = None,
    ) -> list[GarminPersonalRecord]:
        archived: list[GarminPersonalRecord] = []
        # Request/window outcomes represent empty reads. Data records identify
        # resources, never their mutable position in a paginated response.
        values = self.archive_items(endpoint, records)
        for index, payload in enumerate(values):
            encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
            digest = hashlib.sha256(binary if binary is not None else encoded).hexdigest()
            resource_key = self.resource_key(endpoint, payload, observed_date)
            native_id = payload.get("activityId") if isinstance(payload, dict) else None
            if native_id is None and endpoint in {"activity", "activity_workouts", "activity_files"}:
                native_id = request_key if request_key.isdecimal() else None
            if endpoint == "activity_workouts" and native_id is not None:
                resource_key = f"activity:{native_id}:{resource_key}"
            activity_id = int(native_id) if isinstance(native_id, (int, str)) and str(native_id).isdecimal() else None
            row = (
                db.query(GarminPersonalRecord)
                .filter_by(user_id=user_id, endpoint=endpoint, resource_key=resource_key)
                .one_or_none()
            )
            if row is not None and same_personal_fit(row.binary_payload, binary):
                # Same recording: keep the bytes its generation and receipt were hashed from.
                binary, digest = row.binary_payload, row.content_hash
            observed = self.activity_observed_date(db, user_id, activity_id, payload, observed_date)
            if row is None:
                row = GarminPersonalRecord(
                    id=uuid4(),
                    user_id=user_id,
                    endpoint=endpoint,
                    request_key=request_key,
                    resource_key=resource_key,
                    activity_id=activity_id,
                    item_index=index,
                    observed_date=observed,
                    payload={"data": payload},
                    binary_payload=binary,
                    content_hash=digest,
                    fetched_at=datetime.now(timezone.utc),
                )
                db.add(row)
            else:
                row.request_key, row.item_index, row.activity_id = request_key, index, activity_id
                previous_projection = row.payload.get("projection") if row.content_hash == digest else None
                row.payload, row.binary_payload = {"data": payload}, binary
                if isinstance(previous_projection, dict):
                    row.payload = {**row.payload, "projection": previous_projection}
                row.content_hash, row.observed_date = digest, observed
                row.fetched_at = datetime.now(timezone.utc)
            archived.append(row)
        db.commit()  # Archive survives a normalization failure for replay.
        return archived

    @staticmethod
    def projection_receipt(row: GarminPersonalRecord) -> PersonalProjectionReceipt | None:
        value = row.payload.get("projection")
        if not isinstance(value, dict):
            return None
        try:
            receipt = PersonalProjectionReceipt.model_validate(value)
        except ValidationError:
            return None
        if row.endpoint == "activity_files" and not receipt.source_activity_ids:
            return None
        return receipt if receipt.normalized_hash == row.content_hash else None

    @classmethod
    def needs_projection(cls, row: GarminPersonalRecord, version: str) -> bool:
        receipt = cls.projection_receipt(row)
        return receipt is None or receipt.normalizer_version != version

    def mark_projected(
        self,
        db: Session,
        rows: list[GarminPersonalRecord],
        version: str,
        source_activity_ids: list[str] | None = None,
        input_fingerprint: str | None = None,
    ) -> None:
        if any(row.endpoint == "activity_files" for row in rows) and not source_activity_ids:
            raise ValueError("Garmin original projection requires exact workout targets")
        # Canonical writers may commit internally. Commit any remaining canonical
        # work before attaching a successful private projection receipt.
        db.commit()
        now = datetime.now(timezone.utc)
        for row in rows:
            receipt = PersonalProjectionReceipt(
                normalized_hash=row.content_hash,
                normalizer_version=version,
                normalized_at=now,
                source_activity_ids=sorted(set(source_activity_ids or [])),
                input_fingerprint=input_fingerprint,
            )
            row.payload = {**row.payload, "projection": receipt.model_dump(mode="json")}
            db.add(row)
        db.commit()

    def saved_files(
        self,
        db: Session,
        user_id: UUID,
        limit: int,
        after_id: UUID | None = None,
    ) -> list[GarminPersonalRecord]:
        """Latest-first metadata scan; only the current file loads its private bytes."""
        query = db.query(GarminPersonalRecord).filter(
            GarminPersonalRecord.user_id == user_id,
            GarminPersonalRecord.endpoint == "activity_files",
            GarminPersonalRecord.binary_payload.is_not(None),
        )
        if after_id is not None:
            anchor = aliased(GarminPersonalRecord)
            anchor_date = select(anchor.observed_date).where(anchor.id == after_id, anchor.user_id == user_id)
            query = query.filter(
                tuple_(GarminPersonalRecord.observed_date, GarminPersonalRecord.id)
                < tuple_(anchor_date.scalar_subquery(), after_id)
            )
        return (
            query.options(
                load_only(
                    GarminPersonalRecord.id,
                    GarminPersonalRecord.user_id,
                    GarminPersonalRecord.endpoint,
                    GarminPersonalRecord.activity_id,
                    GarminPersonalRecord.observed_date,
                    GarminPersonalRecord.content_hash,
                )
            )
            .order_by(GarminPersonalRecord.observed_date.desc(), GarminPersonalRecord.id.desc())
            .limit(limit)
            .all()
        )

    @staticmethod
    def replay_key(row: GarminPersonalRecord, version: str, input_fingerprint: str) -> str:
        return f"{row.id}:{row.content_hash}:{input_fingerprint}:{version}"

    @staticmethod
    def replay_outcome(db: Session, user_id: UUID, key: str) -> GarminPersonalOutcome | None:
        return db.get(GarminPersonalOutcome, (user_id, "activity_files", "replay", key))

    @staticmethod
    def _replay_outcome_exists(user_id: UUID, version: str, *, retry_failed: bool = False) -> Exists:
        # This inventory aggregate reports the last attempted current raw
        # original/version. Exact freshness is checked per file against its
        # composite fingerprint, without loading any binary payload.
        fingerprint_prefix = func.concat(
            cast(GarminPersonalRecord.id, String), ":", GarminPersonalRecord.content_hash, ":"
        )
        query = select(GarminPersonalOutcome.user_id).where(
            GarminPersonalOutcome.user_id == user_id,
            GarminPersonalOutcome.endpoint == "activity_files",
            GarminPersonalOutcome.lane == "replay",
            GarminPersonalOutcome.request_key.startswith(fingerprint_prefix),
            GarminPersonalOutcome.request_key.endswith(":" + version),
        )
        if retry_failed:
            query = query.where(GarminPersonalOutcome.status.in_(["processed", "skipped"]))
        return query.exists()

    def missing_originals(self, db: Session, user_id: UUID, version: str, limit: int) -> list[GarminPersonalRecord]:
        """All known Personal activities, including dates before the wellness floor."""
        original = aliased(GarminPersonalRecord)
        downloaded = (
            select(original.id)
            .where(
                original.user_id == user_id,
                original.endpoint == "activity_files",
                original.activity_id == GarminPersonalRecord.activity_id,
                original.binary_payload.is_not(None),
            )
            .exists()
        )
        attempted = (
            select(GarminPersonalOutcome.user_id)
            .where(
                GarminPersonalOutcome.user_id == user_id,
                GarminPersonalOutcome.endpoint == "activity_files",
                GarminPersonalOutcome.lane == "originals",
                GarminPersonalOutcome.request_key
                == func.concat(cast(GarminPersonalRecord.activity_id, String), ":", version),
            )
            .exists()
        )
        return (
            db.query(GarminPersonalRecord)
            .options(
                load_only(
                    GarminPersonalRecord.id,
                    GarminPersonalRecord.activity_id,
                    GarminPersonalRecord.observed_date,
                )
            )
            .filter(
                GarminPersonalRecord.user_id == user_id,
                GarminPersonalRecord.endpoint == "activities",
                GarminPersonalRecord.activity_id.is_not(None),
                ~downloaded,
                ~attempted,
            )
            .order_by(GarminPersonalRecord.observed_date.desc(), GarminPersonalRecord.activity_id.desc())
            .limit(limit)
            .all()
        )

    def retry_replay_failures(self, db: Session, user_id: UUID, version: str) -> None:
        """An explicit operator retry removes only current-version terminal errors."""
        db.query(GarminPersonalOutcome).filter(
            GarminPersonalOutcome.user_id == user_id,
            GarminPersonalOutcome.lane.in_(["replay", "originals"]),
            GarminPersonalOutcome.status.not_in(["processed", "skipped", "success"]),
            GarminPersonalOutcome.request_key.endswith(":" + version),
        ).delete(synchronize_session=False)
        db.commit()

    def replay_progress(self, db: Session, user_id: UUID, version: str) -> PersonalReplayProgress:
        saved = (
            db.query(func.count())
            .select_from(GarminPersonalRecord)
            .filter(
                GarminPersonalRecord.user_id == user_id,
                GarminPersonalRecord.endpoint == "activity_files",
                GarminPersonalRecord.binary_payload.is_not(None),
            )
        )
        progress = PersonalReplayProgress(
            normalizer_version=version,
            saved_originals=saved.scalar() or 0,
            remaining_originals=saved.filter(~self._replay_outcome_exists(user_id, version)).scalar() or 0,
        )
        # Count using the same indexed, metadata-only inventory predicates.
        progress.missing_originals = self._missing_original_count(db, user_id)
        latest_attempts = (
            db.query(
                GarminPersonalOutcome.status.label("status"),
                GarminPersonalOutcome.start_date.label("start_date"),
                func.row_number()
                .over(
                    partition_by=GarminPersonalRecord.id,
                    order_by=GarminPersonalOutcome.updated_at.desc(),
                )
                .label("attempt_rank"),
            )
            .join(
                GarminPersonalRecord,
                GarminPersonalOutcome.request_key.startswith(
                    func.concat(cast(GarminPersonalRecord.id, String), ":", GarminPersonalRecord.content_hash, ":")
                ),
            )
            .filter(
                GarminPersonalOutcome.user_id == user_id,
                GarminPersonalRecord.user_id == user_id,
                GarminPersonalOutcome.endpoint == "activity_files",
                GarminPersonalOutcome.lane == "replay",
                GarminPersonalOutcome.request_key.endswith(":" + version),
            )
            .subquery()
        )
        rows = (
            db.query(latest_attempts.c.status, func.count(), func.min(latest_attempts.c.start_date))
            .filter(latest_attempts.c.attempt_rank == 1)
            .group_by(latest_attempts.c.status)
            .all()
        )
        for status, count, oldest in rows:
            if status in {"processed", "skipped", "failed", "unavailable", "timed_out", "malformed", "unsupported"}:
                setattr(progress, status, count)
            if status in {"processed", "skipped"} and oldest is not None:
                progress.oldest_processed_date = min(progress.oldest_processed_date or oldest, oldest)
        original_errors = (
            db.query(GarminPersonalOutcome.status, func.count())
            .filter(
                GarminPersonalOutcome.user_id == user_id,
                GarminPersonalOutcome.endpoint == "activity_files",
                GarminPersonalOutcome.lane == "originals",
                GarminPersonalOutcome.request_key.endswith(":" + version),
                GarminPersonalOutcome.status.in_(["unavailable", "failed"]),
            )
            .group_by(GarminPersonalOutcome.status)
            .all()
        )
        for status, count in original_errors:
            if status == "unavailable":
                progress.unavailable_originals = count
            else:
                progress.failed_originals = count
        return progress

    @staticmethod
    def _missing_original_count(db: Session, user_id: UUID) -> int:
        original = aliased(GarminPersonalRecord)
        return (
            db.query(func.count())
            .select_from(GarminPersonalRecord)
            .filter(
                GarminPersonalRecord.user_id == user_id,
                GarminPersonalRecord.endpoint == "activities",
                GarminPersonalRecord.activity_id.is_not(None),
                ~select(original.id)
                .where(
                    original.user_id == user_id,
                    original.endpoint == "activity_files",
                    original.activity_id == GarminPersonalRecord.activity_id,
                    original.binary_payload.is_not(None),
                )
                .exists(),
            )
            .scalar()
            or 0
        )

    @staticmethod
    def archive_items(endpoint: str, records: list[JsonValue]) -> list[JsonValue]:
        """Split documented range envelopes into stable individual resources."""
        envelope_keys = {"daily_summaries": "data", "hrv_summaries": "hrvSummaries", "weight": "dailyWeightSummaries"}
        key = envelope_keys.get(endpoint)
        if key is None:
            return [item for item in records if item is not None]
        result: list[JsonValue] = []
        for item in records:
            if isinstance(item, dict) and isinstance(item.get(key), list):
                for child in item[key]:
                    if isinstance(child, dict):
                        # Preserve every envelope field alongside one resource.
                        result.append({**item, key: [child]})
            elif item is not None:
                result.append(item)
        return result

    @staticmethod
    def maxmet_day(item: dict[str, JsonValue]) -> dict[str, JsonValue]:
        """A MaxMetDTO dates itself only inside its per-sport VO2MaxDTOs; any other item is returned unchanged."""
        if "calendarDate" in item:
            return item
        for sport in ("generic", "cycling", "rowing"):
            child = item.get(sport)
            if isinstance(child, dict) and isinstance(child.get("calendarDate"), str):
                return child
        return item

    @staticmethod
    def resource_key(endpoint: str, payload: JsonValue, fallback: date) -> str:
        """Stable provider identity; hashes are only for unidentifiable records."""
        if endpoint == "profile":
            return "snapshot"
        item = payload
        if isinstance(item, dict):
            if endpoint == "heart_rate_zones":
                identity = {
                    key: item[key] for key in ("sport", "sportType", "trainingMethod", "source", "id") if key in item
                }
                if identity:
                    return "zone:" + hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
            for envelope in ("data", "hrvSummaries", "dailyWeightSummaries"):
                children = item.get(envelope)
                if isinstance(children, list) and len(children) == 1 and isinstance(children[0], dict):
                    item = children[0]
                    break
            item = GarminPersonalRepository.maxmet_day(item)
            for key in ("activityId", "weightId", "samplePk", "mealId", "id"):
                value = item.get(key)
                if isinstance(value, (str, int)) and not isinstance(value, bool):
                    return "id:" + hashlib.sha256(str(value).encode()).hexdigest()
            for key in ("calendarDate", "summaryDate", "mealDate", "date", "timestampGMT", "startDate"):
                value = item.get(key)
                if isinstance(value, dict):
                    value = value.get("localDate") or value.get("date")
                if isinstance(value, (str, int)):
                    return "date:" + hashlib.sha256(str(value).encode()).hexdigest()
        if endpoint in {
            "fitness_age",
            "hrv",
            "nutrition",
            "menstrual_cycle_summary",
            "menstrual_cycle_day",
            "sleep",
            "daily_summary",
            "spo2",
            "heart_rate",
        }:
            return "date:" + fallback.isoformat()
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        return "content:" + hashlib.sha256(encoded).hexdigest()

    def outcome(
        self,
        db: Session,
        user_id: UUID,
        endpoint: str,
        lane: str,
        request_key: str,
        status: str,
        start: date | None,
        end: date | None,
        error_code: str | None = None,
        record_count: int = 0,
    ) -> None:
        row = db.get(GarminPersonalOutcome, (user_id, endpoint, lane, request_key))
        if row is None:
            row = GarminPersonalOutcome(user_id=user_id, endpoint=endpoint, lane=lane, request_key=request_key)
        row.status, row.start_date, row.end_date = status, start, end
        row.error_code, row.record_count = error_code, record_count
        row.updated_at = datetime.now(timezone.utc)
        db.add(row)
        db.commit()

    def outcomes(self, db: Session, user_id: UUID, endpoint: str, lane: str) -> list[GarminPersonalOutcome]:
        return db.query(GarminPersonalOutcome).filter_by(user_id=user_id, endpoint=endpoint, lane=lane).all()

    def outcome_counts(self, db: Session, user_id: UUID) -> dict[tuple[str, str], OutcomeCounts]:
        rows = (
            db.query(
                GarminPersonalOutcome.endpoint, GarminPersonalOutcome.lane, GarminPersonalOutcome.status, func.count()
            )
            .filter_by(user_id=user_id)
            .group_by(GarminPersonalOutcome.endpoint, GarminPersonalOutcome.lane, GarminPersonalOutcome.status)
            .all()
        )
        result: dict[tuple[str, str], OutcomeCounts] = {}
        for endpoint, lane, status, count in rows:
            key = (endpoint, lane)
            if key not in result:
                result[key] = OutcomeCounts(success=0, empty=0, unavailable=0, failed=0, unsupported=0)
            if status in result[key]:
                result[key][status] = count
        return result

    def activity_children(self, db: Session, user_id: UUID, parent_id: str) -> list[JsonValue]:
        """Owner-scoped recorded parent links; do not infer children from time alone."""
        rows = (
            db.query(GarminPersonalRecord.payload)
            .filter(
                GarminPersonalRecord.user_id == user_id,
                GarminPersonalRecord.endpoint == "activities",
                cast(GarminPersonalRecord.payload["data"]["parentId"].as_string(), String) == parent_id,
            )
            .all()
        )
        return [row.payload["data"] for row in rows]

    def next_activity_id(
        self,
        db: Session,
        user_id: UUID,
        after_id: str | None = None,
        start: date | None = None,
        end: date | None = None,
    ) -> str | None:
        """Indexed descending keyset scan; each activity is processed once."""
        query = db.query(GarminPersonalRecord.activity_id).filter_by(user_id=user_id, endpoint="activities")
        query = query.filter(GarminPersonalRecord.activity_id.is_not(None))
        if after_id:
            query = query.filter(GarminPersonalRecord.activity_id < int(after_id))
        if start:
            query = query.filter(GarminPersonalRecord.observed_date >= start)
        if end:
            query = query.filter(GarminPersonalRecord.observed_date <= end)
        row = query.order_by(GarminPersonalRecord.activity_id.desc()).first()
        return str(row[0]) if row else None

    def connection_for_update(self, db: Session, user_id: UUID) -> UserConnection | None:
        return db.query(UserConnection).filter_by(user_id=user_id, provider="garmin").with_for_update().one_or_none()

    def expire(self, db: Session, user_id: UUID) -> None:
        connection = self.connection_for_update(db, user_id)
        if connection is not None:
            connection.status = ConnectionStatus.EXPIRED
            connection.access_token = connection.refresh_token = connection.token_expires_at = None
            connection.updated_at = datetime.now(timezone.utc)
            connection.authorization_version += 1
        self.stop(db, user_id, error_code="credential_expired")

    @staticmethod
    def source_observed_date(payload: JsonValue) -> date | None:
        if isinstance(payload, dict):
            summary = payload.get("summaryDTO")
            if isinstance(summary, dict):
                explicit = GarminPersonalRepository.source_observed_date(summary)
                if explicit is not None:
                    return explicit
            for envelope in ("data", "hrvSummaries", "dailyWeightSummaries"):
                children = payload.get(envelope)
                if isinstance(children, list) and len(children) == 1 and isinstance(children[0], dict):
                    payload = children[0]
                    break
            payload = GarminPersonalRepository.maxmet_day(payload)
            for key in (
                "calendarDate",
                "summaryDate",
                "mealDate",
                "startTimeGMT",
                "startTimeLocal",
                "date",
                "calendar_date",
            ):
                value = payload.get(key)
                if isinstance(value, dict):
                    value = value.get("localDate") or value.get("date")
                if isinstance(value, str):
                    try:
                        return date.fromisoformat(value[:10])
                    except ValueError:
                        continue
        return None

    @staticmethod
    def observed_date(payload: JsonValue, fallback: date) -> date:
        return GarminPersonalRepository.source_observed_date(payload) or fallback

    def activity_observed_date(
        self, db: Session, user_id: UUID, activity_id: int | None, payload: JsonValue, fallback: date
    ) -> date:
        explicit = self.source_observed_date(payload)
        if explicit is not None:
            return explicit
        if activity_id is not None:
            parent = (
                db.query(GarminPersonalRecord.observed_date)
                .filter_by(user_id=user_id, endpoint="activities", activity_id=activity_id)
                .first()
            )
            if parent:
                return parent[0]
        return fallback

    def records(
        self,
        db: Session,
        user_id: UUID,
        endpoint: str | None = None,
        start: date | None = None,
        end: date | None = None,
        limit: int = 50,
        offset: int = 0,
        endpoints: list[str] | None = None,
    ) -> tuple[list[GarminPersonalRecord], int]:
        query = db.query(GarminPersonalRecord).filter_by(user_id=user_id)
        if endpoint:
            query = query.filter_by(endpoint=endpoint)
        if endpoints is not None:
            query = query.filter(GarminPersonalRecord.endpoint.in_(endpoints))
        if start:
            query = query.filter(GarminPersonalRecord.observed_date >= start)
        if end:
            query = query.filter(GarminPersonalRecord.observed_date <= end)
        total = query.count()
        return query.order_by(GarminPersonalRecord.observed_date.desc(), GarminPersonalRecord.id).offset(offset).limit(
            limit
        ).all(), total

    def record(self, db: Session, user_id: UUID, record_id: UUID) -> GarminPersonalRecord | None:
        return db.query(GarminPersonalRecord).filter_by(user_id=user_id, id=record_id).one_or_none()

    def aggregates(self, db: Session, user_id: UUID) -> dict[str, tuple[int, date, date]]:
        rows = (
            db.query(
                GarminPersonalRecord.endpoint,
                func.count(),
                func.min(GarminPersonalRecord.observed_date),
                func.max(GarminPersonalRecord.observed_date),
            )
            .filter_by(user_id=user_id)
            .group_by(GarminPersonalRecord.endpoint)
            .all()
        )
        return {endpoint: (count, earliest, latest) for endpoint, count, earliest, latest in rows}


personal_repository = GarminPersonalRepository()
