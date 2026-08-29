"""Garmin webhook handler.

Garmin delivers data inline (PUSH mode). ``dispatch()`` stores the raw
payload, enqueues a Celery task for async processing, and returns
``{"status": "accepted"}`` immediately so Garmin's 30-second timeout is
never exceeded.

PING (callbackURL-based) mode is not supported — those notifications are
ignored and the endpoint still returns 200 so Garmin stops retrying.
"""

import base64
import contextlib
import hashlib
import json
import logging
from typing import Any
from uuid import UUID, uuid4

from celery import current_app as celery_app
from fastapi import HTTPException, Request

from app.database import DbSession
from app.repositories import UserConnectionRepository
from app.schemas.historical_cloud_sync import (
    HistoricalCallbackItemCreate,
    HistoricalCallbackReceiptCreate,
)
from app.services.historical_cloud_sync_service import (
    HistoricalCloudSyncConflictError,
    HistoricalCloudSyncNotFoundError,
    historical_cloud_sync_service,
)
from app.services.providers.garmin.backfill_state import (
    get_backfill_status,
    get_trace_id,
    mark_type_success,
)
from app.services.providers.garmin.data_247 import Garmin247Data
from app.services.providers.garmin.handlers.activities import process_activity_notification
from app.services.providers.garmin.handlers.lifecycle import (
    process_deregistrations,
    process_user_permissions,
)
from app.services.providers.garmin.handlers.wellness import process_wellness_items
from app.services.providers.garmin.workouts import GarminWorkouts
from app.services.providers.templates.base_webhook_handler import BaseWebhookHandler
from app.services.raw_payload_storage import store_raw_payload
from app.utils.structured_logging import log_structured

logger = logging.getLogger(__name__)

WELLNESS_TYPES: list[str] = [
    "dailies",
    "epochs",
    "sleeps",
    "bodyComps",
    "hrv",
    "stressDetails",
    "allDayRespiration",
    "pulseox",
    "healthSnapshot",
    "skinTemp",
    "moveIQActivities",
    "mct",
    "userMetrics",
    "bloodPressures",
    "activityDetails",
    "activityFiles",
]

# Celery task paths — used with send_task() to avoid circular imports
_TRIGGER_NEXT_TASK = "app.integrations.celery.tasks.garmin.backfill_task.trigger_next_pending_type"
_PROCESS_PUSH_TASK = "app.integrations.celery.tasks.webhook_push_task.process_webhook_push"
_PROCESS_HISTORICAL_RECEIPT_TASK = (
    "app.integrations.celery.tasks.garmin.historical_callback_task.process_historical_callback_receipt"
)

_PROVIDER_ITEM_ID_FIELDS = (
    "summaryId",
    "activityId",
    "activityUUID",
    "fileId",
    "id",
)


class GarminWebhookHandler(BaseWebhookHandler):
    """Webhook handler for Garmin Health API push/ping events.

    Garmin does not sign request bodies with HMAC; it identifies itself via the
    ``garmin-client-id`` request header.  ``verify_signature`` checks that this
    header is present.
    """

    def __init__(self, garmin_workouts: GarminWorkouts, garmin_247: Garmin247Data) -> None:
        super().__init__("garmin")
        self.garmin_workouts = garmin_workouts
        self.garmin_247 = garmin_247
        self.connection_repo = UserConnectionRepository()

    def extract_user_id(self, payload: dict[str, Any]) -> str | None:
        """Garmin batches items under data-type keys; userId lives per item."""
        user_ids = {
            str(item["userId"])
            for items in payload.values()
            if isinstance(items, list)
            for item in items
            if isinstance(item, dict) and item.get("userId")
        }
        return ",".join(sorted(user_ids)) or None

    # ------------------------------------------------------------------
    # BaseWebhookHandler interface
    # ------------------------------------------------------------------

    def verify_signature(self, request: Request, body: bytes) -> bool:
        client_id = request.headers.get("garmin-client-id")
        if not client_id:
            log_structured(
                logger,
                "warning",
                "Missing garmin-client-id header",
                provider="garmin",
                action="webhook_signature_invalid",
            )
            return False
        return True

    def parse_payload(self, body: bytes) -> dict[str, Any]:
        try:
            return json.loads(body)
        except (json.JSONDecodeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="Invalid JSON body") from exc

    def handle(self, request: Request, body: bytes, db: DbSession) -> dict[str, Any]:
        """Keep the provider bytes intact through durable ingress."""
        if not self.verify_signature(request, body):
            raise HTTPException(status_code=401, detail="Invalid webhook signature")
        return self.dispatch(db, self.parse_payload(body), raw_body=body)

    def dispatch(
        self,
        db: DbSession,
        payload: dict[str, Any],
        *,
        raw_body: bytes | None = None,
    ) -> dict[str, Any]:
        """Accept the webhook and enqueue async processing.

        Returns ``{"status": "accepted"}`` immediately so Garmin's 30-second
        timeout is never exceeded. Actual processing runs in ``process_webhook_push``
        Celery task.
        """
        request_trace_id = str(uuid4())[:8]
        exact_body = raw_body or json.dumps(
            payload,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")

        item_counts = {k: len(v) if isinstance(v, list) else 1 for k, v in payload.items()}
        garmin_user_ids = list(
            {
                item.get("userId")
                for items in payload.values()
                if isinstance(items, list)
                for item in items
                if isinstance(item, dict) and item.get("userId")
            }
        )
        log_structured(
            logger,
            "info",
            "Received Garmin webhook",
            provider="garmin",
            trace_id=request_trace_id,
            item_counts=item_counts,
            garmin_user_ids=garmin_user_ids,
        )

        store_raw_payload(
            source="webhook",
            provider="garmin",
            payload=exact_body.decode("utf-8", errors="replace"),
            trace_id=request_trace_id,
        )

        try:
            live_payload, receipt_ids = self._record_historical_receipts(db, payload, exact_body)
        except HistoricalCloudSyncConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

        # Receipt work is always addressed by its durable PostgreSQL identity.
        # Replays enqueue the same receipt again, allowing a lost Celery publish
        # to recover without inserting or processing the callback twice.
        for receipt_id in receipt_ids:
            celery_app.send_task(
                _PROCESS_HISTORICAL_RECEIPT_TASK,
                args=[str(receipt_id)],
                queue="garmin_sync",
            )

        if not receipt_ids or self._has_live_delivery(live_payload):
            # garmin_sync is isolated from the default queue so high-volume
            # live-push events and backfill tasks don't starve each other.
            task = celery_app.send_task(
                _PROCESS_PUSH_TASK,
                args=["garmin", live_payload, request_trace_id],
                queue="garmin_sync",
            )
            log_structured(
                logger,
                "info",
                "Enqueued Garmin webhook processing task",
                provider="garmin",
                trace_id=request_trace_id,
                task_id=getattr(task, "id", None),
            )

        return {"status": "accepted"}

    @staticmethod
    def _provider_item_id(item: dict[str, Any]) -> str | None:
        for field in _PROVIDER_ITEM_ID_FIELDS:
            value = item.get(field)
            if value is not None:
                return str(value)
        summary = item.get("summary")
        if isinstance(summary, dict):
            for field in _PROVIDER_ITEM_ID_FIELDS:
                value = summary.get(field)
                if value is not None:
                    return str(value)
        return None

    @classmethod
    def _delivery_manifest(cls, payload: dict[str, Any]) -> list[dict[str, Any]]:
        """Return stable provider identities without normalizing the raw body."""
        manifest: list[dict[str, Any]] = []
        for request_type in sorted(payload):
            items = payload[request_type]
            if not isinstance(items, list):
                continue
            for original_index, item in enumerate(items):
                if not isinstance(item, dict):
                    manifest.append(
                        {"type": request_type, "index": original_index, "value": item}
                    )
                    continue
                provider_item_id = cls._provider_item_id(item)
                identity: dict[str, Any] = {
                    "type": request_type,
                    "index": original_index,
                    "userId": item.get("userId"),
                }
                if provider_item_id is not None:
                    identity["providerItemId"] = provider_item_id
                else:
                    identity["item"] = item
                manifest.append(identity)
        return manifest

    @classmethod
    def _callback_identity(
        cls,
        *,
        user_id: UUID,
        provider_user_id: str,
        request_type: str,
        payload: dict[str, Any],
    ) -> str:
        identity = {
            "user_id": str(user_id),
            "provider_user_id": provider_user_id,
            "request_type": request_type,
            "delivery": cls._delivery_manifest(payload),
        }
        encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"), default=str).encode()
        return f"garmin:{hashlib.sha256(encoded).hexdigest()}"

    def _record_historical_receipts(
        self,
        db: DbSession,
        payload: dict[str, Any],
        raw_body: bytes,
    ) -> tuple[dict[str, Any], list[UUID]]:
        """Durably claim historical items, leaving unmatched items on live ingress."""
        live_payload = dict(payload)
        receipt_ids: list[UUID] = []
        raw_body_base64 = base64.b64encode(raw_body).decode("ascii")

        for request_type, value in payload.items():
            if not isinstance(value, list) or not value:
                continue
            grouped: dict[str, list[tuple[int, dict[str, Any]]]] = {}
            for original_index, item in enumerate(value):
                if not isinstance(item, dict) or item.get("userId") is None:
                    continue
                grouped.setdefault(str(item["userId"]), []).append((original_index, item))

            matched_indexes: set[int] = set()
            for provider_user_id, indexed_items in grouped.items():
                connections = self.connection_repo.get_all_by_provider_user_id(
                    db,
                    "garmin",
                    provider_user_id,
                )
                for connection in connections:
                    callback = HistoricalCallbackReceiptCreate(
                        provider="garmin",
                        provider_user_id=provider_user_id,
                        request_type=request_type,
                        callback_identity=self._callback_identity(
                            user_id=connection.user_id,
                            provider_user_id=provider_user_id,
                            request_type=request_type,
                            payload=payload,
                        ),
                        raw_body=raw_body,
                        payload={
                            **payload,
                            "__ow_ingress": {
                                "raw_body_base64": raw_body_base64,
                                "provider_user_id": provider_user_id,
                                "request_type": request_type,
                            },
                        },
                        items=[
                            HistoricalCallbackItemCreate(
                                original_index=original_index,
                                provider_item_id=self._provider_item_id(item),
                                original_payload=item,
                            )
                            for original_index, item in indexed_items
                        ],
                    )
                    try:
                        result = historical_cloud_sync_service.record_callback(
                            db,
                            connection.user_id,
                            callback,
                        )
                    except HistoricalCloudSyncNotFoundError:
                        continue
                    receipt_ids.append(result.receipt.id)
                    matched_indexes.update(index for index, _ in indexed_items)

            if matched_indexes:
                live_payload[request_type] = [
                    item for original_index, item in enumerate(value) if original_index not in matched_indexes
                ]

        return live_payload, receipt_ids

    @staticmethod
    def _has_live_delivery(payload: dict[str, Any]) -> bool:
        return any(value if isinstance(value, list) else True for value in payload.values())

    def process_payload(self, db: DbSession, payload: dict[str, Any], trace_id: str) -> dict[str, Any]:
        """Process a Garmin PUSH payload synchronously.

        Called by the ``process_webhook_push`` Celery task with its own DB session.
        Raises on infrastructure errors so the task can retry.
        """
        errors: list[str] = []
        synced_user_ids: set[UUID] = set()
        users_with_new_success: set[str] = set()

        # --- data processing ---------------------------------------------
        act_result = self._process_activities(db, payload, errors, synced_user_ids, users_with_new_success, trace_id)
        well_result = self._process_wellness(db, payload, errors, synced_user_ids, users_with_new_success, trace_id)

        # --- commit + update last_synced_at ------------------------------
        db.commit()

        for uid in synced_user_ids:
            with contextlib.suppress(Exception):
                connection = self.connection_repo.get_active_connection(db, uid, "garmin")
                if connection:
                    self.connection_repo.update_last_synced_at(db, connection)

        # --- build response ----------------------------------------------
        response: dict[str, Any] = {
            "processed": act_result["processed_count"],
            "saved": act_result["saved_count"],
            "errors": errors,
            "activities": act_result["details"],
            "wellness": well_result,
            "backfill_chained": [],
        }

        self._process_lifecycle_events(db, payload, response, trace_id)
        response["backfill_chained"] = self._chain_backfills(users_with_new_success, trace_id)
        return response

    # ------------------------------------------------------------------
    # Private dispatch helpers
    # ------------------------------------------------------------------

    def _process_activities(
        self,
        db: DbSession,
        payload: dict[str, Any],
        errors: list[str],
        synced_user_ids: set[UUID],
        users_with_new_success: set[str],
        request_trace_id: str,
    ) -> dict[str, Any]:
        processed_count = 0
        saved_count = 0
        details: list[dict[str, Any]] = []

        for notification in payload.get("activities", []):
            per_profile_results = process_activity_notification(
                db, self.connection_repo, self.garmin_workouts, notification, request_trace_id
            )
            details.extend(per_profile_results)
            for result in per_profile_results:
                status = result.get("status")
                uid_str = result.get("internal_user_id")
                if status in ("saved", "fetched"):
                    processed_count += 1
                    if status == "saved":
                        saved_count += len(result.get("record_ids", []))
                    if uid_str:
                        synced_user_ids.add(UUID(uid_str))
                        if mark_type_success(uid_str, "activities"):
                            users_with_new_success.add(uid_str)
                elif status == "duplicate":
                    if uid_str and mark_type_success(uid_str, "activities"):
                        users_with_new_success.add(uid_str)
                elif status in ("error", "user_not_found"):
                    errors.append(result.get("error", "Unknown error"))

        return {"processed_count": processed_count, "saved_count": saved_count, "details": details}

    def _process_wellness(
        self,
        db: DbSession,
        payload: dict[str, Any],
        errors: list[str],
        synced_user_ids: set[UUID],
        users_with_new_success: set[str],
        request_trace_id: str,
    ) -> dict[str, Any]:
        wellness_results: dict[str, Any] = {}

        for data_type in WELLNESS_TYPES:
            if not payload.get(data_type):
                continue

            items = payload[data_type]
            log_structured(
                logger,
                "info",
                "Processing wellness notifications",
                provider="garmin",
                trace_id=request_trace_id,
                summary_type=data_type,
                count=len(items),
            )

            result = process_wellness_items(
                db, self.connection_repo, self.garmin_247, data_type, items, errors, synced_user_ids, request_trace_id
            )
            wellness_results[data_type] = {"processed": result["processed"], "saved": result["saved"]}

            for uid_str in result.get("succeeded_users", []):
                if mark_type_success(uid_str, data_type):
                    users_with_new_success.add(uid_str)

        return wellness_results

    def _process_lifecycle_events(
        self,
        db: DbSession,
        payload: dict[str, Any],
        response: dict[str, Any],
        request_trace_id: str,
    ) -> None:
        if "userPermissionsChange" in payload:
            try:
                response["userPermissionsChange"] = process_user_permissions(
                    db, self.connection_repo, payload["userPermissionsChange"], request_trace_id
                )
            except Exception as e:
                log_structured(
                    logger,
                    "error",
                    "Failed to process permission changes",
                    provider="garmin",
                    trace_id=request_trace_id,
                    error=str(e),
                )
                response["userPermissionsChange"] = {"updated": 0, "errors": [str(e)]}

        if "deregistrations" in payload:
            try:
                response["deregistrations"] = process_deregistrations(
                    db, self.connection_repo, payload["deregistrations"], request_trace_id
                )
            except Exception as e:
                log_structured(
                    logger,
                    "error",
                    "Failed to process deregistrations",
                    provider="garmin",
                    trace_id=request_trace_id,
                    error=str(e),
                )
                response["deregistrations"] = {"revoked": 0, "errors": [str(e)]}

    def _chain_backfills(self, users_with_new_success: set[str], request_trace_id: str) -> list[str]:
        backfill_triggered: list[str] = []
        for user_id_str in users_with_new_success:
            backfill_status = get_backfill_status(user_id_str)
            if backfill_status["overall_status"] in ("in_progress", "retry_in_progress"):
                trace_id = get_trace_id(user_id_str) or request_trace_id
                log_structured(
                    logger,
                    "info",
                    "Triggering next backfill",
                    provider="garmin",
                    trace_id=trace_id,
                    user_id=user_id_str,
                    current_window=backfill_status["current_window"],
                    total_windows=backfill_status["total_windows"],
                )
                celery_app.send_task(_TRIGGER_NEXT_TASK, args=[user_id_str])
                backfill_triggered.append(user_id_str)
        return backfill_triggered

    def supported_event_types(self) -> list[str]:
        return ["activities", *WELLNESS_TYPES, "userPermissionsChange", "deregistrations"]
