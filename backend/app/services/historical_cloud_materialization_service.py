"""Atomic materialization of durable Garmin historical callback receipts."""

import base64
import binascii
import hashlib
import json
from collections.abc import Callable, Sequence
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID, uuid4

from app.database import DbSession
from app.models import DataPointSeries, DataSource, EventRecord, SeriesTypeDefinition
from app.models.historical_callback_item import HistoricalCallbackItem
from app.models.historical_callback_receipt import HistoricalCallbackReceipt
from app.models.historical_provider_request import HistoricalProviderRequest
from app.models.historical_sync_batch import HistoricalSyncBatch
from app.models.historical_sync_session import HistoricalSyncSession
from app.schemas.historical_cloud_sync import (
    HistoricalCallbackDisposition,
    HistoricalCallbackDropReason,
    HistoricalCallbackItemDispositionUpdate,
)
from app.schemas.historical_sync import (
    HistoricalSyncCanonicalBatch,
    HistoricalSyncCanonicalMetric,
    HistoricalSyncCanonicalSleep,
    HistoricalSyncCanonicalSource,
    HistoricalSyncCanonicalWorkout,
    HistoricalSyncDroppedItem,
    HistoricalSyncMaterializationEnvelope,
    HistoricalSyncOriginalBatchData,
    HistoricalSyncSleepSummary,
    HistoricalSyncWorkoutSummary,
    historical_materialization_delivery_checksum,
)
from app.services.historical_cloud_sync_service import (
    HistoricalCloudSyncConflictError,
    HistoricalCloudSyncNotFoundError,
    historical_cloud_sync_service,
)
from app.services.historical_sync_service import historical_sync_service
from app.services.providers.materialization import (
    BatchMaterializationResult,
    IndexedProviderItem,
    ItemMaterializationResult,
    dropped_item,
)

GarminHistoricalImporter = Callable[
    [DbSession, UUID, str, Sequence[IndexedProviderItem]],
    BatchMaterializationResult,
]


class HistoricalCloudMaterializationService:
    """Build one locked materialization envelope without proving range coverage."""

    @staticmethod
    def _verified_raw_body(receipt: HistoricalCallbackReceipt) -> bytes:
        ingress = receipt.payload.get("__ow_ingress")
        encoded = ingress.get("raw_body_base64") if isinstance(ingress, dict) else None
        if not isinstance(encoded, str):
            raise HistoricalCloudSyncConflictError("Historical receipt omitted immutable raw provider bytes")
        try:
            raw_body = base64.b64decode(encoded, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise HistoricalCloudSyncConflictError("Historical receipt raw provider bytes are invalid") from exc
        if hashlib.sha256(raw_body).hexdigest() != receipt.payload_checksum:
            raise HistoricalCloudSyncConflictError("Historical receipt raw provider bytes conflict with its checksum")
        return raw_body

    @staticmethod
    def _collection(request_type: str) -> Literal["records", "sleep", "workouts"]:
        if request_type in {"activities", "activityDetails"}:
            return "workouts"
        if request_type == "sleeps":
            return "sleep"
        return "records"

    @staticmethod
    def _indexed_items(
        receipt: HistoricalCallbackReceipt,
        ledger_items: Sequence[HistoricalCallbackItem],
    ) -> list[IndexedProviderItem]:
        return [
            IndexedProviderItem.garmin(receipt.request_type, item.original_index, item.original_payload)
            for item in ledger_items
        ]

    @staticmethod
    def _outside_request_window(
        item: IndexedProviderItem,
        request: HistoricalProviderRequest,
    ) -> bool:
        if request.request_type not in {"activities", "activityDetails", "dailies", "hrv", "sleeps"}:
            return False
        value = item.payload.get("startTimeInSeconds")
        if value is None and request.request_type == "activityDetails":
            summary = item.payload.get("summary")
            value = summary.get("startTimeInSeconds") if isinstance(summary, dict) else None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return False
        try:
            occurred_at = datetime.fromtimestamp(value, tz=timezone.utc)
        except (OSError, OverflowError, ValueError):
            return False
        return occurred_at < request.requested_from or occurred_at >= request.requested_to

    @staticmethod
    def _validate_results(
        indexed_items: Sequence[IndexedProviderItem], result: BatchMaterializationResult
    ) -> dict[int, ItemMaterializationResult]:
        expected = {item.original_index: item for item in indexed_items}
        actual = {item.original_index: item for item in result.items}
        if set(actual) != set(expected):
            raise HistoricalCloudSyncConflictError("Importer did not account for every original callback item")
        for original_index, item_result in actual.items():
            original = expected[original_index]
            if item_result.item_key != original.item_key or item_result.provider_item_id != original.provider_item_id:
                raise HistoricalCloudSyncConflictError("Importer changed an original callback item identity")
        return actual

    @staticmethod
    def _source(data_source: DataSource, source_name: str | None = None) -> HistoricalSyncCanonicalSource:
        return HistoricalSyncCanonicalSource(
            provider="garmin",
            source=data_source.writer_id,
            device=data_source.device_id or data_source.device_model,
            device_type=data_source.device_type,
            source_name=source_name or data_source.original_source_name or data_source.source,
            device_model=data_source.device_model,
            upstream_source_key=data_source.source_key,
            recording_method=data_source.recording_method,
        )

    @staticmethod
    def _number(value: Decimal | int | None) -> float | None:
        return float(value) if value is not None else None

    def _canonical_workouts(
        self,
        db: DbSession,
        user_id: UUID,
        keys_by_id: dict[UUID, list[str]],
    ) -> list[HistoricalSyncCanonicalWorkout]:
        output: list[HistoricalSyncCanonicalWorkout] = []
        for record_id, input_keys in keys_by_id.items():
            record = (
                db.query(EventRecord)
                .join(DataSource, EventRecord.data_source_id == DataSource.id)
                .filter(EventRecord.id == record_id, DataSource.user_id == user_id, DataSource.provider == "garmin")
                .one_or_none()
            )
            if record is None or record.category != "workout":
                raise HistoricalCloudSyncConflictError("Importer returned a non-Garmin workout identity")
            source = db.get(DataSource, record.data_source_id)
            assert source is not None
            detail = record.workout_detail
            output.append(
                HistoricalSyncCanonicalWorkout(
                    ow_event_record_id=record.id,
                    external_id=record.external_id,
                    input_item_keys=sorted(set(input_keys)),
                    normalized_type=record.type or "unknown",
                    start_at=record.start_datetime,
                    end_at=record.end_datetime,
                    source=self._source(source, record.source_name),
                    summary=HistoricalSyncWorkoutSummary(
                        duration_seconds=record.duration_seconds,
                        distance_meters=self._number(detail.distance if detail else None),
                        elevation_gain_meters=self._number(detail.total_elevation_gain if detail else None),
                        energy_kcal=self._number(detail.energy_burned if detail else None),
                        heart_rate_avg_bpm=(
                            round(detail.heart_rate_avg) if detail and detail.heart_rate_avg is not None else None
                        ),
                        heart_rate_max_bpm=detail.heart_rate_max if detail else None,
                    ),
                )
            )
        return output

    def _canonical_metrics(
        self,
        db: DbSession,
        user_id: UUID,
        keys_by_id: dict[UUID, list[str]],
    ) -> list[HistoricalSyncCanonicalMetric]:
        output: list[HistoricalSyncCanonicalMetric] = []
        for sample_id, input_keys in keys_by_id.items():
            row = (
                db.query(DataPointSeries, DataSource, SeriesTypeDefinition)
                .join(DataSource, DataPointSeries.data_source_id == DataSource.id)
                .join(
                    SeriesTypeDefinition,
                    DataPointSeries.series_type_definition_id == SeriesTypeDefinition.id,
                )
                .filter(
                    DataPointSeries.id == sample_id,
                    DataSource.user_id == user_id,
                    DataSource.provider == "garmin",
                )
                .one_or_none()
            )
            if row is None:
                raise HistoricalCloudSyncConflictError("Importer returned a non-Garmin metric identity")
            sample, source, series_type = row
            output.append(
                HistoricalSyncCanonicalMetric(
                    ow_sample_id=sample.id,
                    external_id=sample.external_id,
                    input_item_keys=sorted(set(input_keys)),
                    normalized_series_type=series_type.code,
                    recorded_at=sample.recorded_at,
                    zone_offset=sample.zone_offset,
                    normalized_value=float(sample.value),
                    unit=series_type.unit,
                    source=self._source(source),
                    measurement_definition=sample.measurement_definition,
                    measurement_context=sample.measurement_context,
                    provider_resource_id=sample.provider_resource_id,
                    is_daily_total=bool(sample.is_daily_total),
                )
            )
        return output

    def _canonical_sleep(
        self,
        db: DbSession,
        user_id: UUID,
        keys_by_id: dict[UUID, list[str]],
    ) -> list[HistoricalSyncCanonicalSleep]:
        output: list[HistoricalSyncCanonicalSleep] = []
        for record_id, input_keys in keys_by_id.items():
            record = (
                db.query(EventRecord)
                .join(DataSource, EventRecord.data_source_id == DataSource.id)
                .filter(EventRecord.id == record_id, DataSource.user_id == user_id, DataSource.provider == "garmin")
                .one_or_none()
            )
            if record is None or record.category != "sleep":
                raise HistoricalCloudSyncConflictError("Importer returned a non-Garmin sleep identity")
            source = db.get(DataSource, record.data_source_id)
            assert source is not None
            detail = record.sleep_detail
            output.append(
                HistoricalSyncCanonicalSleep(
                    ow_event_record_id=record.id,
                    external_id=record.external_id,
                    input_item_keys=sorted(set(input_keys)),
                    start_at=record.start_datetime,
                    end_at=record.end_datetime,
                    zone_offset=record.zone_offset,
                    is_nap=detail.is_nap if detail else None,
                    source=self._source(source, record.source_name),
                    summary=HistoricalSyncSleepSummary(
                        duration_seconds=record.duration_seconds,
                        total_minutes=self._number(detail.sleep_total_duration_minutes if detail else None),
                        in_bed_minutes=self._number(detail.sleep_time_in_bed_minutes if detail else None),
                        deep_minutes=self._number(detail.sleep_deep_minutes if detail else None),
                        rem_minutes=self._number(detail.sleep_rem_minutes if detail else None),
                        light_minutes=self._number(detail.sleep_light_minutes if detail else None),
                        awake_minutes=self._number(detail.sleep_awake_minutes if detail else None),
                        efficiency_percent=self._number(detail.sleep_efficiency_score if detail else None),
                    ),
                )
            )
        return output

    def _canonical_batch(
        self,
        db: DbSession,
        user_id: UUID,
        results: dict[int, ItemMaterializationResult],
        local_keys: dict[int, str],
    ) -> HistoricalSyncCanonicalBatch:
        workouts: dict[UUID, list[str]] = {}
        metrics: dict[UUID, list[str]] = {}
        sleeps: dict[UUID, list[str]] = {}
        for original_index, result in results.items():
            local_key = local_keys[original_index]
            for canonical_id in result.canonical_workout_ids:
                workouts.setdefault(canonical_id, []).append(local_key)
            for canonical_id in result.canonical_metric_ids:
                metrics.setdefault(canonical_id, []).append(local_key)
            for canonical_id in result.canonical_sleep_ids:
                sleeps.setdefault(canonical_id, []).append(local_key)
        return HistoricalSyncCanonicalBatch(
            workouts=self._canonical_workouts(db, user_id, workouts),
            metrics=self._canonical_metrics(db, user_id, metrics),
            sleep_sessions=self._canonical_sleep(db, user_id, sleeps),
        )

    @staticmethod
    def _create_processing_batch(
        db: DbSession,
        receipt: HistoricalCallbackReceipt,
        request: HistoricalProviderRequest,
        session: HistoricalSyncSession,
        payload: dict[str, Any],
        accepted_items: int,
    ) -> HistoricalSyncBatch:
        idempotency_key = f"cloud:{receipt.id}"
        existing = historical_sync_service.batches.get_by_idempotency(db, session.id, idempotency_key)
        if existing is not None:
            return existing
        batches = historical_sync_service.batches.list_for_session(db, session.id)
        ordinal = max((batch.ordinal for batch in batches), default=-1) + 1
        now = datetime.now(timezone.utc)
        batch_id = uuid4()
        checksum_payload = {
            "ordinal": ordinal,
            "source_from": request.requested_from.isoformat(),
            "source_to": request.requested_to.isoformat(),
            "data": payload,
        }
        payload_checksum = hashlib.sha256(
            json.dumps(checksum_payload, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        batch = HistoricalSyncBatch(
            id=batch_id,
            session_id=session.id,
            idempotency_key=idempotency_key,
            ordinal=ordinal,
            priority=session.priority,
            source_from=request.requested_from,
            source_to=request.requested_to,
            payload=payload,
            payload_checksum=payload_checksum,
            task_id=f"historical-cloud-{receipt.id}",
            receipt_session_revision=session.revision + 1,
            state="processing",
            accepted_items=accepted_items,
            persisted_items=0,
            materialized_items=0,
            rejected_items=0,
            coverage_proven=False,
            attempt_count=receipt.attempt_count,
            available_at=now,
            lease_expires_at=receipt.lease_expires_at,
            accepted_at=receipt.received_at,
            persisted_at=None,
            circle_acknowledged_at=None,
            circle_covered_from=None,
            circle_covered_through=None,
            error_code=None,
        )
        db.add(batch)
        session.accepted_items += accepted_items
        session.last_batch_ordinal = max(session.last_batch_ordinal or ordinal, ordinal)
        session.revision += 1
        session.updated_at = now
        db.flush()
        return batch

    def materialize_claimed_receipt(
        self,
        db: DbSession,
        receipt_id: UUID,
        importer: GarminHistoricalImporter,
    ) -> HistoricalSyncBatch:
        """Persist importer writes, evidence, batch and outbox in the caller transaction."""
        receipt = historical_cloud_sync_service.receipts.get(db, receipt_id, for_update=True)
        if receipt is None:
            raise HistoricalCloudSyncNotFoundError("Historical callback receipt not found")
        if receipt.provider != "garmin":
            raise HistoricalCloudSyncConflictError("Cloud materialization only accepts Garmin receipts")
        existing = historical_sync_service.batches.get_by_idempotency(
            db, self._session_id(db, receipt), f"cloud:{receipt.id}"
        )
        if receipt.state == "materialized":
            if existing is None or existing.state != "persisted":
                raise HistoricalCloudSyncConflictError("Materialized receipt is missing its persisted batch")
            return existing
        if receipt.state != "processing":
            raise HistoricalCloudSyncConflictError("Historical callback receipt is not leased")

        self._verified_raw_body(receipt)
        request = historical_cloud_sync_service.requests.get(db, receipt.provider_request_id, for_update=True)
        if request is None:
            raise HistoricalCloudSyncNotFoundError("Historical provider request not found")
        session = historical_sync_service.sessions.get(db, request.session_id, for_update=True)
        if session is None or session.user_id != receipt.user_id or session.provider != "garmin":
            raise HistoricalCloudSyncConflictError("Historical receipt does not match its session authority")
        ledger_items = historical_cloud_sync_service.items.list_for_receipt(db, receipt.id)
        indexed_items = self._indexed_items(receipt, ledger_items)
        outside_indexes = {item.original_index for item in indexed_items if self._outside_request_window(item, request)}
        outside_window = [
            dropped_item(item, "outside_window", "provider item starts outside the durable request window")
            for item in indexed_items
            if item.original_index in outside_indexes
        ]
        importable = [item for item in indexed_items if item.original_index not in outside_indexes]
        imported = importer(db, receipt.user_id, receipt.request_type, importable)
        result = BatchMaterializationResult(items=tuple([*imported.items, *outside_window]))
        results = self._validate_results(indexed_items, result)

        collection = self._collection(receipt.request_type)
        sorted_items = sorted(ledger_items, key=lambda item: item.original_index)
        local_keys = {item.original_index: f"{collection}:{position}" for position, item in enumerate(sorted_items)}
        data_values: dict[str, list[dict[str, Any]]] = {"records": [], "sleep": [], "workouts": []}
        data_values[collection] = [item.original_payload for item in sorted_items]
        data = HistoricalSyncOriginalBatchData.model_validate(data_values)
        canonical = self._canonical_batch(db, receipt.user_id, results, local_keys)
        dropped_items: list[HistoricalSyncDroppedItem] = []
        for ledger_item in ledger_items:
            item_result = results[ledger_item.original_index]
            historical_cloud_sync_service.record_item_disposition(
                db,
                receipt.id,
                ledger_item.item_key,
                HistoricalCallbackItemDispositionUpdate(
                    disposition=HistoricalCallbackDisposition(item_result.disposition),
                    drop_reason=(
                        HistoricalCallbackDropReason(item_result.drop_reason)
                        if item_result.drop_reason is not None
                        else None
                    ),
                    drop_detail=item_result.drop_detail,
                    canonical_workout_ids=list(item_result.canonical_workout_ids),
                    canonical_metric_ids=list(item_result.canonical_metric_ids),
                    canonical_sleep_ids=list(item_result.canonical_sleep_ids),
                    normalized_values=item_result.normalized_values,
                ),
                commit=False,
            )
            if item_result.disposition == "dropped":
                dropped_items.append(
                    HistoricalSyncDroppedItem(
                        collection=collection,
                        index=int(local_keys[ledger_item.original_index].split(":", 1)[1]),
                        loc=ledger_item.item_key,
                        msg=item_result.drop_detail,
                        type=item_result.drop_reason,
                    )
                )

        batch = self._create_processing_batch(
            db,
            receipt,
            request,
            session,
            data.model_dump(mode="json"),
            result.accepted_items,
        )
        persisted_at = datetime.now(timezone.utc)
        envelope_payload: dict[str, Any] = {
            "ow_user_id": session.user_id,
            "sync_session_id": session.id,
            "batch_id": batch.id,
            "correlation_id": session.request_id,
            "idempotency_key": batch.idempotency_key,
            "payload_checksum": batch.payload_checksum,
            "provider": "garmin",
            "ordinal": batch.ordinal,
            "session_revision": session.revision + 1,
            "accepted_items": result.accepted_items,
            "persisted_items": result.persisted_items,
            "coverage_proven": False,
            "requested_from": session.requested_from,
            "requested_to": session.requested_to,
            "provider_available_from": session.provider_available_from,
            "source_from": request.requested_from,
            "source_to": request.requested_to,
            "persisted_at": persisted_at,
            "data": data.model_dump(mode="json"),
            "canonical": canonical.model_dump(mode="json"),
            "dropped_items": [item.model_dump(mode="json") for item in dropped_items],
        }
        unsigned = HistoricalSyncMaterializationEnvelope.model_construct(
            **envelope_payload, delivery_checksum=""
        ).model_dump(mode="json", exclude={"delivery_checksum"})
        envelope = HistoricalSyncMaterializationEnvelope.model_validate(
            {
                **envelope_payload,
                "delivery_checksum": historical_materialization_delivery_checksum(unsigned),
            }
        )
        historical_sync_service.mark_batch_persisted(
            db,
            batch.id,
            persisted_items=result.persisted_items,
            rejected_items=result.rejected_items,
            materialization_envelope=envelope,
            commit=False,
        )
        historical_cloud_sync_service.mark_callback_materialized(db, receipt.id, commit=False)
        return batch

    @staticmethod
    def _session_id(db: DbSession, receipt: HistoricalCallbackReceipt) -> UUID:
        request = historical_cloud_sync_service.requests.get(db, receipt.provider_request_id)
        if request is None:
            raise HistoricalCloudSyncNotFoundError("Historical provider request not found")
        return request.session_id


historical_cloud_materialization_service = HistoricalCloudMaterializationService()
