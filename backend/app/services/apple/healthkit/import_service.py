import json
import time
from collections import deque
from datetime import datetime
from decimal import Decimal
from logging import Logger, getLogger
from typing import Iterable, TypedDict
from uuid import UUID, uuid4

import sentry_sdk
from pydantic import ValidationError

from app.constants.series_types.sdk import (
    WorkoutStatisticType,
    get_detail_field_from_workout_statistic_type,
    get_series_type_from_metric_type,
    get_series_type_from_workout_statistic_type,
)
from app.constants.workout_types import get_unified_apple_workout_type_sdk
from app.database import DbSession
from app.models import DataPointSeries, DataSource, EventRecord, SeriesTypeDefinition
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import ProviderName, SeriesType, daily_total_flag
from app.schemas.historical_sync import (
    HistoricalSyncCanonicalMetric,
    HistoricalSyncCanonicalSleep,
    HistoricalSyncCanonicalSource,
    HistoricalSyncCanonicalWorkout,
)
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordDetailCreate,
    EventRecordMetrics,
    HeartRateSampleCreate,
    StepSampleCreate,
    TimeSeriesSampleCreate,
)
from app.schemas.providers.mobile_sdk import (
    SyncRequest as SDKSyncRequest,
)
from app.schemas.providers.mobile_sdk import (
    WorkoutStatistic,
)
from app.schemas.providers.mobile_sdk.sync_request import (
    MetricRecord,
    SleepRecord,
    SyncRequestData,
    Workout,
)
from app.schemas.responses.upload import UploadDataResponse
from app.services.event_record_service import event_record_service
from app.services.timeseries_service import timeseries_service
from app.utils.sentry_helpers import log_and_capture_error
from app.utils.structured_logging import log_structured

from .device_resolution import ResolvedSourceIdentity, extract_device_info
from .sleep_service import handle_sleep_data

# Health Connect's own mg/dL converter uses exactly 18.0, so values written to HC
# in mg/dL round-trip with a ~0.1% offset under this factor.
MMOL_L_TO_MG_DL = Decimal("18.0182")

_SDK_ITEM_MODELS = (("records", MetricRecord), ("sleep", SleepRecord), ("workouts", Workout))


class InvalidRecord(TypedDict):
    """A single record dropped by per-record validation (PII-free — only the location, no values)."""

    collection: str  # "records" | "sleep" | "workouts"
    index: int
    loc: str
    msg: str | None
    type: str | None


class LoadDataResult(TypedDict):
    workouts_saved: int
    records_saved: int
    types: list[str]  # series types written
    sleep_saved: int
    dropped: list[InvalidRecord]
    validation_ms: float
    canonical_workouts: list[HistoricalSyncCanonicalWorkout]
    canonical_metrics: list[HistoricalSyncCanonicalMetric]
    canonical_sleep_sessions: list[HistoricalSyncCanonicalSleep]


type OriginalIndexes = dict[str, list[int]]


def _parse_sync_request(raw: dict) -> tuple[SDKSyncRequest, list[InvalidRecord], OriginalIndexes]:
    """Parse a raw payload into a SyncRequest, salvaging valid records when items fail.

    Fast path validates in one shot. On failure, valid records are kept and the per-item
    failures returned (PII-free: loc/msg/type). Raises ValidationError when the envelope or
    a container shape is invalid — nothing salvageable, so the batch is rejected (400).
    """
    try:
        request = SDKSyncRequest(**raw)
        indexes = {
            collection: list(range(len(getattr(request.data, collection)))) for collection, _ in _SDK_ITEM_MODELS
        }
        return request, [], indexes
    except ValidationError:
        pass  # fall through to per-item validation

    # Only individual records are salvageable. A malformed container shape (data not a dict,
    # or a collection not a list) is not — re-validate to re-raise the real ValidationError.
    data = raw.get("data")
    if not isinstance(data, dict) or any(not isinstance(data.get(key, []), list) for key, _ in _SDK_ITEM_MODELS):
        request = SDKSyncRequest(**raw)
        return (
            request,
            [],
            {collection: list(range(len(getattr(request.data, collection)))) for collection, _ in _SDK_ITEM_MODELS},
        )

    kept: dict[str, list] = {}
    original_indexes: OriginalIndexes = {}
    dropped: list[InvalidRecord] = []
    for key, model in _SDK_ITEM_MODELS:
        good: list = []
        good_indexes: list[int] = []
        for idx, item in enumerate(data.get(key, [])):
            try:
                good.append(model.model_validate(item))
                good_indexes.append(idx)
            except ValidationError as exc:
                err = (exc.errors() or [{}])[0]
                dropped.append(
                    {
                        "collection": key,
                        "index": idx,
                        "loc": ".".join(str(x) for x in err.get("loc", [])),
                        "msg": err.get("msg"),
                        "type": err.get("type"),
                    }
                )
        kept[key] = good
        original_indexes[key] = good_indexes

    # Reconstruct via model_validate so Pydantic still rejects a bad envelope; `data` now
    # carries only the kept records.
    request = SDKSyncRequest.model_validate(
        {**raw, "data": SyncRequestData(records=kept["records"], sleep=kept["sleep"], workouts=kept["workouts"])}
    )
    return request, dropped, original_indexes


class ImportService:
    def __init__(
        self,
        log: Logger,
    ):
        self.log = log
        self.event_record_service = event_record_service
        self.timeseries_service = timeseries_service
        self.user_connection_repo = UserConnectionRepository()

    def _dec(self, value: float | int | Decimal | None) -> Decimal | None:
        return None if value is None else Decimal(str(value))

    def _build_workout_bundles(
        self,
        request: SDKSyncRequest,
        user_id: str,
    ) -> Iterable[tuple[EventRecordCreate, EventRecordDetailCreate, list[TimeSeriesSampleCreate]]]:
        """
        Given the parsed SDKSyncRequest, yield tuples of
        (EventRecordCreate, EventRecordDetailCreate) ready to insert into your ORM session.
        """
        user_uuid = UUID(user_id)
        provider = request.provider

        for wjson in request.data.workouts:
            workout_id = uuid4()
            external_id = wjson.id if wjson.id else None

            source_identity = extract_device_info(wjson.source)

            metrics, time_series_samples, duration = self._extract_metrics_from_workout_stats(
                wjson.values,
                user_uuid,
                source_identity,
                wjson.endDate,
                wjson.zoneOffset,
                provider,
            )

            if duration is None:
                duration = int((wjson.endDate - wjson.startDate).total_seconds())

            workout_type = wjson.type.lower() if wjson.type else None
            type = get_unified_apple_workout_type_sdk(workout_type).value if workout_type else None

            record = EventRecordCreate(
                category="workout",
                type=type,
                source_name=source_identity.source_name or "unknown",
                device_model=source_identity.device_model,
                duration_seconds=int(duration),
                start_datetime=wjson.startDate,
                end_datetime=wjson.endDate,
                zone_offset=wjson.zoneOffset,
                id=workout_id,
                external_id=external_id,
                source=source_identity.writer_id,
                writer_id=source_identity.writer_id,
                device_id=source_identity.device_id,
                device_type=source_identity.device_type,
                recording_method=source_identity.recording_method,
                software_version=source_identity.software_version,
                provider=provider,
                user_id=user_uuid,
            )

            detail = EventRecordDetailCreate(
                record_id=workout_id,
                **metrics,
            )

            yield record, detail, time_series_samples

    def _normalize_unit(self, series_type: SeriesType, value: Decimal, provider: str | None = None) -> Decimal:
        match series_type:
            # meters → cm
            case SeriesType.height | SeriesType.walking_step_length:
                return value * 100
            # 0-1 fraction → percent (body_fat only for Apple; Health Connect already reports percent)
            case SeriesType.body_fat_percentage if provider == "apple":
                return value * 100
            # HealthKit walking metrics returned as 0-1 fraction, DB stores percent
            # apple-only metrics, so no need to check if provider is apple
            case (
                SeriesType.walking_double_support_percentage
                | SeriesType.walking_asymmetry_percentage
                | SeriesType.walking_steadiness
            ):
                return value * 100
            case _:
                return value

    def _build_statistic_bundles(
        self,
        request: SDKSyncRequest,
        user_id: str,
    ) -> list[HeartRateSampleCreate | StepSampleCreate | TimeSeriesSampleCreate]:
        time_series_samples: list[HeartRateSampleCreate | StepSampleCreate | TimeSeriesSampleCreate] = []
        user_uuid = UUID(user_id)
        provider = request.provider

        for rjson in request.data.records:
            value = Decimal(str(rjson.value))

            record_type = rjson.type or ""
            series_type = get_series_type_from_metric_type(record_type)

            if not series_type:
                continue
            value = self._normalize_unit(series_type, value, provider)

            # Health Connect reports blood glucose in mmol/L; the series unit is mg/dL.
            if series_type == SeriesType.blood_glucose and (rjson.unit or "").lower().startswith("mmol"):
                value = value * MMOL_L_TO_MG_DL

            # Extract device info
            source_identity = extract_device_info(rjson.source)

            sample = TimeSeriesSampleCreate(
                id=uuid4(),
                external_id=rjson.id,
                user_id=user_uuid,
                source=source_identity.writer_id,
                source_name=source_identity.source_name,
                writer_id=source_identity.writer_id,
                device_id=source_identity.device_id,
                device_model=source_identity.device_model,
                device_type=source_identity.device_type,
                recording_method=source_identity.recording_method,
                software_version=source_identity.software_version,
                provider=provider,
                recorded_at=rjson.startDate,
                zone_offset=rjson.zoneOffset,
                value=value,
                series_type=series_type,
                is_daily_total=daily_total_flag(series_type, is_daily=False),
            )

            match series_type:
                case SeriesType.heart_rate:
                    time_series_samples.append(HeartRateSampleCreate(**sample.model_dump()))
                case SeriesType.steps:
                    time_series_samples.append(StepSampleCreate(**sample.model_dump()))
                case _:
                    time_series_samples.append(sample)

        return time_series_samples

    def _compute_aggregates(self, values: list[Decimal]) -> tuple[Decimal | None, Decimal | None, Decimal | None]:
        if not values:
            return None, None, None
        min_v = min(values)
        max_v = max(values)
        avg_v = sum(values, Decimal("0")) / Decimal(len(values))
        return min_v, max_v, avg_v

    def _extract_metrics_from_workout_stats(
        self,
        stats: list[WorkoutStatistic] | None,
        user_uuid: UUID,
        source_identity: ResolvedSourceIdentity,
        end_date: datetime,
        zone_offset: str | None,
        provider: str,
    ) -> tuple[EventRecordMetrics, list[TimeSeriesSampleCreate], int | float | None]:
        """
        Returns a tuple with the metrics, time series samples, and duration.
        """
        if stats is None:
            return EventRecordMetrics(), [], None

        stats_dict: dict[str, Decimal | int] = {}
        stats_dict["energy_burned"] = Decimal("0")
        time_series_samples: list[TimeSeriesSampleCreate] = []
        duration: float | None = None

        for stat in stats:
            value = self._dec(stat.value)
            if value is None or stat.type is None:
                continue

            series_type = get_series_type_from_workout_statistic_type(stat.type)
            if series_type:
                time_series_samples.append(
                    TimeSeriesSampleCreate(
                        id=uuid4(),
                        external_id=None,
                        user_id=user_uuid,
                        source=source_identity.writer_id,
                        source_name=source_identity.source_name,
                        writer_id=source_identity.writer_id,
                        device_id=source_identity.device_id,
                        device_model=source_identity.device_model,
                        device_type=source_identity.device_type,
                        recording_method=source_identity.recording_method,
                        software_version=source_identity.software_version,
                        provider=provider,
                        recorded_at=end_date,
                        zone_offset=zone_offset,
                        value=value,
                        series_type=series_type,
                        is_daily_total=daily_total_flag(series_type, is_daily=False),
                    )
                )
                continue

            match stat.type:
                # duration is sent as a workout statistic but stored separately
                case WorkoutStatisticType.DURATION | WorkoutStatisticType.TOTAL_DURATION:
                    duration = float(value) / 1000 if stat.unit == "ms" else float(value)
                case (
                    WorkoutStatisticType.ACTIVE_ENERGY_BURNED
                    | WorkoutStatisticType.BASAL_ENERGY_BURNED
                    | WorkoutStatisticType.CALORIES
                    | WorkoutStatisticType.TOTAL_CALORIES
                ):
                    stats_dict["energy_burned"] += value
                case _:
                    detail_field = get_detail_field_from_workout_statistic_type(stat.type)
                    if detail_field:
                        # Apple SDK may send fractional Decimals for integer fields (e.g. stepCount)
                        if detail_field in ("steps_count", "moving_time_seconds"):
                            value = int(value)
                        stats_dict[detail_field] = value

        return EventRecordMetrics(**stats_dict), time_series_samples, duration

    @staticmethod
    def _canonical_source(data_source: DataSource, source_name: str | None = None) -> HistoricalSyncCanonicalSource:
        provider = (
            data_source.provider.value if isinstance(data_source.provider, ProviderName) else str(data_source.provider)
        )
        return HistoricalSyncCanonicalSource(
            provider=provider,
            source=data_source.writer_id,
            device=data_source.device_id or data_source.device_model,
            device_type=data_source.device_type,
            source_name=source_name or data_source.original_source_name or data_source.source,
            device_model=data_source.device_model,
            upstream_source_key=data_source.source_key,
            recording_method=data_source.recording_method,
        )

    def _resolve_canonical_workouts(
        self,
        db_session: DbSession,
        request: SDKSyncRequest,
        workout_bundles: list[tuple[EventRecordCreate, EventRecordDetailCreate, list[TimeSeriesSampleCreate]]],
        input_item_keys: list[str],
        user_id: UUID,
    ) -> list[HistoricalSyncCanonicalWorkout]:
        if not workout_bundles:
            return []
        starts = [record.start_datetime for record, _, _ in workout_bundles]
        ends = [record.end_datetime for record, _, _ in workout_bundles]
        rows = (
            db_session.query(EventRecord, DataSource)
            .join(DataSource, DataSource.id == EventRecord.data_source_id)
            .filter(
                DataSource.user_id == user_id,
                DataSource.provider == ProviderName(request.provider),
                EventRecord.category == "workout",
                EventRecord.start_datetime.in_(starts),
                EventRecord.end_datetime.in_(ends),
            )
            .all()
        )
        by_external = {record.external_id: (record, source) for record, source in rows if record.external_id}
        by_identity = {
            (
                record.start_datetime,
                record.end_datetime,
                source.device_id,
                source.device_model,
                source.writer_id,
            ): (record, source)
            for record, source in rows
        }
        output: list[HistoricalSyncCanonicalWorkout] = []
        for input_item_key, (candidate, _, _) in zip(input_item_keys, workout_bundles, strict=True):
            resolved = by_external.get(candidate.external_id) if candidate.external_id else None
            resolved = resolved or by_identity.get(
                (
                    candidate.start_datetime,
                    candidate.end_datetime,
                    candidate.device_id,
                    candidate.device_model,
                    candidate.writer_id,
                )
            )
            if resolved is None:
                continue
            record, source = resolved
            detail = record.workout_detail
            output.append(
                HistoricalSyncCanonicalWorkout(
                    ow_event_record_id=record.id,
                    external_id=record.external_id,
                    input_item_keys=[input_item_key],
                    normalized_type=record.type or "unknown",
                    start_at=record.start_datetime,
                    end_at=record.end_datetime,
                    source=self._canonical_source(source, record.source_name),
                    summary={
                        "duration_seconds": record.duration_seconds,
                        "distance_meters": float(detail.distance) if detail and detail.distance is not None else None,
                        "energy_kcal": (
                            float(detail.energy_burned) if detail and detail.energy_burned is not None else None
                        ),
                        "elevation_gain_meters": (
                            float(detail.total_elevation_gain)
                            if detail and detail.total_elevation_gain is not None
                            else None
                        ),
                        "heart_rate_avg_bpm": (
                            round(float(detail.heart_rate_avg))
                            if detail and detail.heart_rate_avg is not None
                            else None
                        ),
                        "heart_rate_max_bpm": detail.heart_rate_max if detail else None,
                    },
                )
            )
        return output

    def _resolve_canonical_metrics(
        self,
        db_session: DbSession,
        request: SDKSyncRequest,
        samples_with_keys: list[tuple[TimeSeriesSampleCreate, str]],
        user_id: UUID,
    ) -> list[HistoricalSyncCanonicalMetric]:
        if not samples_with_keys:
            return []
        timestamps = {sample.recorded_at for sample, _ in samples_with_keys}
        rows = (
            db_session.query(DataPointSeries, DataSource, SeriesTypeDefinition)
            .join(DataSource, DataSource.id == DataPointSeries.data_source_id)
            .join(
                SeriesTypeDefinition,
                SeriesTypeDefinition.id == DataPointSeries.series_type_definition_id,
            )
            .filter(
                DataSource.user_id == user_id,
                DataSource.provider == ProviderName(request.provider),
                DataPointSeries.recorded_at.in_(timestamps),
            )
            .all()
        )
        canonical_by_identity = {
            (
                point.recorded_at,
                definition.code,
                source.device_id,
                source.device_model,
                source.writer_id,
                point.measurement_definition,
                point.measurement_context,
                point.provider_resource_id,
            ): (
                point,
                source,
                definition,
            )
            for point, source, definition in rows
        }
        input_keys_by_identity: dict[tuple[object, ...], list[str]] = {}
        for sample, input_key in samples_with_keys:
            identity = (
                sample.recorded_at,
                sample.series_type.value,
                sample.device_id,
                sample.device_model,
                sample.writer_id,
                sample.measurement_definition or sample.series_type.value,
                sample.measurement_context.value,
                sample.provider_resource_id,
            )
            input_keys_by_identity.setdefault(identity, []).append(input_key)

        output: list[HistoricalSyncCanonicalMetric] = []
        for identity, input_keys in input_keys_by_identity.items():
            resolved = canonical_by_identity.get(identity)
            if resolved is None:
                continue
            point, source, definition = resolved
            output.append(
                HistoricalSyncCanonicalMetric(
                    ow_sample_id=point.id,
                    external_id=point.external_id,
                    input_item_keys=sorted(set(input_keys)),
                    normalized_series_type=definition.code,
                    recorded_at=point.recorded_at,
                    zone_offset=point.zone_offset,
                    normalized_value=float(point.value),
                    unit=definition.unit,
                    source=self._canonical_source(source),
                    measurement_definition=point.measurement_definition,
                    measurement_context=point.measurement_context,
                    provider_resource_id=point.provider_resource_id,
                    is_daily_total=bool(point.is_daily_total),
                )
            )
        return output

    def _resolve_canonical_sleep(
        self,
        db_session: DbSession,
        sleep_ids: list[UUID],
        sleep_items_with_keys: list[tuple[SleepRecord, str]],
    ) -> list[HistoricalSyncCanonicalSleep]:
        if not sleep_ids:
            return []
        rows = (
            db_session.query(EventRecord, DataSource)
            .join(DataSource, DataSource.id == EventRecord.data_source_id)
            .filter(EventRecord.id.in_(sleep_ids))
            .all()
        )
        output: list[HistoricalSyncCanonicalSleep] = []
        for record, source in rows:
            input_keys = []
            for sleep_item, input_key in sleep_items_with_keys:
                input_source = extract_device_info(sleep_item.source)
                if (
                    sleep_item.startDate < record.end_datetime
                    and sleep_item.endDate > record.start_datetime
                    and source.writer_id == input_source.writer_id
                    and source.device_id == input_source.device_id
                    and source.device_model == input_source.device_model
                ):
                    input_keys.append(input_key)
            if not input_keys:
                continue
            detail = record.sleep_detail
            output.append(
                HistoricalSyncCanonicalSleep(
                    ow_event_record_id=record.id,
                    external_id=record.external_id,
                    input_item_keys=input_keys,
                    start_at=record.start_datetime,
                    end_at=record.end_datetime,
                    zone_offset=record.zone_offset,
                    is_nap=detail.is_nap if detail else None,
                    source=self._canonical_source(source, record.source_name),
                    summary={
                        "duration_seconds": record.duration_seconds,
                        "total_minutes": detail.sleep_total_duration_minutes if detail else None,
                        "in_bed_minutes": detail.sleep_time_in_bed_minutes if detail else None,
                        "deep_minutes": detail.sleep_deep_minutes if detail else None,
                        "rem_minutes": detail.sleep_rem_minutes if detail else None,
                        "light_minutes": detail.sleep_light_minutes if detail else None,
                        "awake_minutes": detail.sleep_awake_minutes if detail else None,
                        "efficiency_percent": (
                            float(detail.sleep_efficiency_score)
                            if detail and detail.sleep_efficiency_score is not None
                            else None
                        ),
                    },
                )
            )
        return output

    def load_data(
        self,
        db_session: DbSession,
        raw: dict,
        user_id: str,
        batch_id: str | None = None,
        *,
        commit: bool = True,
    ) -> LoadDataResult:
        """
        Load data into database and return counts of saved items plus per-record failures.
        """
        # Per-record validation: keep valid records, drop+report the invalid ones instead
        # of failing the whole batch. Raises ValidationError only if the envelope is invalid.
        # validation_ms measures the parse/per-record pass so we can watch the cost of a
        # malformed payload in the logs.
        started = time.perf_counter()
        request, dropped, original_indexes = _parse_sync_request(raw)
        validation_ms = round((time.perf_counter() - started) * 1000, 1)
        workouts_saved = 0
        records_saved = 0
        sleep_saved = 0
        types: set[str] = set()
        workout_samples_with_keys: list[tuple[TimeSeriesSampleCreate, str]] = []

        # Process workouts in batch
        workout_bundles = list(self._build_workout_bundles(request, user_id))
        if workout_bundles:
            records = [record for record, _, _ in workout_bundles]
            details_by_id = {detail.record_id: detail for _, detail, _ in workout_bundles}
            # Flatten all time series samples from all workouts into a single list
            time_series_samples = [sample for _, _, samples in workout_bundles for sample in samples]
            workout_samples_with_keys = [
                (sample, f"workouts:{original_indexes['workouts'][index]}")
                for index, (_, _, bundle_samples) in enumerate(workout_bundles)
                for sample in bundle_samples
            ]

            # Bulk create records - returns only IDs that were actually inserted
            inserted_ids = self.event_record_service.bulk_create(db_session, records)
            db_session.flush()

            # Filter details to only those records that were actually inserted (avoid FK violation)
            details_to_insert = [details_by_id[rid] for rid in inserted_ids if rid in details_by_id]

            # Bulk create details (requires event_record to exist due to FK)
            if details_to_insert:
                self.event_record_service.bulk_create_details(db_session, details_to_insert, detail_type="workout")
            workouts_saved = len(inserted_ids)

            # Bulk create time series samples
            if time_series_samples:
                self.timeseries_service.bulk_create_samples(db_session, time_series_samples)
                records_saved += len(time_series_samples)
                types.update(sample.series_type.value for sample in time_series_samples)

        # Process time series samples (records)
        samples = self._build_statistic_bundles(request, user_id)
        record_samples_with_keys: list[tuple[TimeSeriesSampleCreate, str]] = []
        record_keys_by_identity: dict[tuple[datetime, str, str | None, str | None, str | None], deque[str]] = {}
        for index, record in enumerate(request.data.records):
            series_type = get_series_type_from_metric_type(record.type or "")
            if series_type is None:
                continue
            source_identity = extract_device_info(record.source)
            identity = (
                record.startDate,
                series_type.value,
                source_identity.device_id,
                source_identity.device_model,
                source_identity.writer_id,
            )
            record_keys_by_identity.setdefault(identity, deque()).append(
                f"records:{original_indexes['records'][index]}"
            )
        for sample in samples:
            identity = (
                sample.recorded_at,
                sample.series_type.value,
                sample.device_id,
                sample.device_model,
                sample.writer_id,
            )
            input_keys = record_keys_by_identity.get(identity)
            if input_keys:
                record_samples_with_keys.append((sample, input_keys.popleft()))
        if samples:
            self.timeseries_service.bulk_create_samples(db_session, samples)
            records_saved += len(samples)
            types.update(sample.series_type.value for sample in samples)

        if commit:
            db_session.commit()
        else:
            db_session.flush()

        # Process sleep (count sleep segments from input)
        sleep_ids: list[UUID] = []
        if request.data.sleep:
            sleep_ids = handle_sleep_data(db_session, request, user_id, commit=commit)
            sleep_saved = len(request.data.sleep)

        db_session.flush()
        canonical_workouts = self._resolve_canonical_workouts(
            db_session,
            request,
            workout_bundles,
            [f"workouts:{index}" for index in original_indexes["workouts"]],
            UUID(user_id),
        )
        canonical_metrics = self._resolve_canonical_metrics(
            db_session,
            request,
            workout_samples_with_keys + record_samples_with_keys,
            UUID(user_id),
        )
        canonical_sleep_sessions = self._resolve_canonical_sleep(
            db_session,
            sleep_ids,
            [
                (sleep_item, f"sleep:{original_indexes['sleep'][index]}")
                for index, sleep_item in enumerate(request.data.sleep)
            ],
        )
        represented_keys = {
            item_key
            for row in [*canonical_workouts, *canonical_metrics, *canonical_sleep_sessions]
            for item_key in row.input_item_keys
        }
        dropped_keys = {f"{item['collection']}:{item['index']}" for item in dropped}
        raw_data = raw["data"]
        original_keys = {
            f"{collection}:{index}"
            for collection, rows in (
                ("records", raw_data.get("records", [])),
                ("sleep", raw_data.get("sleep", [])),
                ("workouts", raw_data.get("workouts", [])),
            )
            for index in range(len(rows))
        }
        for item_key in sorted(original_keys - represented_keys - dropped_keys):
            collection, raw_index = item_key.split(":", 1)
            dropped.append(
                InvalidRecord(
                    collection=collection,
                    index=int(raw_index),
                    loc="",
                    msg="No canonical row was materialized by OW",
                    type="not_materialized",
                )
            )

        return {
            "workouts_saved": workouts_saved,
            "records_saved": records_saved,
            "types": sorted(types),
            "sleep_saved": sleep_saved,
            "dropped": dropped,
            "validation_ms": validation_ms,
            "canonical_workouts": canonical_workouts,
            "canonical_metrics": canonical_metrics,
            "canonical_sleep_sessions": canonical_sleep_sessions,
        }

    def import_data_from_request(
        self,
        db_session: DbSession,
        request_content: str,
        content_type: str,
        user_id: str,
        batch_id: str | None = None,
        *,
        commit: bool = True,
    ) -> UploadDataResponse:
        provider = "unknown"
        try:
            # Parse content based on type
            if "multipart/form-data" in content_type:
                data = self._parse_multipart_content(request_content)
            else:
                data = self._parse_json_content(request_content)

            if not data:
                log_structured(
                    self.log,
                    "warning",
                    "No valid data found in request",
                    action="sdk_validate_data",
                    batch_id=batch_id,
                    user_id=user_id,
                )
                return UploadDataResponse(status_code=400, response="No valid data found", user_id=user_id)

            # Extract incoming counts (best-effort; invalid types must reach validation
            # below rather than raising TypeError here)
            provider = data.get("provider", "unknown")
            inner_data = data.get("data")
            if not isinstance(inner_data, dict):
                inner_data = {}
            records = inner_data.get("records")
            workouts = inner_data.get("workouts")
            sleep = inner_data.get("sleep")
            incoming_records = len(records) if isinstance(records, list) else 0
            incoming_workouts = len(workouts) if isinstance(workouts, list) else 0
            incoming_sleep = len(sleep) if isinstance(sleep, list) else 0

            # Load data and get saved counts
            saved_counts = self.load_data(
                db_session,
                data,
                user_id=user_id,
                batch_id=batch_id,
                commit=commit,
            )

            connection = self.user_connection_repo.get_by_user_and_provider(db_session, UUID(user_id), provider)
            if connection:
                if commit:
                    self.user_connection_repo.update_last_synced_at(db_session, connection)
                else:
                    self.user_connection_repo.update_last_synced_at_and_flush(db_session, connection)

            # Log detailed processing results
            log_structured(
                self.log,
                "info",
                f"{provider.capitalize()} data import completed",
                provider=f"{provider}",
                action=f"{provider}_sdk_import_complete",
                batch_id=batch_id,
                user_id=user_id,
                incoming_records=incoming_records,
                incoming_workouts=incoming_workouts,
                incoming_sleep=incoming_sleep,
                records_saved=saved_counts["records_saved"],
                workouts_saved=saved_counts["workouts_saved"],
                sleep_saved=saved_counts["sleep_saved"],
                validation_ms=saved_counts["validation_ms"],
            )

            dropped = saved_counts.get("dropped") or []
            if dropped:
                # Partial success: some records failed per-record validation. The good
                # ones are already saved above; report the exact field errors to Sentry
                # (PII-free: loc/msg/type) so we keep full visibility into what was lost.
                with sentry_sdk.push_scope() as scope:
                    scope.set_level("warning")
                    scope.set_context(
                        "dropped_records",
                        {
                            "batch_id": batch_id,
                            "user_id": user_id,
                            "provider": provider,
                            "dropped_count": len(dropped),
                            "errors": dropped[:20],
                        },
                    )
                    sentry_sdk.capture_message(f"{provider} SDK payload: dropped invalid records, kept the rest")
                # Compose the full location (collection[index].field) so the log one-liner
                # says which record failed, not just the field — the per-record `loc` is
                # relative to a single record. The full breakdown is in the Sentry context.
                first = dropped[0]
                first_loc = f"{first['collection']}[{first['index']}]"
                if first.get("loc"):
                    first_loc += f".{first['loc']}"
                log_structured(
                    self.log,
                    "warning",
                    f"{provider.capitalize()} SDK dropped invalid records",
                    provider=f"{provider}",
                    action=f"{provider}_sdk_records_dropped",
                    batch_id=batch_id,
                    user_id=user_id,
                    dropped_count=len(dropped),
                    first_error_loc=first_loc,
                    first_error_msg=first["msg"],
                )

            return UploadDataResponse(
                status_code=200,
                response="Import successful",
                user_id=user_id,
                dropped_count=len(dropped),
                records_saved=saved_counts["records_saved"],
                types=saved_counts["types"],
                workouts_saved=saved_counts["workouts_saved"],
                sleep_saved=saved_counts["sleep_saved"],
            )

        except ValidationError as e:
            # Reached ONLY when the envelope itself is invalid (provider/sdkVersion/
            # syncTimestamp/data shape) — _parse_sync_request re-raised because nothing was
            # salvageable. Per-record failures never reach here: they are collected inside
            # load_data and handled above as a partial success. Report + 400 the whole batch.
            errors = e.errors()
            first = errors[0] if errors else {}
            # Drop `input` (raw record value — may contain health data/PII) and `url`
            # before sending to Sentry; keep loc/msg/type. Preserve the 20-error cap.
            safe_errors = [{k: v for k, v in err.items() if k not in ("input", "url")} for err in errors[:20]]
            log_and_capture_error(
                e,
                self.log,
                f"{provider} SDK payload failed validation for user {user_id}",
                extra={
                    "user_id": user_id,
                    "batch_id": batch_id,
                    "provider": provider,
                    "error_count": len(errors),
                    "errors": safe_errors,
                },
            )
            log_structured(
                self.log,
                "warning",
                f"{provider.capitalize()} SDK payload validation failed",
                provider=f"{provider}",
                action=f"{provider}_sdk_validation_failed",
                batch_id=batch_id,
                user_id=user_id,
                error_count=len(errors),
                first_error_loc=".".join(str(x) for x in first.get("loc", [])),
                first_error_msg=first.get("msg"),
            )
            return UploadDataResponse(
                status_code=400,
                response=f"Validation failed: {first.get('msg', 'invalid payload')}",
                user_id=user_id,
            )

        except Exception as e:
            log_and_capture_error(
                e,
                self.log,
                f"Import failed for user {user_id}",
                extra={"user_id": user_id, "batch_id": batch_id, "provider": provider},
            )
            log_structured(
                self.log,
                "error",
                f"Import failed for user {user_id}: {e}",
                provider=f"{provider}",
                action=f"{provider}_sdk_import_failed",
                batch_id=batch_id,
                user_id=user_id,
                error_type=type(e).__name__,
            )
            return UploadDataResponse(
                status_code=400,
                response=f"Import failed: {str(e)}",
                user_id=user_id,
            )

    def _parse_multipart_content(self, content: str) -> dict | None:
        """Parse multipart form data to extract JSON."""
        # Try to find JSON start with various field patterns
        json_start = content.find('{\n  "data"')
        if json_start == -1:
            json_start = content.find('{"data"')
        if json_start == -1:
            return None

        brace_count = 0
        json_end = json_start
        for i, char in enumerate(content[json_start:], json_start):
            if char == "{":
                brace_count += 1
            elif char == "}":
                brace_count -= 1
                if brace_count == 0:
                    json_end = i
                    break

        if brace_count != 0:
            return None

        json_str = content[json_start : json_end + 1]
        return json.loads(json_str)

    def _parse_json_content(self, content: str) -> dict | None:
        """Parse JSON content directly."""
        try:
            return json.loads(content)
        except json.JSONDecodeError:
            return None


import_service = ImportService(log=getLogger(__name__))
