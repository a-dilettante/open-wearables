import json
import time
from collections import Counter
from collections.abc import Generator
from datetime import datetime
from decimal import Decimal
from logging import Logger, getLogger
from typing import Iterable, NamedTuple, TypedDict
from uuid import UUID, uuid4

import sentry_sdk
from pydantic import ValidationError

from app.constants.entry_source import get_unified_sdk_entry_source
from app.constants.series_types.sdk import (
    WorkoutStatisticType,
    get_detail_field_from_workout_statistic_type,
    get_series_type_from_metric_type,
    get_series_type_from_workout_statistic_type,
)
from app.constants.workout_types import get_unified_sdk_workout_type
from app.database import DbSession
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import DeviceType, SeriesType, daily_total_flag
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordDetailCreate,
    EventRecordMetrics,
    HeartRateSampleCreate,
    MealDetailCreate,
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

from .device_resolution import extract_device_ids, extract_device_info, extract_device_type
from .sleep_service import handle_sleep_data

# Health Connect's own mg/dL converter uses exactly 18.0, so values written to HC
# in mg/dL round-trip with a ~0.1% offset under this factor.
MMOL_L_TO_MG_DL = Decimal("18.0182")

# Energy series stored in kcal.
_KCAL_SERIES = frozenset({SeriesType.dietary_energy_consumed, SeriesType.dietary_energy_from_fat})

MEAL_CORRELATION_TYPES = frozenset({"HKCorrelationTypeIdentifierFood", "FOOD"})

MEAL_NUTRIENT_SERIES_TYPES = frozenset(
    {st for st in SeriesType if st.value.startswith("dietary_")} | {SeriesType.hydration}
)

_SDK_ITEM_MODELS = (("records", MetricRecord), ("sleep", SleepRecord), ("workouts", Workout))


class UnsupportedAppleMetricUnitError(ValueError):
    """A metric payload cannot be safely normalized to the OW canonical unit."""


class InvalidRecord(TypedDict):
    """A single record dropped by per-record validation (PII-free — only the location, no values)."""

    collection: str  # "records" | "sleep" | "workouts"
    index: int
    loc: str
    msg: str | None
    type: str | None


class LoadDataResult(TypedDict):
    workouts_saved: int
    meals_saved: int  # meal correlations inserted
    records_saved: int  # samples submitted
    records_inserted: int  # rows that did not exist
    records_updated: int  # rows refreshed in place
    types: list[str]  # series types written
    sleep_saved: int
    dropped: list[InvalidRecord]
    unsupported_types: dict[str, int]  # record types with no series mapping, skipped
    validation_ms: float


def _parse_sync_request(raw: dict) -> tuple[SDKSyncRequest, list[InvalidRecord]]:
    """Parse a raw payload into a SyncRequest, salvaging valid records when items fail.

    Fast path validates in one shot. On failure, valid records are kept and the per-item
    failures returned (PII-free: loc/msg/type). Raises ValidationError when the envelope or
    a container shape is invalid — nothing salvageable, so the batch is rejected (400).
    """
    try:
        return SDKSyncRequest(**raw), []
    except ValidationError:
        pass  # fall through to per-item validation

    # Only individual records are salvageable. A malformed container shape (data not a dict,
    # or a collection not a list) is not — re-validate to re-raise the real ValidationError.
    data = raw.get("data")
    if not isinstance(data, dict) or any(not isinstance(data.get(key, []), list) for key, _ in _SDK_ITEM_MODELS):
        return SDKSyncRequest(**raw), []

    kept: dict[str, list] = {}
    dropped: list[InvalidRecord] = []
    for key, model in _SDK_ITEM_MODELS:
        good: list = []
        for idx, item in enumerate(data.get(key, [])):
            try:
                good.append(model.model_validate(item))
            except ValidationError as exc:
                if key == "records" and isinstance(item, dict) and item.get("seriesSamples") is not None:
                    # Expanded records are replacement snapshots. Salvaging the
                    # parent would acknowledge an incomplete snapshot and advance
                    # the native anchor, so reject the envelope instead: full
                    # validation raises the envelope-level ValidationError.
                    SDKSyncRequest(**raw)
                    raise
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

    # Reconstruct via model_validate so Pydantic still rejects a bad envelope; `data` now
    # carries only the kept records.
    request = SDKSyncRequest.model_validate(
        {
            **raw,
            "data": SyncRequestData(
                records=kept["records"],
                sleep=kept["sleep"],
                workouts=kept["workouts"],
                deletedMetrics=data.get("deletedMetrics", []),
            ),
        }
    )
    return request, dropped


class _WorkoutSaveResult(NamedTuple):
    workouts_saved: int
    records_saved: int
    records_inserted: int
    records_updated: int
    types: frozenset[str]


class ImportService:
    SAMPLE_INSERT_CHUNK_SIZE = 5_000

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

            device_model, software_version, original_source_name = extract_device_info(wjson.source)
            device_type = extract_device_type(wjson.source)
            device_id, source_app_id, device_manufacturer = extract_device_ids(wjson.source)

            metrics, time_series_samples, duration = self._extract_metrics_from_workout_stats(
                wjson.values,
                user_uuid,
                device_model,
                software_version,
                wjson.endDate,
                wjson.zoneOffset,
                provider,
                original_source_name,
                device_type,
                device_id,
                source_app_id,
                device_manufacturer,
                parent_external_id=external_id,
            )

            if duration is None:
                duration = int((wjson.endDate - wjson.startDate).total_seconds())

            workout_type = wjson.type.lower() if wjson.type else None
            type = get_unified_sdk_workout_type(workout_type).value if workout_type else None

            record = EventRecordCreate(
                category="workout",
                type=type,
                source_name=original_source_name or "unknown",
                device_model=device_model,
                duration_seconds=int(duration),
                start_datetime=wjson.startDate,
                end_datetime=wjson.endDate,
                zone_offset=wjson.zoneOffset,
                id=workout_id,
                external_id=external_id,
                source=original_source_name,
                software_version=software_version,
                device_type=device_type,
                device_id=device_id,
                source_app_id=source_app_id,
                device_manufacturer=device_manufacturer,
                provider=provider,
                user_id=user_uuid,
            )

            entry_source = get_unified_sdk_entry_source(wjson.source.recording_method if wjson.source else None)
            if entry_source is not None:
                metrics["entry_source"] = entry_source

            detail = EventRecordDetailCreate(
                record_id=workout_id,
                **metrics,
            )

            yield record, detail, time_series_samples

    def _build_meal_bundles(
        self,
        correlation_records: list[MetricRecord],
        nutrient_records: dict[str, list[MetricRecord]],
        provider: str,
        user_id: str,
    ) -> Generator[tuple[EventRecordCreate, MealDetailCreate]]:
        """Build meal (EventRecordCreate, MealDetailCreate) pairs from food correlations and their nutrient records."""
        user_uuid = UUID(user_id)

        for rjson in correlation_records:
            if not rjson.id:
                continue

            meal_id = uuid4()
            metadata = rjson.metadata if isinstance(rjson.metadata, dict) else {}
            device_model, software_version, original_source_name = extract_device_info(rjson.source)

            record = EventRecordCreate(
                category="meal",
                type=rjson.type,
                source_name=original_source_name or "unknown",
                device_model=device_model,
                start_datetime=rjson.startDate,
                end_datetime=rjson.endDate,
                zone_offset=rjson.zoneOffset,
                id=meal_id,
                external_id=rjson.id,
                source=original_source_name,
                software_version=software_version,
                provider=provider,
                user_id=user_uuid,
            )
            nutrients: dict[SeriesType, float] = {}
            for sample in self._build_statistic_bundles(nutrient_records.get(rjson.id, []), provider, user_id):
                nutrients[sample.series_type] = nutrients.get(sample.series_type, 0.0) + float(sample.value)
            detail = MealDetailCreate(
                record_id=meal_id,
                title=metadata.get("title"),
                meal_type=metadata.get("mealType"),
                nutrients=nutrients,
            )

            yield record, detail

    def _normalize_unit(
        self,
        series_type: SeriesType,
        value: Decimal,
        provider: str | None = None,
        unit: str | None = None,
    ) -> Decimal:
        normalized_unit = (unit or "").strip().lower().replace(" ", "")
        match series_type:
            # meters → cm
            case SeriesType.height | SeriesType.walking_step_length:
                return value * 100
            case SeriesType.running_stride_length | SeriesType.running_vertical_oscillation if normalized_unit in {
                "m",
                "meter",
                "meters",
            }:
                return value * 100
            case SeriesType.running_ground_contact_time if normalized_unit in {"s", "sec", "second", "seconds"}:
                return value * 1000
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

    @staticmethod
    def _has_supported_running_unit(series_type: SeriesType, unit: str | None) -> bool:
        """Return whether an Apple running quantity declares a canonical unit."""
        normalized = (unit or "").strip().lower().replace(" ", "")
        accepted: dict[SeriesType, set[str]] = {
            SeriesType.distance_walking_running: {"m", "meter", "meters"},
            SeriesType.running_speed: {"m/s", "mps", "meter/second", "meters/second"},
            SeriesType.running_power: {"w", "watt", "watts"},
            SeriesType.running_stride_length: {"m", "meter", "meters", "cm", "centimeter", "centimeters"},
            SeriesType.running_vertical_oscillation: {"m", "meter", "meters", "cm", "centimeter", "centimeters"},
            SeriesType.running_ground_contact_time: {
                "s",
                "sec",
                "second",
                "seconds",
                "ms",
                "millisecond",
                "milliseconds",
            },
        }
        return normalized in accepted.get(series_type, {normalized})

    def _build_statistic_bundles(
        self,
        records: list[MetricRecord],
        provider: str,
        user_id: str,
    ) -> list[HeartRateSampleCreate | StepSampleCreate | TimeSeriesSampleCreate]:
        time_series_samples: list[HeartRateSampleCreate | StepSampleCreate | TimeSeriesSampleCreate] = []
        user_uuid = UUID(user_id)

        for rjson in records:
            record_type = rjson.type or ""
            series_type = get_series_type_from_metric_type(record_type)

            if not series_type:
                continue

            # Extract device info
            device_model, software_version, original_source_name = extract_device_info(rjson.source)
            device_id, source_app_id, device_manufacturer = extract_device_ids(rjson.source)
            device_type = extract_device_type(rjson.source)

            # An expanded record carries its readings in seriesSamples; a plain record is its own sample.
            raw_samples = rjson.seriesSamples if rjson.seriesSamples is not None else [rjson]
            for child in raw_samples:
                if child.value is None:
                    continue
                value = Decimal(str(child.value))
                raw_unit = child.unit
                unit = (raw_unit or "").strip().lower()
                if provider == "apple" and not self._has_supported_running_unit(series_type, raw_unit):
                    raise UnsupportedAppleMetricUnitError(
                        f"Unsupported unit for Apple {series_type.value}: {raw_unit!r}"
                    )
                value = self._normalize_unit(series_type, value, provider, raw_unit)

                # Health Connect reports blood glucose in mmol/L; the series unit is mg/dL.
                if series_type == SeriesType.blood_glucose and unit.startswith("mmol"):
                    value = value * MMOL_L_TO_MG_DL

                # Convert hydration units to mL
                if series_type == SeriesType.hydration and unit in ("l", "liter", "liters", "litre", "litres"):
                    value *= 1000

                # Energy is stored in kcal. Case matters: "cal" is a small calorie (1/1000 kcal),
                # "Cal" is the food Calorie (= kcal).
                if series_type in _KCAL_SERIES and (raw_unit or "").strip() == "cal":
                    value = value / 1000

                sample = TimeSeriesSampleCreate(
                    id=uuid4(),
                    external_id=child.id if rjson.seriesSamples else rjson.id,
                    user_id=user_uuid,
                    source=original_source_name,
                    device_model=device_model,
                    software_version=software_version,
                    device_type=device_type,
                    device_id=device_id,
                    source_app_id=source_app_id,
                    device_manufacturer=device_manufacturer,
                    provider=provider,
                    recorded_at=child.startDate,
                    recorded_end_at=child.endDate,
                    parent_external_id=rjson.id if rjson.seriesSamples else rjson.parentId,
                    zone_offset=rjson.zoneOffset,
                    value=value,
                    series_type=series_type,
                    sample_kind="continuous",
                    unit_normalized=provider == "apple" and series_type.value.startswith("running_"),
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
        device_model: str | None,
        software_version: str | None,
        end_date: datetime,
        zone_offset: str | None,
        provider: str,
        source_name: str | None,
        device_type: DeviceType | None = None,
        device_id: str | None = None,
        source_app_id: str | None = None,
        device_manufacturer: str | None = None,
        parent_external_id: str | None = None,
    ) -> tuple[EventRecordMetrics, list[TimeSeriesSampleCreate], int | float | None]:
        """
        Returns a tuple with the metrics, time series samples, and duration.
        """
        if stats is None:
            return EventRecordMetrics(), [], None

        stats_dict: dict[str, Decimal | int] = {}
        time_series_samples: list[TimeSeriesSampleCreate] = []
        duration: float | None = None

        for stat in stats:
            value = self._dec(stat.value)
            if value is None or stat.type is None:
                continue

            series_type = get_series_type_from_workout_statistic_type(stat.type)
            if series_type:
                if provider == "apple" and not self._has_supported_running_unit(series_type, stat.unit):
                    raise UnsupportedAppleMetricUnitError(
                        f"Unsupported unit for Apple {series_type.value}: {stat.unit!r}"
                    )
                value = self._normalize_unit(series_type, value, provider, stat.unit)
                time_series_samples.append(
                    TimeSeriesSampleCreate(
                        id=uuid4(),
                        external_id=f"{parent_external_id}:{stat.type}" if parent_external_id else None,
                        user_id=user_uuid,
                        source=source_name,
                        device_model=device_model,
                        software_version=software_version,
                        device_type=device_type,
                        device_id=device_id,
                        source_app_id=source_app_id,
                        device_manufacturer=device_manufacturer,
                        provider=provider,
                        recorded_at=end_date,
                        # Workout statistics are point-in-time summaries, not intervals.
                        recorded_end_at=None,
                        parent_external_id=parent_external_id,
                        zone_offset=zone_offset,
                        value=value,
                        series_type=series_type,
                        sample_kind="summary",
                        unit_normalized=provider == "apple" and series_type.value.startswith("running_"),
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
                    # Summed across the energy statistics, and left unset when the payload reports none
                    energy = stats_dict.get("energy_burned")
                    stats_dict["energy_burned"] = value if energy is None else energy + value
                case _:
                    detail_field = get_detail_field_from_workout_statistic_type(stat.type)
                    if detail_field:
                        # Apple SDK may send fractional Decimals for integer fields (e.g. stepCount)
                        if detail_field in ("steps_count", "moving_time_seconds"):
                            value = int(value)
                        stats_dict[detail_field] = value

        return EventRecordMetrics(**stats_dict), time_series_samples, duration

    def _save_workouts(self, db_session: DbSession, request: SDKSyncRequest, user_id: str) -> _WorkoutSaveResult:
        """Upsert the batch's workouts, their details and their embedded samples."""
        workout_bundles = list(self._build_workout_bundles(request, user_id))
        if not workout_bundles:
            return _WorkoutSaveResult(0, 0, 0, 0, frozenset())

        records = [record for record, _, _ in workout_bundles]
        details_by_id = {detail.record_id: detail for _, detail, _ in workout_bundles}
        # Flatten all time series samples from all workouts into a single list
        time_series_samples = [sample for _, _, samples in workout_bundles for sample in samples]

        # Upsert records. A workout that already exists keeps its id, so the
        # detail has to follow the persisted id rather than the one minted
        # for this batch (which was never inserted).
        upsert = self.event_record_service.bulk_create(db_session, records)
        db_session.flush()

        details_by_persisted_id: dict[UUID, EventRecordDetailCreate] = {}
        for record_id in upsert.persisted_ids:
            detail = details_by_id.get(record_id)
            if detail is not None:
                details_by_persisted_id[record_id] = detail
        for minted_id, persisted_id in upsert.id_map.items():
            detail = details_by_id.get(minted_id)
            if detail is not None:
                details_by_persisted_id[persisted_id] = detail.model_copy(update={"record_id": persisted_id})
        details_to_insert = list(details_by_persisted_id.values())

        existing_ids = {*upsert.updated_ids, *upsert.unchanged_ids}
        # Bulk create details (requires event_record to exist due to FK)
        if details_to_insert:
            self.event_record_service.bulk_create_details(
                db_session,
                details_to_insert,
                detail_type="workout",
                existing_record_ids=existing_ids,
                changed_record_ids=set(upsert.updated_ids),
                revived_record_ids=upsert.revived,
            )

        if not time_series_samples:
            return _WorkoutSaveResult(len(upsert.inserted_ids), 0, 0, 0, frozenset())

        counts = self.timeseries_service.bulk_create_samples(db_session, time_series_samples)
        return _WorkoutSaveResult(
            workouts_saved=len(upsert.inserted_ids),
            records_saved=len(time_series_samples),
            records_inserted=counts.inserted,
            records_updated=counts.updated,
            types=frozenset(sample.series_type.value for sample in time_series_samples),
        )

    def load_data(
        self,
        db_session: DbSession,
        raw: dict,
        user_id: str,
        batch_id: str | None = None,
    ) -> LoadDataResult:
        """
        Load data into database and return counts of saved items plus per-record failures.
        """
        # Per-record validation: keep valid records, drop+report the invalid ones instead
        # of failing the whole batch. Raises ValidationError only if the envelope is invalid.
        # validation_ms measures the parse/per-record pass so we can watch the cost of a
        # malformed payload in the logs.
        started = time.perf_counter()
        request, dropped = _parse_sync_request(raw)
        validation_ms = round((time.perf_counter() - started) * 1000, 1)
        workouts_saved = 0
        meals_saved = 0
        records_saved = 0
        records_inserted = 0
        records_updated = 0
        sleep_saved = 0
        types: set[str] = set()

        # Pydantic has validated the complete payload. Validate unit policy without
        # materializing every expanded child; insertion below is deliberately chunked.
        pending_samples: list[TimeSeriesSampleCreate] = []

        def flush_pending() -> None:
            nonlocal records_saved, records_inserted, records_updated
            if not pending_samples:
                return
            counts = self.timeseries_service.bulk_create_samples(db_session, pending_samples)
            records_saved += len(pending_samples)
            records_inserted += counts.inserted
            records_updated += counts.updated
            pending_samples.clear()

        for record in request.data.records:
            series_type = get_series_type_from_metric_type(record.type or "")
            if request.provider == "apple" and series_type:
                units = (
                    [child.unit for child in record.seriesSamples]
                    if record.seriesSamples is not None
                    else [record.unit]
                )
                for unit in units:
                    if not self._has_supported_running_unit(series_type, unit):
                        raise UnsupportedAppleMetricUnitError(
                            f"Unsupported unit for Apple {series_type.value}: {unit!r}"
                        )

        # A nutrient record whose correlation isn't in this batch stays a loose sample.
        correlation_records = [r for r in request.data.records if (r.type or "") in MEAL_CORRELATION_TYPES]
        meal_external_ids = {r.id for r in correlation_records if r.id}
        nutrient_records: dict[str, list[MetricRecord]] = {}
        records: list[MetricRecord] = []
        for rjson in request.data.records:
            if (rjson.type or "") in MEAL_CORRELATION_TYPES:
                continue
            if (
                rjson.parentId is not None
                and rjson.parentId in meal_external_ids
                and get_series_type_from_metric_type(rjson.type or "") in MEAL_NUTRIENT_SERIES_TYPES
            ):
                nutrient_records.setdefault(rjson.parentId, []).append(rjson)
            else:
                records.append(rjson)

        # Types this backend can't map (e.g. sent by a newer SDK) are skipped while
        # building samples; count them so the summary log shows what was dropped.
        unsupported_types = Counter(
            rjson.type or "" for rjson in records if get_series_type_from_metric_type(rjson.type or "") is None
        )

        # Process meals in batch
        meal_bundles = list(self._build_meal_bundles(correlation_records, nutrient_records, request.provider, user_id))
        if meal_bundles:
            meals_saved = self.event_record_service.upsert_meals(db_session, meal_bundles)

        # A workout the store rejects must not cost the batch its samples and
        # sleep: the SDK has already advanced its anchors, so nothing here is
        # ever sent again. The savepoint confines the damage to the workouts.
        try:
            with db_session.begin_nested():
                saved = self._save_workouts(db_session, request, user_id)
        except Exception as exc:
            log_structured(
                self.log,
                "error",
                f"Workout upsert failed for user {user_id}; continuing with records and sleep: {exc}",
                provider=request.provider,
                action="apple_sdk_workouts_failed",
                batch_id=batch_id,
                user_id=user_id,
                incoming_workouts=len(request.data.workouts),
                error=str(exc),
            )
        else:
            workouts_saved = saved.workouts_saved
            records_saved += saved.records_saved
            records_inserted += saved.records_inserted
            records_updated += saved.records_updated
            types.update(saved.types)

        # Process time series samples (records) in bounded chunks. The transaction
        # remains open until the final commit, so a later failure rolls back all
        # prior chunks and leaves replacement parents untouched.
        # Expanded parents are complete snapshots. Replace the exact parent/metric
        # set only after every child survived payload validation and normalization.
        user_uuid = UUID(user_id)
        for record in records:
            if not record.id:
                continue
            series_type = get_series_type_from_metric_type(record.type or "")
            if series_type and not (
                request.provider == "apple"
                and record.seriesSamples is not None
                and any(not self._has_supported_running_unit(series_type, child.unit) for child in record.seriesSamples)
            ):
                self.timeseries_service.delete_samples_for_metric_identity(
                    db_session, user_uuid, record.id, series_type, request.provider
                )

        # Anchored HealthKit deletions are owner-scoped and exact by parent metric.
        for deleted in request.data.deletedMetrics:
            series_type = get_series_type_from_metric_type(deleted.type)
            if series_type:
                self.timeseries_service.delete_samples_for_metric_identity(
                    db_session, user_uuid, deleted.id, series_type, request.provider
                )

        for record in records:
            if record.seriesSamples is None:
                record_chunks = [record]
            else:
                record_chunks = [
                    record.model_copy(
                        update={"seriesSamples": record.seriesSamples[start : start + self.SAMPLE_INSERT_CHUNK_SIZE]}
                    )
                    for start in range(0, len(record.seriesSamples), self.SAMPLE_INSERT_CHUNK_SIZE)
                ]
            for record_chunk in record_chunks:
                samples = self._build_statistic_bundles([record_chunk], request.provider, user_id)
                if samples:
                    pending_samples.extend(samples)
                    types.update(sample.series_type.value for sample in samples)
                    if len(pending_samples) >= self.SAMPLE_INSERT_CHUNK_SIZE:
                        flush_pending()

        flush_pending()

        # Commit all workout and timeseries changes in one transaction
        db_session.commit()

        # Process sleep (count sleep segments from input)
        if request.data.sleep:
            handle_sleep_data(db_session, request, user_id)
            sleep_saved = len(request.data.sleep)

        return {
            "workouts_saved": workouts_saved,
            "meals_saved": meals_saved,
            "records_saved": records_saved,
            "records_inserted": records_inserted,
            "records_updated": records_updated,
            "types": sorted(types),
            "sleep_saved": sleep_saved,
            "dropped": dropped,
            "unsupported_types": dict(unsupported_types),
            "validation_ms": validation_ms,
        }

    def import_data_from_request(
        self,
        db_session: DbSession,
        request_content: str,
        content_type: str,
        user_id: str,
        batch_id: str | None = None,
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
            saved_counts = self.load_data(db_session, data, user_id=user_id, batch_id=batch_id)

            connection = self.user_connection_repo.get_by_user_and_provider(db_session, UUID(user_id), provider)
            if connection:
                self.user_connection_repo.update_last_synced_at(db_session, connection)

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
                records_inserted=saved_counts["records_inserted"],
                records_updated=saved_counts["records_updated"],
                workouts_saved=saved_counts["workouts_saved"],
                sleep_saved=saved_counts["sleep_saved"],
                unsupported_types=saved_counts["unsupported_types"],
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
                records_inserted=saved_counts["records_inserted"],
                records_updated=saved_counts["records_updated"],
                types=saved_counts["types"],
                workouts_saved=saved_counts["workouts_saved"],
                meals_saved=saved_counts["meals_saved"],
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
