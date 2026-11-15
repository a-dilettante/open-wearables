"""Metric projections of Personal API responses into OW's canonical records.

Unmapped provider fields stay in the owner-scoped archive. They must not be
interpreted as generic measurements or silently become coaching preferences.
"""

import io
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import PurePosixPath
from uuid import UUID, uuid4
from zipfile import ZipFile, is_zipfile

from pydantic import JsonValue

from app.constants.workout_types.garmin import get_unified_workout_type
from app.database import DbSession
from app.models import EventRecord, EventRecordDetail, SeriesSample
from app.repositories.data_point_series_repository import DataPointSeriesRepository, WriteCounts
from app.repositories.event_record_detail_repository import EventRecordDetailRepository
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.garmin_personal_repository import personal_repository
from app.schemas.enums import EventCategory, HealthScoreCategory, ProviderName, SeriesType, daily_total_flag
from app.schemas.model_crud.activities import (
    CalendarPeriod,
    EventRecordCreate,
    EventRecordDetailCreate,
    HealthScoreCreate,
    MealDetailCreate,
    MenstrualCycleDetailCreate,
    TimeSeriesSampleCreate,
)
from app.schemas.model_crud.activities.zones import HRZone, HRZones, PowerZone, PowerZones
from app.services.event_record_service import event_record_service
from app.services.fit_parser import FitParseResult, parse_fit_file
from app.services.health_score_service import health_score_service
from app.services.providers.garmin.coverage import WORKOUT_ENERGY_SERIES
from app.services.workout_lifecycle import announce_after_commit, collect_announcements
from app.utils.dates import offset_to_iso

NORMALIZER_VERSION = "3"

MAX_EXTRACTED_BYTES = 128 * 1024 * 1024
MAX_ARCHIVE_MEMBERS = 64


@dataclass
class PersonalProjection:
    samples: list[TimeSeriesSampleCreate] = field(default_factory=list)
    records: list[EventRecordCreate] = field(default_factory=list)
    workout_details: list[EventRecordDetailCreate] = field(default_factory=list)
    sleep_details: list[EventRecordDetailCreate] = field(default_factory=list)
    scores: list[HealthScoreCreate] = field(default_factory=list)
    meals: list[tuple[EventRecordCreate, MealDetailCreate]] = field(default_factory=list)
    cycle_details: list[MenstrualCycleDetailCreate] = field(default_factory=list)


def _object(value: JsonValue) -> dict[str, JsonValue]:
    return value if isinstance(value, dict) else {}


def _number(value: JsonValue) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        result = Decimal(str(value))
        return result if result.is_finite() and result >= 0 else None
    except (InvalidOperation, ValueError):
        return None


def _timestamp(value: JsonValue) -> datetime | None:
    """Only GMT/UTC fields may use this; never guess a local timestamp's zone."""
    if isinstance(value, dict):
        value = value.get("date")
    try:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
        if isinstance(value, str):
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError, OSError):
        return None
    return None


def _daily_timestamp(item: dict[str, JsonValue]) -> datetime | None:
    calendar_date = item.get("calendarDate") or item.get("summaryDate") or item.get("date")
    if isinstance(calendar_date, dict):
        calendar_date = calendar_date.get("localDate") or calendar_date.get("date")
    if isinstance(calendar_date, str):
        try:
            return datetime.fromisoformat(calendar_date[:10]).replace(hour=12, tzinfo=timezone.utc)
        except ValueError:
            return None
    return None


def _sample(
    out: PersonalProjection,
    user_id: UUID,
    series: SeriesType,
    value: JsonValue,
    at: datetime | None,
    *,
    daily: bool = False,
    day: date | None = None,
    external_id: str | None = None,
    parent_external_id: str | None = None,
) -> None:
    """A reading at ``at``, or with ``daily`` the value of one Garmin calendar day.

    A day value is the provider's value for the day, so it is written as upstream's Garmin dailies are: at noon
    UTC of the date, with ``period`` naming that date, which stores it in ``series_aggregate`` and not as a sample.
    The date is ``day`` when given, else the UTC date of ``at`` (noon UTC of ``calendarDate`` for daily items).
    Garmin sends no offset with these days, so the period is the date at ``+00:00``, as upstream's are.
    """
    number = _number(value)
    if at is None or number is None:
        return
    period = CalendarPeriod.of_date(day or at.date()) if daily else None
    recorded_at = datetime.combine(period.start.date(), time(12), timezone.utc) if period else at
    out.samples.append(
        TimeSeriesSampleCreate(
            id=uuid4(),
            user_id=user_id,
            source="garmin",
            recorded_at=recorded_at,
            value=number,
            series_type=series,
            sample_kind="summary" if daily else "continuous",
            unit_normalized=True,
            is_daily_total=daily_total_flag(series, is_daily=daily),
            external_id=external_id or f"personal:{series.value}:{recorded_at.isoformat()}",
            parent_external_id=parent_external_id,
            period=period,
        )
    )


def _score(
    out: PersonalProjection, user_id: UUID, category: HealthScoreCategory, value: JsonValue, at: datetime | None
) -> None:
    number = _number(value)
    if number is not None and at is not None:
        out.scores.append(
            HealthScoreCreate(
                id=uuid4(),
                user_id=user_id,
                provider=ProviderName.GARMIN,
                category=category,
                value=float(number),
                recorded_at=at,
            )
        )


def _activity(out: PersonalProjection, user_id: UUID, item: dict[str, JsonValue]) -> None:
    # Parent totals repeat their child sports. Keep the parent in the archive,
    # and normalize the child legs so training load never counts both.
    if item.get("isMultiSportParent") or item.get("isParent"):
        return
    summary = _object(item.get("summaryDTO")) or item
    start = _timestamp(summary.get("startTimeGMT")) or _timestamp(summary.get("beginTimestamp"))
    duration = _number(summary.get("duration"))
    activity_id = item.get("activityId")
    if start is None or duration is None or not activity_id:
        raise ValueError("Garmin activity lacks its identity, UTC start or duration")
    activity_type = _object(item.get("activityTypeDTO") or item.get("activityType")).get("typeKey")
    if activity_type is None and isinstance(item.get("activityType"), str):
        activity_type = item["activityType"]
    sport = str(activity_type or "OTHER").upper()
    sport = {"ROAD_BIKING": "CYCLING", "STRENGTH_TRAINING": "STRENGTH_TRAINING"}.get(sport, sport)
    device = item.get("deviceName")
    device_name = device if isinstance(device, str) else None
    end = start + timedelta(seconds=float(duration))
    record = EventRecordCreate(
        id=uuid4(),
        user_id=user_id,
        source="garmin",
        external_id=str(activity_id),
        category=EventCategory.WORKOUT,
        type=get_unified_workout_type(sport).value,
        source_name=device_name or "Garmin",
        device_model=device_name,
        start_datetime=start,
        end_datetime=end,
        duration_seconds=int(duration),
    )
    out.records.append(record)
    # The detailed activity endpoint uses SummaryDTO names, search uses its own
    # flat DTO. All these values are explicitly metric in Garmin's schema.
    out.workout_details.append(
        EventRecordDetailCreate(
            record_id=record.id,
            label=item.get("activityName") if isinstance(item.get("activityName"), str) else None,
            heart_rate_avg=_number(summary.get("averageHR")),
            heart_rate_max=_number(summary.get("maxHR")),
            heart_rate_min=_number(summary.get("minHR")),
            energy_burned=_number(summary.get("calories")),
            energy_series=WORKOUT_ENERGY_SERIES,
            distance=_number(summary.get("distance")),
            average_speed=_number(summary.get("averageSpeed")),
            max_speed=_number(summary.get("maxSpeed")),
            average_watts=_number(summary.get("averagePower", summary.get("avgPower"))),
            max_watts=_number(summary.get("maxPower")),
            average_cadence=_number(
                summary.get("averageRunCadence", summary.get("averageRunningCadenceInStepsPerMinute"))
            )
            or _number(summary.get("averageBikeCadence", summary.get("averageBikingCadenceInRevPerMinute")))
            or _number(summary.get("averageSwimCadence", summary.get("averageSwimCadenceInStrokesPerMinute"))),
            moving_time_seconds=int(summary["movingDuration"])
            if _number(summary.get("movingDuration")) is not None
            else None,
            total_elevation_gain=_number(summary.get("elevationGain")),
            elev_high=_number(summary.get("maxElevation")),
            elev_low=_number(summary.get("minElevation")),
            steps_count=int(summary["steps"]) if _number(summary.get("steps")) is not None else None,
        )
    )

    _sample(
        out,
        user_id,
        SeriesType.vo2_max,
        summary.get("vO2MaxValue"),
        start,
        daily=True,
        # The UTC date of the start, the day upstream's Garmin history rule gives the rows written before 0.11.
        day=start.date(),
        external_id=f"{activity_id}:vo2max",
        parent_external_id=str(activity_id),
    )
    hr_zones = [
        HRZone(zone=zone, seconds=float(seconds))
        for zone in range(1, 6)
        if (seconds := _number(summary.get(f"hrTimeInZone_{zone}"))) is not None
    ]
    power_zones = [
        PowerZone(zone=zone, seconds=float(seconds))
        for zone in range(1, 8)
        if (seconds := _number(summary.get(f"powerTimeInZone_{zone}"))) is not None
    ]
    if hr_zones:
        out.workout_details[-1].hr_zones = HRZones(zones=hr_zones)
    if power_zones:
        ftp = _number(summary.get("functionalThresholdPower"))
        out.workout_details[-1].power_zones = PowerZones(zones=power_zones, ftp_watts=int(ftp) if ftp else None)


# Garmin and OW use the same declared metric units for these nutrients.
_NUTRIENTS: tuple[tuple[str, SeriesType], ...] = (
    ("calories", SeriesType.dietary_energy_consumed),
    ("carbs", SeriesType.dietary_carbohydrates),
    ("protein", SeriesType.dietary_protein),
    ("fat", SeriesType.dietary_fat_total),
    ("fiber", SeriesType.dietary_fiber),
    ("sugar", SeriesType.dietary_sugar),
    ("saturatedFat", SeriesType.dietary_fat_saturated),
    ("monounsaturatedFat", SeriesType.dietary_fat_monounsaturated),
    ("polyunsaturatedFat", SeriesType.dietary_fat_polyunsaturated),
    ("transFat", SeriesType.dietary_fat_trans),
    ("cholesterol", SeriesType.dietary_cholesterol),
    ("sodium", SeriesType.dietary_sodium),
    ("potassium", SeriesType.dietary_potassium),
    ("calcium", SeriesType.dietary_calcium),
    ("iron", SeriesType.dietary_iron),
    ("vitaminA", SeriesType.dietary_vitamin_a),
    ("vitaminC", SeriesType.dietary_vitamin_c),
    ("vitaminD", SeriesType.dietary_vitamin_d),
)


def _nutrition(out: PersonalProjection, user_id: UUID, item: dict[str, JsonValue]) -> None:
    meal_date = item.get("mealDate")
    day = _daily_timestamp({"calendarDate": meal_date})
    if day is None:
        return
    for raw_meal in item.get("mealDetails") or []:
        meal = _object(raw_meal)
        metadata = _object(meal.get("meal"))
        identity = metadata.get("mealId")
        if identity is None:
            raise ValueError("Garmin meal lacks a stable meal ID")
        nutrients: dict[SeriesType, float] = {}
        # Logged food nutrition is per serving. Signed servingQty accounts for
        # removal events; authoritative meal totals override calculated macros.
        for raw_food in meal.get("loggedFoods") or []:
            food = _object(raw_food)
            quantity = food.get("servingQty")
            if not isinstance(quantity, (int, float)) or isinstance(quantity, bool):
                continue
            content = _object(food.get("nutritionContent"))
            for name, series in _NUTRIENTS:
                value = _number(content.get(name))
                if value is not None:
                    nutrients[series] = nutrients.get(series, 0) + float(value) * quantity
        totals = _object(meal.get("mealNutritionContent"))
        for name, series in _NUTRIENTS:
            value = _number(totals.get(name))
            if value is not None:
                nutrients[series] = float(value)
        nutrients = {series: value for series, value in nutrients.items() if value >= 0}
        if not nutrients:
            continue
        name = metadata.get("mealName") or metadata.get("defaultMealName")
        default_name = metadata.get("defaultMealName")
        record = EventRecordCreate(
            id=uuid4(),
            user_id=user_id,
            category=EventCategory.MEAL,
            source="garmin",
            provider="garmin",
            source_name="Garmin",
            external_id=f"nutrition:{meal_date}:{identity}",
            start_datetime=day,
            end_datetime=day,
            duration_seconds=0,
        )
        detail = MealDetailCreate(
            record_id=record.id,
            title=name[:255] if isinstance(name, str) else None,
            meal_type=default_name.lower()[:32] if isinstance(default_name, str) else None,
            nutrients=nutrients,
        )
        out.meals.append((record, detail))


def _cycle(out: PersonalProjection, user_id: UUID, item: dict[str, JsonValue]) -> None:
    start = _timestamp(item.get("startDate"))
    end = _timestamp(item.get("endDate"))
    if start is None:
        return
    length = _number(item.get("predictedCycleLength"))
    if end is None:
        end = start + timedelta(days=int(length)) if length is not None else start
    cycle_type = item.get("cycleType")
    record = EventRecordCreate(
        id=uuid4(),
        user_id=user_id,
        category=EventCategory.MENSTRUAL_CYCLE,
        source="garmin",
        provider="garmin",
        type=cycle_type.lower() if isinstance(cycle_type, str) else None,
        source_name="Garmin",
        external_id=f"cycle:{start.date().isoformat()}",
        start_datetime=start,
        end_datetime=max(start, end),
        duration_seconds=max(0, int((end - start).total_seconds())),
    )
    fields = {
        name: item.get(source)
        for name, source in (
            ("day_in_cycle", "dayInCycle"),
            ("current_phase", "currentPhase"),
            ("length_of_current_phase", "lengthOfCurrentPhase"),
            ("days_until_next_phase", "daysUntilNextPhase"),
            ("predicted_cycle_length", "predictedCycleLength"),
            ("is_predicted_cycle", "predictedCycle"),
            ("period_length", "periodLength"),
            ("fertile_window_start", "fertileWindowStart"),
            ("length_of_fertile_window", "lengthOfFertileWindow"),
        )
    }
    pregnancy = None
    if item.get("pregnancyCycle"):
        pregnancy = [
            {key: item[key] for key in ("pregnancyCycle", "numberOfWeek", "dueDate", "deliveryDate") if key in item}
        ]
    out.records.append(record)
    out.cycle_details.append(MenstrualCycleDetailCreate(record_id=record.id, pregnancy_snapshot=pregnancy, **fields))


def _sleep(out: PersonalProjection, user_id: UUID, item: dict[str, JsonValue], *, nap: bool = False) -> None:
    start_key = "napStartTimestampGMT" if nap else "sleepStartTimestampGMT"
    end_key = "napEndTimestampGMT" if nap else "sleepEndTimestampGMT"
    start, end = _timestamp(item.get(start_key)), _timestamp(item.get(end_key))
    if start and end and end > start:
        duration = int((end - start).total_seconds())
        external_id = f"sleep:{item.get('id') or item.get('calendarDate') or start.isoformat()}"
        if nap:
            external_id = f"nap:{start.isoformat()}"
        record = EventRecordCreate(
            id=uuid4(),
            user_id=user_id,
            source="garmin",
            external_id=external_id,
            category=EventCategory.SLEEP,
            type="sleep_session",
            source_name="Garmin",
            start_datetime=start,
            end_datetime=end,
            duration_seconds=duration,
            zone_offset=offset_to_iso(item.get("napStartTimeOffset") * 60)
            if nap and isinstance(item.get("napStartTimeOffset"), int)
            else None,
        )
        asleep = _number(item.get("napTimeSec" if nap else "sleepTimeSeconds"))
        out.records.append(record)
        out.sleep_details.append(
            EventRecordDetailCreate(
                record_id=record.id,
                is_nap=nap,
                sleep_time_in_bed_minutes=duration // 60,
                sleep_total_duration_minutes=int(asleep) // 60 if asleep is not None else None,
                sleep_efficiency_score=asleep / duration * 100 if asleep is not None else None,
                sleep_deep_minutes=int(item["deepSleepSeconds"]) // 60
                if _number(item.get("deepSleepSeconds")) is not None
                else None,
                sleep_light_minutes=int(item["lightSleepSeconds"]) // 60
                if _number(item.get("lightSleepSeconds")) is not None
                else None,
                sleep_rem_minutes=int(item["remSleepSeconds"]) // 60
                if _number(item.get("remSleepSeconds")) is not None
                else None,
                sleep_awake_minutes=int(item["awakeSleepSeconds"]) // 60
                if _number(item.get("awakeSleepSeconds")) is not None
                else None,
            )
        )
    if not nap:
        at = _daily_timestamp(item)
        _score(
            out,
            user_id,
            HealthScoreCategory.SLEEP,
            _object(_object(item.get("sleepScores")).get("overall")).get("value"),
            at,
        )
        for nap_item in item.get("dailyNapDTOS") or []:
            _sleep(out, user_id, _object(nap_item), nap=True)


def _daily(out: PersonalProjection, user_id: UUID, item: dict[str, JsonValue], *, v2: bool = False) -> None:
    at = _daily_timestamp(item)
    if v2:
        if str(item.get("source", "garmin")).lower() != "garmin":
            return
        movement = _object(item.get("movement"))
        calories, heart = _object(item.get("calories")), _object(item.get("heartRate"))
        stress, body = _object(item.get("stress")), _object(item.get("bodyBattery"))
        values = (
            (SeriesType.steps, _object(movement.get("steps")).get("value")),
            (SeriesType.distance_walking_running, _object(movement.get("steps")).get("distanceInMeters")),
            (SeriesType.flights_climbed, _object(movement.get("floorsAscended")).get("value")),
            (SeriesType.active_energy, calories.get("burnedActive")),
            (SeriesType.basal_energy, calories.get("burnedResting")),
            (SeriesType.resting_heart_rate, heart.get("restingValue")),
            (SeriesType.respiratory_rate, _object(item.get("respiration")).get("avgValue")),
            (SeriesType.oxygen_saturation, _object(item.get("pulseOx")).get("avgValue")),
        )
        stress_value, battery = stress.get("avgLevel"), body.get("maxValue")
    else:
        if str(item.get("source", "GARMIN")).upper() != "GARMIN":
            return
        values = (
            (SeriesType.steps, item.get("totalSteps")),
            (SeriesType.distance_walking_running, item.get("wellnessDistanceMeters")),
            (SeriesType.flights_climbed, item.get("floorsAscended")),
            (SeriesType.active_energy, item.get("activeKilocalories")),
            (SeriesType.basal_energy, item.get("bmrKilocalories")),
            (SeriesType.resting_heart_rate, item.get("restingHeartRate")),
        )
        stress_value, battery = item.get("averageStressLevel"), item.get("bodyBatteryHighestValue")
    for series, value in values:
        _sample(out, user_id, series, value, at, daily=True)
    _score(out, user_id, HealthScoreCategory.STRESS, stress_value, at)
    _score(out, user_id, HealthScoreCategory.BODY_BATTERY, battery, at)


def _matrix(
    out: PersonalProjection,
    user_id: UUID,
    item: dict[str, JsonValue],
    rows_key: str,
    descriptors_key: str,
    timestamp_key: str,
    value_key: str,
    series: SeriesType,
    prefix: str = "",
) -> None:
    descriptors = item.get(descriptors_key) or []
    indexes = {}
    for descriptor in descriptors:
        descriptor = _object(descriptor)
        key = descriptor.get(f"{prefix}Key" if prefix else "key")
        index = descriptor.get(f"{prefix}Index" if prefix else "index")
        if isinstance(key, str) and isinstance(index, int) and index >= 0:
            indexes[key.lower()] = index
    timestamp_index = indexes.get(timestamp_key.lower(), 0)
    value_index = indexes.get(value_key.lower(), 1)
    for row in item.get(rows_key) or []:
        if isinstance(row, list) and len(row) > max(timestamp_index, value_index):
            _sample(out, user_id, series, row[value_index], _timestamp(row[timestamp_index]))


def build_personal_projection(user_id: UUID, endpoint_key: str, records: list[JsonValue]) -> PersonalProjection:
    """Pure typed projection, independently testable without the database."""
    out = PersonalProjection()
    for raw in records:
        item = _object(raw)
        at = _daily_timestamp(item)
        if endpoint_key in ("activity", "activities"):
            _activity(out, user_id, item)
        elif endpoint_key in ("sleep", "sleep_summaries"):
            _sleep(out, user_id, item)
        elif endpoint_key == "daily_summary":
            _daily(out, user_id, item)
        elif endpoint_key == "daily_summaries":
            for daily in item.get("data") or []:
                _daily(out, user_id, _object(daily), v2=True)
        elif endpoint_key == "steps":
            _sample(out, user_id, SeriesType.steps, item.get("totalSteps"), at, daily=True)
            _sample(out, user_id, SeriesType.distance_walking_running, item.get("totalDistance"), at, daily=True)
        elif endpoint_key == "stress":
            _score(out, user_id, HealthScoreCategory.STRESS, _object(item.get("values")).get("overallStressLevel"), at)
        elif endpoint_key in ("hrv", "hrv_summaries"):
            summaries = [item.get("hrvSummary")] if endpoint_key == "hrv" else item.get("hrvSummaries") or []
            for summary in summaries:
                summary = _object(summary)
                _sample(
                    out,
                    user_id,
                    SeriesType.heart_rate_variability_rmssd,
                    summary.get("lastNightAvg"),
                    _daily_timestamp(summary),
                    daily=True,
                )
            for reading in item.get("hrvReadings") or []:
                reading = _object(reading)
                _sample(
                    out,
                    user_id,
                    SeriesType.heart_rate_variability_rmssd,
                    reading.get("hrvValue"),
                    _timestamp(reading.get("readingTimeGMT")),
                )
        elif endpoint_key == "heart_rate":
            _sample(out, user_id, SeriesType.resting_heart_rate, item.get("restingHeartRate"), at, daily=True)
            _matrix(
                out,
                user_id,
                item,
                "heartRateValues",
                "heartRateValueDescriptors",
                "timestamp",
                "heartrate",
                SeriesType.heart_rate,
            )
        elif endpoint_key == "body_battery":
            _matrix(
                out,
                user_id,
                item,
                "bodyBatteryValuesArray",
                "bodyBatteryValueDescriptorDTOList",
                "timestamp",
                "bodyBatteryLevel",
                SeriesType.garmin_body_battery,
                "bodyBatteryValueDescriptor",
            )
        elif endpoint_key == "spo2":
            # Personal API may provide hourly averages while individual samples
            # are null. Prefer originals when present to avoid duplicate reads.
            individual = bool(item.get("spO2SingleValues"))
            _matrix(
                out,
                user_id,
                item,
                "spO2SingleValues" if individual else "spO2HourlyAverages",
                "spO2SingleValuesDescriptorList" if individual else "spO2HourlyAveragesDescriptorList",
                "timestamp",
                "spo2Level",
                SeriesType.oxygen_saturation,
                "spo2ValueDescriptor" if individual else "spo2ValueDesc",
            )
        elif endpoint_key == "hydration":
            _sample(out, user_id, SeriesType.hydration, item.get("valueInML"), at, daily=True)
        elif endpoint_key == "nutrition":
            _nutrition(out, user_id, item)
        elif endpoint_key == "menstrual_cycle_summary":
            _cycle(out, user_id, item)
        elif endpoint_key == "menstrual_cycle_day":
            _cycle(out, user_id, _object(item.get("daySummary")))
        elif endpoint_key == "fitness_age":
            _sample(
                out,
                user_id,
                SeriesType.garmin_fitness_age,
                item.get("fitnessAge"),
                _timestamp(item.get("lastUpdated")),
                daily=True,
            )
        elif endpoint_key in ("weight", "weight_all"):
            measurements = (
                [item]
                if endpoint_key == "weight_all"
                else [
                    _object(measurement)
                    for summary in item.get("dailyWeightSummaries") or []
                    for measurement in _object(summary).get("allWeightMetrics") or []
                ]
            )
            for measurement in measurements:
                # Weight endpoint explicitly reports kilograms; do not reuse the
                # business body-composition adapter, which expects grams.
                timestamp = _timestamp(measurement.get("timestampGMT")) or _daily_timestamp(measurement)
                for series, key in (
                    (SeriesType.weight, "weight"),
                    (SeriesType.body_mass_index, "bmi"),
                    (SeriesType.body_fat_percentage, "bodyFat"),
                ):
                    _sample(out, user_id, series, measurement.get(key), timestamp)
    return out


def normalize_personal_page(db: DbSession, user_id: UUID, endpoint_key: str, records: list[JsonValue]) -> WriteCounts:
    projection = build_personal_projection(user_id, endpoint_key, records)
    counts = WriteCounts(0, 0)
    if projection.samples:
        counts += DataPointSeriesRepository(SeriesSample).bulk_create(db, projection.samples)
    if projection.records:
        # A transport switch must reuse the producing device/source identity.
        # Garmin's Personal response can omit deviceName; creating a new
        # anonymous source would duplicate activities already imported by OW.
        record_repo = EventRecordRepository(EventRecord)
        detail_repo = EventRecordDetailRepository(EventRecordDetail)
        details_by_id = {detail.record_id: detail for detail in projection.workout_details}
        for record in projection.records:
            if not record.external_id:
                continue
            previous = record_repo.get_by_external_id(db, user_id, record.external_id, provider="garmin")
            if previous is None:
                continue
            record.data_source_id = previous.data_source_id
            record.source_name = previous.source_name
            if record.id in details_by_id:
                detail = details_by_id[record.id]
                old_detail = detail_repo.get_by_record_id(db, previous.id, EventCategory.WORKOUT)
                if old_detail is not None:
                    # Original files provide these fields independently from
                    # summary polling. A summary must not erase parsed detail.
                    for name in ("segments", "hr_zones", "power_zones"):
                        if getattr(detail, name) is None and getattr(old_detail, name, None) is not None:
                            setattr(detail, name, getattr(old_detail, name))
        upsert = event_record_service.bulk_create(db, projection.records)
        db.flush()
        updated = set(upsert.updated_ids)
        existing = updated | set(upsert.unchanged_ids)
        for details, kind in (
            (projection.workout_details, EventCategory.WORKOUT),
            (projection.sleep_details, EventCategory.SLEEP),
            (projection.cycle_details, EventCategory.MENSTRUAL_CYCLE),
        ):
            remapped = [
                detail.model_copy(update={"record_id": upsert.id_map.get(detail.record_id, detail.record_id)})
                for detail in details
            ]
            if not remapped:
                continue
            # The repository's upsert mirrors workout statistics into event_record_aggregate, corrections included.
            # A re-poll repeats every record, so only new records and real corrections are announced.
            changed = detail_repo.bulk_create(db, remapped, detail_type=kind)
            announce_after_commit(
                db,
                collect_announcements(db, remapped, existing_ids=existing, changed_ids=updated | changed, revived={}),
            )
        counts += WriteCounts(len(upsert.inserted_ids), len(upsert.updated_ids))
    if projection.meals:
        counts += WriteCounts(event_record_service.upsert_meals(db, projection.meals), 0)
    if projection.scores:
        counts += health_score_service.bulk_create(db, projection.scores)
    return counts


def extract_personal_fit_files(content: bytes) -> list[bytes]:
    """Extract bounded FIT members in memory; never write provider paths to disk."""
    if not is_zipfile(io.BytesIO(content)):
        if len(content) > MAX_EXTRACTED_BYTES:
            raise ValueError("Garmin FIT exceeds extraction limit")
        return [content]
    with ZipFile(io.BytesIO(content)) as archive:
        members = archive.infolist()
        if len(members) > MAX_ARCHIVE_MEMBERS or sum(member.file_size for member in members) > MAX_EXTRACTED_BYTES:
            raise ValueError("Garmin archive exceeds extraction limits")
        fits = []
        for member in members:
            path = PurePosixPath(member.filename)
            if path.is_absolute() or ".." in path.parts or "\\" in member.filename:
                raise ValueError("Garmin archive contains an unsafe member path")
            if not member.is_dir() and path.suffix.lower() == ".fit":
                fits.append(archive.read(member))
        return fits


@dataclass
class PersonalFitLeg:
    activity_id: str
    samples: list[TimeSeriesSampleCreate]
    segments: list[dict[str, JsonValue]]


def _sport_family(value: JsonValue) -> str:
    sport = str(value or "").lower()
    if "swim" in sport:
        return "swimming"
    if "cycl" in sport or "bik" in sport or sport == "virtual_ride":
        return "cycling"
    if "run" in sport:
        return "running"
    return sport


def personal_fit_legs(parsed: FitParseResult, parent_id: str, children: list[JsonValue]) -> list[PersonalFitLeg]:
    """Attach exact recorded sport sessions to explicitly linked child activities.

    A time-only match is insufficient: enforce parent identity and sport, and
    decline ambiguous matches. Session-wide zones are not per-child evidence.
    """
    result: list[PersonalFitLeg] = []
    claimed: set[str] = set()
    for session in parsed.sessions or [item for item in parsed.segments if item.get("kind") == "session"]:
        start = _timestamp(session.get("start_time"))
        elapsed = _number(session.get("elapsed_seconds"))
        if start is None or elapsed is None:
            continue
        end = start + timedelta(seconds=float(elapsed))
        matches = []
        for raw in children:
            child = _object(raw)
            if str(child.get("parentId")) != parent_id:
                continue
            child_start = _timestamp(child.get("startTimeGMT")) or _timestamp(child.get("beginTimestamp"))
            sport = _object(child.get("activityType")).get("typeKey")
            if (
                child_start is not None
                and abs((child_start - start).total_seconds()) <= 1
                and _sport_family(sport) == _sport_family(session.get("sport"))
            ):
                matches.append(child)
        if len(matches) != 1 or not matches[0].get("activityId"):
            continue
        child_id = str(matches[0]["activityId"])
        if child_id in claimed:
            continue
        claimed.add(child_id)
        segments = [{**session, "parent_activity_id": parent_id, "child_activity_id": child_id}]
        for segment in parsed.segments:
            if segment.get("kind") == "session":
                continue
            segment_start = _timestamp(segment.get("start_time"))
            segment_duration = _number(segment.get("elapsed_seconds"))
            if (
                segment_start is not None
                and segment_duration is not None
                and start <= segment_start < end
                and segment_start + timedelta(seconds=float(segment_duration)) <= end
            ):
                segments.append(segment.copy())
        samples = [
            sample.model_copy(update={"parent_external_id": child_id})
            for sample in parsed.samples
            if start <= sample.recorded_at < end
        ]
        result.append(PersonalFitLeg(child_id, samples, segments))
    return result


def _save_personal_fit_leg(
    db: DbSession,
    record: EventRecord,
    activity_id: str,
    samples: list[TimeSeriesSampleCreate],
    segments: list[dict[str, JsonValue]],
    parsed: FitParseResult | None = None,
) -> WriteCounts:
    counts = WriteCounts(0, 0)
    for sample in samples:
        sample.data_source_id = record.data_source_id
        sample.parent_external_id = activity_id
        sample.external_id = f"personal:fit:{sample.series_type.value}:{sample.recorded_at.isoformat()}"
    if samples:
        counts += DataPointSeriesRepository(SeriesSample).bulk_create(db, samples)
    fields: dict[str, JsonValue] = {"segments": segments}
    if parsed and parsed.hr_zones:
        fields["hr_zones"] = parsed.hr_zones.model_dump(mode="json")
    if parsed and parsed.power_zones:
        fields["power_zones"] = parsed.power_zones.model_dump(mode="json")
    EventRecordDetailRepository(EventRecordDetail).update_workout_fields(db, record.id, fields)
    return counts


def normalize_personal_fit(
    db: DbSession,
    user_id: UUID,
    activity_id: str,
    content: bytes,
    *,
    projected_activity_ids: list[str] | None = None,
) -> WriteCounts:
    counts = WriteCounts(0, 0)
    repository = EventRecordRepository(EventRecord)
    record = repository.get_by_external_id(db, user_id, activity_id, provider="garmin")
    children = personal_repository.activity_children(db, user_id, activity_id) if record is None else []
    for fit in extract_personal_fit_files(content):
        parsed = parse_fit_file(fit, user_id, source="garmin")
        if record is not None:
            counts += _save_personal_fit_leg(db, record, activity_id, parsed.samples, parsed.segments, parsed)
            if projected_activity_ids is not None and activity_id not in projected_activity_ids:
                projected_activity_ids.append(activity_id)
            continue
        # Parent totals remain archival-only. Publish bounded evidence solely
        # onto existing explicitly linked child records, avoiding double load.
        for leg in personal_fit_legs(parsed, activity_id, children):
            child = repository.get_by_external_id(db, user_id, leg.activity_id, provider="garmin")
            if child is not None:
                counts += _save_personal_fit_leg(db, child, leg.activity_id, leg.samples, leg.segments)
                if projected_activity_ids is not None and leg.activity_id not in projected_activity_ids:
                    projected_activity_ids.append(leg.activity_id)
    return counts
