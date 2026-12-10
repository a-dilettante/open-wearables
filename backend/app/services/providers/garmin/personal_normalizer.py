"""Metric projections of Personal API responses into OW's canonical records.

Unmapped provider fields stay in the owner-scoped archive. They must not be
interpreted as generic measurements or silently become coaching preferences.
"""

import hashlib
import io
from bisect import bisect_right
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import PurePosixPath
from uuid import UUID, uuid4
from zipfile import ZipFile, is_zipfile

from pydantic import JsonValue
from sqlalchemy import select
from sqlalchemy.orm import defer

from app.constants.workout_types.garmin import get_unified_workout_type
from app.database import DbSession
from app.models import (
    DataSource,
    EventRecord,
    EventRecordDetail,
    GarminPersonalRecord,
    SeriesSample,
    WorkoutDetailGeneration,
    WorkoutRecorderSnapshot,
)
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
from app.schemas.workout_owned_detail.recorder import RecorderEntry
from app.services.event_record_service import event_record_service
from app.services.fit_recording import FitRecording, FitSegment, UnsupportedFitStructureError, parse_fit_recording
from app.services.health_score_service import health_score_service
from app.services.providers.garmin.coverage import WORKOUT_ENERGY_SERIES
from app.services.providers.garmin.personal_errors import UnsupportedPersonalOriginalError
from app.services.workout_lifecycle import announce_after_commit, collect_announcements
from app.services.workout_owned_detail.garmin_publication import (
    PUBLISHER_VERSION,
    GarminFitSpool,
    digest,
    input_content_hash,
    publish_garmin_generation,
    recorder_entries,
    validate_numeric_recorder_repair,
)
from app.services.workout_statistics_rewrite import clear_omitted_statistics, remirror_stored_statistics
from app.utils.dates import offset_to_iso
from app.utils.garmin_original import MAX_ARCHIVE_MEMBERS, MAX_EXTRACTED_BYTES, iter_personal_fit_files

NORMALIZER_VERSION = "4"
ACTIVITY_SUMMARY_NORMALIZER_VERSION = "5"
# Bumped alone so a weight fix re-projects archived weight pages without
# replaying every saved FIT original (whose replay keys bind NORMALIZER_VERSION).
WEIGHT_NORMALIZER_VERSION = "5"


def personal_projection_version(endpoint: str) -> str:
    """The receipt version an archived page of ``endpoint`` must carry to count as projected."""
    if endpoint in {"activities", "activity"}:
        return ACTIVITY_SUMMARY_NORMALIZER_VERSION
    if endpoint in {"weight", "weight_all"}:
        return WEIGHT_NORMALIZER_VERSION
    return NORMALIZER_VERSION


# The Personal endpoints whose activity response is the whole workout (the search list is a partial DTO).
_FULL_ACTIVITY_ENDPOINTS = frozenset({"activity"})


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


def _number(value: JsonValue | Decimal) -> Decimal | None:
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
    value: JsonValue | Decimal,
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


def _activity_zone_offset(start: datetime, local_start: JsonValue) -> str | None:
    """Derive Garmin's reported offset from the two clocks for one instant."""
    if not isinstance(local_start, str) or len(local_start) <= 10:
        return None
    try:
        wall_time = datetime.fromisoformat(local_start)
    except ValueError:
        return None
    offset_seconds = (wall_time.replace(tzinfo=None) - start.replace(tzinfo=None)).total_seconds()
    if abs(offset_seconds) > 14 * 3600 or offset_seconds % 60:
        return None
    if wall_time.tzinfo is not None and wall_time.utcoffset() != timedelta(seconds=offset_seconds):
        return None
    return offset_to_iso(int(offset_seconds))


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
        zone_offset=_activity_zone_offset(start, summary.get("startTimeLocal")),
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


def _maxmet(out: PersonalProjection, user_id: UUID, item: dict[str, JsonValue]) -> None:
    """Garmin's running ("generic") VO2 max for one day, as a ``vo2_max`` day value.

    OW series carry no sport, so the cycling and rowing estimates stay in the Personal archive only: writing
    them to ``vo2_max`` would mix sports in one series. Circle reads the archive for the per-sport values.
    """
    generic = _object(item.get("generic"))
    value = generic.get("vo2MaxPreciseValue")
    _sample(
        out,
        user_id,
        SeriesType.vo2_max,
        value if value is not None else generic.get("vo2MaxValue"),
        _daily_timestamp(generic),
        daily=True,
    )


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
        elif endpoint_key == "maxmet":
            _maxmet(out, user_id, item)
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
                # Garmin's weight-service returns ``weight`` in grams (e.g. 74099.0),
                # although its documentation says kilograms; SeriesType.weight is kg.
                timestamp = _timestamp(measurement.get("timestampGMT")) or _daily_timestamp(measurement)
                grams = _number(measurement.get("weight"))
                _sample(out, user_id, SeriesType.weight, grams / 1000 if grams is not None else None, timestamp)
                for series, key in (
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
            if endpoint_key in {"activity", "activities"} and record.start_datetime == previous.start_datetime:
                record.end_datetime = previous.end_datetime
                if record.zone_offset is None:
                    record.zone_offset = previous.zone_offset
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
            rewritten = (
                [detail for detail in remapped if detail.record_id in existing] if kind == EventCategory.WORKOUT else []
            )
            # The activity detail response is the whole workout, as 0.10's overwriting upsert treated it: a
            # statistic it no longer reports is gone. The search list's DTO is partial (no minHR, other cadence
            # keys), so a list page merges into the stored row and never nulls what only the detail carries.
            cleared = clear_omitted_statistics(db, rewritten) if endpoint_key in _FULL_ACTIVITY_ENDPOINTS else set()
            # A re-poll repeats every record, so only new records and real corrections are announced.
            changed = detail_repo.bulk_create(db, remapped, detail_type=kind)
            # The aggregate upsert keeps the greatest max and least min across writes; rebuilt from the stored row,
            # a max or min either endpoint corrects is served as corrected.
            remirror_stored_statistics(
                db, detail_repo, {detail.record_id for detail in rewritten}, WORKOUT_ENERGY_SERIES
            )
            announce_after_commit(
                db,
                collect_announcements(
                    db, remapped, existing_ids=existing, changed_ids=updated | cleared | changed, revived={}
                ),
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
    if "transition" in sport:
        return "transition"
    if "swim" in sport:
        return "swimming"
    if "cycl" in sport or "bik" in sport or sport in {"virtual_ride", "cyclocross"}:
        return "cycling"
    if "run" in sport or sport == "treadmill":
        return "running"
    return sport


def _fit_session_segments(parsed: FitRecording, session: FitSegment) -> list[FitSegment]:
    """Keep only complete segments owned by the exact native session."""
    start = _timestamp(session.get("start_time"))
    elapsed = _number(session.get("elapsed_seconds"))
    if start is None or elapsed is None or elapsed < 0:
        raise UnsupportedPersonalOriginalError("Garmin native session has no valid clock")
    end = start + timedelta(seconds=float(elapsed))
    native_index = session.get("message_index", session.get("index"))
    # Prepare once, rather than reparsing every session clock for every segment.
    # Sorted starts and prefix maximum ends prune earlier disjoint intervals.
    intervals = sorted(
        (candidate_start, candidate_start + timedelta(seconds=float(candidate_elapsed)))
        for candidate in parsed.sessions
        if (candidate_start := _timestamp(candidate.get("start_time"))) is not None
        and (candidate_elapsed := _number(candidate.get("elapsed_seconds"))) is not None
        and candidate_elapsed >= 0
    )
    interval_starts = [left for left, _ in intervals]
    max_ends: list[datetime] = []
    for _, right in intervals:
        max_ends.append(max(right, max_ends[-1]) if max_ends else right)
    segments = [session.copy()]
    for segment in parsed.segments:
        if segment.get("kind") == "session":
            continue
        # Parser-resolved native session/lap ownership outranks overlapping
        # timestamps. Older files without references still need full containment.
        if "session_index" in segment and segment["session_index"] != native_index:
            continue
        segment_start = _timestamp(segment.get("start_time"))
        segment_duration = _number(segment.get("elapsed_seconds"))
        if (
            segment_start is not None
            and segment_duration is not None
            and segment_duration >= 0
            and start <= segment_start < end
            and segment_start + timedelta(seconds=float(segment_duration)) <= end
        ):
            if "session_index" not in segment:
                owner_count = 0
                segment_end = segment_start + timedelta(seconds=float(segment_duration))
                cursor = bisect_right(interval_starts, segment_start) - 1
                while cursor >= 0:
                    if max_ends[cursor] < segment_end or max_ends[cursor] <= segment_start:
                        break
                    _, candidate_end = intervals[cursor]
                    if candidate_end > segment_start and candidate_end >= segment_end:
                        owner_count += 1
                        if owner_count == 2:
                            break
                    cursor -= 1
                if parsed.sessions and owner_count != 1:
                    continue
            segments.append(segment.copy())
    return segments


def _session_timer_event(entry: RecorderEntry, session: FitSegment | None, start: datetime, end: datetime) -> bool:
    """Keep native boundary stops without importing the next leg's start."""
    if not entry.data.get("timestamp"):
        return False
    at = datetime.fromisoformat(str(entry.data["timestamp"]))
    event_type = str(entry.data.get("event_type", ""))
    if not (
        start < at < end or (at == start and event_type == "start") or (at == end and event_type.startswith("stop"))
    ):
        return False
    group = next(
        (field["value"] for field in (session or {}).get("fields", []) if field["name"] == "event_group"), None
    )
    # Matching groups alone do not establish ownership: many files use group 0
    # throughout. A declared conflicting group can still exclude an event.
    return group is None or entry.data.get("event_group") in (None, group)


def _direct_multisport_session(parsed: FitRecording, record: EventRecord) -> FitSegment:
    """A child activity download can contain the entire parent multisport FIT.

    The archived activity ID already identifies an owned workout. Resolve its
    session using both native clock and sport; never choose the first session or
    accept an ambiguous time-only match.
    """
    matches = [
        session
        for session in parsed.sessions
        if (start := _timestamp(session.get("start_time"))) is not None
        and abs((start - record.start_datetime).total_seconds()) <= 1
        and _sport_family(session.get("sport")) == _sport_family(record.type)
    ]
    if len(matches) != 1:
        raise UnsupportedPersonalOriginalError("Garmin original has no unique native session for its owned workout")
    return matches[0]


def personal_fit_legs(parsed: FitRecording, parent_id: str, children: list[JsonValue]) -> list[PersonalFitLeg]:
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
        segments = _fit_session_segments(parsed, session)
        segments[0] = {**segments[0], "parent_activity_id": parent_id, "child_activity_id": child_id}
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
    parsed: FitRecording | None = None,
) -> WriteCounts:
    counts = WriteCounts(0, 0)
    for sample in samples:
        sample.data_source_id = record.data_source_id
        sample.parent_external_id = activity_id
        sample.external_id = f"personal:fit:{sample.series_type.value}:{sample.recorded_at.isoformat()}"
    if samples:
        counts += DataPointSeriesRepository(SeriesSample).bulk_create(db, samples)
    fields: dict[str, JsonValue] = {"segments": segments}
    selected_session = next((segment for segment in segments if segment.get("kind") == "session"), None)
    if selected_session is not None:
        # Session zones must not inherit an earlier whole-file projection.
        fields["hr_zones"] = selected_session.get("hr_zones")
        fields["power_zones"] = selected_session.get("power_zones")
    if parsed and parsed.hr_zones:
        fields["hr_zones"] = parsed.hr_zones.model_dump(mode="json")
    if parsed and parsed.power_zones:
        fields["power_zones"] = parsed.power_zones.model_dump(mode="json")
    # JSONB columns only: none is a workout statistic, so event_record_aggregate has nothing to mirror. The
    # statistics come from the activity summary, written through EventRecordDetailRepository.bulk_create.
    EventRecordDetailRepository(EventRecordDetail).update_workout_fields(db, record.id, fields)
    return counts


def normalize_personal_fit(
    db: DbSession,
    user_id: UUID,
    activity_id: str,
    content: bytes,
    *,
    projected_activity_ids: list[str] | None = None,
    parse_timeout_seconds: float = 30,
    recorder_hash_repair_generation: UUID | None = None,
) -> WriteCounts:
    """Publish complete exact-workout generations from private original bytes.

    The archive is already durable. Every generation and its revision outbox are
    committed with the caller's successful archive receipt; a parser failure
    leaves the previous published generation intact.
    """
    counts = WriteCounts(0, 0)
    repository = EventRecordRepository(EventRecord)
    record = repository.get_by_external_id(db, user_id, activity_id, provider="garmin")
    children = personal_repository.activity_children(db, user_id, activity_id) if record is None else []
    fit_hash = hashlib.sha256(content).hexdigest()
    for fit in iter_personal_fit_files(content):
        with GarminFitSpool(parse_timeout_seconds) as spool:
            try:
                parsed = parse_fit_recording(
                    fit, user_id, source="garmin", sample_sink=spool.ingest, deadline_monotonic=spool.deadline
                )
            except UnsupportedFitStructureError as error:
                raise UnsupportedPersonalOriginalError("Garmin original recorder structure is unsupported") from error
            spool.finish()
            if not parsed.sessions and not parsed.segments and spool.sample_count == 0:
                raise ValueError("Garmin original contains no recorded activity evidence")
            targets: list[tuple[EventRecord, list[FitSegment], FitSegment | None, bool]] = []
            if record is not None:
                if len(parsed.sessions) > 1:
                    selected = _direct_multisport_session(parsed, record)
                    targets.append((record, _fit_session_segments(parsed, selected), selected, False))
                else:
                    targets.append((record, parsed.segments, None, True))
            else:
                for leg in personal_fit_legs(parsed, activity_id, children):
                    child = repository.get_by_external_id(db, user_id, leg.activity_id, provider="garmin")
                    if child is not None:
                        session = next((row for row in leg.segments if row.get("kind") == "session"), None)
                        targets.append((child, leg.segments, session, False))
            if not targets:
                raise UnsupportedPersonalOriginalError("Garmin original has no exact owned workout target")
            for target, segments, session, include_end in targets:
                entries = recorder_entries(parsed, segments, session=session)
                # A parent original's timer events are clipped to the proven
                # child session. Definitions and device inventory describe the
                # file, without asserting per-sensor sample attribution.
                if not include_end:
                    child_start, child_end = target.start_datetime, target.end_datetime
                    if session and session.get("start_time") and session.get("elapsed_seconds") is not None:
                        child_start = datetime.fromisoformat(session["start_time"])
                        child_end = child_start + timedelta(seconds=float(session["elapsed_seconds"]))
                    entries = [
                        entry
                        for entry in entries
                        if entry.section != "timer_event"
                        or _session_timer_event(entry, session, child_start, child_end)
                    ]
                if recorder_hash_repair_generation is not None:
                    validate_numeric_recorder_repair(db, recorder_hash_repair_generation, target, entries)
                publish_garmin_generation(
                    db,
                    target,
                    spool,
                    entries,
                    user_id=user_id,
                    source_activity_id=activity_id,
                    fit_hash=fit_hash,
                    normalizer_version=NORMALIZER_VERSION,
                    include_end=include_end,
                )
                # Maintain the existing summary/biometric API as a secondary
                # projection; exact readers use generation chunks exclusively.
                counts += _save_personal_fit_leg(
                    db, target, str(target.external_id), [], segments, parsed if include_end else None
                )
                source = db.get(DataSource, target.data_source_id)
                if source is None:
                    raise ValueError("Garmin source disappeared during publication")
                for batch in spool.sample_batches(target, user_id, source=source, include_end=include_end):
                    counts += DataPointSeriesRepository(SeriesSample).bulk_create(db, batch)
                if projected_activity_ids is not None and str(target.external_id) not in projected_activity_ids:
                    projected_activity_ids.append(str(target.external_id))
    return counts


def refresh_personal_activity_generations(db: DbSession, user_id: UUID, activity_ids: list[str]) -> int:
    """Rebuild saved originals whose contributing detail changed, without Garmin I/O."""
    ids = {int(value) for value in activity_ids if value.isascii() and value.isdecimal()}
    if not ids:
        return 0
    # A child detail can change while its source FIT belongs to the multisport
    # parent. Resolve only explicit provider linkage from archived activity DTOs.
    for payload in db.scalars(
        select(GarminPersonalRecord.payload).where(
            GarminPersonalRecord.user_id == user_id,
            GarminPersonalRecord.activity_id.in_(ids),
            GarminPersonalRecord.endpoint.in_(("activities", "activity")),
        )
    ):
        parent = _object(payload.get("data")).get("parentId")
        if isinstance(parent, (int, str)) and str(parent).isascii() and str(parent).isdecimal():
            ids.add(int(parent))
    query = (
        select(GarminPersonalRecord)
        .where(
            GarminPersonalRecord.user_id == user_id,
            GarminPersonalRecord.endpoint == "activity_files",
            GarminPersonalRecord.activity_id.in_(ids),
            GarminPersonalRecord.binary_payload.is_not(None),
        )
        .options(defer(GarminPersonalRecord.binary_payload))
    )
    processed = 0
    for original in db.scalars(query).yield_per(1):
        snapshots = list(
            db.scalars(
                select(WorkoutRecorderSnapshot)
                .join(WorkoutDetailGeneration, WorkoutRecorderSnapshot.generation_id == WorkoutDetailGeneration.id)
                .join(EventRecord, WorkoutDetailGeneration.event_record_id == EventRecord.id)
                .join(DataSource, EventRecord.data_source_id == DataSource.id)
                .where(
                    WorkoutRecorderSnapshot.provider == "garmin",
                    WorkoutRecorderSnapshot.source_activity_id == str(original.activity_id),
                    WorkoutDetailGeneration.is_published.is_(True),
                    DataSource.user_id == user_id,
                )
            )
        )
        if snapshots and all(
            snapshot.source_content_hash
            == input_content_hash(
                db, user_id, str(original.activity_id), snapshot.provider_resource_id, original.content_hash
            )
            for snapshot in snapshots
        ):
            continue
        normalize_personal_fit(db, user_id, str(original.activity_id), original.binary_payload)
        processed += 1
    return processed


def personal_original_input_fingerprint(db: DbSession, user_id: UUID, row: GarminPersonalRecord) -> str:
    """Small archive-only replay identity; never loads original binary bytes."""
    if row.user_id != user_id or row.endpoint != "activity_files" or row.activity_id is None:
        raise ValueError("Garmin original fingerprint identity is invalid")
    native_ids = {row.activity_id}
    for child in personal_repository.activity_children(db, user_id, str(row.activity_id)):
        child_id = _object(child).get("activityId")
        if isinstance(child_id, (int, str)) and str(child_id).isascii() and str(child_id).isdecimal():
            native_ids.add(int(child_id))
    components = db.execute(
        select(GarminPersonalRecord.endpoint, GarminPersonalRecord.resource_key, GarminPersonalRecord.content_hash)
        .where(
            GarminPersonalRecord.user_id == user_id,
            GarminPersonalRecord.activity_id.in_(native_ids),
            GarminPersonalRecord.endpoint.in_(("activities", "activity", "activity_workouts")),
        )
        .order_by(GarminPersonalRecord.endpoint, GarminPersonalRecord.resource_key)
    ).all()
    return digest(
        {
            "original_id": str(row.id),
            "fit": row.content_hash,
            "components": [list(item) for item in components],
            "normalizer": NORMALIZER_VERSION,
            "publisher": PUBLISHER_VERSION,
        }
    )
