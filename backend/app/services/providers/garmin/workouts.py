import logging
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Any, Iterable
from uuid import UUID, uuid4

from pydantic import ValidationError

from app.constants.workout_types.garmin import get_unified_workout_type
from app.database import DbSession
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordDetailCreate,
    EventRecordMetrics,
)
from app.schemas.providers.garmin import ActivityJSON as GarminActivityJSON
from app.services.event_record_service import event_record_service
from app.services.providers.materialization import (
    BatchMaterializationResult,
    IndexedProviderItem,
    ItemMaterializationResult,
    dropped_item,
)
from app.services.providers.templates.base_workouts import BaseWorkoutsTemplate
from app.utils.dates import offset_to_iso
from app.utils.structured_logging import log_structured

logger = logging.getLogger(__name__)


class GarminWorkouts(BaseWorkoutsTemplate):
    """Garmin implementation of workouts template."""

    def get_workouts(
        self,
        db: DbSession,
        user_id: UUID,
        start_date: datetime,
        end_date: datetime,
    ) -> list[Any]:
        """Get activities from Garmin API for a single time range.

        Note: Garmin API has a maximum range of ~24 hours per request.
        For longer date ranges, use get_workouts_historical().
        """
        # Garmin API uses seconds for timestamps
        start_ts = int(start_date.timestamp())
        end_ts = int(end_date.timestamp())

        params = {
            "uploadStartTimeInSeconds": start_ts,
            "uploadEndTimeInSeconds": end_ts,
        }

        return self._make_api_request(
            db,
            user_id,
            "/wellness-api/rest/activities",
            params=params,
        )

    def get_workouts_historical(
        self,
        db: DbSession,
        user_id: UUID,
        start_date: datetime,
        end_date: datetime,
        chunk_hours: int = 24,
    ) -> list[Any]:
        """Fetch workouts in 24-hour chunks for extended date ranges.

        Garmin API limits requests to ~24 hours. This method fetches data
        in chunks to support historical backfill of any date range.

        Args:
            db: Database session
            user_id: User ID
            start_date: Start of date range
            end_date: End of date range
            chunk_hours: Size of each chunk in hours (default 24)

        Returns:
            List of all activities from the date range
        """
        all_activities: list[Any] = []
        current_start = start_date

        while current_start < end_date:
            current_end = min(current_start + timedelta(hours=chunk_hours), end_date)

            try:
                activities = self.get_workouts(db, user_id, current_start, current_end)
                if isinstance(activities, list):
                    all_activities.extend(activities)
            except Exception as e:
                # Log error but continue with other chunks
                log_structured(
                    logger,
                    "warning",
                    f"Error fetching activities chunk ({current_start.isoformat()} to {current_end.isoformat()}): {e}",
                    provider="garmin",
                    task="get_workouts_historical",
                    user_id=str(user_id),
                )

            current_start = current_end

        return all_activities

    def get_workouts_from_api(self, db: DbSession, user_id: UUID, **kwargs: Any) -> Any:
        """Get activities from Garmin API with options.

        Supports extended date ranges by automatically chunking requests
        when the range exceeds 24 hours (Garmin API limit).
        """
        summary_start_time = kwargs.get("summary_start_time")
        summary_end_time = kwargs.get("summary_end_time")

        start_ts = self._parse_timestamp(summary_start_time)
        end_ts = self._parse_timestamp(summary_end_time)

        # Default to last 24 hours if no time range provided
        if not start_ts:
            start_ts = int((datetime.now() - timedelta(hours=24)).timestamp())
        if not end_ts:
            end_ts = int(datetime.now().timestamp())

        # Convert to datetime for chunked fetching
        start_dt = datetime.fromtimestamp(start_ts)
        end_dt = datetime.fromtimestamp(end_ts)

        # Check if range exceeds 24 hours - if so, use chunked fetching
        if (end_dt - start_dt) > timedelta(hours=24):
            return self.get_workouts_historical(db, user_id, start_dt, end_dt)

        # Single request for ranges <= 24 hours
        params = {
            "uploadStartTimeInSeconds": start_ts,
            "uploadEndTimeInSeconds": end_ts,
        }

        return self._make_api_request(
            db,
            user_id,
            "/wellness-api/rest/activities",
            params=params,
        )

    def get_workout_detail_from_api(self, db: DbSession, user_id: UUID, workout_id: str, **kwargs: Any) -> Any:
        """Get detailed activity data from Garmin API."""
        return self.get_activity_detail(db, user_id, workout_id)

    def _parse_timestamp(self, value: str | None) -> int | None:
        """Parse timestamp from string (Unix timestamp or ISO 8601 date)."""
        if not value:
            return None
        try:
            return int(value)
        except ValueError:
            pass
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return int(dt.timestamp())
        except (ValueError, AttributeError):
            return None

    def _extract_dates(self, start_timestamp: int, end_timestamp: int) -> tuple[datetime, datetime]:
        """Extract start and end dates from timestamps."""
        start_date = datetime.fromtimestamp(start_timestamp)
        end_date = datetime.fromtimestamp(end_timestamp)
        return start_date, end_date

    def _build_metrics(self, raw_workout: GarminActivityJSON) -> EventRecordMetrics:
        heart_rate_avg = (
            Decimal(str(raw_workout.averageHeartRateInBeatsPerMinute))
            if raw_workout.averageHeartRateInBeatsPerMinute is not None
            else None
        )
        heart_rate_max = (
            Decimal(str(raw_workout.maxHeartRateInBeatsPerMinute))
            if raw_workout.maxHeartRateInBeatsPerMinute is not None
            else None
        )

        steps_count = int(raw_workout.steps) if raw_workout.steps is not None else None

        energy_burned = (
            Decimal(str(raw_workout.activeKilocalories)) if raw_workout.activeKilocalories is not None else None
        )

        distance = Decimal(str(raw_workout.distanceInMeters)) if raw_workout.distanceInMeters is not None else None

        average_cadence = Decimal(str(raw_workout.averageCadence)) if raw_workout.averageCadence is not None else None

        return {
            # Garmin activity payloads carry only average and max heart rate
            "heart_rate_min": None,
            "heart_rate_max": int(heart_rate_max) if heart_rate_max is not None else None,
            "heart_rate_avg": heart_rate_avg,
            "steps_count": steps_count,
            "energy_burned": energy_burned,
            "distance": distance,
            "average_cadence": average_cadence,
        }

    def _normalize_workout(
        self,
        raw_workout: GarminActivityJSON,
        user_id: UUID,
    ) -> tuple[EventRecordCreate, EventRecordDetailCreate]:
        """Normalize Garmin activity to EventRecordCreate and EventRecordDetailCreate."""
        workout_id = uuid4()

        workout_type = get_unified_workout_type(raw_workout.activityType)

        start_date, end_date = self._extract_dates(
            raw_workout.startTimeInSeconds,
            raw_workout.startTimeInSeconds + raw_workout.durationInSeconds,
        )
        duration_seconds = raw_workout.durationInSeconds

        metrics = self._build_metrics(raw_workout)

        device_name = raw_workout.deviceName or "Garmin"

        zone_offset = offset_to_iso(raw_workout.startTimeOffsetInSeconds)

        record = EventRecordCreate(
            category="workout",
            type=workout_type.value,
            source_name=device_name,
            device_model=raw_workout.deviceName,
            duration_seconds=duration_seconds,
            start_datetime=start_date,
            end_datetime=end_date,
            zone_offset=zone_offset,
            id=workout_id,
            external_id=str(raw_workout.activityId),  # Convert to str (push sends int)
            source="garmin",
            user_id=user_id,
        )

        detail = EventRecordDetailCreate(
            record_id=workout_id,
            **metrics,
        )

        return record, detail

    def _build_bundles(
        self,
        raw: list[GarminActivityJSON],
        user_id: UUID,
    ) -> Iterable[tuple[EventRecordCreate, EventRecordDetailCreate]]:
        """Build event record payloads for Garmin activities."""
        for raw_workout in raw:
            yield self._normalize_workout(raw_workout, user_id)

    def load_data(
        self,
        db: DbSession,
        user_id: UUID,
        **kwargs: Any,
    ) -> int:
        """No-op: Garmin activity data arrives via webhooks.

        REST/summary endpoints are not used. Historical data is fetched
        via the backfill API which delivers data through webhooks.
        """
        self.logger.info(f"Garmin activities for user {user_id} arrive via webhooks (no REST fetch)")
        return 0

    def get_activity_detail(
        self,
        db: DbSession,
        user_id: UUID,
        activity_id: str,
    ) -> dict:
        """Get detailed activity data from Garmin API."""
        return self._make_api_request(db, user_id, f"/wellness-api/rest/activities/{activity_id}")

    def process_push_activities(
        self,
        db: DbSession,
        user_id: UUID,
        items: list[IndexedProviderItem],
    ) -> BatchMaterializationResult:
        """Persist activities without committing and return per-input evidence.

        Args:
            db: Database session
            items: Raw activities with positions from the original callback array
            user_id: Internal user ID (already mapped from Garmin user ID)

        Returns:
            Canonical-or-dropped disposition for every original item
        """
        results: list[ItemMaterializationResult] = []
        details: list[EventRecordDetailCreate] = []

        for item in items:
            try:
                # Garmin activityDetails wraps the canonical workout summary in
                # ``summary``. Keep the IndexedProviderItem itself unchanged so
                # its callback index, key, and provider identity remain evidence
                # for the original outer item.
                nested_summary = item.payload.get("summary")
                activity_payload = nested_summary if isinstance(nested_summary, dict) else item.payload
                activity = GarminActivityJSON(**activity_payload)
                record, detail = self._normalize_workout(activity, user_id)
            except (ValidationError, ValueError, TypeError) as exc:
                results.append(dropped_item(item, "validation_error", str(exc)))
                continue

            created_record = event_record_service.create_and_flush(db, record)
            details.append(detail.model_copy(update={"record_id": created_record.id}))
            results.append(
                ItemMaterializationResult(
                    original_index=item.original_index,
                    item_key=item.item_key,
                    provider_item_id=item.provider_item_id,
                    disposition="canonicalized",
                    canonical_workout_ids=(created_record.id,),
                    normalized_values={
                        "workout": {
                            "id": str(created_record.id),
                            "external_id": record.external_id,
                            "type": record.type,
                            "start_at": record.start_datetime,
                            "end_at": record.end_datetime,
                            "duration_seconds": record.duration_seconds,
                        }
                    },
                )
            )

        if details:
            # This upsert does not commit. Event webhooks are registered for the
            # caller-owned transaction's after_commit hook.
            event_record_service.bulk_create_details(db, details, detail_type="workout")

        return BatchMaterializationResult(items=tuple(results))
