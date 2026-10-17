import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID, uuid4

from celery import current_app as celery_app

from app.config import settings
from app.constants.celery_tasks import CeleryQueue, CeleryTask
from app.constants.entry_source import get_unified_strava_entry_source
from app.constants.workout_types import get_unified_strava_workout_type
from app.database import DbSession
from app.models import DataSource, EventRecord
from app.schemas.enums import SeriesType, WorkoutType, get_series_type_id
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordDetailCreate,
    EventRecordMetrics,
    TimeSeriesSampleCreate,
)
from app.schemas.providers.strava import (
    ActivityJSON as StravaActivityJSON,
)
from app.schemas.providers.strava import (
    StravaStreamSet,
)
from app.services.event_record_service import event_record_service
from app.services.providers.api_client import AuthenticatedJsonResponse, make_authenticated_request
from app.services.providers.strava.coverage import (
    STREAM_KEY_SERIES_TYPE,
    STREAM_KEY_SERIES_TYPE_PAIR,
    STREAM_KEYS_PARAM,
)
from app.services.providers.templates.base_workouts import BaseWorkoutsTemplate
from app.services.timeseries_service import timeseries_service
from app.utils.conversion import kilojoules_to_kcal
from app.utils.dates import offset_to_iso
from app.utils.sentry_helpers import log_and_capture_error
from app.utils.structured_logging import log_structured

# One entry of the stream adapter table: (stream data list, target series, pair component).
# ``component`` is ``None`` for a scalar stream, or the index inside each ``[a, b]``
# pair for a stream that fans out into two series (``latlng``).
MappedStream = tuple[list[Any], SeriesType, int | None]

StreamIngestStatus = Literal[
    "persisted",
    "already_present",
    "retry_scheduled",
    "not_ready",
    "no_metrics",
    "fetch_failed",
    "persist_failed",
    "record_missing",
]


@dataclass(frozen=True, slots=True)
class StreamIngestOutcome:
    """Result of one attempt to ingest a Strava workout's per-sample streams."""

    status: StreamIngestStatus
    sample_count: int


# Series that only arrive once OW asks Strava for altitude + latlng. A stored workout
# missing either was ingested before that and is a back-fill candidate.
BACKFILL_REQUIRED_SERIES: tuple[SeriesType, ...] = (SeriesType.elevation, SeriesType.latitude)


@dataclass(frozen=True, slots=True)
class StreamBackfillReport:
    """Counts from one operator-run back-fill pass, for the caller to print or log."""

    candidates: int = 0
    fetched: int = 0
    samples_written: int = 0
    skipped_not_ready: int = 0
    skipped_already_present: int = 0
    failed: int = 0

    def with_outcome(self, outcome: StreamIngestOutcome) -> "StreamBackfillReport":
        """Return a copy of this report advanced by one ingest outcome."""
        if outcome.status == "already_present":
            return replace(self, skipped_already_present=self.skipped_already_present + 1)
        if outcome.status in ("not_ready", "retry_scheduled"):
            return replace(self, fetched=self.fetched + 1, skipped_not_ready=self.skipped_not_ready + 1)
        if outcome.status in ("fetch_failed", "persist_failed", "record_missing"):
            return replace(self, fetched=self.fetched + 1, failed=self.failed + 1)
        return replace(
            self,
            fetched=self.fetched + 1,
            samples_written=self.samples_written + outcome.sample_count,
        )


class StravaWorkouts(BaseWorkoutsTemplate):
    """Strava implementation of workouts template."""

    @property
    def events_per_page(self) -> int:
        """Get the number of events per page."""
        return settings.strava_events_per_page

    def get_workouts(
        self,
        db: DbSession,
        user_id: UUID,
        start_date: datetime,
        end_date: datetime,
    ) -> list[Any]:
        """Get activities from Strava API with page-based pagination.

        Strava API uses epoch timestamps for after/before parameters
        and supports up to 200 activities per page.
        """
        all_activities: list[Any] = []
        page = 1
        per_page = self.events_per_page

        after = int(start_date.timestamp())
        before = int(end_date.timestamp())

        while True:
            params: dict[str, Any] = {
                "after": after,
                "before": before,
                "page": page,
                "per_page": per_page,
            }

            try:
                response = self._make_api_request(
                    db,
                    user_id,
                    # hard-coded value - update with base template changes
                    "/api/v3/athlete/activities",
                    params=params,
                )

                if not isinstance(response, list):
                    break

                all_activities.extend(response)

                # Stop if fewer results than page size (last page)
                if len(response) < per_page:
                    break

                page += 1

            except Exception as e:
                log_structured(
                    self.logger,
                    "error",
                    "Error fetching Strava activities page",
                    provider="strava",
                    action="strava_fetch_page_error",
                    page=page,
                    user_id=str(user_id),
                    error=str(e),
                )
                if all_activities:
                    log_structured(
                        self.logger,
                        "warning",
                        "Returning partial activity data due to error",
                        provider="strava",
                        action="strava_partial_data",
                        activities_count=len(all_activities),
                        user_id=str(user_id),
                        error=str(e),
                    )
                    break
                raise

        return all_activities

    def get_workouts_from_api(self, db: DbSession, user_id: UUID, **kwargs: Any) -> Any:
        """Get activities from Strava API with specific options."""
        page = kwargs.get("page", 1)
        per_page = self.events_per_page

        params: dict[str, Any] = {
            "page": page,
            "per_page": per_page,
        }

        after = kwargs.get("after")
        before = kwargs.get("before")
        if after:
            params["after"] = int(after)
        if before:
            params["before"] = int(before)

        # hard-coded value - update with base template changes
        return self._make_api_request(db, user_id, "/api/v3/athlete/activities", params=params)

    def get_workout_detail_from_api(self, db: DbSession, user_id: UUID, workout_id: str, **kwargs: Any) -> Any:
        """Get detailed activity data from Strava API."""
        # hard-coded value - update with base template changes
        return self._make_api_request(db, user_id, f"/api/v3/activities/{workout_id}")

    def fetch_refresh_component(
        self,
        db: DbSession,
        user_id: UUID,
        endpoint: str,
        *,
        params: dict[str, Any] | None = None,
    ) -> AuthenticatedJsonResponse:
        """Fetch one refresh component once, with a bounded timeout and no 429 sleep.

        The normal sync client retries provider rate limits with long sleeps.
        Demand refresh runs in a bounded worker attempt instead: a 429 is
        committed as failure evidence with Retry-After so Circle can schedule
        its durable retry without holding a request thread.
        """
        result = make_authenticated_request(
            db=db,
            user_id=user_id,
            connection_repo=self.connection_repo,
            oauth=self.oauth,
            api_base_url=self.api_base_url,
            provider_name=self.provider_name,
            endpoint=endpoint,
            params=params,
            timeout_seconds=20.0,
            max_response_bytes=32 * 1024 * 1024,
            max_rate_limit_retries=0,
            include_response_metadata=True,
            redact_provider_errors=True,
        )
        if not isinstance(result, AuthenticatedJsonResponse):
            raise TypeError("Strava refresh request did not return response metadata")
        return result

    def fetch_refresh_detail(
        self,
        db: DbSession,
        user_id: UUID,
        strava_activity_id: str,
    ) -> AuthenticatedJsonResponse:
        """Fetch current detail directly, bypassing all local sample shortcuts."""
        return self.fetch_refresh_component(db, user_id, f"/api/v3/activities/{strava_activity_id}")

    def fetch_refresh_streams(
        self,
        db: DbSession,
        user_id: UUID,
        strava_activity_id: str,
    ) -> AuthenticatedJsonResponse:
        """Fetch current key-by-type streams directly for this exact workout."""
        return self.fetch_refresh_component(
            db,
            user_id,
            f"/api/v3/activities/{strava_activity_id}/streams",
            params={"keys": STREAM_KEYS_PARAM, "key_by_type": "true"},
        )

    def _extract_dates_from_iso(self, start_iso: str, elapsed_time: int) -> tuple[datetime, datetime]:
        """Extract start and end dates from ISO string and elapsed time."""
        start_date = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
        if start_date.tzinfo is None:
            start_date = start_date.replace(tzinfo=timezone.utc)
        end_date = start_date + timedelta(seconds=elapsed_time)
        return start_date, end_date

    def _build_metrics(self, raw_workout: StravaActivityJSON) -> EventRecordMetrics:
        """Build metrics from Strava activity data."""
        metrics: EventRecordMetrics = {}

        # Heart rate
        if raw_workout.average_heartrate is not None:
            metrics["heart_rate_avg"] = Decimal(raw_workout.average_heartrate)
        if raw_workout.max_heartrate is not None:
            metrics["heart_rate_max"] = int(raw_workout.max_heartrate)

        # Distance (meters)
        if raw_workout.distance is not None:
            metrics["distance"] = Decimal(raw_workout.distance)

        # Speed (m/s)
        if raw_workout.average_speed is not None:
            metrics["average_speed"] = Decimal(raw_workout.average_speed)
        if raw_workout.max_speed is not None:
            metrics["max_speed"] = Decimal(raw_workout.max_speed)

        # Power (watts)
        if raw_workout.average_watts is not None:
            metrics["average_watts"] = Decimal(raw_workout.average_watts)
        if raw_workout.max_watts is not None:
            metrics["max_watts"] = Decimal(raw_workout.max_watts)

        # Elevation
        if raw_workout.total_elevation_gain is not None:
            metrics["total_elevation_gain"] = Decimal(raw_workout.total_elevation_gain)
        if raw_workout.elev_high is not None:
            metrics["elev_high"] = Decimal(raw_workout.elev_high)
        if raw_workout.elev_low is not None:
            metrics["elev_low"] = Decimal(raw_workout.elev_low)

        # Energy: prefer calories (if available and non-zero), fallback to kilojoules.
        # Strava's list endpoint often returns calories=None, so we fall back to kilojoules.
        # Standard exercise approximation: kcal ≈ kJ (human efficiency ~25% cancels the unit factor).
        if raw_workout.calories is not None and raw_workout.calories > 0:
            metrics["energy_burned"] = Decimal(raw_workout.calories)
        elif raw_workout.kilojoules is not None:
            metrics["energy_burned"] = kilojoules_to_kcal(raw_workout.kilojoules)

        # Moving time
        if raw_workout.moving_time is not None:
            metrics["moving_time_seconds"] = raw_workout.moving_time

        entry_source = get_unified_strava_entry_source(raw_workout.manual)
        if entry_source is not None:
            metrics["entry_source"] = entry_source

        if raw_workout.name:
            metrics["label"] = raw_workout.name

        return metrics

    def _active_connection_id(self, db: DbSession, user_id: UUID) -> UUID | None:
        """The connection that authorized this import; the demand refresh requires it."""
        connection = self.connection_repo.get_active_connection(db, user_id, self.provider_name)
        return connection.id if connection is not None and isinstance(connection.id, UUID) else None

    def _normalize_workout(
        self,
        raw_workout: StravaActivityJSON,
        user_id: UUID,
        user_connection_id: UUID | None = None,
    ) -> tuple[EventRecordCreate, EventRecordDetailCreate]:
        """Normalize Strava activity to EventRecordCreate and EventRecordDetailCreate."""
        workout_id = uuid4()

        # Use sport_type for more specific mapping, fallback to type
        workout_type = get_unified_strava_workout_type(raw_workout.sport_type)
        if workout_type is WorkoutType.OTHER:
            workout_type = get_unified_strava_workout_type(raw_workout.type)

        duration_seconds = raw_workout.elapsed_time
        start_date, end_date = self._extract_dates_from_iso(raw_workout.start_date, duration_seconds)

        zone_offset = None
        if raw_workout.utc_offset is not None:
            zone_offset = offset_to_iso(int(raw_workout.utc_offset))

        metrics = self._build_metrics(raw_workout)

        source_name = raw_workout.device_name or "Strava"
        device_model = raw_workout.device_name or None

        record = EventRecordCreate(
            category="workout",
            type=workout_type.value,
            source_name=source_name,
            device_model=device_model,
            duration_seconds=duration_seconds,
            start_datetime=start_date,
            end_datetime=end_date,
            zone_offset=zone_offset,
            id=workout_id,
            external_id=str(raw_workout.id),
            source="strava",
            user_id=user_id,
            user_connection_id=user_connection_id,
        )

        detail = EventRecordDetailCreate(
            record_id=workout_id,
            **metrics,
        )

        return record, detail

    def _fetch_stream_set(
        self,
        db: DbSession,
        user_id: UUID,
        strava_activity_id: int | str,
    ) -> StravaStreamSet | None:
        """Fetch the full-fidelity streams object for one activity (``None`` when malformed)."""
        raw = self._make_api_request(
            db,
            user_id,
            f"/api/v3/activities/{strava_activity_id}/streams",
            params={"keys": STREAM_KEYS_PARAM, "key_by_type": "true"},
        )
        # key_by_type=true returns an object keyed by stream type, not a list.
        if not isinstance(raw, dict):
            return None
        return StravaStreamSet.model_validate(raw)

    @staticmethod
    def _streams_are_ready(streams: StravaStreamSet | None) -> bool:
        """Strava serves ``{}`` (no ``time`` axis) while an upload is still processing."""
        return bool(streams is not None and streams.time is not None and streams.time.data)

    @staticmethod
    def _samples_from_streams(
        streams: StravaStreamSet,
        user_id: UUID,
        start_dt: datetime,
        zone_offset: str | None,
        device_model: str | None,
    ) -> list[TimeSeriesSampleCreate]:
        """Normalize a ready stream set to TimeSeriesSampleCreate rows.

        ``time`` is the only clock: every other stream is positional against it.
        Scalar streams contribute one series each; pair streams (``latlng``) fan
        out into one series per component, sharing the same timestamps. Units are
        whatever Strava serves, which already matches the series-type definitions:
        metres for altitude and distance, percent for grade, degrees for lat/lng.
        """
        time_data = streams.time.data if streams.time else []
        mapped = StravaWorkouts._map_streams(streams)
        if not mapped:
            return []

        result: list[TimeSeriesSampleCreate] = []
        for i, offset in enumerate(time_data):
            if offset is None:
                continue
            recorded_at = start_dt + timedelta(seconds=int(offset))
            for data, series_type, component in mapped:
                if i >= len(data):
                    continue
                value = StravaWorkouts._stream_value(data[i], component)
                if value is None:
                    continue
                result.append(
                    TimeSeriesSampleCreate(
                        id=uuid4(),
                        user_id=user_id,
                        source="strava",
                        device_model=device_model,
                        recorded_at=recorded_at,
                        zone_offset=zone_offset,
                        value=Decimal(str(value)),
                        series_type=series_type,
                    )
                )
        return result

    @staticmethod
    def _map_streams(streams: StravaStreamSet) -> list[MappedStream]:
        """Adapter table: which stream data list feeds which series, and how to read it.

        ``component`` is ``None`` for a scalar stream and the index inside each
        ``[a, b]`` pair for a fanned-out pair stream.
        """
        mapped: list[MappedStream] = []
        for key, series_type in STREAM_KEY_SERIES_TYPE.items():
            stream = getattr(streams, key, None)
            if stream and stream.data:
                mapped.append((stream.data, series_type, None))
        for key, series_types in STREAM_KEY_SERIES_TYPE_PAIR.items():
            stream = getattr(streams, key, None)
            if not stream or not stream.data:
                continue
            for component, series_type in enumerate(series_types):
                mapped.append((stream.data, series_type, component))
        return mapped

    @staticmethod
    def _stream_value(raw: Any, component: int | None) -> Any:
        """Read one sample from a stream entry (``None`` when absent or malformed)."""
        if component is None:
            return raw
        if not isinstance(raw, (list, tuple)) or len(raw) <= component:
            return None
        return raw[component]

    def _build_workout_samples(
        self,
        db: DbSession,
        user_id: UUID,
        strava_activity_id: int | str,
        start_dt: datetime,
        zone_offset: str | None,
        device_model: str | None,
    ) -> list[TimeSeriesSampleCreate]:
        """Fetch full-fidelity Strava streams and normalize to TimeSeriesSampleCreate rows.

        Returns ``[]`` both when the streams are not ready yet and when they carry no
        ingestible metric; callers that need to tell those apart use
        ``_fetch_stream_set`` + ``_streams_are_ready`` directly.
        """
        streams = self._fetch_stream_set(db, user_id, strava_activity_id)
        if streams is None or not self._streams_are_ready(streams):
            return []
        return self._samples_from_streams(streams, user_id, start_dt, zone_offset, device_model)

    def _persist_samples(
        self,
        db: DbSession,
        samples: list[TimeSeriesSampleCreate],
        strava_activity_id: int | str,
    ) -> int:
        """Persist samples inside a savepoint; a failure never poisons the outer transaction."""
        if not samples:
            return 0
        # Savepoint so a failed bulk insert rolls back only the samples and
        # leaves the workout's outer transaction usable (no PendingRollbackError).
        nested = db.begin_nested()
        try:
            timeseries_service.bulk_create_samples(db, samples)
            nested.commit()
            # ``bulk_create_samples`` deliberately leaves transaction ownership
            # with the caller.  Strava's workout/detail repositories commit while
            # creating the parent record, but this path runs after that commit and
            # can be the last write in a webhook, sync or retry session.  Without an
            # explicit commit here, the released savepoint remains in the outer
            # transaction and SessionLocal closes it with a rollback; the workout
            # is persisted while all of its streams disappear.  Commit only after
            # the savepoint has succeeded so a failed batch still remains isolated
            # from the parent workout transaction.
            db.commit()
            return len(samples)
        except Exception as exc:
            # ``nested.commit()`` releases the savepoint.  If the outer commit
            # then fails, calling rollback on that released savepoint raises
            # ResourceClosedError and hides the actual persistence failure.
            if nested.is_active:
                nested.rollback()
            else:
                # The outer transaction may be failed after a commit error;
                # clear it before returning so the caller can continue with the
                # already-persisted workout or handle the original exception.
                db.rollback()
            log_and_capture_error(
                exc,
                self.logger,
                "Strava workout sample ingestion failed; continuing",
                extra={"activity_id": strava_activity_id, "sample_count": len(samples)},
            )
            return 0

    def _schedule_stream_retry(
        self,
        *,
        user_id: UUID,
        strava_activity_id: int | str,
        retry_attempt: int,
    ) -> bool:
        """Enqueue a delayed re-fetch of one activity's streams. Best-effort, never raises.

        ``retry_attempt`` is 1-based; the delay comes from
        ``settings.strava_stream_retry_delays_seconds[retry_attempt - 1]``. Returns
        False once the schedule is exhausted so the caller can log the give-up.
        """
        delays = settings.strava_stream_retry_delays_seconds
        if retry_attempt < 1 or retry_attempt > len(delays):
            log_structured(
                self.logger,
                "warning",
                "Strava streams still not ready after final retry; giving up",
                provider="strava",
                action="strava_streams_retry_exhausted",
                user_id=str(user_id),
                activity_id=strava_activity_id,
                retries=len(delays),
            )
            return False
        countdown = delays[retry_attempt - 1]
        try:
            celery_app.send_task(
                # Sent by name so this module never imports the Celery task package
                # (which imports the provider factory, which imports this module).
                CeleryTask.RETRY_STRAVA_WORKOUT_STREAMS,
                kwargs={
                    "user_id": str(user_id),
                    "strava_activity_id": str(strava_activity_id),
                    "retry_attempt": retry_attempt,
                },
                countdown=countdown,
                queue=CeleryQueue.WEBHOOK_SYNC,
            )
        except Exception as exc:
            log_and_capture_error(
                exc,
                self.logger,
                "Failed to schedule Strava stream retry",
                extra={"activity_id": strava_activity_id, "retry_attempt": retry_attempt},
            )
            return False
        log_structured(
            self.logger,
            "info",
            "Strava streams not ready; scheduled retry",
            provider="strava",
            action="strava_streams_not_ready",
            user_id=str(user_id),
            activity_id=strava_activity_id,
            retry_attempt=retry_attempt,
            countdown_seconds=countdown,
        )
        return True

    def _fetch_and_persist_streams(
        self,
        db: DbSession,
        *,
        strava_activity_id: int | str,
        user_id: UUID,
        start_dt: datetime,
        zone_offset: str | None,
        device_model: str | None,
        retry_attempt: int = 0,
        schedule_retry: bool = True,
    ) -> StreamIngestOutcome:
        """One fetch → readiness → build → persist pass for a single Strava activity.

        The single implementation behind both entry points: workout arrival
        (``_ingest_workout_streams``) and re-ingest of a stored workout
        (``ingest_streams_for_record``). Never raises: a fetch failure, a
        not-yet-processed upload and a failed insert each map to a status.
        """
        try:
            streams = self._fetch_stream_set(db, user_id, strava_activity_id)
        except Exception as exc:
            log_and_capture_error(
                exc,
                self.logger,
                "Failed to fetch Strava workout streams, skipping samples",
                extra={"activity_id": strava_activity_id},
            )
            return StreamIngestOutcome(status="fetch_failed", sample_count=0)
        if streams is None or not self._streams_are_ready(streams):
            if schedule_retry and self._schedule_stream_retry(
                user_id=user_id,
                strava_activity_id=strava_activity_id,
                retry_attempt=retry_attempt + 1,
            ):
                return StreamIngestOutcome(status="retry_scheduled", sample_count=0)
            return StreamIngestOutcome(status="not_ready", sample_count=0)
        samples = self._samples_from_streams(streams, user_id, start_dt, zone_offset, device_model)
        if not samples:
            return StreamIngestOutcome(status="no_metrics", sample_count=0)
        persisted = self._persist_samples(db, samples, strava_activity_id)
        if persisted == 0:
            return StreamIngestOutcome(status="persist_failed", sample_count=0)
        return StreamIngestOutcome(status="persisted", sample_count=persisted)

    def ingest_streams_for_record(
        self,
        db: DbSession,
        record: EventRecord,
        *,
        user_id: UUID,
        device_model: str | None,
        retry_attempt: int = 0,
        schedule_retry: bool = True,
        required_series: Sequence[SeriesType] | None = None,
        force: bool = False,
    ) -> StreamIngestOutcome:
        """Fetch + persist streams for a stored Strava workout.

        Shared by the delayed retry task and the live-sync back-fill. Idempotent: an
        existing sample set in the workout window short-circuits with
        ``already_present``. That check is scoped to the workout's own data source,
        so a second Strava connection's samples in the same window cannot mask a
        bare workout on the old connection. ``required_series`` narrows the check to
        specific series, so a back-fill can revisit a workout that has heart rate but
        not the route streams OW only started requesting later; the write itself
        upserts on ``(data_source, series, recorded_at)``, so re-ingesting never
        duplicates rows. ``force`` skips the short-circuit entirely, so a workout
        whose series are all present is re-fetched and its values overwritten --
        how a stored-precision repair reaches rows the presence check calls done.
        """
        existing = (
            0
            if force
            else timeseries_service.count_samples_for_source_window(
                db,
                user_id,
                "strava",
                record.start_datetime,
                record.end_datetime,
                required_series,
                record.data_source_id,
            )
        )
        if existing:
            return StreamIngestOutcome(status="already_present", sample_count=existing)
        return self._fetch_and_persist_streams(
            db,
            strava_activity_id=record.external_id or "",
            user_id=user_id,
            start_dt=record.start_datetime,
            zone_offset=record.zone_offset,
            device_model=device_model,
            retry_attempt=retry_attempt,
            schedule_retry=schedule_retry,
        )

    def ingest_streams_for_activity(
        self,
        db: DbSession,
        user_id: UUID,
        strava_activity_id: int | str,
        *,
        retry_attempt: int = 0,
        schedule_retry: bool = True,
    ) -> StreamIngestOutcome:
        """Look up the stored workout for a Strava activity id and ingest its streams.

        Entry point for the delayed retry task and operator tooling. A workout that
        was deleted meanwhile (activity ``delete`` webhook) yields ``record_missing``.
        """
        record = self.workout_repo.get_by_external_id(db, user_id, str(strava_activity_id), source="strava")
        if record is None:
            return StreamIngestOutcome(status="record_missing", sample_count=0)
        data_source = db.get(DataSource, record.data_source_id)
        return self.ingest_streams_for_record(
            db,
            record,
            user_id=user_id,
            device_model=data_source.device_model if data_source else None,
            retry_attempt=retry_attempt,
            schedule_retry=schedule_retry,
        )

    def backfill_missing_streams(self, db: DbSession, user_id: UUID, *, since: datetime) -> int:
        """Re-run stream ingest for recent Strava workouts whose window has no Strava samples.

        Called from the live pull sync; complements the arrival-time retry so a
        workout whose retries were all exhausted (or lost with a worker restart)
        still gets its streams. Never schedules further retries itself.
        """
        if not settings.ingest_workout_samples:
            return 0
        records = self.workout_repo.get_workouts_missing_source_samples(db, user_id, "strava", since)
        if not records:
            return 0
        repaired = 0
        for record in records:
            data_source = db.get(DataSource, record.data_source_id)
            outcome = self.ingest_streams_for_record(
                db,
                record,
                user_id=user_id,
                device_model=data_source.device_model if data_source else None,
                schedule_retry=False,
            )
            if outcome.status == "persisted":
                repaired += 1
        log_structured(
            self.logger,
            "info",
            "Back-filled Strava workout streams",
            provider="strava",
            action="strava_streams_backfilled",
            user_id=str(user_id),
            candidates=len(records),
            repaired=repaired,
        )
        return repaired

    def backfill_route_streams(
        self,
        db: DbSession,
        user_id: UUID,
        *,
        since: datetime,
        dry_run: bool = False,
        force: bool = False,
        sleep: Callable[[float], None] = time.sleep,
    ) -> StreamBackfillReport:
        """Re-ingest streams for stored Strava workouts missing the route series.

        Workouts stored before OW asked Strava for ``altitude``/``latlng`` have heart
        rate and speed but no elevation or GPS. This walks those workouts oldest
        first and re-runs stream ingest, which upserts, so already-present series are
        refreshed rather than duplicated. Throttled to Strava's read rate limit
        (``strava_backfill_requests_per_window`` per ``strava_backfill_window_seconds``)
        by spacing the ``/streams`` fetches evenly across the window.

        ``force`` widens the selection to **every** Strava workout since the cut-off
        and re-fetches it even when the route series already exist. That is the
        repair path for samples that were stored but stored wrongly -- coordinates
        ingested while ``value`` was NUMERIC(10, 3) are quantized to ~100 m, and the
        upsert on ``(data_source, series, recorded_at)`` overwrites them in place.
        It costs one Strava request per workout, so it stays opt-in.
        """
        required = list(BACKFILL_REQUIRED_SERIES)
        series_type_ids = [get_series_type_id(series_type) for series_type in required]
        records = (
            self.workout_repo.get_workouts_from_source(db, user_id, "strava", since)
            if force
            else self.workout_repo.get_workouts_missing_source_samples(
                db, user_id, "strava", since, series_type_ids=series_type_ids
            )
        )
        report = StreamBackfillReport(candidates=len(records))
        if dry_run or not records:
            log_structured(
                self.logger,
                "info",
                "Strava route-stream back-fill finished",
                provider="strava",
                action="strava_route_streams_backfilled",
                user_id=str(user_id),
                dry_run=dry_run,
                force=force,
                **asdict(report),
            )
            return report

        min_interval = self._backfill_min_interval_seconds()
        for index, record in enumerate(records):
            if index:
                sleep(min_interval)
            data_source = db.get(DataSource, record.data_source_id)
            outcome = self.ingest_streams_for_record(
                db,
                record,
                user_id=user_id,
                device_model=data_source.device_model if data_source else None,
                schedule_retry=False,
                required_series=required,
                force=force,
            )
            report = report.with_outcome(outcome)

        log_structured(
            self.logger,
            "info",
            "Strava route-stream back-fill finished",
            provider="strava",
            action="strava_route_streams_backfilled",
            user_id=str(user_id),
            dry_run=dry_run,
            force=force,
            **asdict(report),
        )
        return report

    @staticmethod
    def _backfill_min_interval_seconds() -> float:
        """Seconds to wait between ``/streams`` fetches to stay inside Strava's read limit."""
        per_window = max(settings.strava_backfill_requests_per_window, 1)
        return max(settings.strava_backfill_window_seconds, 0) / per_window

    def _ingest_workout_streams(
        self,
        db: DbSession,
        activity: StravaActivityJSON,
        user_id: UUID,
        record: EventRecordCreate,
    ) -> int:
        """Fetch + persist per-sample streams on workout arrival, flag-gated and failure-isolated.

        When Strava has not finished processing the upload (no ``time`` stream yet)
        a delayed retry is scheduled instead of silently storing nothing.
        """
        if not settings.ingest_workout_samples:
            return 0
        outcome = self._fetch_and_persist_streams(
            db,
            strava_activity_id=activity.id,
            user_id=user_id,
            start_dt=record.start_datetime,
            zone_offset=record.zone_offset,
            device_model=activity.device_name or None,
        )
        return outcome.sample_count

    def load_data(
        self,
        db: DbSession,
        user_id: UUID,
        **kwargs: Any,
    ) -> int:
        """Load data from Strava API (historical backfill).

        Fetches all activities in a date range using page-based pagination.
        """
        # Get start/end dates from kwargs
        start = kwargs.get("start") or kwargs.get("start_date")
        end = kwargs.get("end") or kwargs.get("end_date")

        # Default to last 30 days if no dates provided
        if not start:
            start_dt = datetime.now(timezone.utc) - timedelta(days=30)
        elif isinstance(start, datetime):
            start_dt = start
        elif isinstance(start, str):
            start_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
        else:
            start_dt = datetime.now(timezone.utc) - timedelta(days=30)

        if not end:
            end_dt = datetime.now(timezone.utc)
        elif isinstance(end, datetime):
            end_dt = end
        elif isinstance(end, str):
            end_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
        else:
            end_dt = datetime.now(timezone.utc)

        # Fetch all activities
        raw_activities = self.get_workouts(db, user_id, start_dt, end_dt)

        # Parse and save
        parsed_activities = []
        for raw in raw_activities:
            try:
                activity = StravaActivityJSON(**raw) if isinstance(raw, dict) else raw
                parsed_activities.append(activity)
            except Exception as e:
                log_structured(
                    self.logger,
                    "warning",
                    "Failed to parse Strava activity",
                    provider="strava",
                    action="strava_parse_error",
                    user_id=str(user_id),
                    error=str(e),
                )

        count = 0
        user_connection_id = self._active_connection_id(db, user_id)
        for activity in parsed_activities:
            record, detail = self._normalize_workout(activity, user_id, user_connection_id)
            created_record = event_record_service.create(db, record)
            detail_for_record = detail.model_copy(update={"record_id": created_record.id})
            event_record_service.create_detail(db, detail_for_record)
            count += 1
            self._ingest_workout_streams(db, activity, user_id, record)

        return count

    def process_push_activity(
        self,
        db: DbSession,
        activity: StravaActivityJSON,
        user_id: UUID,
    ) -> list[UUID]:
        """Process a single activity from webhook and save to database.

        Args:
            db: Database session
            activity: Parsed Strava activity data
            user_id: Internal user ID (already mapped from Strava athlete ID)

        Returns:
            List of created event record IDs
        """
        created_ids: list[UUID] = []

        record, detail = self._normalize_workout(activity, user_id, self._active_connection_id(db, user_id))
        created_record = event_record_service.create(db, record)
        detail_for_record = detail.model_copy(update={"record_id": created_record.id})
        event_record_service.create_detail(db, detail_for_record)
        created_ids.append(created_record.id)
        self._ingest_workout_streams(db, activity, user_id, record)

        return created_ids
