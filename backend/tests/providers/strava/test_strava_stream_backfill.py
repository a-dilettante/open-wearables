"""Operator back-fill of Strava route streams for already-stored workouts.

Workouts ingested before OW asked Strava for ``altitude``/``latlng`` have heart
rate and speed but no route series. ``backfill_route_streams`` finds exactly
those, re-ingests them, throttles to Strava's read limit, and reports counts.
"""

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest
from sqlalchemy.orm import Session

from app.models import DataPointSeries, DataSource, EventRecord
from app.repositories.event_record_repository import EventRecordRepository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import ProviderName, SeriesType, get_series_type_id
from app.services.providers.strava.oauth import StravaOAuth
from app.services.providers.strava.workouts import StravaWorkouts
from tests.factories import DataSourceFactory, EventRecordFactory, UserFactory

_DEVICE_MODEL = "fenix 8"

# Pre-OW-1 ingest: only the four original scalar streams.
_LEGACY_STREAMS: dict[str, Any] = {
    "time": {"data": [0, 1, 2]},
    "heartrate": {"data": [120, 121, 122]},
}
# Post-OW-1 ingest: the route series are there too.
_ROUTE_STREAMS: dict[str, Any] = {
    "time": {"data": [0, 1, 2]},
    "heartrate": {"data": [120, 121, 122]},
    "altitude": {"data": [10.0, 10.5, 11.0]},
    "latlng": {"data": [[51.5, -0.12], [51.5001, -0.1201], [51.5002, -0.1202]]},
}
_NOT_READY_STREAMS: dict[str, Any] = {}


@pytest.fixture
def strava_workouts() -> StravaWorkouts:
    connection_repo = UserConnectionRepository()
    oauth = StravaOAuth(
        user_repo=MagicMock(),
        connection_repo=connection_repo,
        provider_name="strava",
        api_base_url="https://www.strava.com",
    )
    return StravaWorkouts(
        workout_repo=EventRecordRepository(EventRecord),
        connection_repo=connection_repo,
        provider_name="strava",
        api_base_url="https://www.strava.com",
        oauth=oauth,
    )


def _settings_on() -> Any:
    return patch(
        "app.services.providers.strava.workouts.settings",
        ingest_workout_samples=True,
        strava_stream_retry_delays_seconds=(60, 300, 1800),
        strava_backfill_requests_per_window=100,
        strava_backfill_window_seconds=900,
    )


def _count(db: Session, user_id: UUID, series_type: SeriesType) -> int:
    return (
        db.query(DataPointSeries)
        .join(DataSource, DataPointSeries.data_source_id == DataSource.id)
        .filter(
            DataSource.user_id == user_id,
            DataPointSeries.series_type_definition_id == get_series_type_id(series_type),
        )
        .count()
    )


def _count_for_source(db: Session, data_source_id: UUID, series_type: SeriesType) -> int:
    return (
        db.query(DataPointSeries)
        .filter(
            DataPointSeries.data_source_id == data_source_id,
            DataPointSeries.series_type_definition_id == get_series_type_id(series_type),
        )
        .count()
    )


class TestBackfillCandidateSelection:
    """Only workouts missing the route series are fetched."""

    def test_legacy_workout_is_repaired_and_complete_one_is_skipped(
        self, strava_workouts: StravaWorkouts, db: Session
    ) -> None:
        # Arrange — "legacy" has heart rate only, "modern" already has the route series.
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        EventRecordFactory(data_source=source, external_id="legacy", start_datetime=now - timedelta(days=3))
        EventRecordFactory(data_source=source, external_id="modern", start_datetime=now - timedelta(days=1))
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_LEGACY_STREAMS):
            assert strava_workouts.ingest_streams_for_activity(db, user.id, "legacy").status == "persisted"
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS):
            assert strava_workouts.ingest_streams_for_activity(db, user.id, "modern").status == "persisted"

        # Act
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS) as mock_api,
        ):
            report = strava_workouts.backfill_route_streams(
                db, user.id, since=now - timedelta(days=30), sleep=lambda _: None
            )

        # Assert — only the legacy workout was a candidate, and it now has elevation + GPS.
        assert report.candidates == 1
        assert report.fetched == 1
        assert report.samples_written == 12  # heart rate + elevation + latitude + longitude, 3 each
        assert mock_api.call_count == 1
        assert "/activities/legacy/streams" in mock_api.call_args.args[2]
        assert _count(db, user.id, SeriesType.elevation) == 6  # 3 back-filled + 3 already on "modern"
        assert _count(db, user.id, SeriesType.latitude) == 6

    def test_reingest_does_not_duplicate_existing_heart_rate(
        self, strava_workouts: StravaWorkouts, db: Session
    ) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        EventRecordFactory(data_source=source, external_id="legacy", start_datetime=now - timedelta(days=2))
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_LEGACY_STREAMS):
            strava_workouts.ingest_streams_for_activity(db, user.id, "legacy")
        assert _count(db, user.id, SeriesType.heart_rate) == 3

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS):
            strava_workouts.backfill_route_streams(db, user.id, since=now - timedelta(days=30), sleep=lambda _: None)

        # Assert — heart rate upserted in place, not duplicated.
        assert _count(db, user.id, SeriesType.heart_rate) == 3

    def test_force_refetches_a_workout_that_already_has_every_series(
        self, strava_workouts: StravaWorkouts, db: Session
    ) -> None:
        """``force`` is the repair path for samples that exist but were stored wrongly.

        The default selection asks "which workouts are missing the route series",
        which by construction never returns a complete one. A re-ingest after the
        value column was widened has to reach exactly those.
        """
        # Arrange - "modern" already carries heart rate, elevation and GPS.
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        EventRecordFactory(data_source=source, external_id="modern", start_datetime=now - timedelta(days=1))
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS):
            assert strava_workouts.ingest_streams_for_activity(db, user.id, "modern").status == "persisted"
        with _settings_on(), patch.object(strava_workouts, "_make_api_request") as unforced_api:
            assert (
                strava_workouts.backfill_route_streams(
                    db, user.id, since=now - timedelta(days=30), sleep=lambda _: None
                ).candidates
                == 0
            )
        unforced_api.assert_not_called()

        # Act
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS) as mock_api,
        ):
            report = strava_workouts.backfill_route_streams(
                db, user.id, since=now - timedelta(days=30), force=True, sleep=lambda _: None
            )

        # Assert - fetched again, upserted in place rather than duplicated.
        assert report.candidates == 1
        assert report.fetched == 1
        assert report.skipped_already_present == 0
        assert report.samples_written == 12  # heart rate + elevation + latitude + longitude, 3 each
        assert mock_api.call_count == 1
        assert "/activities/modern/streams" in mock_api.call_args.args[2]
        assert _count(db, user.id, SeriesType.latitude) == 3

    def test_force_dry_run_still_makes_no_provider_call(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        EventRecordFactory(data_source=source, external_id="modern", start_datetime=now - timedelta(days=1))
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS):
            strava_workouts.ingest_streams_for_activity(db, user.id, "modern")

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request") as mock_api:
            report = strava_workouts.backfill_route_streams(
                db, user.id, since=now - timedelta(days=30), dry_run=True, force=True, sleep=lambda _: None
            )

        # Assert - the wider selection is counted, nothing is fetched.
        assert report.candidates == 1
        assert report.fetched == 0
        mock_api.assert_not_called()

    def test_second_run_is_a_no_op(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model=_DEVICE_MODEL)
        now = datetime.now(timezone.utc).replace(microsecond=0)
        EventRecordFactory(data_source=source, external_id="legacy", start_datetime=now - timedelta(days=2))
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS):
            strava_workouts.backfill_route_streams(db, user.id, since=now - timedelta(days=30), sleep=lambda _: None)

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request") as mock_api:
            second = strava_workouts.backfill_route_streams(
                db, user.id, since=now - timedelta(days=30), sleep=lambda _: None
            )

        # Assert
        assert second.candidates == 0
        mock_api.assert_not_called()

    def test_a_second_connection_samples_do_not_mask_a_bare_workout(
        self, strava_workouts: StravaWorkouts, db: Session
    ) -> None:
        """A reconnected Strava account mints a new DataSource; its streams are not the old one's.

        Both data sources carry ``source="strava"`` for the same user, so a
        user+source-scoped sample lookup would find the new connection's series
        inside the old workout's window and declare it complete. The
        ``already_present`` short-circuit is scoped to the workout's own data
        source, so the bare workout is actually fetched and ingested.
        """
        # Arrange - one workout per connection, sharing a window.
        user = UserFactory()
        now = datetime.now(timezone.utc).replace(microsecond=0)
        start = now - timedelta(days=2)
        old_source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model="fenix 6")
        new_source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava", device_model="fenix 8")
        EventRecordFactory(data_source=old_source, external_id="orphaned", start_datetime=start)
        EventRecordFactory(data_source=new_source, external_id="reconnected", start_datetime=start)

        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS):
            assert strava_workouts.ingest_streams_for_activity(db, user.id, "reconnected").status == "persisted"

        # Act
        candidates = EventRecordRepository(EventRecord).get_workouts_missing_source_samples(
            db,
            user.id,
            "strava",
            since=now - timedelta(days=30),
            series_type_ids=[get_series_type_id(series) for series in (SeriesType.elevation, SeriesType.latitude)],
        )
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS) as mock_api,
        ):
            report = strava_workouts.backfill_route_streams(
                db, user.id, since=now - timedelta(days=30), sleep=lambda _: None
            )

        # Assert - the bare workout on the old connection is fetched and ingested,
        # not skipped as already present because of the new connection's samples.
        assert [record.external_id for record in candidates] == ["orphaned"]
        assert report.candidates == 1
        assert report.fetched == 1
        assert report.skipped_already_present == 0
        assert report.samples_written == 12  # heart rate + elevation + latitude + longitude, 3 each
        assert mock_api.call_count == 1
        assert "/activities/orphaned/streams" in mock_api.call_args.args[2]
        assert _count_for_source(db, old_source.id, SeriesType.elevation) == 3
        assert _count_for_source(db, old_source.id, SeriesType.latitude) == 3

    def test_workouts_older_than_since_are_ignored(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava")
        now = datetime.now(timezone.utc)
        EventRecordFactory(data_source=source, external_id="ancient", start_datetime=now - timedelta(days=90))

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request") as mock_api:
            report = strava_workouts.backfill_route_streams(
                db, user.id, since=now - timedelta(days=30), sleep=lambda _: None
            )

        # Assert
        assert report.candidates == 0
        mock_api.assert_not_called()


class TestBackfillReporting:
    """The report distinguishes written, not-ready and skipped workouts."""

    def test_not_ready_workout_is_reported_not_failed(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange — Strava is still processing this upload.
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava")
        now = datetime.now(timezone.utc)
        EventRecordFactory(data_source=source, external_id="pending", start_datetime=now - timedelta(hours=2))

        # Act
        with (
            _settings_on(),
            patch.object(strava_workouts, "_make_api_request", return_value=_NOT_READY_STREAMS),
            patch("app.services.providers.strava.workouts.celery_app") as mock_celery,
        ):
            report = strava_workouts.backfill_route_streams(
                db, user.id, since=now - timedelta(days=30), sleep=lambda _: None
            )

        # Assert — counted as not-ready, no retry ladder started, no samples.
        assert (report.candidates, report.fetched, report.skipped_not_ready) == (1, 1, 1)
        assert report.samples_written == 0
        mock_celery.send_task.assert_not_called()

    def test_dry_run_counts_without_touching_strava(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava")
        now = datetime.now(timezone.utc)
        EventRecordFactory(data_source=source, external_id="a", start_datetime=now - timedelta(days=1))
        EventRecordFactory(data_source=source, external_id="b", start_datetime=now - timedelta(days=2))

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request") as mock_api:
            report = strava_workouts.backfill_route_streams(db, user.id, since=now - timedelta(days=30), dry_run=True)

        # Assert
        assert report.candidates == 2
        assert (report.fetched, report.samples_written) == (0, 0)
        mock_api.assert_not_called()


class TestBackfillThrottle:
    """Fetches are spaced out so the pass cannot exhaust Strava's read limit."""

    def test_sleeps_between_fetches_at_the_configured_rate(self, strava_workouts: StravaWorkouts, db: Session) -> None:
        # Arrange — 100 requests per 900 s ⇒ 9 s between fetches, none before the first.
        user = UserFactory()
        source = DataSourceFactory(user=user, provider=ProviderName.STRAVA, source="strava")
        now = datetime.now(timezone.utc)
        for offset, external_id in enumerate(("a", "b", "c")):
            EventRecordFactory(
                data_source=source,
                external_id=external_id,
                start_datetime=now - timedelta(days=1, hours=offset),
            )
        slept: list[float] = []

        # Act
        with _settings_on(), patch.object(strava_workouts, "_make_api_request", return_value=_ROUTE_STREAMS):
            strava_workouts.backfill_route_streams(db, user.id, since=now - timedelta(days=30), sleep=slept.append)

        # Assert
        assert slept == [9.0, 9.0]
