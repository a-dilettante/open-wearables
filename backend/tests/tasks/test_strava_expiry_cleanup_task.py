"""Task wiring and the shared service policy, using mocks without a worker."""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pytest

from app.integrations.celery.core import create_celery
from app.integrations.celery.tasks import strava_expiry_task
from app.repositories.strava_expiry_repository import StravaExpiryCleanupCounts
from app.services.strava_expiry_service import StravaExpiryService


def _summary() -> StravaExpiryCleanupCounts:
    return StravaExpiryCleanupCounts(
        detail_payloads_cleared=1,
        streams_payloads_cleared=2,
        stream_manifests_deleted=3,
        route_manifests_deleted=4,
        workout_details_deleted=5,
        event_scalars_cleared=5,
        event_aggregates_deleted=9,
        processed_rows=25,
        cap_reached=True,
        backlog_remaining=True,
    )


def test_task_uses_one_session_and_the_maintained_cleanup_entrypoint() -> None:
    summary = _summary()
    db = MagicMock()
    with (
        patch.object(strava_expiry_task, "SessionLocal") as session_local,
        patch.object(strava_expiry_task.strava_expiry_service, "run_cleanup", return_value=summary) as cleanup,
    ):
        session_local.return_value.__enter__.return_value = db

        result = strava_expiry_task.cleanup_expired_strava_material.run()

        assert result == summary
        session_local.assert_called_once_with()
        cleanup.assert_called_once_with(db)
        session_local.return_value.__exit__.assert_called_once()


def test_task_propagates_failure_and_closes_the_session() -> None:
    failure = RuntimeError("synthetic cleanup failure")
    with (
        patch.object(strava_expiry_task, "SessionLocal") as session_local,
        patch.object(strava_expiry_task.strava_expiry_service, "run_cleanup", side_effect=failure),
    ):
        with pytest.raises(RuntimeError, match="synthetic cleanup failure"):
            strava_expiry_task.cleanup_expired_strava_material.run()

        session_local.return_value.__exit__.assert_called_once()


def test_service_cleanup_runs_the_repository_pass_with_the_given_clock() -> None:
    service = StravaExpiryService(MagicMock())
    now = datetime(2026, 10, 13, 12, tzinfo=timezone.utc)
    db = MagicMock()
    summary = _summary()
    service.repository = MagicMock()
    service.repository.cleanup_expired_strava_material.return_value = summary

    result = service.run_cleanup(db, now=now)

    assert result == summary
    service.repository.cleanup_expired_strava_material.assert_called_once_with(db, now)


def test_service_cleanup_defaults_to_an_aware_utc_clock() -> None:
    service = StravaExpiryService(MagicMock())
    service.repository = MagicMock()
    service.repository.cleanup_expired_strava_material.return_value = _summary()

    service.run_cleanup(MagicMock())

    clock = service.repository.cleanup_expired_strava_material.call_args.args[1]
    assert clock.tzinfo == timezone.utc


def test_beat_prepares_the_shared_cleanup_every_sixty_seconds() -> None:
    entry = create_celery().conf.beat_schedule["strava-expiry-cleanup"]

    assert entry["task"] == "app.integrations.celery.tasks.strava_expiry_task.cleanup_expired_strava_material"
    assert entry["schedule"] == 60.0
    assert entry.get("args", ()) == ()
    assert entry.get("kwargs", {}) == {}
