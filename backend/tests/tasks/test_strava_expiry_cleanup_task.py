"""Task wiring and the shared service policy, using mocks without a worker."""

from datetime import datetime, timezone
from logging import getLogger
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from app.integrations.celery.core import create_celery
from app.integrations.celery.tasks import archival_task
from app.services.archival_service import ArchivalService


def _summary() -> dict:
    return {
        "detail_payloads_cleared": 1,
        "streams_payloads_cleared": 2,
        "stream_manifests_deleted": 3,
        "route_manifests_deleted": 4,
        "legacy_workout_details_deleted": 5,
        "legacy_event_scalars_cleared": 5,
        "legacy_samples_deleted": 6,
        "legacy_archive_rows_deleted": 7,
        "processed_rows": 33,
        "cap_reached": True,
        "backlog_remaining": True,
    }


def test_task_uses_one_session_and_the_maintained_cleanup_entrypoint() -> None:
    summary = _summary()
    db = MagicMock()
    with (
        patch.object(archival_task, "SessionLocal") as session_local,
        patch.object(archival_task.archival_service, "run_strava_expiry_cleanup", return_value=summary) as cleanup,
    ):
        session_local.return_value.__enter__.return_value = db

        result = archival_task.cleanup_expired_strava_material.run()

        assert result == summary
        session_local.assert_called_once_with()
        cleanup.assert_called_once_with(db)
        session_local.return_value.__exit__.assert_called_once()


def test_task_propagates_failure_and_closes_the_session() -> None:
    failure = RuntimeError("synthetic cleanup failure")
    with (
        patch.object(archival_task, "SessionLocal") as session_local,
        patch.object(archival_task.archival_service, "run_strava_expiry_cleanup", side_effect=failure),
    ):
        with pytest.raises(RuntimeError, match="synthetic cleanup failure"):
            archival_task.cleanup_expired_strava_material.run()

        session_local.return_value.__exit__.assert_called_once()


def test_service_cleanup_is_independent_of_admin_archive_settings() -> None:
    service = ArchivalService(getLogger(__name__))
    now = datetime(2026, 10, 13, 12, tzinfo=timezone.utc)
    db = MagicMock()
    summary = _summary()
    service.settings_repo = MagicMock()
    service.archive_repo = MagicMock()
    service.archive_repo.cleanup_expired_strava_material.return_value = summary

    result = service.run_strava_expiry_cleanup(db, now=now)

    assert result == summary
    service.archive_repo.cleanup_expired_strava_material.assert_called_once_with(db, now)
    service.settings_repo.get.assert_not_called()


def test_daily_job_reuses_the_same_cleanup_even_when_archival_is_disabled() -> None:
    service = ArchivalService(getLogger(__name__))
    db = MagicMock()
    summary = _summary()
    service.settings_repo = MagicMock()
    service.settings_repo.get.return_value = SimpleNamespace(archive_after_days=None, delete_after_days=None)
    service.archive_repo = MagicMock()
    with patch.object(service, "run_strava_expiry_cleanup", return_value=summary) as cleanup:
        result = service.run_daily_archival(db)

        cleanup.assert_called_once()
        assert cleanup.call_args.args == (db,)
        assert cleanup.call_args.kwargs["now"].tzinfo == timezone.utc
        assert result["strava_expiry_cleanup"] == summary
        service.archive_repo.cleanup_expired_strava_material.assert_not_called()
        service.archive_repo.archive_data_before.assert_not_called()
        service.archive_repo.delete_live_before.assert_not_called()


def test_beat_prepares_the_shared_cleanup_every_sixty_seconds() -> None:
    entry = create_celery().conf.beat_schedule["strava-expiry-cleanup"]

    assert entry["task"] == "app.integrations.celery.tasks.archival_task.cleanup_expired_strava_material"
    assert entry["schedule"] == 60.0
    assert entry.get("args", ()) == ()
    assert entry.get("kwargs", {}) == {}
