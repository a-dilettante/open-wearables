"""The staged-upload TTL sweep, and what it deliberately refuses to touch.

The sweep is the only reader of ``workout_detail_upload.expires_at`` and the
only thing that deletes staged chunks outside the success path. Two properties
matter more than the mechanics:

* a published upload's row survives, because a replaying device reads it as its
  idempotency receipt; and
* every other expired staging row loses its chunks, because those chunks are a
  second copy of precise location and physiological points.

Uploads are built directly rather than through the wire API: this is about a
row's TTL, and going through five HTTP calls to reach a timestamp would only
obscure that.
"""

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import pytest
from sqlalchemy.orm import Session

from app.integrations.celery.core import create_celery
from app.integrations.celery.tasks.workout_detail_sweep_task import sweep_expired_workout_detail_uploads
from app.models import DataSource, User, WorkoutDetailStagedChunk, WorkoutDetailUpload
from app.repositories.data_source_repository import DataSourceRepository
from app.schemas.enums import ProviderName
from app.services.workout_owned_detail import workout_owned_detail_service
from tests.factories import UserFactory

NOW = datetime(2026, 8, 17, 12, 0, tzinfo=timezone.utc)
LONG_EXPIRED = NOW - timedelta(days=3)
STILL_FRESH = NOW + timedelta(days=4)

CHUNK_PAYLOAD = b"synthetic-compressed-chunk"


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


@pytest.fixture
def apple_source(db: Session, user: User) -> DataSource:
    source = DataSourceRepository().ensure_data_source(
        db,
        user_id=user.id,
        provider=ProviderName.APPLE,
        device_model="Watch7,1",
        source="Synthetic Watch",
        original_source_name="Synthetic Watch",
    )
    db.commit()
    return source


def _upload(
    db: Session,
    source: DataSource,
    upload_id: str,
    state: str,
    expires_at: datetime,
    failure_reason: str | None = None,
    chunks: int = 1,
) -> WorkoutDetailUpload:
    upload = WorkoutDetailUpload(
        id=uuid4(),
        upload_id=upload_id,
        data_source_id=source.id,
        identity_envelope={},
        expected_families={},
        schema_version=1,
        state=state,
        failure_reason=failure_reason,
        published_generation_id=None,
        updated_at=expires_at - timedelta(days=7),
        expires_at=expires_at,
    )
    db.add(upload)
    db.flush()

    for index in range(chunks):
        db.add(
            WorkoutDetailStagedChunk(
                id=uuid4(),
                upload_pk=upload.id,
                family="heart_rate",
                metric="heart_rate",
                part_index=0,
                chunk_index=index,
                checksum=f"{index:064x}",
                payload=CHUNK_PAYLOAD,
                uncompressed_bytes=64,
                received_at=expires_at - timedelta(days=7),
            )
        )
    db.commit()
    return upload


def _state(db: Session, upload_pk: UUID) -> str:
    db.expire_all()
    row = db.get(WorkoutDetailUpload, upload_pk)
    assert row is not None
    return row.state


def _chunk_count(db: Session, upload_pk: UUID) -> int:
    return db.query(WorkoutDetailStagedChunk).filter_by(upload_pk=upload_pk).count()


class TestSweep:
    def test_expired_staging_row_loses_its_chunks_and_its_state(self, db: Session, apple_source: DataSource) -> None:
        upload = _upload(db, apple_source, "sweep-staging-001", "staging", LONG_EXPIRED, chunks=3)

        summary = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        assert summary.uploads_expired == 1
        assert summary.chunks_deleted == 3
        assert summary.compressed_bytes_deleted == 3 * len(CHUNK_PAYLOAD)
        assert summary.batch_full is False
        assert _state(db, upload.id) == "expired"
        assert _chunk_count(db, upload.id) == 0

    def test_upload_inside_its_ttl_is_untouched(self, db: Session, apple_source: DataSource) -> None:
        upload = _upload(db, apple_source, "sweep-fresh-0001", "staging", STILL_FRESH, chunks=2)

        summary = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        assert summary.uploads_expired == 0
        assert summary.chunks_deleted == 0
        assert _state(db, upload.id) == "staging"
        assert _chunk_count(db, upload.id) == 2

    def test_published_upload_keeps_its_receipt_forever(self, db: Session, apple_source: DataSource) -> None:
        """The row is what a replaying device reads; expiring it would break
        idempotency long after the chunks are already gone."""
        upload = _upload(db, apple_source, "sweep-published-1", "published", LONG_EXPIRED, chunks=0)

        summary = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        assert summary.uploads_expired == 0
        assert _state(db, upload.id) == "published"

    def test_noop_upload_keeps_its_receipt_forever(self, db: Session, apple_source: DataSource) -> None:
        upload = _upload(db, apple_source, "sweep-noop-00001", "noop", LONG_EXPIRED, chunks=0)

        workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        assert _state(db, upload.id) == "noop"

    def test_failed_upload_does_not_keep_its_chunks_past_the_ttl(self, db: Session, apple_source: DataSource) -> None:
        """A validation failure is terminal to the device, not to the payloads.

        Nothing purges a failed upload's staged chunks on the request path, so
        without this they would outlive the TTL indefinitely.
        """
        upload = _upload(
            db,
            apple_source,
            "sweep-failed-0001",
            "failed",
            LONG_EXPIRED,
            failure_reason="value_out_of_range",
            chunks=2,
        )

        summary = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        assert summary.uploads_expired == 1
        assert summary.chunks_deleted == 2
        assert _state(db, upload.id) == "expired"
        assert _chunk_count(db, upload.id) == 0

    def test_expiring_preserves_the_failure_reason(self, db: Session, apple_source: DataSource) -> None:
        """Once the chunks are gone, why it stopped is the only trail left."""
        upload = _upload(
            db,
            apple_source,
            "sweep-reason-0001",
            "failed",
            LONG_EXPIRED,
            failure_reason="missing_chunks",
            chunks=1,
        )

        workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        db.expire_all()
        row = db.get(WorkoutDetailUpload, upload.id)
        assert row is not None
        assert row.state == "expired"
        assert row.failure_reason == "missing_chunks"

    def test_sweeping_twice_changes_nothing_the_second_time(self, db: Session, apple_source: DataSource) -> None:
        _upload(db, apple_source, "sweep-idem-00001", "staging", LONG_EXPIRED, chunks=2)

        first = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)
        second = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        assert (first.uploads_expired, first.chunks_deleted) == (1, 2)
        assert (second.uploads_expired, second.chunks_deleted) == (0, 0)

    def test_batch_limit_bounds_one_run_and_reports_the_backlog(self, db: Session, apple_source: DataSource) -> None:
        for index in range(3):
            _upload(db, apple_source, f"sweep-batch-{index:05d}", "staging", LONG_EXPIRED, chunks=1)

        first = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW, limit=2)
        assert first.uploads_expired == 2
        assert first.batch_full is True, "a full batch must announce that more remain"

        second = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW, limit=2)
        assert second.uploads_expired == 1
        assert second.batch_full is False

    def test_oldest_expiry_is_swept_first(self, db: Session, apple_source: DataSource) -> None:
        """A bounded batch must drain the longest-retained payloads first."""
        newer = _upload(db, apple_source, "sweep-order-newer", "staging", NOW - timedelta(hours=1))
        older = _upload(db, apple_source, "sweep-order-older", "staging", NOW - timedelta(days=30))

        workout_owned_detail_service.sweep_expired_uploads(db, now=NOW, limit=1)

        assert _state(db, older.id) == "expired"
        assert _state(db, newer.id) == "staging"

    def test_another_data_source_is_swept_too(self, db: Session, user: User, apple_source: DataSource) -> None:
        """The sweep is a retention job, not an owner-scoped read: it runs
        across every data source rather than one caller's."""
        other = DataSourceRepository().ensure_data_source(
            db,
            user_id=user.id,
            provider=ProviderName.APPLE,
            device_model="Watch6,1",
            source="Other Watch",
            original_source_name="Other Watch",
        )
        db.commit()
        first = _upload(db, apple_source, "sweep-source-aaa1", "staging", LONG_EXPIRED)
        second = _upload(db, other, "sweep-source-bbb1", "staging", LONG_EXPIRED)

        summary = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        assert summary.uploads_expired == 2
        assert _state(db, first.id) == "expired"
        assert _state(db, second.id) == "expired"


class TestLogging:
    def test_the_sweep_logs_counts_and_nothing_identifying(
        self, db: Session, apple_source: DataSource, capsys: pytest.CaptureFixture[str]
    ) -> None:
        upload = _upload(db, apple_source, "sweep-logging-001", "staging", LONG_EXPIRED, chunks=2)
        capsys.readouterr()

        workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        line = next(entry for entry in capsys.readouterr().out.splitlines() if "Workout detail staging swept" in entry)
        assert '"uploads_expired": 1' in line
        assert '"chunks_expired": 2' in line
        assert f'"compressed_bytes_expired": {2 * len(CHUNK_PAYLOAD)}' in line

        for leaked in (str(upload.id), upload.upload_id, str(apple_source.id), str(apple_source.user_id)):
            assert leaked not in line, "the sweep log must carry counts only"

    def test_a_sweep_with_nothing_to_do_stays_silent(
        self, db: Session, apple_source: DataSource, capsys: pytest.CaptureFixture[str]
    ) -> None:
        _upload(db, apple_source, "sweep-quiet-00001", "staging", STILL_FRESH)
        capsys.readouterr()

        summary = workout_owned_detail_service.sweep_expired_uploads(db, now=NOW)

        assert summary.uploads_expired == 0
        assert "Workout detail staging swept" not in capsys.readouterr().out


class TestCeleryTask:
    def test_the_task_returns_the_sweep_summary(
        self, db: Session, apple_source: DataSource, mock_celery_app: MagicMock
    ) -> None:
        upload = _upload(db, apple_source, "sweep-task-00001", "staging", LONG_EXPIRED, chunks=2)

        with patch("app.integrations.celery.tasks.workout_detail_sweep_task.SessionLocal") as session_local:
            session_local.return_value.__enter__ = MagicMock(return_value=db)
            session_local.return_value.__exit__ = MagicMock(return_value=None)

            result = sweep_expired_workout_detail_uploads()

        assert result == {
            "uploads_expired": 1,
            "chunks_deleted": 2,
            "compressed_bytes_deleted": 2 * len(CHUNK_PAYLOAD),
            "batch_full": False,
        }
        assert _state(db, upload.id) == "expired"

    def test_a_failure_propagates_so_celery_retries(self, db: Session, mock_celery_app: MagicMock) -> None:
        with (
            patch("app.integrations.celery.tasks.workout_detail_sweep_task.SessionLocal") as session_local,
            patch.object(
                workout_owned_detail_service,
                "sweep_expired_uploads",
                side_effect=RuntimeError("database unavailable"),
            ),
        ):
            session_local.return_value.__enter__ = MagicMock(return_value=db)
            session_local.return_value.__exit__ = MagicMock(return_value=None)

            with pytest.raises(RuntimeError):
                sweep_expired_workout_detail_uploads()


class TestBeatSchedule:
    def test_the_sweep_is_registered_hourly(self) -> None:
        schedule: dict[str, Any] = create_celery().conf.beat_schedule
        entry = schedule["sweep-expired-workout-detail-uploads"]

        assert (
            entry["task"]
            == "app.integrations.celery.tasks.workout_detail_sweep_task.sweep_expired_workout_detail_uploads"
        )
        crontab = entry["schedule"]
        # One fixed minute, every hour of every day: hour/day/month/weekday are
        # all wildcards, so the only constrained field is the minute.
        assert len(crontab.hour) == 24
        assert len(crontab.minute) == 1
