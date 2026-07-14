"""Tests for the SDK upload Celery task."""

from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import pytest
from celery.exceptions import Retry
from sqlalchemy.orm import Session

from app.integrations.celery.tasks.process_sdk_upload_task import (
    SDK_UPLOAD_MAX_RETRIES,
    SDKUploadPermanentError,
    SDKUploadTransientError,
    _retry_countdown,
    _retry_or_fail,
    process_sdk_upload,
)
from tests.factories import UserFactory


class TestProcessSDKUploadTask:
    """Test suite for process_sdk_upload task."""

    @pytest.mark.parametrize(
        ("retries", "expected"),
        [(0, 2), (1, 4), (2, 8), (10, 60)],
    )
    def test_retry_countdown_is_exponential_and_bounded(self, retries: int, expected: int) -> None:
        assert _retry_countdown(retries) == expected

    def test_task_uses_late_ack_and_rejects_on_worker_loss(self) -> None:
        assert process_sdk_upload.acks_late is True
        assert process_sdk_upload.reject_on_worker_lost is True
        assert process_sdk_upload.max_retries == SDK_UPLOAD_MAX_RETRIES

    @patch("app.integrations.celery.tasks.process_sdk_upload_task.SessionLocal")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.UserRepository")
    def test_nonexistent_user_is_permanent_and_not_retried(
        self,
        mock_user_repo_class: MagicMock,
        mock_session_local: MagicMock,
    ) -> None:
        user_id = str(uuid4())
        mock_db = MagicMock()
        mock_session_local.return_value.__enter__.return_value = mock_db
        mock_user_repo_class.return_value.get.return_value = None

        with (
            patch.object(process_sdk_upload, "retry") as mock_retry,
            pytest.raises(SDKUploadPermanentError, match="User not found"),
        ):
            process_sdk_upload(
                content='{"data":{"workouts":[],"records":[]}}',
                content_type="application/json",
                user_id=user_id,
                provider="apple",
            )

        mock_retry.assert_not_called()

    def test_invalid_uuid_is_permanent_and_not_retried(self) -> None:
        with (
            patch.object(process_sdk_upload, "retry") as mock_retry,
            pytest.raises(SDKUploadPermanentError, match="Invalid user_id"),
        ):
            process_sdk_upload(
                content='{"data":{"workouts":[],"records":[]}}',
                content_type="application/json",
                user_id="not-a-valid-uuid",
                provider="apple",
            )

        mock_retry.assert_not_called()

    @patch("app.integrations.celery.tasks.process_sdk_upload_task.SessionLocal")
    def test_invalid_provider_is_permanent_and_not_retried(
        self,
        mock_session_local: MagicMock,
    ) -> None:
        with (
            patch.object(process_sdk_upload, "retry") as mock_retry,
            pytest.raises(SDKUploadPermanentError, match="Unsupported provider"),
        ):
            process_sdk_upload(
                content='{"data":{}}',
                content_type="application/json",
                user_id=str(uuid4()),
                provider="unsupported",
            )

        mock_retry.assert_not_called()
        mock_session_local.assert_not_called()

    @patch("app.integrations.celery.tasks.process_sdk_upload_task.completed")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.started")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.sdk_import_service")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.SessionLocal")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.UserRepository")
    def test_process_sdk_upload_success_apple(
        self,
        mock_user_repo_class: MagicMock,
        mock_session_local: MagicMock,
        mock_import_service: MagicMock,
        mock_started: MagicMock,
        mock_completed: MagicMock,
        db: Session,
    ) -> None:
        user = UserFactory()
        mock_session_local.return_value.__enter__.return_value = db
        mock_user_repo_class.return_value.get.return_value = user

        mock_response = MagicMock()
        mock_response.model_dump.return_value = {
            "status_code": 200,
            "response": "Import successful",
        }
        mock_import_service.import_data_from_request.return_value = mock_response

        result = process_sdk_upload(
            content='{"data":{"workouts":[],"records":[]}}',
            content_type="application/json",
            user_id=str(user.id),
            provider="apple",
        )

        assert result["status_code"] == 200
        mock_import_service.import_data_from_request.assert_called_once()
        mock_started.assert_called_once()
        mock_completed.assert_called_once()

    @patch("app.integrations.celery.tasks.process_sdk_upload_task.SessionLocal")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.UserRepository")
    def test_user_check_uses_correct_uuid(
        self,
        mock_user_repo_class: MagicMock,
        mock_session_local: MagicMock,
    ) -> None:
        user_id = str(uuid4())
        mock_db = MagicMock()
        mock_session_local.return_value.__enter__.return_value = mock_db
        mock_user_repo_class.return_value.get.return_value = None

        with pytest.raises(SDKUploadPermanentError):
            process_sdk_upload(
                content='{"data":{}}',
                content_type="application/json",
                user_id=user_id,
                provider="apple",
            )

        mock_user_repo_class.return_value.get.assert_called_once_with(
            mock_db,
            UUID(user_id),
        )

    @patch("app.integrations.celery.tasks.process_sdk_upload_task.failed")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.started")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.sdk_import_service")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.SessionLocal")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.UserRepository")
    def test_runtime_import_result_retries_with_exponential_backoff(
        self,
        mock_user_repo_class: MagicMock,
        mock_session_local: MagicMock,
        mock_import_service: MagicMock,
        mock_started: MagicMock,
        mock_failed: MagicMock,
    ) -> None:
        user_id = uuid4()
        mock_session_local.return_value.__enter__.return_value = MagicMock()
        mock_user_repo_class.return_value.get.return_value = MagicMock()
        response = MagicMock()
        response.model_dump.return_value = {
            "status_code": 400,
            "response": "Import failed: database unavailable",
        }
        mock_import_service.import_data_from_request.return_value = response

        with (
            patch.object(process_sdk_upload, "retry", side_effect=Retry()) as mock_retry,
            pytest.raises(Retry),
        ):
            process_sdk_upload(
                content='{"data":{}}',
                content_type="application/json",
                user_id=str(user_id),
                provider="apple",
                batch_id="batch-runtime-result",
            )

        retry_kwargs = mock_retry.call_args.kwargs
        assert isinstance(retry_kwargs["exc"], SDKUploadTransientError)
        assert retry_kwargs["countdown"] == 2
        assert retry_kwargs["max_retries"] == SDK_UPLOAD_MAX_RETRIES
        mock_started.assert_called_once()
        mock_failed.assert_not_called()

    @patch("app.integrations.celery.tasks.process_sdk_upload_task.failed")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.started")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.sdk_import_service")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.SessionLocal")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.UserRepository")
    def test_raised_runtime_import_error_is_retried(
        self,
        mock_user_repo_class: MagicMock,
        mock_session_local: MagicMock,
        mock_import_service: MagicMock,
        mock_started: MagicMock,
        mock_failed: MagicMock,
    ) -> None:
        user_id = uuid4()
        mock_session_local.return_value.__enter__.return_value = MagicMock()
        mock_user_repo_class.return_value.get.return_value = MagicMock()
        mock_import_service.import_data_from_request.side_effect = RuntimeError("database unavailable")

        with (
            patch.object(process_sdk_upload, "retry", side_effect=Retry()) as mock_retry,
            pytest.raises(Retry),
        ):
            process_sdk_upload(
                content='{"data":{}}',
                content_type="application/json",
                user_id=str(user_id),
                provider="apple",
            )

        retry_kwargs = mock_retry.call_args.kwargs
        assert isinstance(retry_kwargs["exc"], RuntimeError)
        assert retry_kwargs["countdown"] == 2
        mock_started.assert_called_once()
        mock_failed.assert_not_called()

    @patch("app.integrations.celery.tasks.process_sdk_upload_task.failed")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.started")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.sdk_import_service")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.SessionLocal")
    @patch("app.integrations.celery.tasks.process_sdk_upload_task.UserRepository")
    def test_invalid_payload_emits_failure_and_does_not_retry(
        self,
        mock_user_repo_class: MagicMock,
        mock_session_local: MagicMock,
        mock_import_service: MagicMock,
        mock_started: MagicMock,
        mock_failed: MagicMock,
    ) -> None:
        user_id = uuid4()
        mock_session_local.return_value.__enter__.return_value = MagicMock()
        mock_user_repo_class.return_value.get.return_value = MagicMock()
        response = MagicMock()
        response.model_dump.return_value = {
            "status_code": 400,
            "response": "No valid data found",
        }
        mock_import_service.import_data_from_request.return_value = response

        with (
            patch.object(process_sdk_upload, "retry") as mock_retry,
            pytest.raises(SDKUploadPermanentError, match="No valid data found"),
        ):
            process_sdk_upload(
                content="invalid",
                content_type="application/json",
                user_id=str(user_id),
                provider="apple",
                batch_id="batch-invalid-payload",
            )

        mock_retry.assert_not_called()
        mock_started.assert_called_once()
        mock_failed.assert_called_once()
        assert mock_failed.call_args.kwargs["metadata"] == {
            "batch_id": "batch-invalid-payload",
            "attempts": 1,
            "status_code": 400,
        }

    @patch("app.integrations.celery.tasks.process_sdk_upload_task.failed")
    def test_exhausted_transient_failure_emits_terminal_status(
        self,
        mock_failed: MagicMock,
    ) -> None:
        task = MagicMock()
        task.request.retries = SDK_UPLOAD_MAX_RETRIES
        user_id = uuid4()

        with pytest.raises(SDKUploadTransientError, match="after 5 attempts"):
            _retry_or_fail(
                task,
                exc=RuntimeError("database unavailable"),
                user_id=user_id,
                provider="apple",
                batch_id="batch-exhausted",
                status_code=500,
            )

        task.retry.assert_not_called()
        mock_failed.assert_called_once()
        assert mock_failed.call_args.kwargs["metadata"] == {
            "batch_id": "batch-exhausted",
            "attempts": 5,
            "status_code": 500,
        }
