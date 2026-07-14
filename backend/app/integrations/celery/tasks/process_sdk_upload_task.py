import uuid
from logging import getLogger
from typing import Any, NoReturn
from uuid import UUID

from celery import Task, shared_task

from app.database import SessionLocal
from app.models import User
from app.repositories.user_connection_repository import UserConnectionRepository
from app.repositories.user_repository import UserRepository
from app.schemas.sync_status import SyncSource, SyncStatus
from app.services.apple.healthkit.import_service import (
    ImportService as SDKImportService,
)
from app.services.apple.healthkit.import_service import (
    import_service as sdk_import_service,
)
from app.services.sync_status_service import completed, failed, started
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)

SUPPORTED_SDK_PROVIDERS = frozenset({"apple", "samsung", "google"})
SDK_UPLOAD_MAX_RETRIES = 4
SDK_UPLOAD_RETRY_BACKOFF_SECONDS = 2
SDK_UPLOAD_RETRY_BACKOFF_MAX_SECONDS = 60


class SDKUploadPermanentError(RuntimeError):
    """An SDK upload failure that cannot succeed when retried."""


class SDKUploadTransientError(RuntimeError):
    """An SDK upload failure that may succeed when retried."""


def _get_import_service(provider: str) -> SDKImportService:
    if provider in SUPPORTED_SDK_PROVIDERS:
        return sdk_import_service
    raise ValueError(f"Unsupported provider: {provider}")


def _retry_countdown(retries: int) -> int:
    """Return bounded exponential backoff for the next retry."""
    return min(
        SDK_UPLOAD_RETRY_BACKOFF_SECONDS * (2**retries),
        SDK_UPLOAD_RETRY_BACKOFF_MAX_SECONDS,
    )


def _emit_terminal_failure(
    *,
    user_id: UUID,
    provider: str,
    batch_id: str,
    error: str,
    attempts: int,
    status_code: int | None = None,
) -> None:
    metadata: dict[str, Any] = {
        "batch_id": batch_id,
        "attempts": attempts,
    }
    if status_code is not None:
        metadata["status_code"] = status_code

    failed(
        user_id,
        provider,
        SyncSource.SDK,
        run_id=batch_id,
        error=error,
        message=f"{provider.capitalize()} batch failed",
        metadata=metadata,
    )


def _retry_or_fail(
    task: Task,
    *,
    exc: Exception,
    user_id: UUID,
    provider: str,
    batch_id: str,
    status_code: int | None = None,
) -> NoReturn:
    """Retry a transient failure, or emit its terminal failure when exhausted."""
    retries = task.request.retries
    attempts = retries + 1

    if retries >= SDK_UPLOAD_MAX_RETRIES:
        _emit_terminal_failure(
            user_id=user_id,
            provider=provider,
            batch_id=batch_id,
            error=str(exc),
            attempts=attempts,
            status_code=status_code,
        )
        log_structured(
            logger,
            "error",
            f"{provider.capitalize()} sync batch failed after retries",
            action=f"{provider}_batch_processing_failed",
            batch_id=batch_id,
            user_id=str(user_id),
            provider=provider,
            attempts=attempts,
            status_code=status_code,
            error=str(exc),
        )
        raise SDKUploadTransientError(f"SDK upload failed after {attempts} attempts: {exc}") from exc

    countdown = _retry_countdown(retries)
    log_structured(
        logger,
        "warning",
        f"{provider.capitalize()} sync batch failed, scheduling retry",
        action=f"{provider}_batch_processing_retry",
        batch_id=batch_id,
        user_id=str(user_id),
        provider=provider,
        attempt=attempts,
        max_retries=SDK_UPLOAD_MAX_RETRIES,
        retry_in_seconds=countdown,
        status_code=status_code,
        error=str(exc),
    )
    raise task.retry(
        exc=exc,
        countdown=countdown,
        max_retries=SDK_UPLOAD_MAX_RETRIES,
    )


def _is_retryable_import_failure(status_code: object, response: str) -> bool:
    """Classify import-service failures that represent runtime/transient errors."""
    if not isinstance(status_code, int):
        return True
    if status_code >= 500 or status_code in {408, 425, 429}:
        return True
    return response.startswith("Import failed:")


@shared_task(
    bind=True,
    queue="sdk_sync",
    acks_late=True,
    reject_on_worker_lost=True,
    max_retries=SDK_UPLOAD_MAX_RETRIES,
)
def process_sdk_upload(
    self: Task,
    content: str,
    content_type: str,
    user_id: str,
    provider: str,
    batch_id: str | None = None,
) -> dict[str, Any]:
    """
    Process SDK data import asynchronously.

    Args:
        content: The request content as string (JSON or multipart data)
        content_type: The content type header value
        user_id: User ID to associate with the data
        provider: Import provider - "apple", "samsung", "google"
        batch_id: Unique batch identifier for tracking (optional for backwards compatibility)

    Returns:
        Dictionary with status_code and response message
    """
    if not batch_id:
        batch_id = str(uuid.uuid4())

    provider = provider.lower()
    if provider not in SUPPORTED_SDK_PROVIDERS:
        log_structured(
            logger,
            "warning",
            "Unsupported SDK provider",
            provider=provider,
            action="validate_sdk_provider",
            batch_id=batch_id,
            user_id=user_id,
        )
        raise SDKUploadPermanentError(f"Unsupported provider: {provider}")

    try:
        user_uuid = UUID(user_id)
    except ValueError:
        log_structured(
            logger,
            "warning",
            "Invalid user_id format",
            provider=provider,
            action="validate_user_id",
            batch_id=batch_id,
            user_id=user_id,
        )
        raise SDKUploadPermanentError(f"Invalid user_id: {user_id}") from None

    try:
        with SessionLocal() as db:
            user_repo = UserRepository(User)
            user_exists = user_repo.get(db, user_uuid)
    except Exception as exc:
        _retry_or_fail(
            self,
            exc=exc,
            user_id=user_uuid,
            provider=provider,
            batch_id=batch_id,
        )

    if not user_exists:
        log_structured(
            logger,
            "warning",
            "SDK import rejected for non-existent user",
            provider=provider,
            action="validate_user_exists",
            batch_id=batch_id,
            user_id=user_id,
        )
        raise SDKUploadPermanentError(f"User not found: {user_id}")

    log_structured(
        logger,
        "info",
        f"{provider.capitalize()} sync batch processing started",
        action=f"{provider}_batch_processing_start",
        batch_id=batch_id,
        user_id=user_id,
        provider=provider,
    )

    if self.request.retries == 0:
        started(
            user_uuid,
            provider,
            SyncSource.SDK,
            run_id=batch_id,
            message=f"Processing {provider} SDK batch",
            metadata={"batch_id": batch_id},
        )

    try:
        with SessionLocal() as db:
            connection_repo = UserConnectionRepository()
            connection_repo.ensure_sdk_connection(db, user_uuid, provider)

            import_service = _get_import_service(provider)
            result = import_service.import_data_from_request(
                db, content, content_type, user_id, batch_id=batch_id
            ).model_dump()
    except Exception as exc:
        _retry_or_fail(
            self,
            exc=exc,
            user_id=user_uuid,
            provider=provider,
            batch_id=batch_id,
        )

    status_code = result.get("status_code")
    response = str(result.get("response", "Unknown error"))

    log_structured(
        logger,
        "info",
        f"{provider.capitalize()} sync batch processing completed",
        action=f"{provider}_batch_processing_complete",
        batch_id=batch_id,
        user_id=user_id,
        provider=provider,
        status_code=status_code,
        response=response,
        records_saved=result.get("records_saved", 0),
        workouts_saved=result.get("workouts_saved", 0),
        sleep_saved=result.get("sleep_saved", 0),
    )

    if isinstance(status_code, int) and 200 <= status_code < 300:
        records_saved = int(result.get("records_saved", 0) or 0)
        workouts_saved = int(result.get("workouts_saved", 0) or 0)
        sleep_saved = int(result.get("sleep_saved", 0) or 0)
        items_total = records_saved + workouts_saved + sleep_saved
        completed(
            user_uuid,
            provider,
            SyncSource.SDK,
            run_id=batch_id,
            status=SyncStatus.SUCCESS,
            message=f"{provider.capitalize()} batch saved",
            items_processed=items_total,
            metadata={
                "batch_id": batch_id,
                "records_saved": records_saved,
                "workouts_saved": workouts_saved,
                "sleep_saved": sleep_saved,
            },
        )
        return {**result, "batch_id": batch_id}

    if _is_retryable_import_failure(status_code, response):
        retryable_error = SDKUploadTransientError(f"SDK import returned status {status_code}: {response}")
        _retry_or_fail(
            self,
            exc=retryable_error,
            user_id=user_uuid,
            provider=provider,
            batch_id=batch_id,
            status_code=status_code if isinstance(status_code, int) else None,
        )

    _emit_terminal_failure(
        user_id=user_uuid,
        provider=provider,
        batch_id=batch_id,
        error=response,
        attempts=self.request.retries + 1,
        status_code=status_code if isinstance(status_code, int) else None,
    )
    raise SDKUploadPermanentError(f"SDK import returned status {status_code}: {response}")
