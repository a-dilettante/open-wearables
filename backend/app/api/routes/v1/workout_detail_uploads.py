"""Internal SDK surface for iOS workout-owned detail uploads.

A parent manifest, file-backed family chunks, then an explicit completion. The
device holds a durable outbox entry open until one of these endpoints reports a
terminal state, so acceptance of a manifest or a chunk deliberately means
"staged" and nothing more.

The whole surface is behind ``workout_owned_detail_ingest_enabled`` and returns
404 while that flag is off - not 403 or 501. The device treats 404 as "feature
unavailable: keep durable state and retry later with backoff", so flipping the
flag off is a clean kill switch that never makes a phone discard captured data.
"""

from logging import getLogger
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from starlette.concurrency import run_in_threadpool

from app.config import settings
from app.database import DbSession
from app.schemas.auth import SDKAuthContext
from app.schemas.workout_owned_detail import (
    HEX_64,
    MAX_COMPRESSED_CHUNK_BYTES,
    ChunkAcceptedResponse,
    TombstoneResponse,
    UploadCompleteResponse,
    UploadManifest,
    UploadManifestResponse,
    UploadStateResponse,
    WorkoutDetailTombstone,
)
from app.services.workout_owned_detail import UploadRejectedError, workout_owned_detail_service
from app.utils.auth import SDKAuthDep

logger = getLogger(__name__)

_BASE = "/sdk/users/{user_id}/workout-details"


async def require_ingest_enabled() -> None:
    """Hide the whole surface while the kill switch is off."""
    if not settings.workout_owned_detail_ingest_enabled:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Not Found")


# Router-level, so the flag is evaluated before authentication and before any
# body is read: with ingest disabled these paths simply do not exist.
router = APIRouter(dependencies=[Depends(require_ingest_enabled)])


def _assert_owner(auth: SDKAuthContext, user_id: UUID) -> None:
    """Same ownership rule as the existing SDK sync endpoint."""
    if auth.auth_type == "sdk_token" and (not auth.user_id or auth.user_id != user_id):
        raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="Token does not match user_id")


def _translate(error: UploadRejectedError) -> HTTPException:
    return HTTPException(status_code=error.status_code, detail=error.detail)


@router.put(f"{_BASE}/uploads/{{upload_id}}")
def put_workout_detail_manifest(
    user_id: UUID,
    upload_id: str,
    manifest: UploadManifest,
    db: DbSession,
    auth: SDKAuthDep,
) -> UploadManifestResponse:
    """Register the parent manifest of a chunked workout-detail upload.

    Idempotent: re-sending the identical manifest returns the current state.
    The same ``upload_id`` with different content is a 409 - the id is derived
    from identity plus content, so a change in one without the other is a client
    bug, not a retry.
    """
    _assert_owner(auth, user_id)
    try:
        return workout_owned_detail_service.accept_manifest(db, user_id, upload_id, manifest)
    except UploadRejectedError as error:
        raise _translate(error) from error


@router.put(
    f"{_BASE}/uploads/{{upload_id}}/chunks/{{family}}/{{chunk_index}}",
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {"application/octet-stream": {"schema": {"type": "string", "format": "binary"}}},
        }
    },
)
async def put_workout_detail_chunk(
    user_id: UUID,
    upload_id: str,
    family: str,
    chunk_index: int,
    request: Request,
    db: DbSession,
    auth: SDKAuthDep,
    x_chunk_checksum: Annotated[str, Header(alias="X-Chunk-Checksum", pattern=HEX_64)],
    x_uncompressed_bytes: Annotated[int, Header(alias="X-Uncompressed-Bytes", ge=0)],
    content_encoding: Annotated[str, Header(alias="Content-Encoding")],
    part_index: Annotated[int | None, Query(ge=0)] = None,
) -> ChunkAcceptedResponse:
    """Stage one gzip-compressed columnar chunk.

    ``X-Chunk-Checksum`` covers the *uncompressed* bytes: two gzip encoders
    produce different compressed bytes for identical input, so hashing the wire
    form would make a legitimate retry from a different SDK build look like a
    conflicting chunk.

    ``part_index`` applies to route chunks only; ``chunk_index`` is
    family-global even for route, and the part is named separately.
    """
    _assert_owner(auth, user_id)

    if content_encoding.lower() != "gzip":
        raise HTTPException(
            status_code=status.HTTP_415_UNSUPPORTED_MEDIA_TYPE,
            detail="Chunk bodies must be gzip encoded",
        )

    # Refuse on the declared length before reading, so an oversized upload never
    # gets buffered, let alone decompressed.
    declared_length = request.headers.get("content-length")
    if declared_length is not None and declared_length.isdigit() and int(declared_length) > MAX_COMPRESSED_CHUNK_BYTES:
        raise HTTPException(
            status_code=status.HTTP_413_REQUEST_ENTITY_TOO_LARGE,
            detail="Compressed chunk exceeds the maximum request size",
        )

    body = await request.body()
    # SQLAlchemy is synchronous and may wait on another upload’s row lock.
    # Keep that wait off the event loop so the lock holder can finish and its
    # request dependency can close the transaction. Only body I/O stays async.
    try:
        return await run_in_threadpool(
            workout_owned_detail_service.stage_chunk,
            db,
            user_id,
            upload_id,
            wire_family=family,
            chunk_index=chunk_index,
            part_index=part_index,
            body=body,
            declared_checksum=x_chunk_checksum,
            declared_uncompressed_bytes=x_uncompressed_bytes,
        )
    except UploadRejectedError as error:
        raise _translate(error) from error


@router.post(f"{_BASE}/uploads/{{upload_id}}/complete")
def complete_workout_detail_upload(
    user_id: UUID,
    upload_id: str,
    db: DbSession,
    auth: SDKAuthDep,
) -> UploadCompleteResponse:
    """Validate every staged chunk and publish atomically.

    Deliberately synchronous rather than dispatched to Celery. The work is
    already bounded by the chunk limits, and the device is blocked on a terminal
    state: a queue hop would add a second place for the publication receipt to
    be lost without making anything faster. The Celery ``/sync`` path exists for
    the legacy unbounded firehose, which has no such bound.

    Retry-safe: repeating a completion returns the same terminal state.
    """
    _assert_owner(auth, user_id)
    try:
        return workout_owned_detail_service.complete(db, user_id, upload_id)
    except UploadRejectedError as error:
        raise _translate(error) from error


@router.get(f"{_BASE}/uploads/{{upload_id}}")
def get_workout_detail_upload(
    user_id: UUID,
    upload_id: str,
    db: DbSession,
    auth: SDKAuthDep,
) -> UploadStateResponse:
    """The publication receipt the device checkpoint waits for."""
    _assert_owner(auth, user_id)
    try:
        return workout_owned_detail_service.get_state(db, user_id, upload_id)
    except UploadRejectedError as error:
        raise _translate(error) from error


@router.post(f"{_BASE}/tombstones")
def post_workout_detail_tombstone(
    user_id: UUID,
    tombstone: WorkoutDetailTombstone,
    db: DbSession,
    auth: SDKAuthDep,
) -> TombstoneResponse:
    """Apply an authoritative source deletion.

    Idempotent: a repeat returns ``not_found``, which the device treats as
    success - the workout is gone either way. Deletion is workout-level; there
    is no per-family clear in this wire version, because an empty HealthKit read
    is indistinguishable from a denied one and must never erase published data.
    """
    _assert_owner(auth, user_id)
    try:
        return workout_owned_detail_service.tombstone(db, user_id, tombstone)
    except UploadRejectedError as error:
        raise _translate(error) from error
