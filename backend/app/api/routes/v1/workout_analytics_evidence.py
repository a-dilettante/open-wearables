"""Internal API-key-only native recording evidence; stored reads only."""

from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from fastapi.security import APIKeyHeader

from app.api.routes.v1.workout_detail_reads import require_read_enabled
from app.database import DbSession
from app.schemas.workout_owned_detail.analytics_responses import AnalyticsChunkPage, AnalyticsManifestResponse
from app.services.api_key_service import api_key_service
from app.services.workout_owned_detail.analytics import AnalyticsEvidenceError, workout_analytics_evidence_service

_key_header = APIKeyHeader(name="X-Open-Wearables-API-Key", auto_error=False)


def require_internal_api_key(db: DbSession, key: Annotated[str | None, Depends(_key_header)]) -> str:
    """Use maintained validation while refusing dashboard bearer authentication."""
    return str(api_key_service.validate_api_key(db, key or "").id)


router = APIRouter(dependencies=[Depends(require_read_enabled), Depends(require_internal_api_key)])
_BASE = "/users/{user_id}/events/workouts/{event_record_id}/analytics"
_RESPONSES: dict[int | str, dict[str, Any]] = {
    401: {"description": "A valid X-Open-Wearables-API-Key is required; bearer tokens do not authorize this seam."},
    404: {"description": "No owned, published, currently eligible native evidence."},
    409: {"description": "evidence_generation_changed or evidence_integrity_failed; discard the partial read."},
    422: {"description": "chunk_page_out_of_range."},
}


@router.get(f"{_BASE}/manifest", responses=_RESPONSES)
def get_workout_analytics_manifest(
    user_id: UUID, event_record_id: UUID, db: DbSession, response: Response
) -> AnalyticsManifestResponse:
    """Inventory eligible native sources from one current published generation.

    No values are returned. Null gaps mean unavailable declaration, never
    uninterrupted capture. Legacy unsupported hash recipes are excluded.
    """
    response.headers["Cache-Control"] = "private, no-store"
    try:
        return workout_analytics_evidence_service.manifest(db, user_id, event_record_id)
    except AnalyticsEvidenceError as error:
        raise HTTPException(error.status_code, error.reason) from None


@router.get(f"{_BASE}/manifests/{{manifest_id}}/chunks", responses=_RESPONSES)
def get_workout_analytics_chunks(
    user_id: UUID,
    event_record_id: UUID,
    manifest_id: UUID,
    db: DbSession,
    response: Response,
    generation_id: Annotated[UUID, Query(description="Pinned published generation ID from the manifest.")],
    root_content_hash: Annotated[str, Query(pattern=r"^[0-9a-f]{64}$", description="Pinned publication root hash.")],
    manifest_receipt_hash: Annotated[
        str, Query(pattern=r"^[0-9a-f]{64}$", description="Pinned analytics receipt sealing all manifest metadata.")
    ],
    start_chunk: Annotated[int, Query(description="Exact first chunk index; initially zero.")] = 0,
    max_chunks: Annotated[
        int, Query(description="Chunk page size; default 1, maximum 4.", json_schema_extra={"minimum": 1, "maximum": 4})
    ] = 1,
) -> AnalyticsChunkPage:
    """Exact stored UTF-8 JSON, bounded and pinned to an immutable inventory.

    Hash raw_json UTF-8 bytes before parsing. complete marks the terminal page;
    complete-read proof requires every descriptor/page and a final manifest read.
    Every request reapplies ownership, publication, retention and connection.
    """
    response.headers["Cache-Control"] = "private, no-store"
    try:
        return workout_analytics_evidence_service.chunks(
            db,
            user_id,
            event_record_id,
            manifest_id,
            generation_id,
            root_content_hash,
            manifest_receipt_hash,
            start_chunk,
            max_chunks,
        )
    except AnalyticsEvidenceError as error:
        raise HTTPException(error.status_code, error.reason) from None
