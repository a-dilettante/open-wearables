from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query

from app.database import DbSession
from app.schemas.enums import DeviceType, HealthScoreCategory, ProviderName
from app.schemas.model_crud.activities import HealthScoreQueryParams, HealthScoreResponse
from app.schemas.utils import PaginatedResponse, Pagination, SourceMetadata
from app.schemas.utils.metadata import TimeseriesMetadata
from app.services import ApiKeyDep
from app.services.health_score_service import health_score_service
from app.utils.dates import DateTimeQueryParam, parse_query_datetime

router = APIRouter()


@router.get("/users/{user_id}/health-scores")
def list_health_scores(
    user_id: UUID,
    db: DbSession,
    _api_key: ApiKeyDep,
    start_date: DateTimeQueryParam | None = None,
    end_date: DateTimeQueryParam | None = None,
    category: HealthScoreCategory | None = None,
    provider: ProviderName | None = None,
    limit: Annotated[int, Query(ge=1, le=1000)] = 50,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> PaginatedResponse[HealthScoreResponse]:
    """Returns health scores (sleep, recovery, readiness, etc.) for a user."""
    params = HealthScoreQueryParams(
        start_datetime=parse_query_datetime(start_date) if start_date else None,
        end_datetime=parse_query_datetime(end_date) if end_date else None,
        category=category,
        provider=provider,
        limit=limit,
        offset=offset,
    )
    rows, total_count = health_score_service.get_scores_with_sources(
        db,
        user_id,
        params,
    )

    data = [
        HealthScoreResponse.model_validate(score).model_copy(
            update={
                "source": (
                    SourceMetadata(
                        provider=data_source.provider,
                        source=data_source.writer_id,
                        device=data_source.device_id or data_source.device_model,
                        device_type=(DeviceType(data_source.device_type) if data_source.device_type else None),
                        source_name=data_source.original_source_name,
                        device_model=data_source.device_model,
                        upstream_source_key=data_source.source_key,
                        recording_method=data_source.recording_method,
                    )
                    if data_source is not None
                    else None
                )
            }
        )
        for score, data_source in rows
    ]
    has_more = (offset + len(data)) < total_count

    return PaginatedResponse(
        data=data,
        pagination=Pagination(
            total_count=total_count,
            has_more=has_more,
        ),
        metadata=TimeseriesMetadata(
            sample_count=len(data),
            start_time=params.start_datetime,
            end_time=params.end_datetime,
        ),
    )
