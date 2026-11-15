"""Bounded reads over maintained immutable native stores; no evidence ledger."""

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import defer

from app.database import BaseDbModel, DbSession
from app.models import WorkoutStreamChunk, WorkoutStreamManifest
from app.schemas.workout_owned_detail.analytics_responses import MAX_ANALYTICS_MANIFESTS
from app.schemas.workout_owned_detail.constants import MAX_CHUNKS_PER_FAMILY


class WorkoutAnalyticsEvidenceRepository:
    def manifests(self, db: DbSession, generation_id: UUID) -> list[WorkoutStreamManifest]:
        statement = (
            select(WorkoutStreamManifest)
            .where(WorkoutStreamManifest.generation_id == generation_id)
            .order_by(WorkoutStreamManifest.metric, WorkoutStreamManifest.source_key)
            .limit(MAX_ANALYTICS_MANIFESTS + 1)
            .execution_options(populate_existing=True)
        )
        return list(db.scalars(statement))

    def inventory(self, db: DbSession, manifest_id: UUID) -> list[WorkoutStreamChunk]:
        statement = (
            select(WorkoutStreamChunk)
            .where(WorkoutStreamChunk.stream_manifest_id == manifest_id)
            .options(defer(WorkoutStreamChunk.payload, raiseload=True))
            .order_by(WorkoutStreamChunk.chunk_index)
            .limit(MAX_CHUNKS_PER_FAMILY + 1)
            .execution_options(populate_existing=True)
        )
        return list(db.scalars(statement))

    def page(self, db: DbSession, manifest_id: UUID, start: int, count: int) -> list[WorkoutStreamChunk]:
        statement = (
            select(WorkoutStreamChunk)
            .where(
                WorkoutStreamChunk.stream_manifest_id == manifest_id,
                WorkoutStreamChunk.chunk_index >= start,
                WorkoutStreamChunk.chunk_index < start + count,
            )
            .order_by(WorkoutStreamChunk.chunk_index)
            .limit(count)
            .execution_options(populate_existing=True)
        )
        return list(db.scalars(statement))

    def expire_fence(self, db: DbSession, rows: list[BaseDbModel]) -> None:
        """Re-resolve current authority without identity-map copies hiding changes."""
        for row in rows:
            db.expire(row)
