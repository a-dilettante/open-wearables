"""Database operations for durable provider-resource tombstones."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import false, func, or_
from sqlalchemy.orm import Query

from app.database import DbSession
from app.models import (
    DataPointSeries,
    DataSource,
    EventRecord,
    HealthScore,
    WellnessSourceInvalidationReceipt,
)
from app.schemas.enums import ProviderName


@dataclass(frozen=True, slots=True)
class WellnessSourceInvalidationMutation:
    receipt: WellnessSourceInvalidationReceipt
    changed: bool
    deleted_event_records: int
    deleted_data_points: int
    deleted_health_scores: int


class WellnessSourceInvalidationRepository:
    """Delete every fact fanned out from one provider object and retain its tombstone."""

    @staticmethod
    def _receipt_query(
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: ProviderName,
        resource_type: str,
        provider_resource_id: str,
    ) -> Query:
        return db_session.query(WellnessSourceInvalidationReceipt).filter(
            WellnessSourceInvalidationReceipt.user_id == user_id,
            WellnessSourceInvalidationReceipt.provider == provider,
            WellnessSourceInvalidationReceipt.resource_type == resource_type,
            WellnessSourceInvalidationReceipt.provider_resource_id == provider_resource_id,
        )

    def is_tombstoned(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: ProviderName,
        resource_type: str,
        provider_resource_id: str,
    ) -> bool:
        return (
            self._receipt_query(
                db_session,
                user_id=user_id,
                provider=provider,
                resource_type=resource_type,
                provider_resource_id=provider_resource_id,
            ).first()
            is not None
        )

    def invalidate_resource(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        provider: ProviderName,
        resource_type: str,
        provider_resource_id: str,
        invalidated_at: datetime,
    ) -> WellnessSourceInvalidationMutation:
        """Hard-delete linked facts and write/update the tombstone without committing."""
        receipt = (
            self._receipt_query(
                db_session,
                user_id=user_id,
                provider=provider,
                resource_type=resource_type,
                provider_resource_id=provider_resource_id,
            )
            .with_for_update()
            .one_or_none()
        )

        source_ids = db_session.query(DataSource.id).filter(
            DataSource.user_id == user_id,
            DataSource.provider == provider,
        )

        event_query = db_session.query(EventRecord).filter(
            EventRecord.data_source_id.in_(source_ids.scalar_subquery()),
            EventRecord.external_id == provider_resource_id,
        )
        event_ids = [row[0] for row in event_query.with_entities(EventRecord.id).all()]
        event_start, event_end = event_query.with_entities(
            func.min(EventRecord.start_datetime),
            func.max(EventRecord.end_datetime),
        ).one()

        point_query = db_session.query(DataPointSeries).filter(
            DataPointSeries.data_source_id.in_(source_ids.scalar_subquery()),
            DataPointSeries.provider_resource_id == provider_resource_id,
        )
        point_start, point_last = point_query.with_entities(
            func.min(DataPointSeries.recorded_at),
            func.max(DataPointSeries.recorded_at),
        ).one()

        health_resource_match = (HealthScore.provider == provider) & (
            HealthScore.provider_resource_id == provider_resource_id
        )
        health_link_match = HealthScore.event_record_id.in_(event_ids) if event_ids else false()
        health_query = db_session.query(HealthScore).filter(
            HealthScore.user_id == user_id,
            or_(health_resource_match, health_link_match),
        )
        health_start, health_last = health_query.with_entities(
            func.min(HealthScore.recorded_at),
            func.max(HealthScore.recorded_at),
        ).one()

        deleted_health_scores = health_query.delete(synchronize_session=False)
        deleted_data_points = point_query.delete(synchronize_session=False)
        deleted_event_records = event_query.delete(synchronize_session=False)

        point_end = point_last + timedelta(microseconds=1) if point_last is not None else None
        health_end = health_last + timedelta(microseconds=1) if health_last is not None else None
        starts = [value for value in (event_start, point_start, health_start) if value is not None]
        ends = [value for value in (event_end, point_end, health_end) if value is not None]
        affected_start = min(starts) if starts else None
        affected_end = max(ends) if ends else None
        if affected_start is not None and affected_end is not None and affected_end <= affected_start:
            affected_end = affected_start + timedelta(microseconds=1)

        deleted_total = deleted_event_records + deleted_data_points + deleted_health_scores
        if receipt is None:
            receipt = WellnessSourceInvalidationReceipt(
                id=uuid4(),
                user_id=user_id,
                provider=provider,
                resource_type=resource_type,
                provider_resource_id=provider_resource_id,
                invalidated_at=invalidated_at,
                affected_start=affected_start,
                affected_end=affected_end,
                deleted_event_records=deleted_event_records,
                deleted_data_points=deleted_data_points,
                deleted_health_scores=deleted_health_scores,
                revision=1,
            )
            db_session.add(receipt)
            changed = True
        elif deleted_total:
            receipt.invalidated_at = max(receipt.invalidated_at, invalidated_at)
            if affected_start is not None and affected_end is not None:
                receipt.affected_start = (
                    min(receipt.affected_start, affected_start)
                    if receipt.affected_start is not None
                    else affected_start
                )
                receipt.affected_end = (
                    max(receipt.affected_end, affected_end) if receipt.affected_end is not None else affected_end
                )
            receipt.deleted_event_records += deleted_event_records
            receipt.deleted_data_points += deleted_data_points
            receipt.deleted_health_scores += deleted_health_scores
            receipt.revision += 1
            changed = True
        else:
            changed = False

        db_session.flush()
        return WellnessSourceInvalidationMutation(
            receipt=receipt,
            changed=changed,
            deleted_event_records=deleted_event_records,
            deleted_data_points=deleted_data_points,
            deleted_health_scores=deleted_health_scores,
        )


__all__ = ["WellnessSourceInvalidationMutation", "WellnessSourceInvalidationRepository"]
