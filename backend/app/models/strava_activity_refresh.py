"""Durable evidence for one exact Strava activity refresh attempt."""

from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import CheckConstraint, Index, UniqueConstraint, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import (
    FKUser,
    FKUserConnection,
    PrimaryKey,
    str_32,
    str_64,
    str_100,
    str_255,
)
from app.mappings_fork import FKEventRecordRefSetNull, FKWorkoutDetailGenerationSetNull


class StravaActivityRefresh(BaseDbModel):
    """One idempotent upstream attempt and its independently fresh components.

    Retries after a completed failure use a new idempotency key, preserving the
    original outcome for response-lost reconciliation. Only an expired lease
    reclaims the same running attempt, since a worker may have died after the
    provider accepted its requests but before committing the receipt.
    """

    __tablename__ = "strava_activity_refresh"
    __table_args__ = (
        UniqueConstraint(
            "user_id",
            "provider_activity_id",
            "idempotency_key",
            name="uq_strava_activity_refresh_idempotency",
        ),
        CheckConstraint(
            "status IN ('running', 'succeeded', 'partial', 'failed', 'unavailable')",
            name="ck_strava_activity_refresh_status",
        ),
        CheckConstraint("attempt_count > 0", name="ck_strava_activity_refresh_attempt_count"),
        CheckConstraint(
            "detail_expires_at IS NULL OR detail_fetched_at IS NOT NULL",
            name="ck_strava_activity_refresh_detail_expiry_evidence",
        ),
        CheckConstraint(
            "detail_status IN ('ready', 'empty', 'failed', 'unavailable')",
            name="ck_strava_activity_refresh_detail_status",
        ),
        CheckConstraint(
            "detail_status NOT IN ('ready', 'empty') OR "
            "(detail_fetched_at IS NOT NULL AND detail_expires_at IS NOT NULL "
            "AND detail_expires_at > detail_fetched_at "
            "AND detail_expires_at <= detail_fetched_at + interval '7 days')",
            name="ck_strava_activity_refresh_detail_retention",
        ),
        CheckConstraint(
            "detail_status IN ('ready', 'empty') OR detail_payload IS NULL",
            name="ck_strava_activity_refresh_detail_payload_status",
        ),
        CheckConstraint(
            "detail_status <> 'ready' OR detail_payload IS NULL OR "
            "(detail_generation_id IS NOT NULL AND detail_content_hash IS NOT NULL)",
            name="ck_strava_activity_refresh_detail_payload_identity",
        ),
        CheckConstraint(
            "streams_expires_at IS NULL OR streams_fetched_at IS NOT NULL",
            name="ck_strava_activity_refresh_streams_expiry_evidence",
        ),
        CheckConstraint(
            "streams_status IN ('ready', 'empty', 'failed', 'unavailable')",
            name="ck_strava_activity_refresh_streams_status",
        ),
        CheckConstraint(
            "streams_status NOT IN ('ready', 'empty') OR "
            "(streams_fetched_at IS NOT NULL AND streams_expires_at IS NOT NULL "
            "AND streams_expires_at > streams_fetched_at "
            "AND streams_expires_at <= streams_fetched_at + interval '7 days')",
            name="ck_strava_activity_refresh_streams_retention",
        ),
        CheckConstraint(
            "streams_status IN ('ready', 'empty') OR streams_payload IS NULL",
            name="ck_strava_activity_refresh_streams_payload_status",
        ),
        CheckConstraint(
            "streams_status <> 'ready' OR streams_payload IS NULL OR "
            "(streams_generation_id IS NOT NULL AND streams_content_hash IS NOT NULL)",
            name="ck_strava_activity_refresh_streams_payload_identity",
        ),
        CheckConstraint(
            "(status = 'running' AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL "
            "AND completed_at IS NULL) OR "
            "(status <> 'running' AND lease_token IS NULL AND lease_expires_at IS NULL "
            "AND completed_at IS NOT NULL)",
            name="ck_strava_activity_refresh_lease_state",
        ),
        CheckConstraint(
            "status NOT IN ('succeeded', 'partial') OR connection_revision IS NOT NULL",
            name="ck_strava_activity_refresh_success_connection_revision",
        ),
        Index(
            "ix_strava_activity_refresh_owner_activity_requested",
            "user_id",
            "provider_activity_id",
            "requested_at",
        ),
        Index(
            "ix_strava_activity_refresh_expired_lease",
            "lease_expires_at",
            postgresql_where=text("status = 'running'"),
        ),
        Index(
            "uq_strava_activity_refresh_active_source",
            "user_id",
            "provider_activity_id",
            unique=True,
            postgresql_where=text("status = 'running'"),
        ),
        Index(
            "ix_strava_activity_refresh_detail_expiry",
            "detail_expires_at",
            postgresql_where=text("detail_payload IS NOT NULL"),
        ),
        Index(
            "ix_strava_activity_refresh_streams_expiry",
            "streams_expires_at",
            postgresql_where=text("streams_payload IS NOT NULL"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    user_id: Mapped[FKUser]
    event_record_id: Mapped[FKEventRecordRefSetNull]
    user_connection_id: Mapped[FKUserConnection]

    provider_activity_id: Mapped[str_100]
    idempotency_key: Mapped[str_255]
    connection_revision: Mapped[str_255 | None]

    # running | succeeded | partial | failed | unavailable
    status: Mapped[str_32]
    requested_at: Mapped[datetime]
    completed_at: Mapped[datetime | None]
    lease_token: Mapped[UUID | None]
    lease_expires_at: Mapped[datetime | None]
    attempt_count: Mapped[int]
    retry_after_s: Mapped[int | None]
    reason_code: Mapped[str_100 | None]

    detail_status: Mapped[str_32]
    detail_fetched_at: Mapped[datetime | None]
    detail_expires_at: Mapped[datetime | None]
    detail_generation_id: Mapped[FKWorkoutDetailGenerationSetNull]
    detail_content_hash: Mapped[str_64 | None]
    detail_payload: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True), nullable=True)

    streams_status: Mapped[str_32]
    streams_fetched_at: Mapped[datetime | None]
    streams_expires_at: Mapped[datetime | None]
    streams_generation_id: Mapped[FKWorkoutDetailGenerationSetNull]
    streams_content_hash: Mapped[str_64 | None]
    streams_payload: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True), nullable=True)


__all__ = ["StravaActivityRefresh"]
