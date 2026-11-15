"""Durable Garmin Personal responses and resumable endpoint scans."""

from datetime import date, datetime
from uuid import UUID

from sqlalchemy import BigInteger, CheckConstraint, Index, LargeBinary, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import FKUser, PrimaryKey, json_object, str_32, str_64, str_255


class GarminPersonalRecord(BaseDbModel):
    __tablename__ = "garmin_personal_record"
    __table_args__ = (
        UniqueConstraint("user_id", "endpoint", "resource_key", name="uq_garmin_personal_response"),
        Index("ix_garmin_personal_record_owner_date", "user_id", "endpoint", "observed_date"),
        Index("ix_garmin_personal_activity_cursor", "user_id", "endpoint", "activity_id"),
    )
    id: Mapped[PrimaryKey[UUID]]
    user_id: Mapped[FKUser]
    endpoint: Mapped[str_64]
    request_key: Mapped[str_255]
    resource_key: Mapped[str_255]
    activity_id: Mapped[int | None] = mapped_column(BigInteger)
    item_index: Mapped[int]
    observed_date: Mapped[date]
    payload: Mapped[json_object]
    binary_payload: Mapped[bytes | None] = mapped_column(LargeBinary)
    content_hash: Mapped[str_64]
    fetched_at: Mapped[datetime]


class GarminPersonalCheckpoint(BaseDbModel):
    __tablename__ = "garmin_personal_checkpoint"
    __table_args__ = (
        CheckConstraint("lane IN ('historical', 'live')", name="ck_garmin_personal_lane"),
        CheckConstraint(
            "status IN ('pending', 'running', 'complete', 'failed', 'unavailable')", name="ck_garmin_personal_status"
        ),
    )
    user_id: Mapped[PrimaryKey[FKUser]]
    endpoint: Mapped[PrimaryKey[str_64]]
    lane: Mapped[PrimaryKey[str_32]]
    status: Mapped[str_32]
    next_date: Mapped[date | None]
    end_date: Mapped[date]
    cursor: Mapped[str_255 | None]
    error_code: Mapped[str_64 | None]
    updated_at: Mapped[datetime]


class GarminPersonalOutcome(BaseDbModel):
    """A durable outcome for each attempted endpoint window, independent of records."""

    __tablename__ = "garmin_personal_outcome"
    user_id: Mapped[PrimaryKey[FKUser]]
    endpoint: Mapped[PrimaryKey[str_64]]
    lane: Mapped[PrimaryKey[str_32]]
    request_key: Mapped[PrimaryKey[str_255]]
    status: Mapped[str_32]
    start_date: Mapped[date | None]
    end_date: Mapped[date | None]
    error_code: Mapped[str_64 | None]
    record_count: Mapped[int]
    updated_at: Mapped[datetime]
