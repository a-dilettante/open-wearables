from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import Index, text
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import FKUser, FKUserConnection, OneToMany, PrimaryKey, str_32, str_50, str_100, str_255
from app.schemas.enums import ProviderName

if TYPE_CHECKING:
    from app.models.data_point_series import DataPointSeries
    from app.models.event_record import EventRecord


class DataSource(BaseDbModel):
    """Maps a user/provider/device combination into a reusable identifier.

    user_connection_id is NULL for one-time imports (XML, manual uploads),
    populated for active connections (SDK sync, OAuth API).
    """

    __tablename__ = "data_source"
    __table_args__ = (
        Index("ix_data_source_user_provider", "user_id", "provider"),
        Index(
            "uq_data_source_identity",
            "user_id",
            "provider",
            "source_key",
            unique=True,
            postgresql_where=text("source_key IS NOT NULL"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    user_id: Mapped[FKUser]
    provider: Mapped[ProviderName]
    user_connection_id: Mapped[FKUserConnection]
    # Stable upstream lineage. Existing rows deliberately remain NULL after the
    # migration because their original physical-device/writer identity cannot
    # be reconstructed safely.
    source_key: Mapped[str_100 | None]
    writer_id: Mapped[str_255 | None]
    device_id: Mapped[str_255 | None]
    device_model: Mapped[str_255 | None]
    software_version: Mapped[str_50 | None]
    # Apple HealthKit tags on-device data with source bundle ids like
    # "com.apple.health.<UUID>" (53 chars), so 50 is too short and aborts SDK
    # imports - see migration 264b79d7c541. Populated by ensure_data_source()
    # in app/repositories/data_source_repository.py. Apple documents no max
    # length for HKSource.bundleIdentifier (it is an app bundle id or a device
    # UUID, see https://developer.apple.com/documentation/healthkit/hksource/bundleidentifier);
    # 100 fits the observed identifiers and matches the other str_100 columns.
    source: Mapped[str_255 | None]
    device_type: Mapped[str_32 | None]
    original_source_name: Mapped[str_255 | None]
    recording_method: Mapped[str_32 | None]

    event_records: Mapped[OneToMany["EventRecord"]]
    data_points: Mapped[OneToMany["DataPointSeries"]]
