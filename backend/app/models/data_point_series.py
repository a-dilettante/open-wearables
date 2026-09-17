from datetime import datetime
from uuid import UUID

from sqlalchemy import Index, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import (
    FKDataSource,
    FKSeriesTypeDefinition,
    PrimaryKey,
    numeric_10_3,
    str_10,
    str_100,
)


class DataPointSeries(BaseDbModel):
    """Unified time-series data points for device metrics (heart rate, steps, energy, etc.)."""

    __tablename__ = "data_point_series"
    __table_args__ = (
        Index(
            "ix_data_point_series_parent_identity", "parent_external_id", "data_source_id", "series_type_definition_id"
        ),
        Index("ix_data_point_series_external_identity", "external_id", "data_source_id", "series_type_definition_id"),
        UniqueConstraint(
            "data_source_id",
            "series_type_definition_id",
            "recorded_at",
            name="uq_data_point_series_source_type_time",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    external_id: Mapped[str_100 | None]
    data_source_id: Mapped[FKDataSource]
    recorded_at: Mapped[datetime]
    recorded_end_at: Mapped[datetime | None]
    parent_external_id: Mapped[str_100 | None]
    zone_offset: Mapped[str_10 | None]
    value: Mapped[numeric_10_3]
    series_type_definition_id: Mapped[FKSeriesTypeDefinition]
    is_daily_total: Mapped[bool | None]  # True = pre-aggregated daily total; False = granular intraday samples
    sample_kind: Mapped[str_10] = mapped_column(default="continuous", nullable=False)
    unit_normalized: Mapped[bool] = mapped_column(default=False, nullable=False)
