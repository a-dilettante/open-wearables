from uuid import UUID
from datetime import datetime

from sqlalchemy import Index, UniqueConstraint, false
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import (
    FKDataSource,
    FKSeriesTypeDefinition,
    PrimaryKey,
    numeric_unbounded,
    str_10,
    str_100,
)


class SeriesSample(BaseDbModel):
    """Unified time-series data points for device metrics (heart rate, steps, energy, etc.)."""

    __tablename__ = "series_sample"
    __table_args__ = (
        # Fork: exact SDK metric replacement lookups (sdk_metric_identity_indexes, renamed by ow_0_11_0_fork_reconcile).
        Index("ix_series_sample_parent_identity", "parent_external_id", "data_source_id", "series_type_definition_id"),
        Index("ix_series_sample_external_identity", "external_id", "data_source_id", "series_type_definition_id"),
        UniqueConstraint(
            "data_source_id",
            "series_type_definition_id",
            "recorded_at",
            name="uq_series_sample_source_type_time",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    external_id: Mapped[str_100 | None]
    data_source_id: Mapped[FKDataSource]
    recorded_at: Mapped[datetime]
    recorded_end_at: Mapped[datetime | None]
    parent_external_id: Mapped[str_100 | None]
    zone_offset: Mapped[str_10 | None]
    window_seconds: Mapped[int | None]
    value: Mapped[numeric_unbounded]
    series_type_definition_id: Mapped[FKSeriesTypeDefinition]
    is_daily_total: Mapped[bool | None] # True = pre-aggregated daily total; False = granular intraday samples
    # Circle fork: interval kind and whether the SDK value was already unit-normalised.
    # Server defaults as created by the apple_sample_fidelity migration.
    sample_kind: Mapped[str_10] = mapped_column(default="continuous", server_default="continuous", nullable=False)
    unit_normalized: Mapped[bool] = mapped_column(default=False, server_default=false(), nullable=False)
