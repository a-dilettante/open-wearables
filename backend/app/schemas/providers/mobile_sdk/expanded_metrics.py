# ruff: noqa: N815

"""Circle fork: SDK payload parts for expanded HealthKit metrics and anchored deletions.

Kept out of the upstream ``sync_request`` module, which imports them for its ``MetricRecord``
and ``SyncRequestData`` fields.
"""

from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, model_validator

from app.constants.series_types.sdk import SDKMetricType


class MetricSeriesSample(BaseModel):
    """Expanded readings belonging to one HealthKit quantity record."""

    id: str
    startDate: datetime
    endDate: datetime
    value: Decimal
    unit: str | None

    @model_validator(mode="after")
    def validate_interval_and_value(self) -> "MetricSeriesSample":
        if self.endDate < self.startDate:
            raise ValueError("series sample endDate must be after startDate")
        if not self.value.is_finite():
            raise ValueError("series sample value must be finite")
        return self


class DeletedMetric(BaseModel):
    """Identity of a deleted HealthKit quantity record."""

    id: str
    type: SDKMetricType | str


def require_expanded_identity(record_id: str | None, samples: list[MetricSeriesSample] | None) -> None:
    """An expanded record needs its own id and unique child ids: both key exact replacement."""
    if samples is None:
        return
    if not record_id:
        raise ValueError("expanded metric records require id")
    ids = [sample.id for sample in samples]
    if len(ids) != len(set(ids)):
        raise ValueError("expanded metric child ids must be unique")
