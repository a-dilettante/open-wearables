from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, computed_field

from app.constants.devices_map import resolve_device_name
from app.schemas.enums import DeviceType


class SourceMetadata(BaseModel):
    # ``provider`` is the integration the data arrived through (apple, garmin, ...).
    # ``source`` is the writer inside that integration - a third-party app name for
    # HealthKit/Health Connect data ("Connect", "Zepp Life"), or the provider key
    # itself for native API integrations.
    provider: str = Field(..., example="apple")
    source: str | None = Field(None, description="Stable writer app or bundle identifier")
    device: str | None = Field(None, description="Stable provider device identifier, when supplied")
    device_type: DeviceType | None = Field(None, example="phone")
    source_name: str | None = Field(None, description="Mutable writer display name")
    device_model: str | None = Field(None, example="iPhone15,2")
    upstream_source_key: str | None = Field(None, description="OW lineage key; not a selection-policy key")
    recording_method: str | None = None

    @computed_field
    @property
    def device_name(self) -> str | None:
        """Marketing name for ``device``, derived so it cannot drift from the raw model."""
        return resolve_device_name(self.device_model)


class TimeseriesMetadata(BaseModel):
    resolution: Literal["raw", "1min", "5min", "15min", "1hour"] | None = None
    sample_count: int | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None
