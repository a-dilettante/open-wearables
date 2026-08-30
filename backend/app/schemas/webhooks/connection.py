"""Typed payloads for provider-connection webhook events."""

from enum import StrEnum
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict


class ConnectionTransport(StrEnum):
    """How an OW provider connection was established."""

    SDK = "sdk"
    CLOUD = "cloud"


class ConnectionCreatedWebhookData(BaseModel):
    """The stable ``connection.created`` webhook data contract."""

    model_config = ConfigDict(extra="forbid")

    user_id: UUID
    provider: str
    connection_id: UUID
    connected_at: AwareDatetime
    transport: ConnectionTransport
