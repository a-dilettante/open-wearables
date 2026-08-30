"""Durable Whoop webhook-resource to recovery-cycle identity."""

from uuid import UUID

from sqlalchemy import Index, UniqueConstraint
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import FKUser, PrimaryKey, str_255


class WhoopRecoveryResourceAlias(BaseDbModel):
    """Resolve a recovery webhook resource ID after Whoop deletes the resource."""

    __tablename__ = "whoop_recovery_resource_alias"
    __table_args__ = (
        UniqueConstraint(
            "user_id",
            "recovery_webhook_resource_id",
            name="uq_whoop_recovery_resource_alias_webhook",
        ),
        Index(
            "ix_whoop_recovery_resource_alias_cycle",
            "user_id",
            "cycle_id",
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    user_id: Mapped[FKUser]
    recovery_webhook_resource_id: Mapped[str_255]
    cycle_id: Mapped[str_255]


__all__ = ["WhoopRecoveryResourceAlias"]
