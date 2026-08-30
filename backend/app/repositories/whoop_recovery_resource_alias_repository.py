"""Durable local resolution for Whoop recovery webhook identities."""

from uuid import UUID, uuid4

from sqlalchemy import text

from app.database import DbSession
from app.models.whoop_recovery_resource_alias import WhoopRecoveryResourceAlias


class WhoopRecoveryResourceAliasConflictError(RuntimeError):
    """Whoop attempted to remap one webhook resource to another cycle."""


class WhoopRecoveryResourceAliasRepository:
    @staticmethod
    def _lock_identity(db_session: DbSession, *, user_id: UUID, resource_id: str) -> None:
        bind = db_session.get_bind()
        if bind.dialect.name != "postgresql":
            return
        db_session.execute(
            text("SELECT pg_advisory_xact_lock(hashtextextended(:identity, 0))"),
            {"identity": f"whoop-recovery-alias\x1f{user_id}\x1f{len(resource_id)}:{resource_id}"},
        )

    def ensure(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        recovery_webhook_resource_id: str,
        cycle_id: str,
    ) -> WhoopRecoveryResourceAlias:
        resource_id = recovery_webhook_resource_id.strip()
        canonical_cycle_id = cycle_id.strip()
        if not resource_id or len(resource_id) > 255:
            raise ValueError("Whoop recovery webhook resource ID must be 1-255 characters")
        if not canonical_cycle_id or len(canonical_cycle_id) > 255:
            raise ValueError("Whoop recovery cycle ID must be 1-255 characters")

        self._lock_identity(db_session, user_id=user_id, resource_id=resource_id)
        existing = (
            db_session.query(WhoopRecoveryResourceAlias)
            .filter(
                WhoopRecoveryResourceAlias.user_id == user_id,
                WhoopRecoveryResourceAlias.recovery_webhook_resource_id == resource_id,
            )
            .with_for_update()
            .populate_existing()
            .one_or_none()
        )
        if existing is not None:
            if existing.cycle_id != canonical_cycle_id:
                raise WhoopRecoveryResourceAliasConflictError(
                    "Whoop recovery webhook resource conflicts with its stored cycle"
                )
            return existing

        alias = WhoopRecoveryResourceAlias(
            id=uuid4(),
            user_id=user_id,
            recovery_webhook_resource_id=resource_id,
            cycle_id=canonical_cycle_id,
        )
        db_session.add(alias)
        db_session.flush()
        return alias

    def resolve_cycle_id(
        self,
        db_session: DbSession,
        *,
        user_id: UUID,
        recovery_webhook_resource_id: str,
    ) -> str | None:
        alias = (
            db_session.query(WhoopRecoveryResourceAlias)
            .filter(
                WhoopRecoveryResourceAlias.user_id == user_id,
                WhoopRecoveryResourceAlias.recovery_webhook_resource_id == recovery_webhook_resource_id,
            )
            .populate_existing()
            .one_or_none()
        )
        return alias.cycle_id if alias is not None else None


__all__ = [
    "WhoopRecoveryResourceAliasConflictError",
    "WhoopRecoveryResourceAliasRepository",
]
