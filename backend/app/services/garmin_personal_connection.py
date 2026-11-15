"""Circle fork: what a user's disconnect and purge do to a Garmin Personal connection.

Called from upstream's ``UserConnectionService``. A Personal disconnect waits for the owner's running sync and
bearer renewal (the same Redis keys ``personal_service`` and ``personal_auth`` take), so neither writes after the
connection is revoked; afterwards it stops the durable scan and drops its queue gates. A Garmin purge also deletes
the Personal archive. Lives outside the ``garmin`` package, whose import loads the business strategy.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from uuid import UUID

from fastapi import HTTPException
from redis.exceptions import LockError

from app.database import DbSession
from app.integrations.redis_client import get_redis_client
from app.models import UserConnection
from app.repositories.garmin_personal_repository import personal_repository
from app.services.providers.api_client_personal import PERSONAL_PROVIDER, is_personal_connection

SYNC_LOCK_TIMEOUT_SECONDS = 900
TOKEN_LOCK_TIMEOUT_SECONDS = 90
LOCK_WAIT_SECONDS = 10


@contextmanager
def disconnect_locks(connection: UserConnection | None, user_id: UUID) -> Iterator[None]:
    """Hold the Personal sync and bearer locks around a disconnect; nothing for any other connection."""
    if connection is None or not is_personal_connection(connection):
        yield
        return
    redis = get_redis_client()
    try:
        with (
            redis.lock(
                f"garmin_personal_sync:{user_id}", timeout=SYNC_LOCK_TIMEOUT_SECONDS, blocking_timeout=LOCK_WAIT_SECONDS
            ),
            redis.lock(
                f"token_refresh_lock:garmin:{user_id}",
                timeout=TOKEN_LOCK_TIMEOUT_SECONDS,
                blocking_timeout=LOCK_WAIT_SECONDS,
            ),
        ):
            yield
    except LockError:
        raise HTTPException(409, "Garmin sync is busy; retry disconnecting shortly") from None


def after_disconnect(db: DbSession, connection: UserConnection | None, user_id: UUID) -> None:
    """Stop a revoked Personal connection's scan and drop its queued chains."""
    if connection is None or not is_personal_connection(connection):
        return
    personal_repository.stop(db, user_id)
    get_redis_client().delete(f"garmin_personal_queued:{user_id}:live", f"garmin_personal_queued:{user_id}:historical")


def purge(db: DbSession, user_id: UUID, provider: str) -> None:
    """A Garmin purge deletes the Personal archive too, whichever transport the connection used."""
    if provider == PERSONAL_PROVIDER:
        personal_repository.purge(db, user_id)
