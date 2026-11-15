"""Circle fork: Garmin Personal connections inside upstream's provider API client.

A Garmin Personal connection (``auth_mode = 'personal_api'``) holds a short-lived bearer that
``personal_auth.personal_access_token`` renews from the owner's API key. It has no refresh token and a real
expiry, which is exactly what upstream's ``no_refresh_token`` revocation looks for, and one Personal endpoint can
refuse requests for days while the key is fine, which is what upstream's ``auth_failing`` revocation looks for. A
false revoke emits ``connection.revoked`` and Circle marks Garmin disconnected, so upstream's client calls in here:

- ``get_valid_token`` returns the Personal bearer straight after loading the connection, ahead of upstream's token
  checks, its refresh lock and its token cache. ``personal_access_token`` takes the same Redis key as upstream's
  ``_refresh_lock`` (``token_refresh_lock:garmin:{user_id}``) and Redis locks are not re-entrant, so it must never
  run inside that lock; the bearer is not cached, as the Personal path renews it under its own rules.
- ``_reload_token_after_401`` has no retry token for a Personal connection (it would take the same lock and could
  cache the bearer), and ``_note_auth_failure`` keeps no ``auth_failing`` clock for one.

The Personal service itself never uses upstream's client; these guard any business Garmin path (a backfill, a FIT
download, the bounded client) that reaches a connection the owner has switched to Personal.
"""

from uuid import UUID

from app.database import DbSession
from app.models import UserConnection

PERSONAL_AUTH_MODE = "personal_api"
PERSONAL_PROVIDER = "garmin"


def is_personal_connection(connection: UserConnection) -> bool:
    return connection.provider == PERSONAL_PROVIDER and connection.auth_mode == PERSONAL_AUTH_MODE


def is_personal_grant(db: DbSession, user_id: UUID, provider_name: str) -> bool:
    """Whether the user's connection to ``provider_name`` is a Garmin Personal one, read from the database."""
    if provider_name != PERSONAL_PROVIDER:
        return False
    auth_mode = (
        db.query(UserConnection.auth_mode)
        .filter(UserConnection.user_id == user_id, UserConnection.provider == provider_name)
        .limit(1)
        .scalar()
    )
    return auth_mode == PERSONAL_AUTH_MODE


def personal_access_token(db: DbSession, user_id: UUID) -> str:
    """The Personal bearer, renewed from the owner's key when it is near expiry; never a revocation."""
    # Deferred: importing the garmin package loads its strategy, which imports upstream's api_client.
    from app.services.providers.garmin.personal_auth import personal_access_token as renew

    return renew(db, user_id)
