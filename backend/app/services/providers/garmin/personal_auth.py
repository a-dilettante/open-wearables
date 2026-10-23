"""Owner binding and API-key bearer renewal, isolated from business OAuth."""

from datetime import datetime, timedelta, timezone
from uuid import UUID

from fastapi import HTTPException
from sqlalchemy.orm import Session

from app.config import settings
from app.integrations.redis_client import get_redis_client
from app.repositories.garmin_personal_repository import personal_repository
from app.schemas.auth import ConnectionStatus
from app.services.providers.garmin.personal_client import GarminPersonalClient, GarminPersonalError


def require_personal_owner(user_id: UUID) -> None:
    if settings.garmin_personal_owner_id != user_id or not settings.garmin_personal_api_key:
        raise HTTPException(404, "Garmin Personal API is not configured for this owner")


def personal_client(user_id: UUID) -> GarminPersonalClient:
    require_personal_owner(user_id)
    return GarminPersonalClient(settings.garmin_personal_api_key.get_secret_value())


def personal_access_token(db: Session, user_id: UUID, force: bool = False) -> str:
    require_personal_owner(user_id)
    redis = get_redis_client()
    with redis.lock(f"token_refresh_lock:garmin:{user_id}", timeout=90, blocking_timeout=15):
        connection = personal_repository.connection(db, user_id)
        if connection is not None:
            db.refresh(connection)
        if connection is None or connection.auth_mode != "personal_api" or connection.status != ConnectionStatus.ACTIVE:
            raise HTTPException(401, "Garmin Personal API is disconnected")
        expiry = connection.token_expires_at
        if expiry and expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=timezone.utc)
        if (
            not force
            and connection.access_token
            and expiry
            and expiry > datetime.now(timezone.utc) + timedelta(minutes=5)
        ):
            return connection.access_token
        try:
            token = personal_client(user_id).obtain_token()
        except GarminPersonalError as error:
            if error.status_code in {401, 403}:
                personal_repository.expire(db, user_id)
            raise
        connection.access_token = token.access_token
        connection.token_expires_at = token.expires_at
        connection.updated_at = datetime.now(timezone.utc)
        db.commit()
        return token.access_token
