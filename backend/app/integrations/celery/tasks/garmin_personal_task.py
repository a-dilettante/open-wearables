"""Serial bounded Garmin Personal batches with one queued chain per owner/lane."""

from uuid import UUID

from celery import shared_task
from fastapi import HTTPException
from redis.exceptions import LockError

from app.config import settings
from app.constants.celery_tasks import CeleryQueue, CeleryTask
from app.database import SessionLocal
from app.integrations.redis_client import get_redis_client
from app.repositories.garmin_personal_repository import personal_repository
from app.services.providers.garmin.personal_service import personal_service

_RELEASE = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) end return 0"


@shared_task(name=CeleryTask.GARMIN_PERSONAL_SYNC)
def sync_garmin_personal(user_id: str, historical: bool = True, job_id: str | None = None) -> dict[str, int | bool]:
    redis = get_redis_client()
    gate = f"garmin_personal_queued:{user_id}:{'historical' if historical else 'live'}"
    if job_id:
        current = redis.get(gate)
        if current and (current.decode() if isinstance(current, bytes) else str(current)) != job_id:
            return {"superseded": True}
        redis.set(gate, job_id, ex=900)
    kwargs = {"user_id": user_id, "historical": historical, "job_id": job_id}
    with SessionLocal() as db:
        try:
            result = personal_service.run_batch(db, UUID(user_id), historical)
        except LockError:
            sync_garmin_personal.apply_async(kwargs=kwargs, countdown=30, queue=CeleryQueue.GARMIN_SYNC)
            return {"busy": True}
        except HTTPException as error:
            if job_id:
                redis.eval(_RELEASE, 1, gate, job_id)
            if error.status_code in {401, 404, 409}:
                return {"connected": False}
            raise
        except Exception:
            if job_id:
                redis.eval(_RELEASE, 1, gate, job_id)
            raise
    if result.pending:
        sync_garmin_personal.apply_async(kwargs=kwargs, countdown=result.retry_after, queue=CeleryQueue.GARMIN_SYNC)
    elif job_id:
        redis.eval(_RELEASE, 1, gate, job_id)
    return {"processed": result.processed, "pending": result.pending}


@shared_task(name=CeleryTask.GARMIN_PERSONAL_PERIODIC)
def poll_garmin_personal() -> dict[str, bool]:
    if not settings.garmin_personal_sync_enabled or settings.garmin_personal_owner_id is None:
        return {"enabled": False}
    with SessionLocal() as db:
        status = personal_service.status(db, settings.garmin_personal_owner_id)
        if not status.connected:
            return {"connected": False}
        personal_service.enqueue(db, settings.garmin_personal_owner_id, historical=False)
        historical = personal_repository.checkpoints(db, settings.garmin_personal_owner_id, "historical")
        if any(row.status in {"pending", "running"} for row in historical):
            # The queue gate reuses a healthy chain; once its lease expires,
            # durable pending rows recover a lost worker/ETA continuation.
            personal_service.enqueue(db, settings.garmin_personal_owner_id, historical=True)
    return {"queued": True}
