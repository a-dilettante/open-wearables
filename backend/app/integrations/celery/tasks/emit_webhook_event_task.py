"""Celery task that emits outgoing webhook events via Svix.

Called asynchronously after data is saved to the database so the
request / ingestion path is never blocked by webhook delivery.
"""

from __future__ import annotations

from logging import getLogger
from typing import Any
from uuid import UUID

from celery import shared_task

from app.database import SessionLocal
from app.services import developer_service
from app.services.outgoing_webhooks import svix as svix_service

logger = getLogger(__name__)

_PAGE_SIZE = 100


@shared_task(
    name="app.integrations.celery.tasks.emit_webhook_event_task.deliver_webhook_event",
    bind=True,
    max_retries=5,
    default_retry_delay=30,
    acks_late=True,
    reject_on_worker_lost=True,
    queue="webhook_delivery",
)
def deliver_webhook_event(
    self: Any,
    developer_id: str,
    developer_email: str,
    event_type: str,
    payload: dict[str, Any],
    *,
    channels: list[str] | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Send one webhook event to one developer's Svix application."""
    if not svix_service.is_enabled():
        logger.debug("Svix is not configured — skipping webhook dispatch for event %s", event_type)
        return {"event_type": event_type, "developer_id": developer_id, "sent": 0, "errors": []}

    svix_service.ensure_application(developer_id, developer_email)
    result = svix_service.send(
        event_type,
        developer_id,
        payload,
        channels=channels,
        idempotency_key=idempotency_key,
    )
    if result is None:
        exc = RuntimeError(f"Webhook delivery failed for developer {developer_id} [event={event_type}]")
        logger.warning(
            "Webhook delivery failed for developer %s on event %s; scheduling retry",
            developer_id,
            event_type,
        )
        raise self.retry(exc=exc)

    return {"event_type": event_type, "developer_id": developer_id, "sent": 1, "errors": []}


@shared_task(
    name="app.integrations.celery.tasks.emit_webhook_event_task.emit_webhook_event",
    bind=True,
    max_retries=2,
    default_retry_delay=5,
    acks_late=True,
    reject_on_worker_lost=True,
    queue="webhook_delivery",
)
def emit_webhook_event(
    self: Any,
    event_type: str,
    payload: dict[str, Any],
    *,
    channels: list[str] | None = None,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Queue a webhook delivery task for every developer's Svix application.

    In a single-developer self-hosted deployment this broadcasts to one
    application.  Multi-developer scoping (developer_id on User) can be
    added later to narrow the audience.
    """
    if not svix_service.is_enabled():
        logger.debug("Svix is not configured — skipping webhook dispatch for event %s", event_type)
        return {"event_type": event_type, "queued": 0, "sent": 0, "errors": []}

    queued = 0
    with SessionLocal() as db:
        last_id: UUID | None = None
        while True:
            batch = developer_service.crud.get_page_after_id(db, after_id=last_id, limit=_PAGE_SIZE)
            for dev in batch:
                deliver_webhook_event.apply_async(
                    args=[str(dev.id), str(dev.email), event_type, payload],
                    kwargs={"channels": channels, "idempotency_key": idempotency_key},
                    queue="webhook_delivery",
                )
                queued += 1
            if len(batch) < _PAGE_SIZE:
                break
            last_id = batch[-1].id

    return {"event_type": event_type, "queued": queued, "sent": queued, "errors": []}
