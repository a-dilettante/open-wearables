"""Circle fork: the ``workout.detail.updated`` webhook and its outbox acknowledgement.

Kept out of the upstream ``events`` module and emit task; the emit task carries only the
acknowledgement hook.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import select

from app.database import SessionLocal
from app.models import WorkoutDetailRevisionOutbox
from app.schemas.webhooks.event_types import WebhookEventType
from app.services.outgoing_webhooks.events import _dispatch

_IDEMPOTENCY_PREFIX = f"{WebhookEventType.WORKOUT_DETAIL_UPDATED}."
_ACK_KEYS = (
    "user_id",
    "event_record_id",
    "generation_number",
    "root_content_hash",
    "schema_version",
    "provider",
)


def on_workout_detail_updated(*, outbox_id: UUID, payload: dict[str, Any]) -> None:
    """Enqueue one durable owned-detail revision without exposing health samples.

    Enqueueing is not delivery: the emit task acknowledges the outbox row once every application
    accepted the event.
    """
    user_id = payload.get("user_id")
    if not user_id:
        return
    event_payload = {
        "type": WebhookEventType.WORKOUT_DETAIL_UPDATED,
        "data": {
            "user_id": user_id,
            "event_record_id": payload.get("event_record_id"),
            "generation_number": payload.get("generation_number"),
            "root_content_hash": payload.get("root_content_hash"),
            "schema_version": payload.get("schema_version"),
            "provider": payload.get("provider", "apple"),
            "deleted": bool(payload.get("deleted", False)),
            # Present on a retraction only: the tombstone's own time, so a
            # consumer can tell it from a later restore.
            "deleted_at": payload.get("deleted_at"),
        },
    }
    _dispatch(
        WebhookEventType.WORKOUT_DETAIL_UPDATED,
        event_payload,
        idempotency_key=f"{_IDEMPOTENCY_PREFIX}{outbox_id}",
        channels=[f"user.{user_id}"],
    )


def ack_workout_detail_outbox(event_type: str, idempotency_key: str | None, payload: dict[str, Any]) -> None:
    """Acknowledge only the exact committed revision after successful fanout."""
    if event_type != WebhookEventType.WORKOUT_DETAIL_UPDATED or not idempotency_key:
        return
    if not idempotency_key.startswith(_IDEMPOTENCY_PREFIX):
        return
    try:
        outbox_id = UUID(idempotency_key[len(_IDEMPOTENCY_PREFIX) :])
    except ValueError:
        return
    data = payload.get("data") if isinstance(payload, dict) else None
    if payload.get("type") != WebhookEventType.WORKOUT_DETAIL_UPDATED or not isinstance(data, dict):
        return
    with SessionLocal() as db:
        row = db.scalar(
            select(WorkoutDetailRevisionOutbox).where(WorkoutDetailRevisionOutbox.id == outbox_id).with_for_update()
        )
        if row is None or row.delivered_at is not None:
            return
        if any(key not in data or data.get(key) != row.payload.get(key) for key in _ACK_KEYS):
            return
        if bool(data.get("deleted", False)) != (row.event_type == "deleted"):
            return
        row.delivered_at = datetime.now(timezone.utc)
        db.commit()
