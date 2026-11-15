"""Circle fork: ``workout.updated`` and ``workout.deleted``, the lifecycle beyond upstream's ``workout.created``.

A workout with a source-owned identity (a HealthKit UUID) is corrected in place, tombstoned and
revived under one id, so consumers need more than a single creation event. Kept out of the
upstream ``events`` module; dispatch goes through its ``_dispatch``.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from typing import Any
from uuid import UUID

from app.schemas.webhooks.event_types import WebhookEventType
from app.services.outgoing_webhooks.events import _dispatch, _safe_key


@dataclass(frozen=True)
class WorkoutRestoration:
    """A tombstoned workout coming back, stamped so a consumer can order it.

    ``prior_deleted_at`` is the exact tombstone this revival cleared, as the
    ``workout.deleted`` event announced it (``None`` when the batch path could
    not observe it). ``restored_at`` is always later than that tombstone: the
    source stamps a tombstone with its own device clock, so a revival taken from
    the server clock alone could sort *before* the deletion it undoes.
    """

    restored_at: datetime
    prior_deleted_at: datetime | None

    @classmethod
    def after(cls, prior_deleted_at: datetime | None, now: datetime) -> WorkoutRestoration:
        restored_at = now
        if prior_deleted_at is not None and prior_deleted_at.tzinfo is None:
            prior_deleted_at = prior_deleted_at.replace(tzinfo=timezone.utc)
        if prior_deleted_at is not None and restored_at <= prior_deleted_at:
            restored_at = prior_deleted_at + timedelta(microseconds=1)
        return cls(restored_at=restored_at, prior_deleted_at=prior_deleted_at)

    def as_payload(self) -> dict[str, str | None]:
        return {
            "restored_at": self.restored_at.isoformat(),
            "prior_deleted_at": self.prior_deleted_at.isoformat() if self.prior_deleted_at else None,
        }


def _workout_payload_key(event_type: str, record_id: UUID, data: dict[str, Any]) -> str:
    """Idempotency key for a repeatable workout event.

    ``workout.created`` fires once per record, so upstream keys it by id alone. A
    workout can be corrected or deleted more than once, so these keys carry a
    digest of the payload: an identical re-emission is still deduplicated, while
    a genuinely different revision is delivered.
    """
    digest = sha256(json.dumps(data, sort_keys=True, default=str).encode()).hexdigest()[:16]
    return _safe_key(f"{event_type}.{record_id}.{digest}")


def on_workout_updated(
    *,
    record_id: UUID,
    user_id: UUID,
    provider: str,
    device: str | None,
    workout_type: str | None,
    start_time: str,
    end_time: str,
    zone_offset: str | None,
    duration_seconds: float | None,
    calories_kcal: float | None = None,
    distance_meters: float | None = None,
    avg_heart_rate_bpm: int | None = None,
    max_heart_rate_bpm: int | None = None,
    elevation_gain_meters: float | None = None,
    avg_pace_sec_per_km: int | None = None,
    sync: dict[str, str] | None = None,
    restoration: WorkoutRestoration | None = None,
) -> None:
    """The same workout, corrected or restored.

    The payload of ``workout.created``, plus ``restored_at`` / ``prior_deleted_at``
    when the update brought a tombstoned workout back.
    """
    data: dict[str, Any] = {
        "id": str(record_id),
        "user_id": str(user_id),
        "type": workout_type,
        "start_time": start_time,
        "end_time": end_time,
        "zone_offset": zone_offset,
        "duration_seconds": duration_seconds,
        "source": {"provider": provider, "device": device},
        "calories_kcal": calories_kcal,
        "distance_meters": distance_meters,
        "avg_heart_rate_bpm": avg_heart_rate_bpm,
        "max_heart_rate_bpm": max_heart_rate_bpm,
        "avg_pace_sec_per_km": avg_pace_sec_per_km,
        "elevation_gain_meters": elevation_gain_meters,
    }
    if restoration is not None:
        # Only a revival carries these, so every other workout payload (and its
        # idempotency digest) is unchanged.
        data = {**data, **restoration.as_payload()}
    _dispatch(
        WebhookEventType.WORKOUT_UPDATED,
        # ``sync`` names the run that carried the event, not the workout, so it
        # stays out of the digest: the same revision replayed by a later run is
        # still one delivery.
        {"type": WebhookEventType.WORKOUT_UPDATED, "data": {**data, "sync": sync}},
        idempotency_key=_workout_payload_key(WebhookEventType.WORKOUT_UPDATED, record_id, data),
        channels=[f"user.{user_id}"],
    )


def on_workout_deleted(
    *,
    record_id: UUID,
    user_id: UUID,
    provider: str,
    data_source_id: UUID | None,
    external_id: str | None,
    deleted_at: str,
    sync: dict[str, str] | None = None,
) -> None:
    """The source says this workout is gone. The id stays valid - it may come back."""
    data = {
        "id": str(record_id),
        "user_id": str(user_id),
        "external_id": external_id,
        "data_source_id": str(data_source_id) if data_source_id else None,
        "source": {"provider": provider},
        "deleted_at": deleted_at,
    }
    _dispatch(
        WebhookEventType.WORKOUT_DELETED,
        {"type": WebhookEventType.WORKOUT_DELETED, "data": {**data, "sync": sync}},
        idempotency_key=_workout_payload_key(WebhookEventType.WORKOUT_DELETED, record_id, data),
        channels=[f"user.{user_id}"],
    )
