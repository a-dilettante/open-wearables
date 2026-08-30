"""Existing-event delivery targets for provider-resource invalidations."""

from dataclasses import dataclass
from hashlib import sha256
from typing import Any
from uuid import UUID

from app.constants.webhooks.events import (
    SERIES_TYPE_TO_GRANULAR_EVENT,
    SERIES_TYPE_TO_GROUP_EVENT,
)
from app.repositories.wellness_source_invalidation_repository import (
    InvalidatedEventRecord,
    WellnessSourceInvalidationMutation,
)
from app.schemas.enums import ProviderName
from app.schemas.webhooks.event_types import WebhookEventType
from app.schemas.wellness_source_invalidation import WellnessSourceInvalidationData


@dataclass(frozen=True, slots=True)
class WellnessSourceInvalidationDeliveryTarget:
    event_type: str | None
    discriminator: str
    delivery_idempotency_key: str
    payload: dict[str, object]
    resolution_error: str | None = None


@dataclass(frozen=True, slots=True)
class _FallbackFamilies:
    series_types: tuple[str, ...] = ()
    health_score_categories: tuple[str, ...] = ()
    event_category: str | None = None


_FALLBACK_FAMILIES: dict[tuple[ProviderName, str], _FallbackFamilies] = {
    (ProviderName.OURA, "workout"): _FallbackFamilies(event_category="workout"),
    (ProviderName.OURA, "sleep"): _FallbackFamilies(
        series_types=(
            "heart_rate",
            "heart_rate_variability_rmssd",
            "respiratory_rate",
            "resting_heart_rate",
        ),
        health_score_categories=("sleep",),
        event_category="sleep",
    ),
    (ProviderName.OURA, "daily_sleep"): _FallbackFamilies(
        health_score_categories=("sleep",),
    ),
    (ProviderName.OURA, "daily_readiness"): _FallbackFamilies(
        series_types=(
            "skin_temperature_deviation",
            "skin_temperature_trend_deviation",
        ),
        health_score_categories=("readiness",),
    ),
    (ProviderName.OURA, "daily_activity"): _FallbackFamilies(
        series_types=("steps", "energy", "distance_walking_running", "active_time"),
        health_score_categories=("activity",),
    ),
    (ProviderName.OURA, "daily_spo2"): _FallbackFamilies(
        series_types=("oxygen_saturation", "breathing_disturbance_index"),
    ),
    (ProviderName.OURA, "daily_cardiovascular_age"): _FallbackFamilies(
        series_types=("cardiovascular_age",),
    ),
    (ProviderName.OURA, "vo2_max"): _FallbackFamilies(series_types=("vo2_max",)),
    (ProviderName.WHOOP, "workout"): _FallbackFamilies(
        health_score_categories=("strain",),
        event_category="workout",
    ),
    (ProviderName.WHOOP, "sleep"): _FallbackFamilies(
        health_score_categories=("sleep",),
        event_category="sleep",
    ),
    (ProviderName.WHOOP, "recovery"): _FallbackFamilies(
        series_types=(
            "resting_heart_rate",
            "heart_rate_variability_rmssd",
            "oxygen_saturation",
            "skin_temperature",
        ),
        health_score_categories=("recovery",),
    ),
}


def _event_id(
    *,
    receipt_id: UUID,
    revision: int,
    event_type: str | None,
    discriminator: str,
) -> str:
    logical_target = f"{event_type or 'unresolved'}\x1f{discriminator}"
    digest = sha256(logical_target.encode()).hexdigest()[:24]
    return f"wellness-invalidation.{receipt_id}.{revision}.{digest}"


def _target(
    *,
    receipt: WellnessSourceInvalidationData,
    event_type: str | None,
    discriminator: str,
    payload: dict[str, object],
    resolution_error: str | None = None,
) -> WellnessSourceInvalidationDeliveryTarget:
    return WellnessSourceInvalidationDeliveryTarget(
        event_type=event_type,
        discriminator=discriminator,
        delivery_idempotency_key=_event_id(
            receipt_id=receipt.receipt_id,
            revision=receipt.revision,
            event_type=event_type,
            discriminator=discriminator,
        ),
        payload=payload,
        resolution_error=resolution_error,
    )


def _base_data(
    *,
    user_id: UUID,
    provider: ProviderName,
    receipt: WellnessSourceInvalidationData,
) -> dict[str, Any]:
    return {
        "change_kind": "invalidated",
        "user_id": str(user_id),
        "provider": provider.value,
        "invalidation": receipt.model_dump(mode="json"),
    }


def _resolved_target(
    *,
    receipt: WellnessSourceInvalidationData,
    event_type: str,
    discriminator: str,
    data: dict[str, Any],
) -> WellnessSourceInvalidationDeliveryTarget:
    return _target(
        receipt=receipt,
        event_type=event_type,
        discriminator=discriminator,
        payload={"type": event_type, "data": data},
    )


def _series_targets(
    *,
    receipt: WellnessSourceInvalidationData,
    series_type: str,
    base_data: dict[str, Any],
) -> list[WellnessSourceInvalidationDeliveryTarget]:
    group_event = SERIES_TYPE_TO_GROUP_EVENT.get(series_type)
    granular_event = SERIES_TYPE_TO_GRANULAR_EVENT.get(series_type)
    event_types = list(dict.fromkeys(str(value) for value in (group_event, granular_event) if value))
    if not event_types:
        return [
            _target(
                receipt=receipt,
                event_type=None,
                discriminator=f"unresolved:series:{series_type}",
                payload={"data": base_data},
                resolution_error="unsupported_series_family",
            )
        ]

    data = {
        **base_data,
        "series_type": series_type,
    }
    return [
        _resolved_target(
            receipt=receipt,
            event_type=event_type,
            discriminator=f"series:{series_type}:{event_type}",
            data=data,
        )
        for event_type in event_types
    ]


def _health_score_target(
    *,
    receipt: WellnessSourceInvalidationData,
    category: str,
    base_data: dict[str, Any],
) -> WellnessSourceInvalidationDeliveryTarget:
    event_type = WebhookEventType.RECOVERY_SCORE_CREATED.value
    return _resolved_target(
        receipt=receipt,
        event_type=event_type,
        discriminator=f"health-score:{category}:{event_type}",
        data={
            **base_data,
            "series_type": f"{category}_score",
        },
    )


def _event_record_target(
    *,
    receipt: WellnessSourceInvalidationData,
    category: str,
    base_data: dict[str, Any],
    record: InvalidatedEventRecord | None,
) -> WellnessSourceInvalidationDeliveryTarget:
    event_type = {
        "sleep": WebhookEventType.SLEEP_CREATED.value,
        "workout": WebhookEventType.WORKOUT_CREATED.value,
    }.get(category)
    if event_type is None:
        return _target(
            receipt=receipt,
            event_type=None,
            discriminator=f"unresolved:event:{category}",
            payload={"data": base_data},
            resolution_error="unsupported_event_family",
        )

    data = dict(base_data)
    discriminator = f"event:{category}:fallback"
    if record is not None:
        discriminator = f"event:{category}:{record.id}"
    return _resolved_target(
        receipt=receipt,
        event_type=event_type,
        discriminator=discriminator,
        data=data,
    )


def build_wellness_source_invalidation_delivery_targets(
    *,
    user_id: UUID,
    provider: ProviderName,
    resource_type: str,
    receipt: WellnessSourceInvalidationData,
    mutation: WellnessSourceInvalidationMutation,
) -> list[WellnessSourceInvalidationDeliveryTarget]:
    """Build deterministic existing-event fanout, including zero-inventory fallbacks."""
    base_data = _base_data(user_id=user_id, provider=provider, receipt=receipt)
    targets: dict[str, WellnessSourceInvalidationDeliveryTarget] = {}
    fallback = _FALLBACK_FAMILIES.get((provider, resource_type))

    if fallback is not None:
        for series_type in fallback.series_types:
            for target in _series_targets(
                receipt=receipt,
                series_type=series_type,
                base_data=base_data,
            ):
                targets[target.discriminator] = target
        for category in fallback.health_score_categories:
            target = _health_score_target(
                receipt=receipt,
                category=category,
                base_data=base_data,
            )
            targets[target.discriminator] = target
        if fallback.event_category and not any(
            record.category == fallback.event_category for record in mutation.event_records
        ):
            target = _event_record_target(
                receipt=receipt,
                category=fallback.event_category,
                base_data=base_data,
                record=None,
            )
            targets[target.discriminator] = target

    for family in mutation.series_families:
        for target in _series_targets(
            receipt=receipt,
            series_type=family.series_type,
            base_data=base_data,
        ):
            targets[target.discriminator] = target
    for family in mutation.health_score_families:
        target = _health_score_target(
            receipt=receipt,
            category=family.category,
            base_data=base_data,
        )
        targets[target.discriminator] = target
    for record in mutation.event_records:
        target = _event_record_target(
            receipt=receipt,
            category=record.category,
            base_data=base_data,
            record=record,
        )
        targets[target.discriminator] = target

    if not targets:
        target = _target(
            receipt=receipt,
            event_type=None,
            discriminator="unresolved:resource",
            payload={"data": base_data},
            resolution_error="unsupported_resource_type",
        )
        targets[target.discriminator] = target
    return [targets[discriminator] for discriminator in sorted(targets)]


__all__ = [
    "WellnessSourceInvalidationDeliveryTarget",
    "build_wellness_source_invalidation_delivery_targets",
]
