"""Circle fork: drop a Strava webhook POST that is not addressed to our push subscription.

Strava signs no webhook delivery. Every genuine delivery carries the ``subscription_id`` of the
app's push subscription (Strava allows one per app), which only Strava and we know; we hold it in
``settings.strava_webhook_subscription_id`` (``STRAVA_WEBHOOK_SUBSCRIPTION_ID``). The check reads
the raw JSON body, before any schema coercion, connection lookup, Strava fetch, delete or
deauthorize, and never calls Strava.

Event kinds follow ``StravaWebhookHandler.process_payload``: ``athlete``/``delete`` deauthorizes,
``activity``/``delete`` deletes, ``activity``/``create`` and ``activity``/``update`` fetch the
activity; anything else is ignored by the handler (``other`` here).

Decision table
--------------
Setting configured:
    accept only when ``subscription_id`` is a JSON integer (not a bool, not a float such as
    ``42.0``, not a string, even a numeric one) equal to the setting; reject otherwise, for every
    event kind.
Setting NOT configured (fail closed only where a forgery is destructive):
    activity delete, athlete deauthorize: reject.
    activity create/update and ``other``: accept, logging a warning once per process. A forged
    create/update can only make OW fetch the claimed activity with that athlete's own token.

A rejected delivery gets the same 200 body as an accepted one, so Strava does not retry a
misrouted genuine delivery and a forger learns nothing about the subscription id. A body that is
not a JSON object is left to the handler, which answers 400 as upstream does.
"""

import json
import logging
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from functools import cache

from app.config import settings
from app.utils.structured_logging import log_structured

logger = logging.getLogger(__name__)

PROVIDER = "strava"

# Identical to StravaWebhookHandler.dispatch's answer, so acceptance is not observable.
REJECTED_DELIVERY_RESPONSE: Mapping[str, str] = {"status": "accepted"}


class StravaEventKind(StrEnum):
    ACTIVITY_CREATE = "activity_create"
    ACTIVITY_UPDATE = "activity_update"
    ACTIVITY_DELETE = "activity_delete"
    ATHLETE_DEAUTHORIZE = "athlete_deauthorize"
    OTHER = "other"


DESTRUCTIVE_KINDS = frozenset({StravaEventKind.ACTIVITY_DELETE, StravaEventKind.ATHLETE_DEAUTHORIZE})

_ACTIVITY_KINDS: Mapping[str, StravaEventKind] = {
    "create": StravaEventKind.ACTIVITY_CREATE,
    "update": StravaEventKind.ACTIVITY_UPDATE,
    "delete": StravaEventKind.ACTIVITY_DELETE,
}


class RejectReason(StrEnum):
    SUBSCRIPTION_MISMATCH = "subscription_mismatch"
    SUBSCRIPTION_MISSING = "subscription_missing"
    SUBSCRIPTION_NOT_INTEGER = "subscription_not_integer"
    SUBSCRIPTION_UNCONFIGURED_DESTRUCTIVE = "subscription_unconfigured_destructive"


@dataclass(frozen=True)
class DeliveryDecision:
    kind: StravaEventKind
    reject_reason: RejectReason | None = None


def classify_event(raw: Mapping[str, object]) -> StravaEventKind:
    """Name the action ``process_payload`` would take for this raw event."""
    object_type = raw.get("object_type")
    aspect_type = raw.get("aspect_type")
    if not isinstance(aspect_type, str):
        return StravaEventKind.OTHER
    if object_type == "activity":
        return _ACTIVITY_KINDS.get(aspect_type, StravaEventKind.OTHER)
    if object_type == "athlete" and aspect_type == "delete":
        return StravaEventKind.ATHLETE_DEAUTHORIZE
    return StravaEventKind.OTHER


def _subscription_reject_reason(raw: Mapping[str, object], expected: int) -> RejectReason | None:
    claimed = raw.get("subscription_id")
    if claimed is None:
        return RejectReason.SUBSCRIPTION_MISSING
    if isinstance(claimed, bool) or not isinstance(claimed, int):
        return RejectReason.SUBSCRIPTION_NOT_INTEGER
    if claimed != expected:
        return RejectReason.SUBSCRIPTION_MISMATCH
    return None


def decide_delivery(raw: Mapping[str, object], expected_subscription_id: int | None) -> DeliveryDecision:
    """Accept or reject a raw Strava event against our subscription id (see the module table)."""
    kind = classify_event(raw)
    if expected_subscription_id is not None:
        return DeliveryDecision(kind, _subscription_reject_reason(raw, expected_subscription_id))
    if kind in DESTRUCTIVE_KINDS:
        return DeliveryDecision(kind, RejectReason.SUBSCRIPTION_UNCONFIGURED_DESTRUCTIVE)
    return DeliveryDecision(kind)


@cache
def warn_unconfigured_once() -> None:
    """Log, once per process, that create/update events are accepted without a subscription check."""
    log_structured(
        logger,
        "warning",
        "STRAVA_WEBHOOK_SUBSCRIPTION_ID is not set: accepting Strava activity create/update unchecked "
        "and dropping activity delete and athlete deauthorize events",
        provider=PROVIDER,
        action="webhook_subscription_unconfigured",
    )


def _parse_object(body: bytes) -> Mapping[str, object] | None:
    try:
        parsed = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    return parsed if isinstance(parsed, dict) else None


def screen_delivery(body: bytes) -> dict[str, str] | None:
    """Return the 200 body for a rejected delivery, or None to let the handler process it.

    Never logs the payload, owner id, object id or either subscription id.
    """
    raw = _parse_object(body)
    if raw is None:
        return None
    expected = settings.strava_webhook_subscription_id
    decision = decide_delivery(raw, expected)
    reason = decision.reject_reason
    if reason is None:
        if expected is None:
            warn_unconfigured_once()
        return None
    log_structured(
        logger,
        "warning",
        "Rejected Strava webhook delivery not addressed to our push subscription",
        provider=PROVIDER,
        action="webhook_delivery_rejected",
        event_kind=decision.kind.value,
        reason=reason.value,
        subscription_configured=expected is not None,
    )
    return dict(REJECTED_DELIVERY_RESPONSE)
