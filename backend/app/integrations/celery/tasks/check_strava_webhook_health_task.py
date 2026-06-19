"""Periodic health check for the Strava push_subscription.

Strava can unilaterally drop the app-level subscription after sustained
delivery failures (e.g. callback URL unreachable during an outage).
There is no inbound signal when this happens — webhooks just stop
arriving. This task probes Strava every few minutes and re-registers
the subscription if it is missing or pointed at a stale callback URL.
"""

import asyncio
from logging import getLogger

from celery import Task, shared_task

from app.config import settings
from app.schemas.responses.incoming_webhooks import StravaWebhookSubscription
from app.services.providers.strava.webhook_service import strava_webhook_service
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)

_STRAVA_WEBHOOK_PATH = "/api/v1/strava/webhooks"


def _expected_callback_url() -> str | None:
    base = (settings.api_base_url or "").rstrip("/")
    if not base:
        return None
    return f"{base}{_STRAVA_WEBHOOK_PATH}"


async def _check_and_repair(expected_url: str) -> dict:
    subs = await strava_webhook_service.list_subscriptions()
    current = subs[0] if subs else None

    if isinstance(current, StravaWebhookSubscription):
        if current.callback_url == expected_url:
            return {"status": "healthy", "subscription_id": current.id}
        action = "drifted"
        current_url = current.callback_url
    else:
        action = "missing"
        current_url = None

    log_structured(
        logger,
        "warning",
        "Strava webhook subscription needs repair",
        provider="strava",
        action=f"strava_webhook_subscription_{action}",
        current_callback_url=current_url,
        expected_callback_url=expected_url,
    )
    result = await strava_webhook_service.register_subscriptions(expected_url)
    return {"status": "repaired", "reason": action, "result": result}


@shared_task(
    bind=True,
    acks_late=True,
    reject_on_worker_lost=True,
    max_retries=3,
    default_retry_delay=300,
)
def check_strava_webhook_health(self: Task) -> dict:
    """List the Strava subscription; re-register if missing or stale."""
    if not settings.strava_client_id or not settings.strava_client_secret:
        return {"status": "skipped", "reason": "strava_not_configured"}

    expected_url = _expected_callback_url()
    if not expected_url:
        log_structured(
            logger,
            "warning",
            "Skipping Strava webhook health check: API_BASE_URL not set",
            provider="strava",
            action="strava_webhook_health_skipped",
        )
        return {"status": "skipped", "reason": "api_base_url_missing"}

    try:
        outcome = asyncio.run(_check_and_repair(expected_url))
        log_structured(
            logger,
            "info",
            "Strava webhook health check complete",
            provider="strava",
            action="strava_webhook_health_check",
            **{k: v for k, v in outcome.items() if k != "result"},
        )
        return outcome
    except Exception as exc:
        log_structured(
            logger,
            "error",
            "Strava webhook health check failed, scheduling retry",
            provider="strava",
            action="strava_webhook_health_error",
            error=str(exc),
            attempt=self.request.retries,
            max_retries=self.max_retries,
        )
        raise self.retry(exc=exc)
