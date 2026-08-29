from pathlib import Path

import yaml

from app.integrations.celery.core import create_celery
from app.integrations.celery.tasks.emit_webhook_event_task import emit_webhook_event

PROVIDER_SYNC_TASK = "app.integrations.celery.tasks.sync_vendor_data_task.sync_vendor_data"
OUTGOING_WEBHOOK_TASK = "app.integrations.celery.tasks.emit_webhook_event_task.emit_webhook_event"
REPOSITORY_ROOT = Path(__file__).resolve().parents[4]


def test_provider_sync_and_outgoing_webhooks_use_dedicated_queues() -> None:
    celery_app = create_celery()

    assert celery_app.conf.task_routes[PROVIDER_SYNC_TASK] == {"queue": "provider_sync"}
    assert celery_app.conf.task_routes[OUTGOING_WEBHOOK_TASK] == {"queue": "outgoing_webhooks"}
    assert {"provider_sync", "outgoing_webhooks"}.issubset(celery_app.conf.task_queues)


def test_outgoing_webhook_task_compresses_payloads_without_storing_results() -> None:
    assert emit_webhook_event.ignore_result is True
    assert emit_webhook_event.compression == "gzip"


def test_compose_runs_dedicated_workers_for_isolated_queues() -> None:
    for compose_name in ("docker-compose.yml", "docker-compose.prod.yml"):
        compose = yaml.safe_load((REPOSITORY_ROOT / compose_name).read_text())
        services = compose["services"]

        provider_environment = services["celery-provider-sync-worker"]["environment"]
        webhook_environment = services["celery-outgoing-webhook-worker"]["environment"]
        general_environment = services["celery-worker"]["environment"]

        assert "CELERY_QUEUES=provider_sync" in provider_environment
        assert "CELERY_CONCURRENCY=4" in provider_environment
        assert "CELERY_PREFETCH_MULTIPLIER=1" in provider_environment
        assert "CELERY_QUEUES=outgoing_webhooks" in webhook_environment
        assert "CELERY_CONCURRENCY=4" in webhook_environment
        assert "CELERY_PREFETCH_MULTIPLIER=1" in webhook_environment
        assert "CELERY_QUEUES=default,sdk_sync,garmin_sync,webhook_sync" in general_environment
        assert all("provider_sync" not in item for item in general_environment)
        assert all("outgoing_webhooks" not in item for item in general_environment)


def test_worker_fallback_consumes_every_declared_queue() -> None:
    worker_script = (REPOSITORY_ROOT / "backend/scripts/start/worker.sh").read_text()

    assert "default,sdk_sync,garmin_sync,webhook_sync,provider_sync,outgoing_webhooks" in worker_script
