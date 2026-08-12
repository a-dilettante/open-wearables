#!/bin/bash
set -e -x

worker_args=(
  -A app.main:celery_app
  worker
  --loglevel=info
  --pool=threads
  -Q "${CELERY_QUEUES:-default,sdk_sync,garmin_sync,webhook_sync,provider_sync,outgoing_webhooks}"
)

if [[ -n "${CELERY_CONCURRENCY:-}" ]]; then
  worker_args+=(--concurrency "${CELERY_CONCURRENCY}")
fi

if [[ -n "${CELERY_PREFETCH_MULTIPLIER:-}" ]]; then
  worker_args+=(--prefetch-multiplier "${CELERY_PREFETCH_MULTIPLIER}")
fi

uv run celery "${worker_args[@]}"
