#!/bin/bash
set -e -x

uv run celery -A app.main:celery_app worker --loglevel=info --pool=threads --concurrency="${CELERY_WORKER_CONCURRENCY:-2}" --prefetch-multiplier=1 -Q default,sdk_sync,garmin_sync,webhook_sync
