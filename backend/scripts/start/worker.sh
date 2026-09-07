#!/bin/bash
set -e -x

echo "Starting I/O worker..."
uv run celery -A app.main:celery_app worker --loglevel=info --pool=threads --concurrency="${CELERY_WORKER_CONCURRENCY:-2}" --prefetch-multiplier=1 -Q default,sdk_sync,garmin_sync,webhook_sync -n io@%h &

echo "Starting CPU worker..."
uv run celery -A app.main:celery_app worker --loglevel=info --pool=prefork --concurrency=2 -Q xml_sync -n cpu@%h
