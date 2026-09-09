#!/usr/bin/env python3
"""Back-fill Strava route streams (elevation, GPS, distance, grade) for stored workouts.

Workouts ingested before OW started asking ``/activities/{id}/streams`` for
``altitude``, ``latlng``, ``distance`` and ``grade_smooth`` carry heart rate and
speed but no route series. This re-runs stream ingest for one user's Strava
workouts since a cut-off that are missing elevation or latitude.

Safe to re-run: samples upsert on ``(data_source, series, recorded_at)``, workouts
that already have the route series are skipped without a provider call, and the
``/streams`` fetches are spaced out to stay inside Strava's read rate limit
(100 requests / 15 min by default, see ``STRAVA_BACKFILL_*`` settings). A workout
Strava has not finished processing is reported as "not ready" and left for a
later run.

Usage (inside Docker):
    docker compose exec app uv run python scripts/data_migrations/backfill_strava_route_streams.py \\
        --user-id <UUID> --since-days 30 --dry-run
    docker compose exec app uv run python scripts/data_migrations/backfill_strava_route_streams.py \\
        --user-id <UUID> --since-days 30
"""

import argparse
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from uuid import UUID

from app.database import SessionLocal
from app.services.providers.factory import ProviderFactory
from app.services.providers.strava.workouts import StravaWorkouts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--user-id", required=True, help="Open Wearables user id (UUID)")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--since-days", type=int, default=30, help="Look back this many days (default: 30)")
    group.add_argument("--since", help="ISO-8601 cut-off, e.g. 2026-08-10T00:00:00Z (overrides --since-days)")
    parser.add_argument("--dry-run", action="store_true", help="Only count candidates; no provider call, no write")
    return parser.parse_args()


def resolve_since(args: argparse.Namespace) -> datetime:
    """Turn the mutually exclusive cut-off flags into one aware datetime."""
    if args.since:
        parsed = datetime.fromisoformat(args.since.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    return datetime.now(timezone.utc) - timedelta(days=args.since_days)


def main() -> int:
    args = parse_args()
    try:
        user_id = UUID(args.user_id)
    except ValueError:
        print(f"Not a valid UUID: {args.user_id}")
        return 2

    workouts = ProviderFactory().get_provider("strava").workouts
    if not isinstance(workouts, StravaWorkouts):
        print("Strava provider has no StravaWorkouts component")
        return 2

    since = resolve_since(args)
    print(f"Back-filling Strava route streams for {user_id} since {since.isoformat()} (dry_run={args.dry_run})")
    with SessionLocal() as db:
        report = workouts.backfill_route_streams(db, user_id, since=since, dry_run=args.dry_run)

    for field, value in asdict(report).items():
        print(f"  {field}: {value}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
