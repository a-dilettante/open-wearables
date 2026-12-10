#!/usr/bin/env python3
"""Re-project archived Garmin Personal pages after a per-endpoint normalizer fix.

Run from backend with the same environment as the app:
    uv run python -m scripts.reproject_garmin_personal_archive --user-id <UUID> --endpoint weight --dry-run
    uv run python -m scripts.reproject_garmin_personal_archive --user-id <UUID> --endpoint weight

Reads only ``garmin_personal_record`` (never calls Garmin). Rows whose projection receipt
predates the endpoint's current projection version are normalized again; samples upsert on
(data source, series type, recorded_at), so corrected values replace the stale ones in place.
Re-running is a no-op once every receipt carries the current version.
"""

import argparse
from uuid import UUID

from app.database import SessionLocal
from app.services.providers.garmin.personal_service import personal_service


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--user-id", type=UUID, required=True)
    parser.add_argument("--endpoint", action="append", required=True, help="Personal endpoint key; repeatable")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    with SessionLocal() as db:
        for endpoint in args.endpoint:
            count = personal_service.reproject_archived(db, args.user_id, endpoint, dry_run=args.dry_run)
            verb = "would re-project" if args.dry_run else "re-projected"
            print(f"{endpoint}: {verb} {count} archived record(s)", flush=True)


if __name__ == "__main__":
    main()
