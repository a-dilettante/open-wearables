"""Emit a deterministic OW receipt for cross-repository contract validation."""

from datetime import datetime, timedelta, timezone
from uuid import UUID

from app.schemas.providers.strava.refresh import (
    StravaActivityRefreshReceipt,
    StravaRefreshComponent,
    StravaRefreshComponents,
)


def main() -> None:
    requested_at = datetime(2026, 9, 20, 12, 0, tzinfo=timezone.utc)
    completed_at = requested_at + timedelta(seconds=4)
    fetched_at = requested_at + timedelta(seconds=1)
    activity_id = "9232"
    receipt = StravaActivityRefreshReceipt(
        refresh_id="refresh-fixture-9232-001",
        user_id="00000000-0000-4000-8000-000000000001",
        provider="strava",
        provider_activity_id=activity_id,
        event_record_id="00000000-0000-4000-8000-000000000002",
        connection_revision="00000000-0000-4000-8000-000000000003:2",
        status="partial",
        requested_at=requested_at,
        completed_at=completed_at,
        reason_code="component_fetch_failed",
        components=StravaRefreshComponents(
            detail=StravaRefreshComponent(
                status="ready",
                fetched_at=fetched_at,
                expires_at=fetched_at + timedelta(days=7),
                generation_id=str(UUID("00000000-0000-4000-8000-000000000004")),
                content_hash="a" * 64,
                payload={
                    "id": 9232,
                    "name": "Fixture Run",
                    "type": "Run",
                    "sport_type": "Run",
                    "start_date": "2026-09-19T09:00:00Z",
                    "elapsed_time": 3600,
                    "athlete": {"id": 12345},
                },
            ),
            streams=StravaRefreshComponent(status="failed"),
        ),
    )
    print(receipt.model_dump_json(indent=2))


if __name__ == "__main__":
    main()
