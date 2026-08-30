"""Contract regressions for the unselected sleep-session candidate feed."""

from datetime import datetime, timezone

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from tests.factories import ApiKeyFactory, DataSourceFactory, EventRecordFactory, SleepDetailsFactory, UserFactory
from tests.utils import api_key_headers


def test_sleep_events_returns_every_source_lineage_with_context(client: TestClient, db: Session) -> None:
    user = UserFactory()
    apple = DataSourceFactory(
        user=user,
        provider="apple",
        source="com.apple.health",
        writer_id="com.apple.health",
        source_key="ow-source-v1:apple-watch",
        device_id="watch-serial-1",
        original_source_name="Health",
        device_model="Watch7,1",
        device_type="watch",
    )
    oura = DataSourceFactory(
        user=user,
        provider="oura",
        source="oura",
        writer_id="oura",
        source_key="ow-source-v1:oura-ring",
        device_id="oura-ring-1",
        original_source_name="Oura",
        device_model="Oura Ring Gen 4",
        device_type="ring",
    )
    start = datetime(2026, 4, 10, 23, 0, tzinfo=timezone.utc)
    end = datetime(2026, 4, 11, 7, 0, tzinfo=timezone.utc)
    apple_sleep = EventRecordFactory(
        mapping=apple,
        category="sleep",
        type_="sleep_session",
        start_datetime=start,
        end_datetime=end,
        zone_offset="+01:00",
        duration_seconds=28800,
    )
    oura_sleep = EventRecordFactory(
        mapping=oura,
        category="sleep",
        type_="sleep_session",
        start_datetime=start,
        end_datetime=end,
        zone_offset="+01:00",
        duration_seconds=28800,
    )
    SleepDetailsFactory(event_record=apple_sleep, sleep_total_duration_minutes=440, is_nap=False)
    SleepDetailsFactory(event_record=oura_sleep, sleep_total_duration_minutes=450, is_nap=False)
    api_key = ApiKeyFactory()

    response = client.get(
        f"/api/v1/users/{user.id}/events/sleep",
        headers=api_key_headers(api_key.id),
        params={
            "start_date": "2026-04-01T00:00:00Z",
            "end_date": "2026-04-30T00:00:00Z",
            "filter_by_priority": "false",
        },
    )

    assert response.status_code == 200
    rows = {item["id"]: item for item in response.json()["data"]}
    assert set(rows) == {str(apple_sleep.id), str(oura_sleep.id)}
    assert {
        key: rows[str(apple_sleep.id)]["source"][key]
        for key in (
            "provider",
            "source",
            "device",
            "device_type",
            "source_name",
            "device_model",
            "upstream_source_key",
        )
    } == {
        "provider": "apple",
        "source": "com.apple.health",
        "device": "watch-serial-1",
        "device_type": "watch",
        "source_name": "Health",
        "device_model": "Watch7,1",
        "upstream_source_key": "ow-source-v1:apple-watch",
    }
    assert rows[str(oura_sleep.id)]["source"]["provider"] == "oura"
    assert rows[str(apple_sleep.id)]["zone_offset"] == "+01:00"
    assert rows[str(apple_sleep.id)]["is_nap"] is False
