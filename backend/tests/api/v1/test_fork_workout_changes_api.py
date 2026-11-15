"""Circle fork: ``GET /users/{user_id}/workout-changes`` pages the committed feed with an owner-bound cursor."""

from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import EventRecord
from app.schemas.enums import EventCategory
from app.services.workout_changes import encode_cursor
from tests.factories import ApiKeyFactory, DataSourceFactory
from tests.fork_workout_change_feed import install_workout_change_triggers
from tests.utils import api_key_headers


def _path(user_id: object) -> str:
    return f"/api/v1/users/{user_id}/workout-changes"


def test_pages_committed_changes_in_revision_order(db: Session, client: TestClient) -> None:
    source = DataSourceFactory(provider="garmin")
    install_workout_change_triggers(db)
    start = datetime(2026, 10, 25, 12, tzinfo=timezone.utc)
    records = [
        EventRecord(
            id=uuid4(),
            data_source_id=source.id,
            external_id=str(uuid4()),
            category=EventCategory.WORKOUT,
            type="cycling",
            source_name="garmin",
            duration_seconds=600,
            start_datetime=start + timedelta(days=offset),
            end_datetime=start + timedelta(days=offset, minutes=10),
        )
        for offset in range(3)
    ]
    db.add_all(records)
    db.commit()
    headers = api_key_headers(ApiKeyFactory().plain_key)

    first = client.get(_path(source.user_id), headers=headers, params={"limit": 2})
    assert first.status_code == 200, first.text
    body = first.json()
    assert [item["revision"] for item in body["items"]] == [1, 2]
    assert body["has_more"] is True
    second = client.get(_path(source.user_id), headers=headers, params={"cursor": body["next_cursor"]}).json()
    assert [item["revision"] for item in second["items"]] == [3]
    assert second["has_more"] is False
    assert {item["event_record_id"] for item in [*body["items"], *second["items"]]} == {str(r.id) for r in records}
    assert all(item["event_type"] == "workout.created" for item in [*body["items"], *second["items"]])


def test_rejects_a_cursor_issued_for_another_user_and_a_missing_key(db: Session, client: TestClient) -> None:
    owner = uuid4()
    headers = api_key_headers(ApiKeyFactory().plain_key)

    foreign = client.get(_path(owner), headers=headers, params={"cursor": encode_cursor(uuid4(), 1)})
    unauthenticated = client.get(_path(owner))

    assert foreign.status_code == 422
    assert unauthenticated.status_code == 401
