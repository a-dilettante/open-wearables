"""Circle fork: Strava retention masking on the readers 0.11 added or rewrote, through the API.

0.11 serves workout statistics from ``event_record_aggregate`` and day values from ``series_aggregate``
(provider rows, else ours, else counted live from samples). A Strava workout ingested through upstream's
own Strava path gets provider session rows; none of them, nor any Strava day row or sample, may reach
``/events/workouts``, its totals, ``/summaries/activity`` or ``/timeseries`` at day resolution.
"""

from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecordAggregate, EventRecordDetail, SeriesAggregate, User
from app.repositories.aggregate_repository import AggregateRepository
from app.repositories.event_record_detail_repository import EventRecordDetailRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import ComputedBy, PeriodKind, ProviderName, SeriesType, get_series_type_id
from app.schemas.model_crud.activities import CalendarPeriod, EventRecordDetailCreate
from app.schemas.providers.strava import ActivityJSON as StravaActivityJSON
from app.services.strava_activity_refresh_service import strava_activity_refresh_service
from tests.factories import (
    ApiKeyFactory,
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    SeriesTypeDefinitionFactory,
    UserConnectionFactory,
    UserFactory,
)
from tests.utils import api_key_headers

DAY = date(2025, 3, 10)
WINDOW = {"start_date": "2025-03-09T00:00:00Z", "end_date": "2025-03-12T00:00:00Z"}
APPLE_START = datetime(2025, 3, 10, 6, tzinfo=timezone.utc)
STRAVA_ACTIVITY = {
    "id": 24680135790,
    "name": "Masked Strava ride",
    "type": "Ride",
    "sport_type": "Ride",
    "start_date": "2025-03-10T12:00:00Z",
    "elapsed_time": 5400,
    "distance": 40000.0,
    "total_elevation_gain": 300.0,
    "max_heartrate": 171.0,
    "calories": 900.0,
    "athlete": {"id": 777},
}


class Seeded:
    def __init__(self, user: User, apple: DataSource, strava_record_id: UUID) -> None:
        self.user = user
        self.apple = apple
        self.strava_record_id = strava_record_id


def _day_row(db: Session, source: DataSource, series_type: SeriesType, total: Decimal) -> None:
    period = CalendarPeriod.of_date(DAY, "+00:00")
    AggregateRepository(SeriesAggregate).upsert(
        db,
        [
            {
                "data_source_id": source.id,
                "series_type_definition_id": get_series_type_id(series_type),
                "period_kind": PeriodKind.DAY,
                "period_start": period.start,
                "period_end": period.end,
                "zone_offset": period.zone_offset,
                "computed_by": ComputedBy.PROVIDER,
                "count": 1,
                "sum": total,
            }
        ],
    )


@pytest.fixture
def seeded(db: Session) -> Seeded:
    user = UserFactory()
    apple = DataSourceFactory(user=user, provider=ProviderName.APPLE, source="apple-masking-test")
    apple_run = EventRecordFactory(
        data_source=apple,
        category="workout",
        type="running",
        duration_seconds=3600,
        start_datetime=APPLE_START,
        end_datetime=APPLE_START.replace(hour=7),
        zone_offset="+00:00",
    )
    EventRecordDetailRepository(EventRecordDetail).bulk_create(
        db,
        [
            EventRecordDetailCreate(
                record_id=apple_run.id,
                distance=Decimal("10000"),
                energy_burned=Decimal("600"),
                energy_series=SeriesType.active_energy,
                heart_rate_max=180,
            )
        ],
    )

    UserConnectionFactory(
        user=user,
        provider=ProviderName.STRAVA.value,
        provider_user_id="777",
        access_token="synthetic-token-not-sent",
        refresh_token=None,
        token_expires_at=None,
        scope="activity:read_all",
        status=ConnectionStatus.ACTIVE,
    )
    workouts = strava_activity_refresh_service.workouts.workouts
    (strava_record_id,) = workouts.process_push_activity(
        db, StravaActivityJSON.model_validate(STRAVA_ACTIVITY), user.id
    )
    strava = db.query(DataSource).filter_by(user_id=user.id, provider=ProviderName.STRAVA).one()

    # Day values on the same day: a provider steps row and steps samples for each source. Nothing writes
    # Strava day rows or samples today; the readers must still leave them out if any appear.
    _day_row(db, apple, SeriesType.steps, Decimal("8000"))
    _day_row(db, strava, SeriesType.steps, Decimal("99999"))
    steps = SeriesTypeDefinitionFactory.get_or_create_steps()
    DataPointSeriesFactory(mapping=strava, series_type=steps, recorded_at=APPLE_START, value=4321)
    db.flush()
    return Seeded(user, apple, strava_record_id)


def _get(client: TestClient, path: str, **params: Any) -> Any:
    response = client.get(path, headers=api_key_headers(ApiKeyFactory().plain_key), params=params)
    assert response.status_code == 200, response.text
    return response.json()


def test_strava_writer_holds_session_rows_the_readers_must_mask(db: Session, seeded: Seeded) -> None:
    """Precondition: upstream's Strava ingest mirrors the workout's statistics into the aggregates."""
    rows = db.query(EventRecordAggregate).filter_by(record_id=seeded.strava_record_id).all()
    distance = get_series_type_id(SeriesType.distance)
    assert {(row.series_type_definition_id, row.sum) for row in rows if row.sum is not None} >= {
        (distance, Decimal("40000"))
    }


def test_workout_list_masks_the_strava_workout(client: TestClient, seeded: Seeded) -> None:
    body = _get(client, f"/api/v1/users/{seeded.user.id}/events/workouts", **WINDOW)

    rows = {row["id"]: row for row in body["data"]}
    strava = rows[str(seeded.strava_record_id)]
    assert strava["type"] == "unknown"
    assert strava["name"] is None
    assert (strava["duration_seconds"], strava["zone_offset"]) == (None, None)
    for field in ("distance_meters", "max_heart_rate_bpm", "elevation_gain_meters", "calories_kcal"):
        assert strava[field] is None, field
    assert sorted(row["type"] for row in rows.values()) == ["running", "unknown"]


def test_workout_totals_count_strava_but_sum_only_served_values(client: TestClient, seeded: Seeded) -> None:
    totals = _get(client, f"/api/v1/users/{seeded.user.id}/events/workouts/totals", **WINDOW)

    assert totals["count"] == 2
    assert totals["duration_seconds"] == 3600
    assert totals["distance_meters"] == 10000.0
    assert totals["calories_kcal"] == 600.0


def test_activity_summary_leaves_strava_out(client: TestClient, seeded: Seeded) -> None:
    body = _get(client, f"/api/v1/users/{seeded.user.id}/summaries/activity", **WINDOW)

    assert {row["source"]["provider"] for row in body["data"]} == {ProviderName.APPLE.value}
    (day,) = body["data"]
    assert day["steps"] == 8000


@pytest.mark.parametrize("filter_by_priority", [False, True])
def test_day_resolution_timeseries_leaves_strava_rows_and_samples_out(
    client: TestClient, seeded: Seeded, filter_by_priority: bool
) -> None:
    body = _get(
        client,
        f"/api/v1/users/{seeded.user.id}/timeseries",
        start_time="2025-03-09T00:00:00Z",
        end_time="2025-03-12T00:00:00Z",
        types=SeriesType.steps.value,
        resolution="1day",
        filter_by_priority=filter_by_priority,
    )

    assert [(row["value"], row["computed_by"]) for row in body["data"]] == [(8000, ComputedBy.PROVIDER.value)]


def test_day_resolution_timeseries_for_strava_alone_is_empty(client: TestClient, seeded: Seeded) -> None:
    body = _get(
        client,
        f"/api/v1/users/{seeded.user.id}/timeseries",
        start_time="2025-03-09T00:00:00Z",
        end_time="2025-03-12T00:00:00Z",
        types=SeriesType.steps.value,
        resolution="1day",
        provider=ProviderName.STRAVA.value,
    )

    assert body["data"] == []
