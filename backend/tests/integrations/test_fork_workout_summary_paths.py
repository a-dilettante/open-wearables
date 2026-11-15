"""Circle fork H5: every fork ingest path's workout reaches 0.11's summary fields.

0.11 serves ``distance_meters``, ``max_heart_rate_bpm``, ``elevation_gain_meters`` and the energy
behind ``calories_kcal`` from ``event_record_aggregate`` only, so a fork writer that bypasses the
aggregates returns nulls. Each case writes one workout through a real ingest path and reads it back
through ``GET /events/workouts``.

Cases are rows of ``INGEST_PATHS``: a path is a function that writes the workout for a user and
returns the values it wrote. The Strava and Garmin Personal paths join here when their topic
commits land.
"""

from collections.abc import Callable, Iterator
from typing import NamedTuple
from unittest.mock import MagicMock

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import User
from app.services.sdk.import_service import ImportService
from tests.factories import UserFactory
from tests.integrations.fork_sdk_workouts import (
    listed_workouts,
    new_import_service,
    patched_sleep_redis,
    sdk_payload,
    sdk_workout,
)

WORKOUT_UUID = "3C8E1F20-5D44-4B19-A6E2-7F0B1C2D3E04"


@pytest.fixture(autouse=True)
def _sleep_redis() -> Iterator[MagicMock]:
    with patched_sleep_redis() as mock_redis:
        yield mock_redis


@pytest.fixture
def import_service() -> ImportService:
    return new_import_service()


class WrittenSummary(NamedTuple):
    """The summary values an ingest path wrote, as ``/events/workouts`` must serve them."""

    distance_meters: float
    max_heart_rate_bpm: int
    elevation_gain_meters: float
    calories_kcal: float


class IngestContext(NamedTuple):
    db: Session
    user: User
    import_service: ImportService


type IngestPath = Callable[[IngestContext], WrittenSummary]


def apple_sdk_create(ctx: IngestContext) -> WrittenSummary:
    written = WrittenSummary(10012.5, 183, 57.0, 612.25)
    workout = sdk_workout(
        WORKOUT_UUID,
        distance_m=written.distance_meters,
        max_hr=written.max_heart_rate_bpm,
        elevation_m=written.elevation_gain_meters,
        active_kcal=written.calories_kcal,
    )
    ctx.import_service.load_data(ctx.db, sdk_payload(workout), user_id=str(ctx.user.id))
    return written


def apple_sdk_rewrite(ctx: IngestContext) -> WrittenSummary:
    """The same HealthKit UUID sent again with different statistics: the rewrite's values are served."""
    apple_sdk_create(ctx)
    written = WrittenSummary(9876.0, 171, 49.5, 598.0)
    workout = sdk_workout(
        WORKOUT_UUID,
        distance_m=written.distance_meters,
        max_hr=written.max_heart_rate_bpm,
        elevation_m=written.elevation_gain_meters,
        active_kcal=written.calories_kcal,
    )
    ctx.import_service.load_data(ctx.db, sdk_payload(workout), user_id=str(ctx.user.id))
    return written


INGEST_PATHS: dict[str, IngestPath] = {
    "apple_sdk_create": apple_sdk_create,
    "apple_sdk_rewrite": apple_sdk_rewrite,
}


@pytest.mark.parametrize("path", list(INGEST_PATHS.values()), ids=list(INGEST_PATHS))
def test_workout_summary_fields_are_served_as_written(
    path: IngestPath, db: Session, client: TestClient, import_service: ImportService
) -> None:
    user: User = UserFactory()

    written = path(IngestContext(db=db, user=user, import_service=import_service))
    (row,) = listed_workouts(client, user.id).values()

    served = WrittenSummary(
        distance_meters=row["distance_meters"],
        max_heart_rate_bpm=row["max_heart_rate_bpm"],
        elevation_gain_meters=row["elevation_gain_meters"],
        calories_kcal=row["calories_kcal"],
    )
    assert served == written
