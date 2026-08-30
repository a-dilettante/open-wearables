from datetime import date, datetime, timezone

from sqlalchemy.orm import Session

from app.models import DataPointSeries, DataPointSeriesArchive
from app.repositories.archival_repository import DataPointSeriesArchiveRepository
from tests.factories import DataPointSeriesFactory, DataSourceFactory, SeriesTypeDefinitionFactory


def test_archival_keeps_source_specific_wellness_candidates_live(db: Session) -> None:
    source = DataSourceFactory()
    recorded_at = datetime(2024, 1, 2, 6, tzinfo=timezone.utc)
    heart_rate = DataPointSeriesFactory(
        data_source=source,
        series_type=SeriesTypeDefinitionFactory.get_or_create_heart_rate(),
        recorded_at=recorded_at,
        measurement_definition="sleep_heart_rate_sample",
        measurement_context="sleep_hr_proxy",
        provider_resource_id="sleep-1",
    )
    steps = DataPointSeriesFactory(
        data_source=source,
        series_type=SeriesTypeDefinitionFactory.get_or_create_steps(),
        recorded_at=recorded_at,
        measurement_definition="steps",
        measurement_context="daily",
        provider_resource_id="activity-1",
    )
    heart_rate_id = heart_rate.id
    steps_id = steps.id
    steps_type_id = steps.series_type_definition_id

    deleted = DataPointSeriesArchiveRepository().archive_data_before(db, date(2024, 2, 1))

    assert deleted == 1
    assert db.get(DataPointSeries, heart_rate_id) is not None
    assert db.get(DataPointSeries, steps_id) is None
    archived = db.query(DataPointSeriesArchive).one()
    assert archived.series_type_definition_id == steps_type_id


def test_live_retention_keeps_source_specific_wellness_candidates(db: Session) -> None:
    source = DataSourceFactory()
    recorded_at = datetime(2024, 1, 2, 6, tzinfo=timezone.utc)
    hrv = DataPointSeriesFactory(
        data_source=source,
        series_type=SeriesTypeDefinitionFactory.get_or_create_heart_rate_variability_rmssd(),
        recorded_at=recorded_at,
        measurement_definition="hrv_rmssd",
        measurement_context="overnight",
        provider_resource_id="recovery-1",
    )
    steps = DataPointSeriesFactory(
        data_source=source,
        series_type=SeriesTypeDefinitionFactory.get_or_create_steps(),
        recorded_at=recorded_at,
        measurement_definition="steps",
        measurement_context="daily",
        provider_resource_id="activity-1",
    )
    hrv_id = hrv.id
    steps_id = steps.id

    deleted = DataPointSeriesArchiveRepository().delete_live_before(db, date(2024, 2, 1))

    assert deleted == 1
    assert db.get(DataPointSeries, hrv_id) is not None
    assert db.get(DataPointSeries, steps_id) is None
