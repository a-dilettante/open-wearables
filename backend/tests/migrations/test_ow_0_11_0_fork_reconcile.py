"""Tests for the ow_0_11_0_fork_reconcile migration (Circle fork).

The migration runs on the test connection inside the per-test transaction, which is rolled back,
so the shared test database keeps its 0.11 shape. Old fork state (105 distance, 185 grade, the
0.10 index names) is recreated inside that transaction.
"""

import importlib.util
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from types import ModuleType
from uuid import UUID, uuid4

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.models import (
    DataPointSeriesArchive,
    DataSource,
    DataTypeCoverage,
    EventRecordAggregate,
    SeriesAggregate,
    SeriesSample,
    SeriesSampleBackup,
    SeriesTypeDefinition,
)
from app.schemas.enums import AggregationMethod, ComputedBy, PeriodKind
from app.schemas.enums.provider import ProviderName
from tests.factories import DataSourceFactory, EventRecordFactory

_BACKEND = Path(__file__).resolve().parents[2]
_MIGRATION_PATH = _BACKEND / "migrations" / "versions" / "2026_11_15_1210-ow_0_11_0_fork_reconcile.py"
_SEED_PATH = _BACKEND / "scripts" / "init" / "seed_series_types.py"

OLD_DISTANCE_ID = 105
OLD_GRADE_ID = 185
GRADE_ID = 9001
DISTANCE_CUMULATIVE_ID = 9002
UPSTREAM_DISTANCE_ID = 185
UPSTREAM_ELEVATION_GAIN_ID = 186
HEART_RATE_ID = 1
WATCHED_IDS = (OLD_DISTANCE_ID, OLD_GRADE_ID, UPSTREAM_ELEVATION_GAIN_ID, GRADE_ID, DISTANCE_CUMULATIVE_ID)
INDEX_NAMES = (
    ("ix_data_point_series_parent_identity", "ix_series_sample_parent_identity"),
    ("ix_data_point_series_external_identity", "ix_series_sample_external_identity"),
)
REFERENCING_TABLES = (
    "series_sample",
    "series_sample_backup",
    "series_aggregate",
    "event_record_aggregate",
    "data_point_series_archive",
)

T = datetime(2026, 10, 1, 7, tzinfo=timezone.utc)


def _load(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


reconcile = _load("ow_0_11_0_fork_reconcile", _MIGRATION_PATH)
seed_module = _load("seed_series_types", _SEED_PATH)


def _run(db: Session, step: Callable[[], None]) -> None:
    """Run a migration function with alembic's ``op`` bound to the test connection."""
    context = MigrationContext.configure(db.connection())
    with Operations.context(context):
        step()
    db.expire_all()


def _definitions(db: Session) -> dict[int, tuple[str, str]]:
    rows = db.execute(
        text("SELECT id, code, unit FROM series_type_definition WHERE id = ANY(:ids)"), {"ids": list(WATCHED_IDS)}
    )
    return {row.id: (row.code, row.unit) for row in rows}


def _type_counts(db: Session, table: str) -> dict[int, int]:
    rows = db.execute(
        text(
            f"SELECT series_type_definition_id AS type_id, count(*) AS n FROM {table}"
            " WHERE series_type_definition_id = ANY(:ids) GROUP BY 1"
        ),
        {"ids": list(WATCHED_IDS)},
    )
    return {row.type_id: row.n for row in rows}


def _samples(db: Session, source_id: UUID) -> dict[str, tuple[int, Decimal]]:
    rows = db.execute(
        text("SELECT external_id, series_type_definition_id, value FROM series_sample WHERE data_source_id = :source"),
        {"source": source_id},
    )
    return {row.external_id: (row.series_type_definition_id, row.value) for row in rows}


def _coverage(db: Session, user_id: UUID) -> set[str]:
    rows = db.execute(text("SELECT data_type FROM data_type_coverage WHERE user_id = :user"), {"user": user_id})
    return {row.data_type for row in rows}


def _indexes(db: Session) -> dict[str, bool]:
    names = [name for pair in INDEX_NAMES for name in pair]
    return {name: db.execute(text("SELECT to_regclass(:n) IS NOT NULL"), {"n": name}).scalar() for name in names}


def _snapshot(db: Session, source_id: UUID | None = None) -> tuple[object, ...]:
    samples = _samples(db, source_id) if source_id else {}
    return _definitions(db), samples, {table: _type_counts(db, table) for table in REFERENCING_TABLES}, _indexes(db)


def _seed_upstream_types(db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    """The startup seed (scripts/start/app.sh runs it right after ``alembic upgrade head``)."""
    monkeypatch.setattr(
        seed_module, "SessionLocal", lambda: Session(bind=db.connection(), join_transaction_mode="create_savepoint")
    )
    seed_module.seed_series_types()
    db.expire_all()


def _sample(source: DataSource, type_id: int, external_id: str, value: str, minutes: int) -> SeriesSample:
    return SeriesSample(
        id=uuid4(),
        data_source_id=source.id,
        series_type_definition_id=type_id,
        external_id=external_id,
        recorded_at=T + timedelta(minutes=minutes),
        value=Decimal(value),
    )


def _referencing_rows(source: DataSource, type_id: int) -> list[object]:
    """One row on type_id in every other table with a foreign key to series_type_definition."""
    workout = EventRecordFactory(data_source=source)
    return [
        SeriesSampleBackup(
            id=uuid4(), data_source_id=source.id, series_type_definition_id=type_id, recorded_at=T, value=1
        ),
        SeriesAggregate(
            id=uuid4(),
            data_source_id=source.id,
            series_type_definition_id=type_id,
            period_kind=PeriodKind.DAY,
            period_start=T,
            period_end=T + timedelta(days=1),
            zone_offset="+00:00",
            computed_by=ComputedBy.OPEN_WEARABLES,
            max=Decimal("10000"),
            count=3,
        ),
        EventRecordAggregate(
            id=uuid4(),
            record_id=workout.id,
            series_type_definition_id=type_id,
            computed_by=ComputedBy.OPEN_WEARABLES,
            max=Decimal("10000"),
            count=3,
        ),
        DataPointSeriesArchive(
            id=uuid4(),
            data_source_id=source.id,
            series_type_definition_id=type_id,
            bucket_start_at=T,
            aggregation_type=AggregationMethod.MAX,
            value=Decimal("10000"),
            sample_count=3,
        ),
    ]


def _coverage_row(source: DataSource, data_type: str) -> DataTypeCoverage:
    return DataTypeCoverage(
        user_id=source.user_id,
        provider=source.provider.value,
        data_type=data_type,
        kind="series",
        coverage_start=T,
        coverage_end=T,
        last_written_at=T,
    )


@pytest.fixture
def old_fork_db(db: Session) -> DataSource:
    """The test database as the 0.10 fork left it: 105 distance, 185 grade, 0.10 index names."""
    db.execute(text("DELETE FROM series_type_definition WHERE id IN (185, 186, 9001, 9002)"))
    db.add_all(
        [
            SeriesTypeDefinition(id=OLD_DISTANCE_ID, code="distance", unit="meters"),
            SeriesTypeDefinition(id=OLD_GRADE_ID, code="grade", unit="percent"),
        ]
    )
    db.flush()
    for old, new in INDEX_NAMES:
        db.execute(text(f"ALTER INDEX {new} RENAME TO {old}"))
    source = DataSourceFactory(provider=ProviderName.GARMIN)
    db.add_all(
        [
            _sample(source, OLD_DISTANCE_ID, "fit:1", "0", 0),
            _sample(source, OLD_DISTANCE_ID, "fit:2", "512.25", 1),
            _sample(source, OLD_DISTANCE_ID, "fit:3", "1033.5", 2),
            _sample(source, OLD_GRADE_ID, "grade:1", "2.5", 0),
            _sample(source, HEART_RATE_ID, "hr:1", "140", 0),
            *_referencing_rows(source, OLD_DISTANCE_ID),
            _coverage_row(source, "distance"),
            _coverage_row(source, "grade"),
            _coverage_row(source, "heart_rate"),
        ]
    )
    db.flush()
    return source


def test_moves_fork_series_to_reserved_ids(db: Session, old_fork_db: DataSource) -> None:
    # Act
    _run(db, reconcile.upgrade)

    # Assert
    assert _definitions(db) == {
        GRADE_ID: ("grade", "percent"),
        DISTANCE_CUMULATIVE_ID: ("distance_cumulative", "meters"),
    }
    assert _samples(db, old_fork_db.id) == {
        "fit:1": (DISTANCE_CUMULATIVE_ID, Decimal("0")),
        "fit:2": (DISTANCE_CUMULATIVE_ID, Decimal("512.25")),
        "fit:3": (DISTANCE_CUMULATIVE_ID, Decimal("1033.5")),
        "grade:1": (GRADE_ID, Decimal("2.5")),
        "hr:1": (HEART_RATE_ID, Decimal("140")),
    }
    for table in REFERENCING_TABLES[1:]:
        assert _type_counts(db, table) == {DISTANCE_CUMULATIVE_ID: 1}, table
    assert _coverage(db, old_fork_db.user_id) == {"distance_cumulative", "grade", "heart_rate"}
    assert _indexes(db) == {
        "ix_data_point_series_parent_identity": False,
        "ix_series_sample_parent_identity": True,
        "ix_data_point_series_external_identity": False,
        "ix_series_sample_external_identity": True,
    }


def test_startup_seed_then_adds_upstream_distance_and_elevation_gain(
    db: Session, old_fork_db: DataSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    _run(db, reconcile.upgrade)

    # Act
    _seed_upstream_types(db, monkeypatch)

    # Assert
    assert _definitions(db) == {
        UPSTREAM_DISTANCE_ID: ("distance", "meters"),
        UPSTREAM_ELEVATION_GAIN_ID: ("elevation_gain", "meters"),
        GRADE_ID: ("grade", "percent"),
        DISTANCE_CUMULATIVE_ID: ("distance_cumulative", "meters"),
    }
    assert _samples(db, old_fork_db.id)["fit:2"] == (DISTANCE_CUMULATIVE_ID, Decimal("512.25"))


def test_second_run_changes_nothing(db: Session, old_fork_db: DataSource, monkeypatch: pytest.MonkeyPatch) -> None:
    # Arrange
    _run(db, reconcile.upgrade)
    _seed_upstream_types(db, monkeypatch)
    before = _snapshot(db, old_fork_db.id)
    coverage_before = _coverage(db, old_fork_db.user_id)

    # Act
    _run(db, reconcile.upgrade)

    # Assert
    assert _snapshot(db, old_fork_db.id) == before
    assert _coverage(db, old_fork_db.user_id) == coverage_before


def test_fresh_database_is_left_alone(db: Session) -> None:
    # Arrange: a database built from the 0.11 models and seeded holds 185 distance, not 185 grade
    before = _snapshot(db)

    # Act
    _run(db, reconcile.upgrade)

    # Assert
    assert _snapshot(db) == before
    assert _definitions(db)[UPSTREAM_DISTANCE_ID] == ("distance", "meters")


def test_empty_definition_table_is_left_alone(db: Session) -> None:
    # Arrange: on a fresh database alembic runs before anything seeds series types
    db.execute(text("DELETE FROM series_type_definition"))

    # Act
    _run(db, reconcile.upgrade)

    # Assert
    assert db.execute(text("SELECT count(*) FROM series_type_definition")).scalar() == 0


def test_refuses_to_merge_into_a_target_that_already_has_rows(db: Session, old_fork_db: DataSource) -> None:
    # Arrange
    db.add(SeriesTypeDefinition(id=DISTANCE_CUMULATIVE_ID, code="distance_cumulative", unit="meters"))
    db.flush()
    db.add(_sample(old_fork_db, DISTANCE_CUMULATIVE_ID, "other:1", "512.25", 1))
    db.flush()

    # Act / Assert
    with pytest.raises(RuntimeError, match="already has rows on series type 9002"):
        _run(db, reconcile.upgrade)


def test_downgrade_restores_old_ids_before_the_seed(db: Session, old_fork_db: DataSource) -> None:
    # Arrange
    before = _snapshot(db, old_fork_db.id)
    _run(db, reconcile.upgrade)

    # Act
    _run(db, reconcile.downgrade)

    # Assert
    assert _snapshot(db, old_fork_db.id) == before
    assert _coverage(db, old_fork_db.user_id) == {"distance", "grade", "heart_rate"}


def test_downgrade_refuses_once_upstream_ids_exist(
    db: Session, old_fork_db: DataSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Arrange
    _run(db, reconcile.upgrade)
    _seed_upstream_types(db, monkeypatch)

    # Act / Assert
    with pytest.raises(RuntimeError, match="upstream 0.11 ids"):
        _run(db, reconcile.downgrade)


def test_refuses_grade_move_when_a_0_11_table_holds_rows_on_185(db: Session, old_fork_db: DataSource) -> None:
    # Arrange: a 0.11 worker mirrored a workout distance (upstream 185) before the reconcile ran
    workout = EventRecordFactory(data_source=old_fork_db)
    db.add(
        EventRecordAggregate(
            id=uuid4(),
            record_id=workout.id,
            series_type_definition_id=OLD_GRADE_ID,
            computed_by=ComputedBy.PROVIDER,
            sum=Decimal("10000"),
            count=1,
        )
    )
    db.flush()
    before = _snapshot(db, old_fork_db.id)

    # Act / Assert
    with pytest.raises(RuntimeError, match="Rows on series 185 in public.event_record_aggregate look like upstream"):
        _run(db, reconcile.upgrade)
    assert _snapshot(db, old_fork_db.id) == before
    assert _coverage(db, old_fork_db.user_id) == {"distance", "grade", "heart_rate"}


def test_moves_grade_rows_held_in_pre_0_11_tables(db: Session, old_fork_db: DataSource) -> None:
    # Arrange
    db.add_all(
        [
            _sample(old_fork_db, OLD_GRADE_ID, "grade:2", "-1.25", 1),
            _sample(old_fork_db, OLD_GRADE_ID, "grade:3", "7", 2),
            DataPointSeriesArchive(
                id=uuid4(),
                data_source_id=old_fork_db.id,
                series_type_definition_id=OLD_GRADE_ID,
                bucket_start_at=T,
                aggregation_type=AggregationMethod.AVG,
                value=Decimal("2.75"),
                sample_count=3,
            ),
        ]
    )
    db.flush()

    # Act
    _run(db, reconcile.upgrade)

    # Assert
    samples = _samples(db, old_fork_db.id)
    assert {key: samples[key] for key in ("grade:1", "grade:2", "grade:3")} == {
        "grade:1": (GRADE_ID, Decimal("2.5")),
        "grade:2": (GRADE_ID, Decimal("-1.25")),
        "grade:3": (GRADE_ID, Decimal("7")),
    }
    assert _type_counts(db, "series_sample") == {GRADE_ID: 3, DISTANCE_CUMULATIVE_ID: 3}
    assert _type_counts(db, "data_point_series_archive") == {GRADE_ID: 1, DISTANCE_CUMULATIVE_ID: 1}


def test_skips_index_rename_when_both_names_exist(db: Session) -> None:
    # Arrange: old-named duplicates next to the model's indexes. The rename is skipped and the
    # old-named duplicates stay behind; nothing reads them, dropping them is left to an operator.
    for old, _new in INDEX_NAMES:
        column = "parent_external_id" if "parent" in old else "external_id"
        db.execute(text(f"CREATE INDEX {old} ON series_sample ({column}, data_source_id, series_type_definition_id)"))

    # Act
    _run(db, reconcile.upgrade)

    # Assert
    assert _indexes(db) == {name: True for pair in INDEX_NAMES for name in pair}
