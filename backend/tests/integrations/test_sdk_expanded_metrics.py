"""Circle fork: SDK ingest of expanded HealthKit metrics, exact metric replacement and running units.

Kept apart from the upstream ``test_sdk_import.py`` so upgrades do not conflict on it.
"""

import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.orm import Session

from app.models import DataSource, EventRecordAggregate, SeriesSample
from app.schemas.enums import Resolution, SeriesType, get_series_type_id
from app.schemas.model_crud.activities import TimeSeriesQueryParams, TimeSeriesSampleCreate
from app.schemas.providers.mobile_sdk import SyncRequest as SDKSyncRequest
from app.schemas.providers.mobile_sdk import WorkoutStatistic
from app.services.sdk.import_service import ImportService, _sends_fraction_percentages
from app.services.timeseries_service import timeseries_service
from tests.factories import UserFactory

SDK_ENVELOPE: dict[str, str] = {
    "provider": "apple",
    "sdkVersion": "1.0.0",
    "syncTimestamp": "2025-04-10T12:00:00Z",
}


@pytest.fixture(autouse=True)
def mock_sleep_redis() -> Any:
    """Mock Redis client and Celery task in sleep_service to prevent connection errors."""
    mock_redis = MagicMock()
    with (
        patch("app.services.sdk.sleep_service.get_redis_client") as mock_get_redis,
        patch("app.services.sdk.sleep_service.celery_app"),
    ):
        mock_get_redis.return_value = mock_redis
        yield mock_redis


class TestAppleExpandedMetricUnits:
    """Unit handling for Apple running dynamics and seriesSamples children."""

    @pytest.fixture
    def import_service(self) -> ImportService:
        return ImportService(log=logging.getLogger("test"))

    @staticmethod
    def _record(metric_type: str, value: float, unit: str | None = "") -> dict[str, Any]:
        return {
            "id": f"test-{metric_type}",
            "type": metric_type,
            "unit": unit,
            "value": value,
            "startDate": "2025-04-10T12:00:00Z",
            "endDate": "2025-04-10T12:00:00Z",
            "source": {
                "name": "Test Device",
                "bundleIdentifier": "test",
            },
        }

    def _build_request(
        self, provider: str, records: list[dict[str, Any]], sdk_version: str = "1.0.0"
    ) -> SDKSyncRequest:
        return SDKSyncRequest(
            **{
                "provider": provider,
                "sdkVersion": sdk_version,
                "syncTimestamp": "2025-04-10T12:00:00Z",
                "data": {"records": records},
            }
        )

    @pytest.mark.parametrize(
        ("metric_type", "value", "unit", "expected"),
        [
            ("HKQuantityTypeIdentifierRunningStrideLength", 1.2, "m", Decimal("120.0")),
            ("HKQuantityTypeIdentifierRunningVerticalOscillation", 0.08, "m", Decimal("8.00")),
            ("HKQuantityTypeIdentifierRunningGroundContactTime", 0.25, "s", Decimal("250.00")),
        ],
    )
    def test_apple_running_metrics_use_canonical_units(
        self,
        import_service: ImportService,
        metric_type: str,
        value: float,
        unit: str,
        expected: Decimal,
    ) -> None:
        request = self._build_request("apple", [self._record(metric_type, value, unit=unit)])
        samples = import_service._build_statistic_bundles(request.data.records, request.provider, str(uuid4()))

        assert len(samples) == 1
        assert samples[0].value == expected
        assert samples[0].sample_kind == "continuous"
        assert samples[0].unit_normalized is True
        assert samples[0].recorded_end_at is not None

    def test_workout_running_statistic_is_marked_summary_and_retains_parent(
        self, import_service: ImportService
    ) -> None:
        request = self._build_request("apple", [])
        samples = import_service._extract_metrics_from_workout_stats(
            [WorkoutStatistic(type="averageRunningStrideLength", value=1.2, unit="m")],
            UUID(str(uuid4())),
            "Watch",
            None,
            request.syncTimestamp,
            None,
            "apple",
            "Apple Watch",
            parent_external_id="workout-1",
        )[1]

        assert len(samples) == 1
        assert samples[0].sample_kind == "summary"
        assert samples[0].parent_external_id == "workout-1"
        assert samples[0].external_id == "workout-1:averageRunningStrideLength"
        assert samples[0].value == Decimal("120.0")
        assert samples[0].unit_normalized is True

    def test_apple_running_sample_with_unknown_unit_is_rejected(self, import_service: ImportService) -> None:
        request = self._build_request(
            "apple",
            [self._record("HKQuantityTypeIdentifierRunningPower", 250, unit="horsepower")],
        )

        with pytest.raises(ValueError, match="Unsupported unit"):
            import_service._build_statistic_bundles(request.data.records, request.provider, str(uuid4()))

    def test_expanded_metric_uses_child_identity_and_suppresses_parent_aggregate(
        self, import_service: ImportService
    ) -> None:
        request = self._build_request(
            "apple",
            [
                {
                    **self._record("HKQuantityTypeIdentifierHeartRate", 140, unit="count/min"),
                    "id": "parent-quantity",
                    "seriesSamples": [
                        {
                            "id": "child-1",
                            "startDate": "2025-04-10T12:00:00Z",
                            "endDate": "2025-04-10T12:00:01Z",
                            "value": 140,
                            "unit": "count/min",
                        },
                        {
                            "id": "child-2",
                            "startDate": "2025-04-10T12:00:01Z",
                            "endDate": "2025-04-10T12:00:02Z",
                            "value": 141,
                            "unit": "count/min",
                        },
                    ],
                }
            ],
        )

        samples = import_service._build_statistic_bundles(request.data.records, request.provider, str(uuid4()))

        assert [sample.external_id for sample in samples] == ["child-1", "child-2"]
        assert {sample.parent_external_id for sample in samples} == {"parent-quantity"}

    @staticmethod
    def _expanded(metric_type: str, unit: str, values: list[float]) -> dict[str, Any]:
        base = datetime(2025, 4, 10, 12, tzinfo=timezone.utc)
        return {
            "id": "expanded-parent",
            "type": metric_type,
            "unit": unit,
            "startDate": "2025-04-10T12:00:00Z",
            "endDate": "2025-04-10T12:10:00Z",
            "source": {"name": "Apple Watch", "bundleIdentifier": "com.apple.health"},
            "seriesSamples": [
                {
                    "id": f"expanded-child-{index}",
                    "startDate": (base + timedelta(minutes=index)).isoformat(),
                    "endDate": (base + timedelta(minutes=index + 1)).isoformat(),
                    "value": value,
                    "unit": unit,
                }
                for index, value in enumerate(values)
            ],
        }

    @pytest.mark.parametrize(
        ("sdk_version", "expected"),
        [("0.16.0", Decimal("12.0")), ("0.15.1-circle.2", Decimal("12.0")), ("0.17.0", Decimal("0.12"))],
    )
    def test_expanded_children_follow_the_sdk_version_percentage_gate(
        self, import_service: ImportService, sdk_version: str, expected: Decimal
    ) -> None:
        """Children are scaled by the same sdkVersion rule as plain records."""
        record = self._expanded("HKQuantityTypeIdentifierWalkingAsymmetryPercentage", "%", [0.12])
        request = self._build_request("apple", [record], sdk_version=sdk_version)

        samples = import_service._build_statistic_bundles(
            request.data.records, request.provider, str(uuid4()), request.sdkVersion
        )

        assert [sample.value for sample in samples] == [expected]

    def test_expanded_children_carry_interval_window_and_parent(self, import_service: ImportService) -> None:
        request = self._build_request(
            "apple", [self._expanded("HKQuantityTypeIdentifierHeartRate", "count/min", [140, 141])]
        )

        samples = import_service._build_statistic_bundles(request.data.records, request.provider, str(uuid4()))

        assert [sample.window_seconds for sample in samples] == [60, 60]
        assert [sample.recorded_end_at - sample.recorded_at for sample in samples] == [timedelta(minutes=1)] * 2
        assert {sample.parent_external_id for sample in samples} == {"expanded-parent"}

    def test_expanded_energy_children_use_the_small_calorie_rule(self, import_service: ImportService) -> None:
        request = self._build_request(
            "apple", [self._expanded("HKQuantityTypeIdentifierDietaryEnergyConsumed", "cal", [250_000])]
        )

        samples = import_service._build_statistic_bundles(request.data.records, request.provider, str(uuid4()))

        assert [sample.value for sample in samples] == [Decimal("250")]

    @pytest.mark.parametrize(
        ("sdk_version", "scaled"),
        [("0.15.1-circle.2", True), ("0.17.0-circle.1", True), ("0.17.0+circle.1", False), ("0.17.0", False)],
    )
    def test_fork_sdk_version_strings_against_the_percentage_gate(self, sdk_version: str, scaled: bool) -> None:
        """H6: a `-circle.N` suffix fails PEP 440 and counts as an old build; `+circle.N` does not."""
        assert _sends_fraction_percentages("apple", sdk_version) is scaled


class TestAppleExpandedMetricLifecycle:
    @staticmethod
    def _payload(records: list[dict[str, Any]], deleted: list[dict[str, str]] | None = None) -> dict[str, Any]:
        return {
            **SDK_ENVELOPE,
            "data": {"records": records, "deletedMetrics": deleted or []},
        }

    @staticmethod
    def _record(value: float, samples: list[dict[str, Any]] | None = None) -> dict[str, Any]:
        record: dict[str, Any] = {
            "id": "parent-lifecycle",
            "type": "HKQuantityTypeIdentifierHeartRate",
            "startDate": "2025-04-10T12:00:00Z",
            "endDate": "2025-04-10T12:00:01Z",
            "value": value,
            "unit": "count/min",
            "source": {"name": "Apple Watch", "bundleIdentifier": "com.apple.health"},
        }
        if samples is not None:
            record["seriesSamples"] = samples
        return record

    def test_replay_replace_empty_ordinary_delete_and_isolation(self, db: Session) -> None:
        import_service = ImportService(log=logging.getLogger("test"))
        owner = UserFactory()
        other_owner = UserFactory()
        first = [
            {
                "id": "child-1",
                "startDate": "2025-04-10T12:00:00Z",
                "endDate": "2025-04-10T12:00:01Z",
                "value": 140,
                "unit": "count/min",
            },
            {
                "id": "child-2",
                "startDate": "2025-04-10T12:00:01Z",
                "endDate": "2025-04-10T12:00:02Z",
                "value": 141,
                "unit": "count/min",
            },
        ]
        import_service.load_data(db, self._payload([self._record(140, first)]), str(owner.id))
        import_service.load_data(db, self._payload([self._record(140, first)]), str(owner.id))
        assert db.query(SeriesSample).count() == 2

        replacement = [first[0] | {"value": 150}]
        import_service.load_data(db, self._payload([self._record(150, replacement)]), str(owner.id))
        rows = db.query(SeriesSample).all()
        assert len(rows) == 1
        assert rows[0].value == Decimal("150")

        import_service.load_data(db, self._payload([self._record(0, [])]), str(owner.id))
        assert db.query(SeriesSample).count() == 0

        import_service.load_data(db, self._payload([self._record(151)]), str(owner.id))
        assert db.query(SeriesSample).count() == 1

        other_samples = [first[0] | {"id": "other-child", "value": 130}]
        import_service.load_data(db, self._payload([self._record(130, other_samples)]), str(other_owner.id))
        strava = TimeSeriesSampleCreate(
            id=uuid4(),
            external_id="parent-lifecycle",
            user_id=owner.id,
            source="strava",
            provider="strava",
            recorded_at=datetime.fromisoformat("2025-04-10T12:00:00+00:00"),
            value=160,
            series_type=SeriesType.heart_rate,
        )
        timeseries_service.bulk_create_samples(db, [strava])
        db.commit()

        import_service.load_data(
            db,
            self._payload([], [{"id": "parent-lifecycle", "type": "HKQuantityTypeIdentifierHeartRate"}]),
            str(owner.id),
        )
        apple_sources = db.query(DataSource).filter(DataSource.provider == "apple").all()
        assert (
            db.query(SeriesSample).filter(SeriesSample.data_source_id.in_([s.id for s in apple_sources])).count() == 1
        )
        assert db.query(SeriesSample).filter(SeriesSample.external_id == "parent-lifecycle").count() == 1

        malformed = self._record(0, [first[0] | {"endDate": "2025-04-10T11:00:00Z"}])
        with pytest.raises(ValidationError):
            import_service.load_data(db, self._payload([malformed]), str(owner.id))
        assert db.query(SeriesSample).filter(SeriesSample.external_id == "parent-lifecycle").count() == 1

    def test_expanded_insert_crossing_chunk_boundary_replays_without_growth(self, db: Session) -> None:
        import_service = ImportService(log=logging.getLogger("test"))
        owner = UserFactory()
        base = datetime(2025, 4, 10, 12, tzinfo=timezone.utc)
        samples = []
        for index in range(5_001):
            start = base + timedelta(seconds=index)
            end = start + timedelta(seconds=1)
            samples.append(
                {
                    "id": f"chunk-child-{index}",
                    "startDate": start.isoformat().replace("+00:00", "Z"),
                    "endDate": end.isoformat().replace("+00:00", "Z"),
                    "value": 140 + (index % 5),
                    "unit": "count/min",
                }
            )
        payload = self._payload([self._record(140, samples)])

        import_service.load_data(db, payload, str(owner.id))
        import_service.load_data(db, payload, str(owner.id))

        assert db.query(SeriesSample).count() == 5_001

    def test_later_chunk_failure_rolls_back_replacement(self, db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
        import_service = ImportService(log=logging.getLogger("test"))
        owner = UserFactory()
        original = [
            {
                "id": "rollback-child-1",
                "startDate": "2025-04-10T12:00:00Z",
                "endDate": "2025-04-10T12:00:01Z",
                "value": 140,
                "unit": "count/min",
            },
            {
                "id": "rollback-child-2",
                "startDate": "2025-04-10T12:00:01Z",
                "endDate": "2025-04-10T12:00:02Z",
                "value": 141,
                "unit": "count/min",
            },
        ]
        import_service.load_data(db, self._payload([self._record(140, original)]), str(owner.id))

        replacement = [original[0] | {"id": f"replacement-{index}", "value": 150} for index in range(5_001)]
        original_bulk = timeseries_service.bulk_create_samples
        calls = 0

        def fail_second_batch(*args: Any, **kwargs: Any) -> Any:
            nonlocal calls
            calls += 1
            if calls == 2:
                raise RuntimeError("injected chunk failure")
            return original_bulk(*args, **kwargs)

        monkeypatch.setattr(timeseries_service, "bulk_create_samples", fail_second_batch)
        with pytest.raises(RuntimeError, match="injected chunk failure"):
            import_service.load_data(db, self._payload([self._record(150, replacement)]), str(owner.id))
        db.rollback()

        assert db.query(SeriesSample).count() == 2
        assert {row.external_id for row in db.query(SeriesSample).all()} == {
            "rollback-child-1",
            "rollback-child-2",
        }


class TestAppleWorkoutStatisticSessions:
    def test_new_workout_running_statistic_is_a_session_value(self, db: Session) -> None:
        """A statistic of a newly inserted workout lands in event_record_aggregate, normalized."""
        import_service = ImportService(log=logging.getLogger("test"))
        owner = UserFactory()
        payload = {
            **SDK_ENVELOPE,
            "data": {
                "workouts": [
                    {
                        "id": "workout-session-1",
                        "type": "running",
                        "startDate": "2025-04-10T12:00:00Z",
                        "endDate": "2025-04-10T12:30:00Z",
                        "source": {"name": "Apple Watch", "bundleIdentifier": "com.apple.health"},
                        "values": [{"type": "averageRunningStrideLength", "value": 1.2, "unit": "m"}],
                    }
                ]
            },
        }

        import_service.load_data(db, payload, str(owner.id))

        row = (
            db.query(EventRecordAggregate)
            .filter(
                EventRecordAggregate.series_type_definition_id == get_series_type_id(SeriesType.running_stride_length)
            )
            .one()
        )
        assert row.avg == Decimal("120")
        assert db.query(SeriesSample).count() == 0


_HEART_RATE = "HKQuantityTypeIdentifierHeartRate"


def _hr_record(record_id: str, start: datetime, value: float, metric: str = _HEART_RATE) -> dict[str, Any]:
    return {
        "id": record_id,
        "type": metric,
        "startDate": start.isoformat(),
        "endDate": (start + timedelta(seconds=30)).isoformat(),
        "value": value,
        "unit": "count/min" if metric.endswith("HeartRate") else "count",
        "source": {"name": "Apple Watch", "bundleIdentifier": "com.apple.health"},
    }


class TestBatchedMetricReplacement:
    _START = datetime(2025, 4, 10, 23, 50, tzinfo=timezone.utc)

    def _payload(self, values: list[float], deleted: list[dict[str, str]] | None = None) -> dict[str, Any]:
        records = [
            _hr_record(f"hr-{index}", self._START + timedelta(minutes=index * 10), value)
            for index, value in enumerate(values)
        ] + [_hr_record("steps-0", self._START, 12, "HKQuantityTypeIdentifierStepCount")]
        return {**SDK_ENVELOPE, "data": {"records": records, "deletedMetrics": deleted or []}}

    def test_replacement_queues_every_touched_day_once(self, db: Session) -> None:
        """Many identities across series types go out as one batched delete and one rollup queue call."""
        import_service = ImportService(log=logging.getLogger("test"))
        owner = UserFactory()
        import_service.load_data(db, self._payload([140, 141, 142]), str(owner.id))
        assert db.query(SeriesSample).count() == 4

        with patch(
            "app.repositories.series_sample_identity_repository.mark_dirty_days",
        ) as queue_days:
            import_service.load_data(db, self._payload([150, 151, 152]), str(owner.id))

        queue_days.assert_called_once()
        days = {day for _, day in queue_days.call_args.args[1]}
        # The replaced samples straddle UTC midnight: both local days are queued.
        assert days == {self._START.date(), (self._START + timedelta(minutes=20)).date()}
        assert sorted(float(row.value) for row in db.query(SeriesSample).all()) == [12, 150, 151, 152]

    def test_deleted_metrics_share_the_batch(self, db: Session) -> None:
        import_service = ImportService(log=logging.getLogger("test"))
        owner = UserFactory()
        import_service.load_data(db, self._payload([140, 141]), str(owner.id))

        deleted = [
            {"id": "hr-0", "type": "HKQuantityTypeIdentifierHeartRate"},
            {"id": "hr-1", "type": "HKQuantityTypeIdentifierHeartRate"},
            {"id": "steps-0", "type": "HKQuantityTypeIdentifierStepCount"},
        ]
        payload = {**SDK_ENVELOPE, "data": {"records": [], "deletedMetrics": deleted}}
        import_service.load_data(db, payload, str(owner.id))

        assert db.query(SeriesSample).count() == 0


class TestTimeseriesForkFields:
    def test_raw_samples_carry_fork_fields_and_buckets_do_not(self, db: Session) -> None:
        import_service = ImportService(log=logging.getLogger("test"))
        owner = UserFactory()
        start = datetime(2025, 4, 10, 12, tzinfo=timezone.utc)
        record = {
            **_hr_record("hr-parent", start, 140),
            "seriesSamples": [
                {
                    "id": "hr-child",
                    "startDate": start.isoformat(),
                    "endDate": (start + timedelta(seconds=5)).isoformat(),
                    "value": 140,
                    "unit": "count/min",
                }
            ],
        }
        import_service.load_data(db, {**SDK_ENVELOPE, "data": {"records": [record]}}, str(owner.id))
        window = {"start_datetime": start, "end_datetime": start + timedelta(hours=1)}

        raw = timeseries_service.get_timeseries(
            db, owner.id, [SeriesType.heart_rate], TimeSeriesQueryParams(**window)
        ).data
        bucketed = timeseries_service.get_timeseries(
            db, owner.id, [SeriesType.heart_rate], TimeSeriesQueryParams(**window, resolution=Resolution.ONE_MIN)
        ).data

        assert [(s.sample_kind, s.unit_normalized, s.parent_id) for s in raw] == [("continuous", False, "hr-parent")]
        assert raw[0].end_timestamp == start + timedelta(seconds=5)
        assert len(bucketed) == 1
        assert (bucketed[0].sample_kind, bucketed[0].unit_normalized, bucketed[0].parent_id) == (None, None, None)
        assert bucketed[0].end_timestamp is None
