"""Synthetic retention regressions for one bounded, fair Strava cleanup policy."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from sqlalchemy import and_, literal, select
from sqlalchemy.orm import Session
from sqlalchemy.sql import visitors

from app.models import (
    DataPointSeries,
    DataPointSeriesArchive,
    EventRecord,
    StravaActivityRefresh,
    WorkoutDetails,
    WorkoutRouteChunk,
    WorkoutRouteManifest,
    WorkoutRoutePart,
    WorkoutStreamChunk,
    WorkoutStreamManifest,
)
from app.repositories import archival_repository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import AggregationMethod, ProviderName
from tests.factories import (
    DataPointSeriesFactory,
    DataSourceFactory,
    EventRecordFactory,
    UserConnectionFactory,
    UserFactory,
    WorkoutDetailGenerationFactory,
    WorkoutDetailsFactory,
    WorkoutRouteChunkFactory,
    WorkoutRouteManifestFactory,
    WorkoutRoutePartFactory,
    WorkoutSourceIdentityFactory,
    WorkoutStreamChunkFactory,
    WorkoutStreamManifestFactory,
)

NOW = datetime(2026, 10, 13, 12, tzinfo=timezone.utc)
FETCHED = NOW - timedelta(days=8)
EXPIRED = NOW - timedelta(days=1)


def _seed(db: Session, copies: int = 1, *, provider: ProviderName = ProviderName.STRAVA) -> dict[str, list[Any]]:
    user = UserFactory()
    connection = UserConnectionFactory(user=user, provider="strava", status=ConnectionStatus.ACTIVE)
    source = DataSourceFactory(user=user, provider=provider, user_connection_id=connection.id)
    material: dict[str, list[Any]] = {
        name: [] for name in ("receipts", "streams", "routes", "events", "samples", "archives")
    }
    for index in range(copies):
        event = EventRecordFactory(
            data_source=source,
            external_id=f"synthetic-expiry-{index}",
            created_at=FETCHED,
            start_datetime=NOW - timedelta(days=30, minutes=index),
            duration_seconds=60,
            zone_offset="+00:00",
        )
        generation = WorkoutDetailGenerationFactory(event_record=event, is_published=True)
        clock = dict(
            source_provider="strava" if provider == ProviderName.STRAVA else None,
            source_fetched_at=FETCHED if provider == ProviderName.STRAVA else None,
            source_expires_at=EXPIRED if provider == ProviderName.STRAVA else None,
            source_refresh_id=f"synthetic-refresh-{index}" if provider == ProviderName.STRAVA else None,
            source_connection_revision="synthetic-connection:1" if provider == ProviderName.STRAVA else None,
        )
        stream = WorkoutStreamManifestFactory(generation=generation, **clock)
        WorkoutStreamChunkFactory(stream_manifest=stream)
        route = WorkoutRouteManifestFactory(generation=generation, **clock)
        part = WorkoutRoutePartFactory(route_manifest=route)
        WorkoutRouteChunkFactory(route_part=part)
        WorkoutDetailsFactory(event_record=event)
        sample = DataPointSeriesFactory(data_source=source, created_at=FETCHED, recorded_at=event.start_datetime)
        archive = DataPointSeriesArchive(
            id=uuid4(),
            data_source_id=source.id,
            series_type_definition_id=sample.series_type_definition_id,
            bucket_start_at=NOW - timedelta(days=30 + index),
            aggregation_type=AggregationMethod.AVG,
            value=Decimal("130"),
            sample_count=1,
        )
        db.add(archive)
        if provider == ProviderName.STRAVA:
            receipt = StravaActivityRefresh(
                id=uuid4(),
                user_id=user.id,
                event_record_id=event.id,
                user_connection_id=connection.id,
                provider_activity_id=event.external_id,
                idempotency_key=f"synthetic-refresh-{index}",
                connection_revision="synthetic-connection:1",
                status="partial",
                requested_at=FETCHED,
                completed_at=FETCHED,
                attempt_count=1,
                detail_status="empty",
                detail_fetched_at=FETCHED,
                detail_expires_at=EXPIRED,
                detail_payload={"synthetic": "detail"},
                streams_status="empty",
                streams_fetched_at=FETCHED,
                streams_expires_at=EXPIRED,
                streams_payload={"synthetic": "streams"},
            )
            db.add(receipt)
            material["receipts"].append(receipt)
        for name, row in (
            ("streams", stream),
            ("routes", route),
            ("events", event),
            ("samples", sample),
            ("archives", archive),
        ):
            material[name].append(row)
    db.flush()
    return material


def test_small_budget_progresses_each_family_and_reports_backlog(db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    _seed(db, copies=3)
    monkeypatch.setattr(archival_repository, "MAX_ROWS_PER_RUN", 8)
    repository = archival_repository.DataPointSeriesArchiveRepository()

    first = repository.cleanup_expired_strava_material(db, NOW)

    for key in (
        "detail_payloads_cleared",
        "streams_payloads_cleared",
        "stream_manifests_deleted",
        "route_manifests_deleted",
        "legacy_workout_details_deleted",
        "legacy_event_scalars_cleared",
        "legacy_samples_deleted",
        "legacy_archive_rows_deleted",
    ):
        assert first[key] == 1, key
    assert first["processed_rows"] == 8
    assert first["cap_reached"] is True
    assert first["backlog_remaining"] is True
    second = repository.cleanup_expired_strava_material(db, NOW + timedelta(minutes=1))
    third = repository.cleanup_expired_strava_material(db, NOW + timedelta(minutes=2))
    assert second["processed_rows"] == third["processed_rows"] == 8
    assert third["backlog_remaining"] is False
    empty = repository.cleanup_expired_strava_material(db, NOW + timedelta(minutes=3))
    assert empty["processed_rows"] == 0
    assert empty["cap_reached"] is False
    assert empty["backlog_remaining"] is False


def test_minute_rotation_progresses_all_families_when_budget_cannot_fit_a_round(
    db: Session, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed(db, copies=3)
    monkeypatch.setattr(archival_repository, "MAX_ROWS_PER_RUN", 2)
    repository = archival_repository.DataPointSeriesArchiveRepository()
    totals: dict[str, int] = {}

    for minute in range(7):
        summary = repository.cleanup_expired_strava_material(db, NOW + timedelta(minutes=minute))
        assert summary["processed_rows"] <= 2
        assert summary["backlog_remaining"] is True
        for key in (
            "detail_payloads_cleared",
            "streams_payloads_cleared",
            "stream_manifests_deleted",
            "route_manifests_deleted",
            "legacy_workout_details_deleted",
            "legacy_event_scalars_cleared",
            "legacy_samples_deleted",
            "legacy_archive_rows_deleted",
        ):
            totals[key] = totals.get(key, 0) + summary[key]

    assert all(count >= 1 for count in totals.values())


def test_expired_components_are_independent_and_chunk_cascades_leave_identities(db: Session) -> None:
    material = _seed(db)
    receipt = material["receipts"][0]
    stream = material["streams"][0]
    receipt.streams_fetched_at = NOW - timedelta(hours=1)
    receipt.streams_expires_at = NOW + timedelta(days=1)
    stream.source_fetched_at = receipt.streams_fetched_at
    stream.source_expires_at = receipt.streams_expires_at
    event = material["events"][0]
    event_snapshot = (
        event.id,
        event.external_id,
        event.data_source_id,
        event.start_datetime,
        event.end_datetime,
        event.category,
    )
    stream_id, route_id, receipt_id = stream.id, material["routes"][0].id, receipt.id
    db.flush()

    summary = archival_repository.DataPointSeriesArchiveRepository().cleanup_expired_strava_material(db, NOW)

    assert summary["detail_payloads_cleared"] == 1
    assert summary["streams_payloads_cleared"] == summary["stream_manifests_deleted"] == 0
    assert summary["route_manifests_deleted"] == 1
    db.expire_all()
    remaining_receipt = db.get(StravaActivityRefresh, receipt_id)
    assert remaining_receipt is not None
    assert remaining_receipt.detail_payload is None
    assert remaining_receipt.streams_payload == {"synthetic": "streams"}
    assert remaining_receipt.detail_expires_at == EXPIRED
    assert db.query(WorkoutStreamChunk).filter_by(stream_manifest_id=stream_id).count() == 1
    assert db.query(WorkoutRouteManifest).filter_by(id=route_id).count() == 0
    assert db.query(WorkoutRoutePart).count() == db.query(WorkoutRouteChunk).count() == 0
    remaining_event = db.get(EventRecord, event_snapshot[0])
    assert remaining_event is not None
    assert (
        remaining_event.id,
        remaining_event.external_id,
        remaining_event.data_source_id,
        remaining_event.start_datetime,
        remaining_event.end_datetime,
        remaining_event.category,
    ) == event_snapshot
    assert remaining_event.type is None
    assert remaining_event.duration_seconds is None
    assert remaining_event.zone_offset is None


@pytest.mark.parametrize("provider", [ProviderName.APPLE, ProviderName.GARMIN])
def test_other_provider_material_and_source_identity_are_preserved(db: Session, provider: ProviderName) -> None:
    material = _seed(db, provider=provider)
    identity = WorkoutSourceIdentityFactory(event_record=material["events"][0])
    identity_id, event_id = identity.id, material["events"][0].id
    db.flush()

    summary = archival_repository.DataPointSeriesArchiveRepository().cleanup_expired_strava_material(db, NOW)

    assert summary["processed_rows"] == 0
    assert summary["backlog_remaining"] is False
    db.expire_all()
    assert db.get(type(identity), identity_id) is not None
    assert db.get(EventRecord, event_id).type == "running"
    for model in (
        WorkoutDetails,
        WorkoutStreamManifest,
        WorkoutStreamChunk,
        WorkoutRouteManifest,
        WorkoutRoutePart,
        WorkoutRouteChunk,
        DataPointSeries,
        DataPointSeriesArchive,
    ):
        assert db.query(model).count() == 1


def test_legacy_event_two_mutations_share_the_hard_row_budget(db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    event = EventRecordFactory(data_source=DataSourceFactory(provider=ProviderName.STRAVA), created_at=FETCHED)
    WorkoutDetailsFactory(event_record=event)
    db.flush()
    monkeypatch.setattr(archival_repository, "MAX_ROWS_PER_RUN", 1)
    repository = archival_repository.DataPointSeriesArchiveRepository()

    skipped = repository.cleanup_expired_strava_material(db, NOW)

    assert skipped["processed_rows"] == 0
    assert skipped["cap_reached"] is True
    assert skipped["backlog_remaining"] is True
    monkeypatch.setattr(archival_repository, "MAX_ROWS_PER_RUN", 2)
    completed = repository.cleanup_expired_strava_material(db, NOW + timedelta(minutes=1))
    assert completed["legacy_workout_details_deleted"] == completed["legacy_event_scalars_cleared"] == 1
    assert completed["processed_rows"] == 2
    assert completed["backlog_remaining"] is False


def test_time_budget_is_between_batches_and_backlog_is_reported(db: Session, monkeypatch: pytest.MonkeyPatch) -> None:
    _seed(db)
    monkeypatch.setattr(archival_repository, "MAX_SECONDS_PER_RUN", 0)

    summary = archival_repository.DataPointSeriesArchiveRepository().cleanup_expired_strava_material(db, NOW)

    assert summary["processed_rows"] == 0
    assert summary["cap_reached"] is True
    assert summary["backlog_remaining"] is True


@pytest.mark.parametrize("family", ["detail", "streams", "stream_manifest", "route_manifest"])
@pytest.mark.parametrize(
    ("fetched", "expires", "due"),
    [
        (None, None, True),
        (None, NOW + timedelta(days=1), True),
        (NOW, None, True),
        (FETCHED, EXPIRED, True),
        (NOW, NOW, True),
        (NOW, NOW - timedelta(seconds=1), True),
        (NOW, NOW + timedelta(days=7, seconds=1), True),
        (NOW, NOW + timedelta(days=7), False),
    ],
)
def test_retention_selectors_fail_closed_for_legacy_missing_or_incoherent_clocks(
    db: Session,
    monkeypatch: pytest.MonkeyPatch,
    family: str,
    fetched: datetime | None,
    expires: datetime | None,
    due: bool,
) -> None:
    # Current check constraints reject malformed rows. Evaluate the actual
    # cleanup selector with synthetic clock literals instead of dropping those
    # protections to simulate a pre-constraint database.
    captured: list[Any] = []
    fake_db = MagicMock()

    def record_query(query: Any) -> None:
        captured.append(query)
        return

    fake_db.scalar.side_effect = record_query
    monkeypatch.setattr(archival_repository, "MAX_ROWS_PER_RUN", 0)
    archival_repository.DataPointSeriesArchiveRepository().cleanup_expired_strava_material(fake_db, NOW)
    table = "strava_activity_refresh" if family in {"detail", "streams"} else f"workout_{family}"
    prefix = family if family in {"detail", "streams"} else "source"
    selected = next(
        query
        for query in captured
        if getattr(query.get_final_froms()[0], "name", None) == table and f"{prefix}_expires_at" in str(query)
    )

    def replace_column(node: Any) -> Any:
        if getattr(getattr(node, "table", None), "name", None) != table:
            return None
        values = {
            f"{prefix}_fetched_at": fetched,
            f"{prefix}_expires_at": expires,
            f"{prefix}_payload": {},
            "source_provider": "strava",
        }
        if node.key in values:
            return literal(values[node.key], type_=node.type)
        return None

    predicate = visitors.replacement_traverse(and_(*selected._where_criteria), {}, replace_column)
    assert (db.scalar(select(literal(True)).where(predicate)) is True) is due
