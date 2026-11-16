"""Stored reads of iOS workout-owned detail.

Fixtures are published through the real stage-2 upload flow rather than inserted
directly, so every assertion here is against data that survived validation,
hashing and atomic publication. A read test that hand-wrote rows could pass
against storage the ingest path would never produce.
"""

from collections.abc import Generator
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.api.routes.v1 import workout_detail_reads as detail_routes
from app.config import settings
from app.models import DataSource, EventRecord, EventRecordDetail, User
from app.repositories.event_record_detail_repository import EventRecordDetailRepository
from app.schemas.enums import EventCategory, SeriesType
from app.schemas.model_crud.activities import EventRecordDetailCreate
from app.services.sdk_token_service import create_sdk_user_token
from app.services.workout_owned_detail.polyline import encode_polyline
from app.services.workout_owned_detail.reads import build_etag, owned_detail_read_service
from tests.api.v1.workout_detail_builders import (
    WORKOUT_START,
    UploadApi,
    activity_entry,
    build_upload,
    event_entry,
    heart_rate_chunk,
    heart_rate_family,
    identity,
    route_chunk,
    unread_route_family,
)
from tests.factories import ApiKeyFactory, UserFactory
from tests.utils import api_key_headers

# A short, well-separated track at five decimal places, so polyline-5 encodes it
# without rounding and a decoded round-trip can be compared tightly.
TRACK = [
    (0, 37.33100, -122.03100),
    (1_000_000, 37.33150, -122.03050),
    (2_000_000, 37.33200, -122.03000),
]


@pytest.fixture(autouse=True)
def enable_flags() -> Generator[None, None, None]:
    with (
        patch.object(settings, "workout_owned_detail_ingest_enabled", True),
        patch.object(settings, "workout_owned_detail_read_enabled", True),
    ):
        yield


@pytest.fixture
def user(db: Session) -> User:
    return UserFactory()


@pytest.fixture
def uploads(client: TestClient, api_v1_prefix: str, user: User) -> UploadApi:
    return UploadApi(client, api_v1_prefix, user.id, create_sdk_user_token("app_test", str(user.id)))


class ReadApi:
    """The four read endpoints, so tests read as requests rather than URLs."""

    def __init__(self, client: TestClient, prefix: str, user_id: Any) -> None:
        self.client = client
        self.base = f"{prefix}/users/{user_id}/events/workouts"
        self.headers = api_key_headers(ApiKeyFactory().plain_key)

    def _get(self, workout_id: Any, suffix: str, etag: str | None = None, **params: Any) -> Any:
        headers = dict(self.headers)
        if etag is not None:
            headers["If-None-Match"] = etag
        return self.client.get(f"{self.base}/{workout_id}/{suffix}", headers=headers, params=params)

    def detail(self, workout_id: Any, etag: str | None = None) -> Any:
        return self._get(workout_id, "detail", etag)

    def streams(self, workout_id: Any, etag: str | None = None, **params: Any) -> Any:
        return self._get(workout_id, "streams", etag, **params)

    def route(self, workout_id: Any, etag: str | None = None, **params: Any) -> Any:
        return self._get(workout_id, "route", etag, **params)

    def structure(self, workout_id: Any, etag: str | None = None) -> Any:
        return self._get(workout_id, "structure", etag)


@pytest.fixture
def reads(client: TestClient, api_v1_prefix: str, user: User) -> ReadApi:
    return ReadApi(client, api_v1_prefix, user.id)


def _workout_id(db: Session) -> Any:
    return db.query(EventRecord).filter(EventRecord.category == "workout").one().id


def _hr(points: list[tuple[int, float, int]] | None = None) -> list:
    return [heart_rate_chunk(0, points or [(0, 131.0, 0), (1_000_000, 147.0, 1), (2_000_000, 129.0, 2)])]


def _route() -> list:
    return [route_chunk(0, 0, TRACK)]


def decode_polyline(encoded: str) -> list[tuple[float, float]]:
    """Reference decoder for the Google encoded-polyline algorithm, precision 5.

    Written independently of the encoder under test: sharing a helper would prove
    only that the module agrees with itself.
    """
    points: list[tuple[float, float]] = []
    index = 0
    latitude = 0
    longitude = 0

    while index < len(encoded):
        for axis in range(2):
            result = 0
            shift = 0
            while True:
                byte = ord(encoded[index]) - 63
                index += 1
                result |= (byte & 0x1F) << shift
                shift += 5
                if byte < 0x20:
                    break
            delta = ~(result >> 1) if result & 1 else result >> 1
            if axis == 0:
                latitude += delta
            else:
                longitude += delta
        points.append((latitude / 1e5, longitude / 1e5))

    return points


class TestPolylineEncoder:
    def test_matches_the_google_documentation_vector(self) -> None:
        encoded = encode_polyline([(38.5, -120.2), (40.7, -120.95), (43.252, -126.453)])

        assert encoded == "_p~iF~ps|U_ulLnnqC_mqNvxq`@"

    def test_round_trips_through_an_independent_decoder(self) -> None:
        coordinates = [(lat, lng) for _, lat, lng in TRACK]

        decoded = decode_polyline(encode_polyline(coordinates))

        assert len(decoded) == len(coordinates)
        for (got_lat, got_lng), (want_lat, want_lng) in zip(decoded, coordinates):
            assert abs(got_lat - want_lat) <= 1e-5
            assert abs(got_lng - want_lng) <= 1e-5

    def test_empty_input_encodes_to_an_empty_string(self) -> None:
        assert encode_polyline([]) == ""


class TestDetail:
    def test_returns_identity_families_and_source_detail(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        upload = build_upload(
            heart_rate_chunks=_hr(),
            route_chunks=_route(),
            events=[event_entry(0, "lap", 0, 600_000_000), event_entry(1, "marker", 900_000_000)],
            activities=[activity_entry(0, "running", 0, 1_800_000_000)],
        )
        assert uploads.publish("upload-detail-0001", upload).json()["state"] == "published"
        workout_id = _workout_id(db)

        body = reads.detail(workout_id).json()

        assert body["event_record_id"] == str(workout_id)
        assert body["generation_number"] == 1
        assert body["schema_version"] == 1
        assert len(body["root_content_hash"]) == 64
        assert body["published_at"] is not None

        assert body["identity"]["provider"] == "apple"
        assert body["identity"]["source_name"] == "Synthetic Watch"
        assert body["identity"]["source_bundle_id"] == "com.example.recorder"
        assert body["identity"]["device_model"] == "Watch7,1"
        assert body["identity"]["original_timezone_offset"] == "-04:00"
        assert body["identity"]["healthkit_workout_uuid"] == "00000000-0000-4000-8000-000000000001"

        # The same summary the events list route serves.
        assert body["aggregates"]["id"] == str(workout_id)
        assert body["aggregates"]["type"] == "running"
        assert body["aggregates"]["source"]["provider"] == "apple"

        assert body["source_detail"]["provider"] == "apple"
        assert body["source_detail"]["workout_type"] == "running"
        # Running is not indoor by definition, so the flag stays unknown rather
        # than claiming the workout happened outdoors.
        assert body["source_detail"]["is_indoor"] is None
        assert body["source_detail"]["source_bundle_id"] == "com.example.recorder"
        assert body["source_detail"]["device_model"] == "Watch7,1"

    def test_summary_reads_each_field_from_the_workout_aggregates(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        """0.11 serves workout summaries from event_record_aggregate, mirrored from workout_details."""
        published = uploads.publish("upload-summary-001", build_upload(heart_rate_chunks=_hr()))
        assert published.json()["state"] == "published"
        workout_id = _workout_id(db)
        EventRecordDetailRepository(EventRecordDetail).bulk_create(
            db,
            [
                EventRecordDetailCreate(
                    record_id=workout_id,
                    distance=Decimal("10012.5"),
                    energy_burned=Decimal("612.4"),
                    energy_series=SeriesType.active_energy,
                    heart_rate_avg=Decimal("148.5"),
                    heart_rate_max=171,
                    total_elevation_gain=Decimal("87.25"),
                )
            ],
            EventCategory.WORKOUT,
        )
        db.flush()

        aggregates = reads.detail(workout_id).json()["aggregates"]

        assert aggregates["distance_meters"] == 10012.5
        assert aggregates["calories_kcal"] == 612.4
        assert aggregates["avg_heart_rate_bpm"] == 149  # half up, as /events/workouts rounds
        assert aggregates["max_heart_rate_bpm"] == 171
        assert aggregates["elevation_gain_meters"] == 87.25
        # The subset the 0.10 fork served: no fields beyond it are filled in.
        assert aggregates["steps_count"] is None
        assert aggregates["average_speed"] is None

    def test_summary_serves_zero_calories_distance_and_elevation_gain_as_null(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        """The 0.10 fork served a zero total for these three as null; max heart rate keeps its stored value."""
        published = uploads.publish("upload-summary-002", build_upload(heart_rate_chunks=_hr()))
        assert published.json()["state"] == "published"
        workout_id = _workout_id(db)
        EventRecordDetailRepository(EventRecordDetail).bulk_create(
            db,
            [
                EventRecordDetailCreate(
                    record_id=workout_id,
                    distance=Decimal("0"),
                    energy_burned=Decimal("0"),
                    energy_series=SeriesType.active_energy,
                    heart_rate_max=171,
                    total_elevation_gain=Decimal("0"),
                )
            ],
            EventCategory.WORKOUT,
        )
        db.flush()

        aggregates = reads.detail(workout_id).json()["aggregates"]

        assert aggregates["source"]["provider"] == "apple"
        assert aggregates["calories_kcal"] is None
        assert aggregates["distance_meters"] is None
        assert aggregates["elevation_gain_meters"] is None
        assert aggregates["max_heart_rate_bpm"] == 171

    def test_families_report_counts_without_any_points(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        upload = build_upload(
            heart_rate_chunks=_hr(),
            route_chunks=_route(),
            events=[event_entry(0, "lap", 0, 600_000_000), event_entry(1, "segment", 900_000_000, 1_200_000_000)],
            activities=[activity_entry(0, "running", 0, 1_800_000_000)],
        )
        assert uploads.publish("upload-detail-0002", upload).status_code == 200

        families = reads.detail(_workout_id(db)).json()["families"]

        assert families["route"]["availability"] == "available"
        assert families["route"]["point_count"] == len(TRACK)
        assert families["route"]["part_count"] == 1
        assert families["route"]["bounds"]["min_lat"] == 37.33
        assert families["heart_rate"]["availability"] == "available"
        assert families["heart_rate"]["sample_count"] == 3
        assert families["heart_rate"]["unit"] == "count/min"
        assert families["heart_rate"]["axis"] == "point"
        assert families["heart_rate"]["source_key"] == "synthetic-watch"
        assert families["events"]["entry_count"] == 2
        assert sorted(families["events"]["types_present"]) == ["lap", "segment"]
        assert families["activities"]["entry_count"] == 1

        # Manifests only - no coordinate and no sample reaches this endpoint.
        serialized = str(families)
        assert "37.331" not in serialized
        assert "131.0" not in serialized

    def test_absent_families_are_null(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        assert uploads.publish("upload-detail-0003", build_upload(heart_rate_chunks=_hr())).status_code == 200

        families = reads.detail(_workout_id(db)).json()["families"]

        assert families["heart_rate"] is not None
        assert families["route"] is None
        assert families["events"] is None
        assert families["activities"] is None


class TestAccessControl:
    def test_workout_without_a_published_generation_is_404(self, reads: ReadApi) -> None:
        response = reads.detail(uuid4())

        assert response.status_code == 404
        assert response.json()["detail"] == "no_owned_detail"

    def test_another_users_workout_is_404(
        self, uploads: UploadApi, client: TestClient, api_v1_prefix: str, db: Session
    ) -> None:
        assert uploads.publish("upload-foreign-001", build_upload(heart_rate_chunks=_hr())).status_code == 200
        workout_id = _workout_id(db)
        stranger = ReadApi(client, api_v1_prefix, UserFactory().id)

        response = stranger.detail(workout_id)

        # Identical to an unknown id: the error shape must not confirm that this
        # workout exists.
        assert response.status_code == 404
        assert response.json()["detail"] == "no_owned_detail"

    def test_every_endpoint_is_404_while_the_read_flag_is_off(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        assert uploads.publish("upload-flagoff-001", build_upload(heart_rate_chunks=_hr())).status_code == 200
        workout_id = _workout_id(db)

        with patch.object(settings, "workout_owned_detail_read_enabled", False):
            responses = [
                reads.detail(workout_id),
                reads.streams(workout_id),
                reads.route(workout_id),
                reads.structure(workout_id),
            ]

        assert [response.status_code for response in responses] == [404, 404, 404, 404]
        assert {response.json()["detail"] for response in responses} == {"no_owned_detail"}


class TestStreams:
    def test_serves_every_sample_when_it_fits(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        assert uploads.publish("upload-streams-001", build_upload(heart_rate_chunks=_hr())).status_code == 200

        stream = reads.streams(_workout_id(db)).json()["streams"]["heart_rate"]

        assert stream["downsampled"] is False
        assert stream["sample_count_full"] == 3
        assert stream["points"]["elapsed_us"] == [0, 1_000_000, 2_000_000]
        assert stream["points"]["value"] == [131.0, 147.0, 129.0]
        # A point axis carries no interval channel at all.
        assert stream["points"]["end_elapsed_us"] is None
        assert stream["unit"] == "count/min"
        assert stream["downsample_version"] == 1

    def test_downsampling_preserves_boundaries_gaps_and_extrema(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        # 5 000 samples with a real 100 s hole in the middle, one global maximum,
        # one global minimum, and two bucket-local extrema well away from both.
        points: list[tuple[int, float, int]] = []
        for index in range(5000):
            elapsed = index * 200_000 + (100_000_000 if index >= 2500 else 0)
            value = 120.0
            if index == 100:
                value = 180.0  # bucket-local peak
            elif index == 2400:
                value = 199.0  # global maximum
            elif index == 3777:
                value = 40.0  # global minimum
            elif index == 4900:
                value = 60.0  # bucket-local trough
            points.append((elapsed, value, index))

        gap_start = 2499 * 200_000
        gap_end = 2500 * 200_000 + 100_000_000
        chunks = _hr(points)
        upload = build_upload(
            heart_rate_chunks=chunks,
            heart_rate_block=heart_rate_family(
                chunks,
                gaps=[{"start_elapsed_us": gap_start, "end_elapsed_us": gap_end}],
            ),
        )
        assert uploads.publish("upload-streams-002", upload).json()["state"] == "published"

        stream = reads.streams(_workout_id(db), max_points=100).json()["streams"]["heart_rate"]
        elapsed = stream["points"]["elapsed_us"]
        values = stream["points"]["value"]

        assert stream["downsampled"] is True
        assert stream["sample_count_full"] == 5000
        # At most the requested budget. The documented boundary allowance only
        # applies when the mandatory anchors alone exceed it, which four anchors
        # do not.
        assert len(elapsed) <= 100
        assert len(elapsed) == len(values)

        # First and last.
        assert elapsed[0] == 0
        assert elapsed[-1] == points[-1][0]

        # Both sides of the declared gap.
        assert gap_start in elapsed
        assert gap_end in elapsed

        # Global extrema survive, so the chart's peak matches the watch's.
        assert max(values) == 199.0
        assert min(values) == 40.0
        # Bucket-local extrema survive too - striding would have dropped these.
        assert 180.0 in values
        assert 60.0 in values

        # The declared gap is echoed so a consumer can break the line.
        assert stream["gaps"] == [{"start_elapsed_us": gap_start, "end_elapsed_us": gap_end}]

        # Still ordered, and still a subset of what was stored.
        assert elapsed == sorted(elapsed)
        assert set(elapsed) <= {point[0] for point in points}

    def test_point_axis_equal_ends_do_not_become_interval_gap_anchors(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        points = [(index * 1_000_000, 120.0 + index % 31, index) for index in range(1344)]
        chunks = [heart_rate_chunk(0, points, ends=[point[0] for point in points])]
        upload = build_upload(heart_rate_chunks=chunks, heart_rate_block=heart_rate_family(chunks, axis="point"))
        assert uploads.publish("upload-point-ends", upload).json()["state"] == "published"
        stream = reads.streams(_workout_id(db), max_points=600).json()["streams"]["heart_rate"]
        assert stream["sample_count_full"] == 1344
        assert stream["downsampled"] is True
        assert 2 <= len(stream["points"]["value"]) <= 600
        assert stream["points"]["elapsed_us"][0] == 0
        assert stream["points"]["elapsed_us"][-1] == points[-1][0]
        assert stream["points"]["end_elapsed_us"] is None
        assert max(stream["points"]["value"]) == 150
        assert min(stream["points"]["value"]) == 120

    def test_interval_axis_serves_the_end_channel(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        points = [(0, 131.0, 0), (5_000_000, 147.0, 1), (10_000_000, 129.0, 2)]
        ends: list[int | None] = [5_000_000, 10_000_000, None]
        chunks = [heart_rate_chunk(0, points, ends=ends)]
        upload = build_upload(heart_rate_chunks=chunks, heart_rate_block=heart_rate_family(chunks, axis="interval"))
        assert uploads.publish("upload-streams-003", upload).json()["state"] == "published"

        stream = reads.streams(_workout_id(db)).json()["streams"]["heart_rate"]

        assert stream["axis"] == "interval"
        # Intervals are preserved, including the end the source never reported.
        assert stream["points"]["end_elapsed_us"] == [5_000_000, 10_000_000, None]

    def test_unknown_metric_is_422(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        assert uploads.publish("upload-streams-004", build_upload(heart_rate_chunks=_hr())).status_code == 200

        response = reads.streams(_workout_id(db), metrics="heart_rate,unknown_metric")

        assert response.status_code == 422
        assert response.json()["detail"] == "unknown_metric"

    @pytest.mark.parametrize("max_points", [3, 601])
    def test_max_points_outside_its_range_is_422(
        self, uploads: UploadApi, reads: ReadApi, db: Session, max_points: int
    ) -> None:
        assert uploads.publish("upload-streams-005", build_upload(heart_rate_chunks=_hr())).status_code == 200

        assert reads.streams(_workout_id(db), max_points=max_points).status_code == 422

    def test_default_budget_is_four_hundred(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        points = [(index * 200_000, 120.0 + (index % 7), index) for index in range(1000)]
        assert uploads.publish("upload-streams-006", build_upload(heart_rate_chunks=_hr(points))).status_code == 200

        stream = reads.streams(_workout_id(db)).json()["streams"]["heart_rate"]

        assert stream["downsampled"] is True
        assert len(stream["points"]["elapsed_us"]) <= 400


class TestRoute:
    @pytest.mark.parametrize("mutation", ["deleted", "clock_drift", "publication_drift", "owner_transfer"])
    @pytest.mark.parametrize("conditional", [False, True])
    def test_final_authority_fence_discards_assembled_geometry_and_cached_304(
        self,
        uploads: UploadApi,
        reads: ReadApi,
        db: Session,
        monkeypatch: pytest.MonkeyPatch,
        mutation: str,
        conditional: bool,
    ) -> None:
        assert uploads.publish("route-final-fence-0001", build_upload(route_chunks=_route())).status_code == 200
        workout_id = _workout_id(db)
        initial = reads.route(workout_id)
        assert initial.status_code == 200
        record = db.get(EventRecord, workout_id)
        assert record is not None
        changed = False

        def change_authority() -> None:
            nonlocal changed
            if changed:
                return
            changed = True
            if mutation == "deleted":
                record.deleted_at = datetime.now(timezone.utc)
            elif mutation == "clock_drift":
                record.start_datetime += timedelta(microseconds=1)
                record.end_datetime += timedelta(microseconds=1)
            elif mutation == "owner_transfer":
                source = db.get(DataSource, record.data_source_id)
                assert source is not None
                source.user_id = UserFactory().id
            else:
                generation = owned_detail_read_service.generations.published(db, workout_id)
                assert generation is not None
                generation.root_content_hash = "f" * 64
            db.flush()

        if conditional:
            original_conditional = detail_routes._not_modified

            def change_before_cached_response(*args: Any, **kwargs: Any) -> Any:
                cached = original_conditional(*args, **kwargs)
                assert cached is not None
                change_authority()
                return cached

            monkeypatch.setattr(detail_routes, "_not_modified", change_before_cached_response)
        else:
            original_decode = owned_detail_read_service._decode_route

            def change_after_geometry_decoding(*args: Any, **kwargs: Any) -> Any:
                geometry = original_decode(*args, **kwargs)
                change_authority()
                return geometry

            monkeypatch.setattr(owned_detail_read_service, "_decode_route", change_after_geometry_decoding)
        response = reads.route(workout_id, etag=initial.headers["ETag"] if conditional else None)
        assert changed is True
        assert response.status_code == 404
        assert response.json() == {"detail": "no_owned_detail"}
        assert "polyline" not in response.text
        assert "relief_parts" not in response.text
        assert "ETag" not in response.headers

    def test_relief_preserves_full_altitude_clock_before_map_simplification(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        altitudes = [100.0 + i for i in range(len(TRACK))]
        chunks = [route_chunk(0, 0, TRACK, altitude=altitudes)]
        assert uploads.publish("upload-relief-0001", build_upload(route_chunks=chunks)).status_code == 200
        body = reads.route(_workout_id(db), max_points=4).json()
        points = body["relief_parts"][0]
        assert len(points) == len(TRACK)
        assert [p["altitude_m"] for p in points] == altitudes
        assert [p["elapsed_us"] for p in points] == [p[0] for p in TRACK]

    def test_old_route_representation_etag_cannot_hide_clock_binding(
        self, uploads: UploadApi, reads: ReadApi, db: Session, user: User
    ) -> None:
        assert uploads.publish("upload-route-clock-v2", build_upload(route_chunks=_route())).status_code == 200
        workout_id = _workout_id(db)
        resolved = owned_detail_read_service.resolve(db, user.id, workout_id)
        assert resolved is not None
        old_etag = build_etag(resolved, "route", "max_points=1500")
        response = reads.route(workout_id, etag=old_etag)
        assert response.status_code == 200
        assert response.headers["etag"] != old_etag
        assert datetime.fromisoformat(response.json()["workout_start_datetime"].replace("Z", "+00:00")) == WORKOUT_START

    def test_polyline_decodes_back_to_the_stored_track(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        assert uploads.publish("upload-route-0001", build_upload(route_chunks=_route())).status_code == 200

        body = reads.route(_workout_id(db)).json()

        assert datetime.fromisoformat(body["workout_start_datetime"].replace("Z", "+00:00")) == WORKOUT_START
        assert body["availability"] == "available"
        assert body["polyline"]["encoding"] == "google_polyline_5"
        assert body["polyline"]["point_count_full"] == len(TRACK)
        assert body["polyline"]["point_count_encoded"] == len(TRACK)
        assert body["polyline"]["simplify_version"] == 1

        decoded = decode_polyline(body["polyline"]["encoded"])
        assert len(decoded) == len(TRACK)
        for (got_lat, got_lng), (_, want_lat, want_lng) in zip(decoded, TRACK):
            assert abs(got_lat - want_lat) <= 1e-5
            assert abs(got_lng - want_lng) <= 1e-5

        assert body["parts"] == [{"part_index": 0, "point_count": len(TRACK)}]
        assert body["gap_count"] == 0
        assert body["gaps"] == []
        assert body["quality"] == {"low_accuracy_point_count": 0, "teleport_flag_count": 0}

    def test_no_raw_coordinate_arrays_are_served(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        assert uploads.publish("upload-route-0002", build_upload(route_chunks=_route())).status_code == 200

        body = reads.route(_workout_id(db)).json()

        assert "lat" not in body
        assert "lng" not in body
        assert "points" not in body
        assert set(body["polyline"]) == {
            "encoding",
            "encoded",
            "point_count_full",
            "point_count_encoded",
            "simplify_version",
        }

    def test_part_and_gap_boundaries_survive_simplification(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        first = [(index * 100_000, 37.3310 + index * 1e-4, -122.0310 + index * 1e-4) for index in range(40)]
        second = [
            (6_000_000 + index * 100_000, 37.3400 + index * 1e-4, -122.0200 + index * 1e-4) for index in range(40)
        ]
        chunks = [route_chunk(0, 0, first), route_chunk(1, 1, second)]
        assert uploads.publish("upload-route-0003", build_upload(route_chunks=chunks)).status_code == 200

        # A budget of four buys exactly the four structural boundary points.
        body = reads.route(_workout_id(db), max_points=4).json()

        assert body["polyline"]["point_count_full"] == 80
        assert body["polyline"]["point_count_encoded"] == 4

        decoded = decode_polyline(body["polyline"]["encoded"])
        expected = [
            (first[0][1], first[0][2]),
            (first[-1][1], first[-1][2]),
            (second[0][1], second[0][2]),
            (second[-1][1], second[-1][2]),
        ]
        for (got_lat, got_lng), (want_lat, want_lng) in zip(decoded, expected):
            assert abs(got_lat - want_lat) <= 1e-5
            assert abs(got_lng - want_lng) <= 1e-5

        assert body["parts"] == [
            {"part_index": 0, "point_count": 40},
            {"part_index": 1, "point_count": 40},
        ]
        # The discontinuity between the two parts, so the consumer breaks the line.
        assert body["gaps"] == [{"start_elapsed_us": first[-1][0], "end_elapsed_us": second[0][0]}]

    def test_unread_route_serves_no_polyline(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        upload = build_upload(heart_rate_chunks=_hr(), route_block=unread_route_family())
        assert uploads.publish("upload-route-0004", upload).json()["state"] == "published"
        workout_id = _workout_id(db)

        body = reads.route(workout_id).json()

        # A non-authoritative block stores nothing, so there is no route family
        # to describe and certainly no line to draw.
        assert body["polyline"] is None
        assert body["availability"] == "not_available_or_not_authorized"
        assert body["parts"] == []
        assert reads.detail(workout_id).json()["families"]["route"] is None

    @pytest.mark.parametrize("max_points", [1, 5001])
    def test_max_points_outside_its_range_is_422(
        self, uploads: UploadApi, reads: ReadApi, db: Session, max_points: int
    ) -> None:
        assert uploads.publish("upload-route-0005", build_upload(route_chunks=_route())).status_code == 200

        assert reads.route(_workout_id(db), max_points=max_points).status_code == 422


class TestStructure:
    def test_serves_events_and_activities_exactly(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        upload = build_upload(
            heart_rate_chunks=_hr(),
            events=[
                event_entry(0, "lap", 0, 600_000_000),
                event_entry(1, "pause", 700_000_000),
                event_entry(2, "resume", 800_000_000),
            ],
            activities=[activity_entry(0, "running", 0, 1_800_000_000)],
        )
        assert uploads.publish("upload-structure-01", upload).status_code == 200

        body = reads.structure(_workout_id(db)).json()

        assert body["events"]["availability"] == "available"
        assert [entry["event_type"] for entry in body["events"]["entries"]] == ["lap", "pause", "resume"]
        assert [entry["event_index"] for entry in body["events"]["entries"]] == [0, 1, 2]
        assert body["events"]["entries"][0]["start_elapsed_us"] == 0
        assert body["events"]["entries"][0]["end_elapsed_us"] == 600_000_000
        assert body["events"]["entries"][0]["start_timestamp"].startswith(WORKOUT_START.date().isoformat())
        # A marker-style event keeps its null end rather than a synthetic one.
        assert body["events"]["entries"][1]["end_elapsed_us"] is None
        assert body["events"]["entries"][1]["end_timestamp"] is None

        assert body["activities"]["availability"] == "available"
        assert body["activities"]["entries"] == [
            {
                "position": 0,
                "activity_type": "running",
                "start_elapsed_us": 0,
                "end_elapsed_us": 1_800_000_000,
                "start_timestamp": body["activities"]["entries"][0]["start_timestamp"],
                "end_timestamp": body["activities"]["entries"][0]["end_timestamp"],
                "statistics": None,
            }
        ]

    def test_absent_families_report_unavailable_rather_than_empty(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        assert uploads.publish("upload-structure-02", build_upload(heart_rate_chunks=_hr())).status_code == 200

        body = reads.structure(_workout_id(db)).json()

        assert body["events"] == {"availability": "not_available_or_not_authorized", "entries": []}
        assert body["activities"] == {"availability": "not_available_or_not_authorized", "entries": []}


class TestConditionalReads:
    def test_matching_if_none_match_is_304_with_no_body(self, uploads: UploadApi, reads: ReadApi, db: Session) -> None:
        assert uploads.publish("upload-etag-0001", build_upload(heart_rate_chunks=_hr())).status_code == 200
        workout_id = _workout_id(db)

        first = reads.detail(workout_id)
        etag = first.headers["ETag"]
        second = reads.detail(workout_id, etag=etag)

        assert first.status_code == 200
        assert first.headers["Cache-Control"] == "private"
        assert etag.startswith('W/"owd-')
        assert second.status_code == 304
        assert second.content == b""
        assert second.headers["ETag"] == etag

    def test_each_endpoint_and_budget_has_its_own_validator(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        assert uploads.publish("upload-etag-0002", build_upload(heart_rate_chunks=_hr())).status_code == 200
        workout_id = _workout_id(db)

        detail_etag = reads.detail(workout_id).headers["ETag"]
        structure_etag = reads.structure(workout_id).headers["ETag"]
        small = reads.streams(workout_id, max_points=10).headers["ETag"]
        large = reads.streams(workout_id, max_points=600).headers["ETag"]

        assert len({detail_etag, structure_etag, small, large}) == 4
        # A validator from one representation must not satisfy another.
        assert reads.streams(workout_id, max_points=600, etag=small).status_code == 200

    def test_republishing_changes_the_generation_the_etag_and_the_content(
        self, uploads: UploadApi, reads: ReadApi, db: Session
    ) -> None:
        assert uploads.publish("upload-etag-0003", build_upload(heart_rate_chunks=_hr())).status_code == 200
        workout_id = _workout_id(db)

        before = reads.detail(workout_id)
        assert before.json()["generation_number"] == 1
        assert before.json()["families"]["route"] is None
        first_etag = before.headers["ETag"]

        # The late route the brief's definition of done requires: same workout,
        # richer generation.
        richer = build_upload(identity_block=identity(), route_chunks=_route())
        assert uploads.publish("upload-etag-0004", richer).json()["state"] == "published"

        after = reads.detail(workout_id, etag=first_etag)

        assert after.status_code == 200
        assert after.headers["ETag"] != first_etag
        body = after.json()
        assert body["generation_number"] == 2
        assert body["root_content_hash"] != before.json()["root_content_hash"]
        assert body["families"]["route"]["availability"] == "available"
        # The heart-rate family was carried forward untouched.
        assert body["families"]["heart_rate"]["sample_count"] == 3

        # And the route is now actually servable.
        assert reads.route(workout_id).json()["polyline"] is not None
