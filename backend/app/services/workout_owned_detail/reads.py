"""Serving the stored workout-owned detail generation.

Every read here is a plain database read of one atomically published generation.
There is deliberately no Apple call, no provider call and no OW-internal HTTP
request anywhere in this module: HealthKit is device-local and push-only, so a
"live" fetch is impossible, and reaching for the existing cloud-provider proxy
would silently turn an owner-scoped stored read into an upstream request against
a provider that has no such API.

Three invariants shape the whole module.

**Ownership before existence.** A workout is resolved by joining through
``data_source.user_id``. An unknown id, another user's id and a workout with no
published generation all produce the same ``None``, which the routes turn into
one identical 404. A caller must not be able to learn that a workout exists by
comparing error shapes.

**Manifests are not points.** ``detail`` answers "what exists" from manifest rows
alone and never decompresses a chunk. Only ``streams`` and ``route`` pay to
decode, and both bound the result before it is serialized.

**Projections are rebuilt, never stored.** The polyline, the downsampled arrays
and the route quality counters are derived on every request from canonical rows.
They are deterministic, so the same generation always yields the same bytes -
which is what lets the routes hand out a meaningful ETag.
"""

import json
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from typing import Any, cast
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import defer

from app.database import DbSession
from app.models import (
    DataSource,
    EventRecord,
    GarminPersonalRecord,
    StravaActivityRefresh,
    UserConnection,
    WorkoutDetailGeneration,
    WorkoutRecorderEntry,
    WorkoutRecorderSnapshot,
    WorkoutRouteManifest,
    WorkoutSourceIdentity,
    WorkoutStreamManifest,
)
from app.repositories.workout_analytics_evidence_repository import WorkoutAnalyticsEvidenceRepository
from app.repositories.workout_detail_generation_repository import WorkoutDetailGenerationRepository
from app.repositories.workout_source_identity_repository import WorkoutSourceIdentityRepository
from app.schemas.auth import ConnectionStatus
from app.schemas.enums import EventCategory, ProviderName
from app.schemas.responses.activity import Workout
from app.schemas.utils import SourceMetadata
from app.schemas.workout_owned_detail import (
    ActivitiesFamilyManifest,
    AvailabilityState,
    EventsFamilyManifest,
    OwnedDetailFamilies,
    OwnedDetailIdentity,
    RouteBounds,
    RouteFamilyManifest,
    RoutePartSummary,
    RouteQuality,
    SensorSource,
    ServedActivities,
    ServedActivityEntry,
    ServedEventEntry,
    ServedEvents,
    ServedPolyline,
    ServedStream,
    StreamCoverage,
    StreamFamilyManifest,
    StreamGap,
    StreamPoints,
    WorkoutEventType,
    WorkoutOwnedDetailResponse,
    WorkoutRouteResponse,
    WorkoutSourceDetail,
    WorkoutStreamsResponse,
    WorkoutStructureResponse,
    derive_indoor,
)
from app.schemas.workout_owned_detail.read_responses import RouteReliefPoint
from app.schemas.workout_owned_detail.recorder import RecorderEntry, RecorderManifest, RecorderPage
from app.services.event_record_service import event_record_service
from app.services.workout_owned_detail.downsampling import Gap, StreamSample, downsample
from app.services.workout_owned_detail.garmin_publication import (
    connection_revision as garmin_connection_revision,
)
from app.services.workout_owned_detail.garmin_publication import (
    garmin_connection,
    input_content_hash,
)
from app.services.workout_owned_detail.hashing import activities_family_hash, events_family_hash
from app.services.workout_owned_detail.polyline import RoutePoint, encode_polyline, simplify_parts
from app.services.workout_owned_detail.strava_publication import (
    AcceptedActivityClock,
    clock_matches_event,
    validated_activity_clock,
)
from app.services.workout_owned_detail.transport import decompress_bounded
from app.utils.conversion import as_float, as_int
from app.utils.dates import offset_to_iso

# Apple's own guidance to apps *recording* routes is to discard locations worse
# than 50 m horizontal accuracy. Points that bad are still stored - deleting a
# user's only record of where they went is worse than showing it - but they are
# counted here so a consumer can caveat the map instead of trusting it silently.
LOW_ACCURACY_HORIZONTAL_METRES = 50.0

# Per-point quality flags the device may set. The server counts them; it never
# re-derives geometry from them and never interpolates a flagged point away.
ROUTE_FLAG_LOW_ACCURACY = "low_accuracy"
ROUTE_FLAG_TELEPORT = "teleport"

# Availability of an inline family. Events and activities have no availability
# column: they travel whole inside the manifest, so "there are entries" and "the
# family is available" are the same statement.
_AVAILABLE: AvailabilityState = "available"
_ABSENT: AvailabilityState = "not_available_or_not_authorized"

# Native reads bound both manifest references and their metadata-only receipts.
NATIVE_STREAM_MANIFEST_CAP = 64


class NativeStreamResolutionLimitError(Exception):
    """Native authority references exceed the supported bounded inventory."""


def _material_is_eligible(
    source_provider: str | None,
    source_fetched_at: datetime | None,
    source_expires_at: datetime | None,
    now: datetime,
) -> bool:
    """Whether one persisted component is still safe to include in a read."""
    if source_provider == "strava" and (source_fetched_at is None or source_expires_at is None):
        return False
    if source_expires_at is None:
        return True
    return bool(
        source_fetched_at is not None
        and source_fetched_at < source_expires_at <= source_fetched_at + timedelta(days=7)
        and source_expires_at > now
    )


def _provider_value(provider: object) -> str:
    """Return a provider enum/string as its stable lowercase wire value."""
    return str(getattr(provider, "value", provider)).lower()


@dataclass(frozen=True)
class ResolvedOwnedDetail:
    """One owner-scoped workout and the generation currently published for it."""

    owner_id: UUID
    event_record: EventRecord
    data_source: DataSource
    generation: WorkoutDetailGeneration
    read_at: datetime
    strava_authorized: bool
    strava_connection_revision: str | None
    strava_authorization_state: str
    strava_refreshes: tuple[StravaActivityRefresh, ...]
    strava_detail_receipt: StravaActivityRefresh | None
    strava_detail_clocks: dict[str, AcceptedActivityClock | None]
    strava_clock_changed_at: datetime | None
    garmin_snapshot: WorkoutRecorderSnapshot | None = None

    @property
    def event_record_id(self) -> str:
        return str(self.event_record.id)

    @property
    def is_strava_source(self) -> bool:
        return _provider_value(self.data_source.provider) == ProviderName.STRAVA.value

    def refresh_for(self, refresh_id: str | None) -> StravaActivityRefresh | None:
        if refresh_id is None:
            return None
        return next((row for row in self.strava_refreshes if row.idempotency_key == refresh_id), None)


def _receipt_component_is_eligible(
    resolved: ResolvedOwnedDetail,
    receipt: StravaActivityRefresh,
    component: str,
    now: datetime,
    *,
    fetched_at: datetime | None = None,
    expires_at: datetime | None = None,
) -> bool:
    """Validate the receipt, connection epoch and original component deadline."""
    if (
        not resolved.strava_authorized
        or resolved.strava_connection_revision is None
        or receipt.status not in {"succeeded", "partial"}
        or receipt.completed_at is None
        or receipt.user_id != resolved.data_source.user_id
        or receipt.event_record_id != resolved.event_record.id
        or receipt.provider_activity_id != resolved.event_record.external_id
        or receipt.user_connection_id != resolved.data_source.user_connection_id
        or receipt.connection_revision != resolved.strava_connection_revision
        or (resolved.strava_clock_changed_at is not None and receipt.completed_at <= resolved.strava_clock_changed_at)
        or receipt.detail_status != "ready"
        or receipt.detail_generation_id is None
        or receipt.detail_content_hash is None
        or not clock_matches_event(resolved.strava_detail_clocks.get(receipt.idempotency_key), resolved.event_record)
    ):
        return False

    status = getattr(receipt, f"{component}_status")
    component_fetched_at = getattr(receipt, f"{component}_fetched_at")
    component_expires_at = getattr(receipt, f"{component}_expires_at")
    component_generation_id = getattr(receipt, f"{component}_generation_id")
    if status not in {"ready", "empty"} or component_generation_id is None:
        return False
    if not _material_is_eligible("strava", component_fetched_at, component_expires_at, now):
        return False
    return (fetched_at is None or component_fetched_at == fetched_at) and (
        expires_at is None or component_expires_at == expires_at
    )


def _manifest_is_eligible(
    resolved: ResolvedOwnedDetail,
    manifest: WorkoutStreamManifest | WorkoutRouteManifest,
    component: str,
    now: datetime,
) -> bool:
    """One manifest is live only when its exact accepted refresh remains live."""
    if not _material_is_eligible(
        manifest.source_provider,
        manifest.source_fetched_at,
        manifest.source_expires_at,
        now,
    ):
        return False
    if manifest.source_provider == "garmin":
        snapshot = resolved.garmin_snapshot
        return bool(
            snapshot is not None
            and manifest.source_connection_revision == snapshot.source_connection_revision
            and manifest.source_refresh_id == snapshot.source_revision
        )
    if manifest.source_provider != ProviderName.STRAVA.value:
        return True
    if manifest.source_connection_revision != resolved.strava_connection_revision:
        return False
    receipt = resolved.refresh_for(manifest.source_refresh_id)
    return bool(
        receipt is not None
        and _receipt_component_is_eligible(
            resolved,
            receipt,
            component,
            now,
            fetched_at=manifest.source_fetched_at,
            expires_at=manifest.source_expires_at,
        )
    )


def has_ineligible_strava_component(
    db_session: DbSession,
    resolved: ResolvedOwnedDetail,
    component: str,
    *,
    metrics: set[str] | None = None,
    source_provider: str | None = None,
) -> bool:
    """Whether a response family contains or previously depended on ineligible Strava bytes.

    This is used only to avoid an incorrect conditional 304. The body builder
    independently filters the same component. Detail includes the stream and
    route manifests, while the other endpoints remain component-specific.
    """
    if not resolved.is_strava_source:
        return False
    if not resolved.strava_authorized:
        return True

    now = resolved.read_at
    if component == "detail":
        if resolved.strava_detail_receipt is None:
            return True
        streams = list(
            db_session.execute(
                select(WorkoutStreamManifest).where(
                    WorkoutStreamManifest.generation_id == resolved.generation.id,
                    WorkoutStreamManifest.source_provider == ProviderName.STRAVA.value,
                )
            ).scalars()
        )
        route = db_session.scalar(
            select(WorkoutRouteManifest).where(
                WorkoutRouteManifest.generation_id == resolved.generation.id,
                WorkoutRouteManifest.source_provider == ProviderName.STRAVA.value,
            )
        )
        if any(not _manifest_is_eligible(resolved, row, "streams", now) for row in streams) or bool(
            route is not None and not _manifest_is_eligible(resolved, route, "streams", now)
        ):
            return True
        accepted_stream_receipts = [
            receipt for receipt in resolved.strava_refreshes if receipt.streams_status in {"ready", "empty"}
        ]
        latest_stream_receipt = max(
            accepted_stream_receipts,
            key=lambda receipt: receipt.streams_fetched_at or datetime.min.replace(tzinfo=timezone.utc),
            default=None,
        )
        return bool(
            latest_stream_receipt is not None
            and not _receipt_component_is_eligible(resolved, latest_stream_receipt, "streams", now)
        )

    if component == "structure":
        return False

    if component == "streams":
        manifests = list(
            db_session.execute(
                select(WorkoutStreamManifest).where(
                    WorkoutStreamManifest.generation_id == resolved.generation.id,
                    WorkoutStreamManifest.source_provider == ProviderName.STRAVA.value,
                )
            ).scalars()
        )
        manifests = [
            row
            for row in manifests
            if (metrics is None or row.metric in metrics)
            and (source_provider is None or row.source_provider == source_provider)
        ]
    elif component == "route":
        route = db_session.scalar(
            select(WorkoutRouteManifest).where(
                WorkoutRouteManifest.generation_id == resolved.generation.id,
                WorkoutRouteManifest.source_provider == ProviderName.STRAVA.value,
            )
        )
        manifests = [route] if route is not None else []
    else:
        return False

    if any(not _manifest_is_eligible(resolved, row, "streams", now) for row in manifests):
        return True

    # A previous generation may already have omitted an expired Strava family.
    # If no accepted component receipt remains live, a wildcard validator must
    # still revalidate instead of claiming that an expired representation is
    # unchanged.
    receipt_component = "streams" if component == "route" else component
    accepted_receipts = [
        receipt
        for receipt in resolved.strava_refreshes
        if getattr(receipt, f"{receipt_component}_status") in {"ready", "empty"}
    ]
    return bool(accepted_receipts) and not any(
        _receipt_component_is_eligible(resolved, receipt, receipt_component, now) for receipt in accepted_receipts
    )


def build_etag(
    resolved: ResolvedOwnedDetail,
    endpoint: str,
    params: str,
    db_session: DbSession | None = None,
) -> str:
    """A weak validator over everything that can change the response bytes.

    Weak rather than strong because the body is a rebuilt projection: two runs
    are byte-identical today, but claiming strong equivalence would forbid ever
    changing a serializer's whitespace.

    The generation number and the root hash both appear: the number alone would
    collide across a republished-then-rolled-back sequence, and the hash alone
    would not move when only the generation counter did. The endpoint and the
    normalized query parameters are included because one generation legitimately
    has several representations - a 100-point chart and a 600-point chart of the
    same stream must not share a validator.
    """
    # Parent clocks can change in place before a replacement generation. They
    # must invalidate assembled bytes/304s even when the stored root is stable.
    record = resolved.event_record
    digest = sha256(
        json.dumps(
            [
                resolved.generation.root_content_hash,
                resolved.data_source.user_id.hex,
                resolved.data_source.id.hex,
                record.external_id,
                record.start_datetime.isoformat(),
                record.end_datetime.isoformat(),
                record.duration_seconds,
            ],
            separators=(",", ":"),
        ).encode()
    ).hexdigest()[:16]
    if db_session is not None:
        streams = list(
            db_session.execute(
                select(WorkoutStreamManifest).where(WorkoutStreamManifest.generation_id == resolved.generation.id)
            ).scalars()
        )
        route = db_session.scalar(
            select(WorkoutRouteManifest).where(WorkoutRouteManifest.generation_id == resolved.generation.id)
        )
        resolved = completion_resolution(resolved)
        eligible: list[tuple[str | None, ...]] = [
            (
                "stream",
                row.metric,
                row.source_key,
                row.content_hash,
                row.source_provider,
                row.source_expires_at.isoformat() if row.source_expires_at else None,
            )
            for row in streams
            if _manifest_is_eligible(resolved, row, "streams", resolved.read_at)
        ]
        if route is not None and _manifest_is_eligible(resolved, route, "streams", resolved.read_at):
            eligible.append(
                (
                    "route",
                    route.content_hash,
                    route.source_provider,
                    route.source_expires_at.isoformat() if route.source_expires_at else None,
                )
            )
        detail_receipt = resolved.strava_detail_receipt
        detail_identity = (
            [
                detail_receipt.idempotency_key,
                detail_receipt.detail_content_hash,
                detail_receipt.detail_expires_at.isoformat() if detail_receipt.detail_expires_at else None,
            ]
            if endpoint == "detail" and detail_receipt is not None
            else None
        )
        digest = sha256(
            json.dumps(
                [digest, sorted(eligible), resolved.strava_authorization_state, detail_identity],
                separators=(",", ":"),
                ensure_ascii=True,
            ).encode()
        ).hexdigest()[:16]
    return (
        f'W/"owd-read4-{resolved.event_record_id}-{resolved.generation.generation_number}-{digest}-{endpoint}-{params}"'
    )


class OwnedDetailReadService:
    """Assembles the four read responses from one published generation."""

    def __init__(self) -> None:
        self.generations = WorkoutDetailGenerationRepository()
        self.identities = WorkoutSourceIdentityRepository()

    # --- resolution ------------------------------------------------------

    def resolve(
        self,
        db_session: DbSession,
        user_id: UUID,
        event_record_id: UUID,
        *,
        native_streams_only: bool = False,
    ) -> ResolvedOwnedDetail | None:
        """The published generation of a workout this user owns, or ``None``.

        One ``None`` covers every negative case on purpose - unknown workout,
        another user's workout, a workout that exists but has never had detail
        published. Distinguishing them would leak the existence of other users'
        records to anyone holding an API key.
        """
        statement = (
            select(EventRecord, DataSource)
            .join(DataSource, EventRecord.data_source_id == DataSource.id)
            .where(
                EventRecord.id == event_record_id,
                DataSource.user_id == user_id,
                EventRecord.category == EventCategory.WORKOUT,
            )
            .execution_options(populate_existing=True)
        )
        row = db_session.execute(statement).one_or_none()
        if row is None:
            return None

        event_record, data_source = row
        generation = self.generations.published(db_session, event_record.id)
        if generation is None:
            return None

        garmin_snapshot = None
        if _provider_value(data_source.provider) == "garmin":
            garmin_snapshot = db_session.scalar(
                select(WorkoutRecorderSnapshot).where(WorkoutRecorderSnapshot.generation_id == generation.id)
            )
            connection = garmin_connection(db_session, user_id)
            if (
                garmin_snapshot is None
                or connection is None
                or garmin_snapshot.source_connection_revision != garmin_connection_revision(connection)
                or garmin_snapshot.provider_resource_id != event_record.external_id
            ):
                return None
            original_hash = db_session.scalar(
                select(GarminPersonalRecord.content_hash).where(
                    GarminPersonalRecord.user_id == user_id,
                    GarminPersonalRecord.endpoint == "activity_files",
                    GarminPersonalRecord.activity_id == int(garmin_snapshot.source_activity_id),
                )
            )
            if (
                original_hash is None
                or input_content_hash(
                    db_session,
                    user_id,
                    garmin_snapshot.source_activity_id,
                    garmin_snapshot.provider_resource_id,
                    original_hash,
                )
                != garmin_snapshot.source_content_hash
            ):
                return None
            summary = Workout.model_validate(garmin_snapshot.aggregates)
            if summary.start_time != event_record.start_datetime or summary.end_time != event_record.end_datetime:
                return None
        read_at = datetime.now(timezone.utc)
        if _provider_value(data_source.provider) == ProviderName.STRAVA.value:
            connection = (
                db_session.scalar(
                    select(UserConnection)
                    .where(
                        UserConnection.id == data_source.user_connection_id,
                        UserConnection.user_id == user_id,
                        UserConnection.provider == ProviderName.STRAVA.value,
                    )
                    .execution_options(populate_existing=True)
                )
                if data_source.user_connection_id is not None
                else None
            )
            authorized = bool(
                connection is not None
                and connection.status == ConnectionStatus.ACTIVE
                and connection.id == data_source.user_connection_id
            )
            connection_revision = f"{connection.id}:{connection.authorization_version}" if authorized else None
            connection_state = (
                f"{connection.id}:{connection.authorization_version}:{_provider_value(connection.status)}"
                if connection is not None
                else "missing"
            )
            refresh_statement = select(StravaActivityRefresh).where(
                StravaActivityRefresh.user_id == user_id,
                StravaActivityRefresh.event_record_id == event_record.id,
                StravaActivityRefresh.provider_activity_id == event_record.external_id,
            )
            if native_streams_only:
                # Read only exact refresh metadata referenced by this published
                # generation. Historical provider JSON never enters a native
                # read, even transiently or through a lazy attribute access.
                references = list(
                    db_session.scalars(
                        select(WorkoutStreamManifest.source_refresh_id)
                        .where(
                            WorkoutStreamManifest.generation_id == generation.id,
                            WorkoutStreamManifest.source_provider == ProviderName.STRAVA.value,
                            WorkoutStreamManifest.source_refresh_id.is_not(None),
                        )
                        .distinct()
                        .limit(NATIVE_STREAM_MANIFEST_CAP + 1)
                    )
                )
                if len(references) > NATIVE_STREAM_MANIFEST_CAP:
                    raise NativeStreamResolutionLimitError("native_stream_reference_limit")
                refresh_statement = (
                    refresh_statement.where(StravaActivityRefresh.idempotency_key.in_(references))
                    .options(
                        defer(StravaActivityRefresh.detail_payload, raiseload=True),
                        defer(StravaActivityRefresh.streams_payload, raiseload=True),
                    )
                    .limit(NATIVE_STREAM_MANIFEST_CAP + 1)
                    .execution_options(populate_existing=True)
                )
            refreshes = tuple(db_session.scalars(refresh_statement.execution_options(populate_existing=True)))
            if native_streams_only and len(refreshes) > NATIVE_STREAM_MANIFEST_CAP:
                raise NativeStreamResolutionLimitError("native_stream_reference_limit")
            # These scalar JSON projections attest the original accepted clock
            # without loading historical detail/stream bodies in native reads.
            clock_rows = db_session.execute(
                select(
                    StravaActivityRefresh.idempotency_key,
                    StravaActivityRefresh.detail_payload["start_date"],
                    StravaActivityRefresh.detail_payload["elapsed_time"],
                ).where(StravaActivityRefresh.id.in_([receipt.id for receipt in refreshes]))
            )
            detail_clocks = {key: validated_activity_clock(start, elapsed) for key, start, elapsed in clock_rows}
            clock_changed_at = db_session.scalar(
                select(StravaActivityRefresh.completed_at)
                .where(
                    StravaActivityRefresh.user_id == user_id,
                    StravaActivityRefresh.event_record_id == event_record.id,
                    StravaActivityRefresh.provider_activity_id == event_record.external_id,
                    StravaActivityRefresh.reason_code == "source_clock_changed",
                    StravaActivityRefresh.completed_at.is_not(None),
                )
                .order_by(StravaActivityRefresh.completed_at.desc(), StravaActivityRefresh.id.desc())
                .limit(1)
            )
            read_at = datetime.now(timezone.utc)
            base_resolution = ResolvedOwnedDetail(
                owner_id=user_id,
                event_record=event_record,
                data_source=data_source,
                generation=generation,
                read_at=read_at,
                strava_authorized=authorized,
                strava_connection_revision=connection_revision,
                strava_authorization_state=connection_state,
                strava_refreshes=refreshes,
                strava_detail_receipt=None,
                strava_detail_clocks=detail_clocks,
                strava_clock_changed_at=clock_changed_at,
            )
            eligible_details = (
                []
                if native_streams_only
                else [
                    receipt
                    for receipt in refreshes
                    if receipt.detail_payload is not None
                    and _receipt_component_is_eligible(base_resolution, receipt, "detail", read_at)
                ]
            )
            detail_receipt = max(eligible_details, key=lambda row: row.detail_fetched_at or read_at, default=None)
            return ResolvedOwnedDetail(
                owner_id=user_id,
                event_record=event_record,
                data_source=data_source,
                generation=generation,
                read_at=read_at,
                strava_authorized=authorized,
                strava_connection_revision=connection_revision,
                strava_authorization_state=connection_state,
                strava_refreshes=refreshes,
                strava_detail_receipt=detail_receipt,
                strava_detail_clocks=detail_clocks,
                strava_clock_changed_at=clock_changed_at,
            )

        return ResolvedOwnedDetail(
            owner_id=user_id,
            event_record=event_record,
            data_source=data_source,
            generation=generation,
            read_at=read_at,
            strava_authorized=False,
            strava_connection_revision=None,
            strava_authorization_state="not_strava",
            strava_refreshes=(),
            strava_detail_receipt=None,
            strava_detail_clocks={},
            strava_clock_changed_at=None,
            garmin_snapshot=garmin_snapshot,
        )

    # --- detail ----------------------------------------------------------

    def detail(self, db_session: DbSession, resolved: ResolvedOwnedDetail) -> WorkoutOwnedDetailResponse:
        """Manifests, identity, aggregates and bounded source detail.

        Reads manifest rows only. A workout with a 20 000-point route costs the
        same here as one with none, which is what makes this the endpoint a
        consumer can call for every item in a list.
        """
        generation = resolved.generation
        identity_row = self.identities.for_event_record(db_session, resolved.event_record.id)

        return WorkoutOwnedDetailResponse(
            event_record_id=resolved.event_record_id,
            generation_id=resolved.generation.id,
            generation_number=generation.generation_number,
            root_content_hash=generation.root_content_hash,
            schema_version=generation.schema_version,
            published_at=generation.published_at,
            identity=_identity(resolved, identity_row),
            aggregates=_workout_summary(db_session, resolved),
            families=self._families(db_session, resolved),
            source_detail=_source_detail(resolved, identity_row),
            recorder=RecorderManifest.model_validate(resolved.garmin_snapshot.manifest)
            if resolved.garmin_snapshot
            else None,
        )

    def _families(self, db_session: DbSession, resolved: ResolvedOwnedDetail) -> OwnedDetailFamilies:
        generation = resolved.generation
        route = self.generations.route_manifest(db_session, generation.id)
        streams = self.generations.stream_manifests(db_session, generation.id)
        # Strava refresh owns only componentized detail/streams. Legacy or
        # unreceipted structure copied onto a Strava generation has no expiry
        # evidence and is never made fresh by a later stream refresh.
        events = [] if resolved.is_strava_source else self.generations.event_entries(db_session, generation.id)
        activities = [] if resolved.is_strava_source else self.generations.activity_entries(db_session, generation.id)

        now = resolved.read_at
        live_streams = [manifest for manifest in streams if _manifest_is_eligible(resolved, manifest, "streams", now)]
        return OwnedDetailFamilies(
            route=(
                _route_family(route)
                if route is not None and _manifest_is_eligible(resolved, route, "streams", now)
                else None
            ),
            heart_rate=_stream_family(_pick_stream(live_streams, "heart_rate")),
            streams_by_source={
                f"{manifest.metric}:{manifest.source_key}": family
                for manifest in live_streams
                if (family := _stream_family(manifest)) is not None
            },
            events=EventsFamilyManifest(
                availability=_AVAILABLE,
                content_hash=events_family_hash(entry.content_id for entry in events),
                entry_count=len(events),
                # Sorted and de-duplicated: this is a capability list ("are
                # there laps?"), not the event sequence, which /structure owns.
                types_present=sorted({cast(WorkoutEventType, entry.event_type) for entry in events}),
            )
            if events
            else None,
            activities=ActivitiesFamilyManifest(
                availability=_AVAILABLE,
                content_hash=activities_family_hash(entry.content_hash for entry in activities),
                entry_count=len(activities),
            )
            if activities
            else None,
        )

    # --- streams ---------------------------------------------------------

    def streams(
        self,
        db_session: DbSession,
        resolved: ResolvedOwnedDetail,
        metrics: list[str],
        max_points: int,
        source_provider: str | None = None,
    ) -> WorkoutStreamsResponse:
        """The requested metrics, each downsampled to the display budget.

        A metric with no published stream is absent from ``streams`` rather than
        served as an empty one: an empty series carrying a fabricated unit and
        source key would read as a real measurement of nothing. ``/detail`` is
        where per-family availability is reported.
        """
        now = resolved.read_at
        manifests = [
            manifest
            for manifest in self.generations.stream_manifests(db_session, resolved.generation.id)
            if _manifest_is_eligible(resolved, manifest, "streams", now)
            and (source_provider is None or manifest.source_provider == source_provider)
        ]

        served: dict[str, ServedStream] = {}
        for metric in metrics:
            manifest = _pick_stream(manifests, metric)
            if manifest is not None:
                served[metric] = self._served_stream(db_session, manifest, max_points)

        return WorkoutStreamsResponse(
            event_record_id=resolved.event_record_id,
            generation_id=resolved.generation.id,
            generation_number=resolved.generation.generation_number,
            root_content_hash=resolved.generation.root_content_hash,
            workout_start_datetime=resolved.event_record.start_datetime,
            streams=served,
        )

    def _served_stream(
        self,
        db_session: DbSession,
        manifest: WorkoutStreamManifest,
        max_points: int,
    ) -> ServedStream:
        samples = self._decode_stream(db_session, manifest)
        gaps = [StreamGap.model_validate(gap) for gap in (manifest.gaps or [])]
        result = downsample(
            samples,
            [Gap(gap.start_elapsed_us, gap.end_elapsed_us) for gap in gaps],
            max_points,
        )

        interval = manifest.axis == "interval"
        return ServedStream(
            availability=cast(AvailabilityState, manifest.availability),
            unit=manifest.canonical_unit,
            axis=cast(Any, manifest.axis),
            source_key=manifest.source_key,
            source_provider=manifest.source_provider,
            source_fetched_at=manifest.source_fetched_at,
            source_expires_at=manifest.source_expires_at,
            sensor_source=SensorSource.model_validate(manifest.provenance) if manifest.provenance else None,
            sample_count_full=len(samples),
            downsampled=result.downsampled,
            points=StreamPoints(
                elapsed_us=[sample.elapsed_us for sample in result.samples],
                value=[sample.value for sample in result.samples],
                # Absent entirely on a point axis. Preserving intervals means
                # carrying the ends the source gave, not inventing one per point.
                end_elapsed_us=[sample.end_elapsed_us for sample in result.samples] if interval else None,
            ),
            gaps=gaps,
        )

    def _decode_stream(self, db_session: DbSession, manifest: WorkoutStreamManifest) -> list[StreamSample]:
        """Inflate every chunk of one stream, in chunk order.

        Chunk order is the stream's order: the ingest path only accepts chunks
        whose ``(elapsed_us, ordinal)`` pairs strictly increase, so concatenating
        them by index reproduces the canonical series without re-sorting.
        """
        samples: list[StreamSample] = []
        for chunk in self.generations.stream_chunks(db_session, manifest.id):
            payload = _inflate(chunk.payload)
            elapsed = payload["elapsed_us"]
            values = payload["value"]
            # Point samples may serialize their equal start/end timestamps. They
            # are not intervals: retaining those ends would make every point
            # a mandatory gap anchor and defeat the display budget.
            ends = payload.get("end_elapsed_us") if manifest.axis == "interval" else None
            samples.extend(
                StreamSample(
                    elapsed_us=elapsed[index],
                    value=values[index],
                    end_elapsed_us=ends[index] if ends is not None else None,
                )
                for index in range(len(elapsed))
            )
        return samples

    # --- route -----------------------------------------------------------

    def route(
        self,
        db_session: DbSession,
        resolved: ResolvedOwnedDetail,
        max_points: int,
    ) -> WorkoutRouteResponse:
        """Return map geometry plus a bounded full-resolution relief recording.

        Relief samples retain timestamps and altitude before display reduction.
        Beyond the relief budget only the simplified map is served. Consumers
        must not log or persist the precise route body in general telemetry.
        """
        generation = resolved.generation
        manifest = self.generations.route_manifest(db_session, generation.id)

        base: dict[str, Any] = {
            "event_record_id": resolved.event_record_id,
            "generation_id": generation.id,
            "workout_start_datetime": resolved.event_record.start_datetime,
            "generation_number": generation.generation_number,
            "root_content_hash": generation.root_content_hash,
        }

        if manifest is None or not _manifest_is_eligible(resolved, manifest, "streams", resolved.read_at):
            return WorkoutRouteResponse(**base, availability=_ABSENT)

        parts, quality = self._decode_route(db_session, manifest)
        full_count = sum(len(part) for part in parts)
        simplified = simplify_parts(parts, max_points) if parts else []
        encoded_points = [(point.lat, point.lng) for part in simplified for point in part]

        return WorkoutRouteResponse(
            **base,
            availability=cast(AvailabilityState, manifest.availability),
            # Parts are encoded contiguously in part order. The jump between two
            # parts is a real discontinuity, which is exactly what ``gaps``
            # describes; a consumer breaks the decoded line there rather than
            # drawing a straight leg across the pause.
            polyline=ServedPolyline(
                encoded=encode_polyline(encoded_points),
                point_count_full=full_count,
                point_count_encoded=len(encoded_points),
            )
            if encoded_points
            else None,
            bounds=RouteBounds.model_validate(manifest.bounds) if manifest.bounds else None,
            gap_count=manifest.gap_count,
            gaps=_inter_part_gaps(parts),
            parts=[
                RoutePartSummary(part_index=index, point_count=len(part)) for index, part in enumerate(parts) if part
            ],
            quality=quality,
            relief_parts=[
                [
                    RouteReliefPoint(
                        elapsed_us=p.elapsed_us,
                        latitude=p.lat,
                        longitude=p.lng,
                        altitude_m=p.altitude_m,
                        vertical_accuracy_m=p.vertical_accuracy_m,
                    )
                    for p in part
                ]
                for part in parts
            ]
            if full_count <= 20000
            else [],
        )

    def _decode_route(
        self,
        db_session: DbSession,
        manifest: WorkoutRouteManifest,
    ) -> tuple[list[list[RoutePoint]], RouteQuality]:
        """Inflate every part in part order, counting quality on the way through.

        Quality is derived rather than stored because it is a function of the
        canonical channels: recomputing costs one pass over data already in
        memory and can never drift from the points actually being served.
        """
        parts: list[list[RoutePoint]] = []
        low_accuracy = 0
        teleports = 0

        for part in self.generations.route_parts(db_session, manifest.id):
            points: list[RoutePoint] = []
            for chunk in self.generations.route_chunks(db_session, part.id):
                payload = _inflate(chunk.payload)
                elapsed = payload["elapsed_us"]
                latitudes = payload["lat"]
                longitudes = payload["lng"]
                altitudes = payload.get("altitude")
                vertical = payload.get("v_acc")
                horizontal = payload.get("h_acc")
                flags = payload.get("flags")

                for index in range(len(elapsed)):
                    points.append(
                        RoutePoint(
                            elapsed[index],
                            latitudes[index],
                            longitudes[index],
                            altitudes[index] if altitudes else None,
                            vertical[index] if vertical else None,
                        )
                    )
                    entry_flags = flags[index] if flags is not None else ()
                    accuracy = horizontal[index] if horizontal is not None else None
                    if (accuracy is not None and accuracy > LOW_ACCURACY_HORIZONTAL_METRES) or (
                        ROUTE_FLAG_LOW_ACCURACY in entry_flags
                    ):
                        low_accuracy += 1
                    if ROUTE_FLAG_TELEPORT in entry_flags:
                        teleports += 1
            parts.append(points)

        return parts, RouteQuality(low_accuracy_point_count=low_accuracy, teleport_flag_count=teleports)

    # --- structure -------------------------------------------------------

    def structure(
        self,
        db_session: DbSession,
        resolved: ResolvedOwnedDetail,
        *,
        section: str | None = None,
        cursor: int = 0,
        limit: int = 500,
    ) -> WorkoutStructureResponse:
        """Recorder events and activities, whole and in recorder order.

        Both families are bounded at ingest (2 000 events, 200 activities), so
        there is nothing to paginate. Laps, segments, pauses and markers keep
        their distinct native types, and a zero-duration legacy lap keeps its
        ``null`` end rather than being handed a synthetic one.
        """
        events = [] if resolved.is_strava_source else self.generations.event_entries(db_session, resolved.generation.id)
        activities = (
            [] if resolved.is_strava_source else self.generations.activity_entries(db_session, resolved.generation.id)
        )

        return WorkoutStructureResponse(
            event_record_id=resolved.event_record_id,
            generation_id=resolved.generation.id,
            generation_number=resolved.generation.generation_number,
            root_content_hash=resolved.generation.root_content_hash,
            recorder=self._recorder_page(db_session, resolved, section=section, cursor=cursor, limit=limit),
            events=ServedEvents(
                availability=_AVAILABLE if events else _ABSENT,
                entries=[
                    ServedEventEntry(
                        event_index=entry.event_index,
                        event_type=entry.event_type,
                        start_elapsed_us=entry.start_elapsed_us,
                        end_elapsed_us=entry.end_elapsed_us,
                        start_timestamp=entry.start_timestamp,
                        end_timestamp=entry.end_timestamp,
                    )
                    for entry in events
                ],
            ),
            activities=ServedActivities(
                availability=_AVAILABLE if activities else _ABSENT,
                entries=[
                    ServedActivityEntry(
                        position=entry.position,
                        activity_type=entry.activity_type,
                        start_elapsed_us=entry.start_elapsed_us,
                        end_elapsed_us=entry.end_elapsed_us,
                        start_timestamp=entry.start_timestamp,
                        end_timestamp=entry.end_timestamp,
                        statistics=entry.statistics,
                    )
                    for entry in activities
                ],
            ),
        )

    @staticmethod
    def _recorder_page(
        db_session: DbSession, resolved: ResolvedOwnedDetail, *, section: str | None, cursor: int, limit: int
    ) -> RecorderPage | None:
        snapshot = resolved.garmin_snapshot
        if snapshot is None:
            return None
        statement = select(WorkoutRecorderEntry).where(
            WorkoutRecorderEntry.generation_id == resolved.generation.id, WorkoutRecorderEntry.position >= cursor
        )
        if section is not None:
            statement = statement.where(WorkoutRecorderEntry.section == section)
        rows = list(db_session.scalars(statement.order_by(WorkoutRecorderEntry.position).limit(limit + 1)))
        selected = rows[:limit]
        manifest = RecorderManifest.model_validate(snapshot.manifest)
        total = (
            (manifest.sections[section].entry_count if section in manifest.sections else 0)
            if section
            else sum(row.entry_count for row in manifest.sections.values())
        )
        return RecorderPage(
            generation_id=resolved.generation.id,
            source_revision=snapshot.source_revision,
            entries=[RecorderEntry(section=row.section, index=row.entry_index, data=row.data) for row in selected],
            next_cursor=rows[limit].position if len(rows) > limit else None,
            total_entries=total,
        )


# --- helpers -------------------------------------------------------------


def _inflate(payload: bytes) -> dict[str, Any]:
    """Gunzip a stored chunk back to its columnar JSON.

    Routed through the same bounded inflater the upload path uses. These bytes
    were validated before they were stored, so the ceiling should never fire -
    which is exactly why it is cheap to keep, and why a corrupted row becomes an
    error rather than an allocation the process cannot survive.
    """
    return json.loads(decompress_bounded(payload))


def _pick_stream(manifests: list[WorkoutStreamManifest], metric: str) -> WorkoutStreamManifest | None:
    """The best manifest for a metric when several sources recorded it.

    A watch, a paired chest strap and a third-party app can each write heart
    rate for one workout, and storage keeps them apart on purpose. The read
    surface serves one series per metric, so it picks the most complete one and
    names its ``source_key`` in the response - merging them would invent a series
    no device produced. ``source_key`` breaks ties so the choice is stable.
    """
    candidates = [manifest for manifest in manifests if manifest.metric == metric]
    if not candidates:
        return None
    return max(candidates, key=lambda manifest: (manifest.sample_count, manifest.source_key))


def _route_family(manifest: WorkoutRouteManifest | None) -> RouteFamilyManifest | None:
    if manifest is None:
        return None
    return RouteFamilyManifest(
        availability=cast(AvailabilityState, manifest.availability),
        content_hash=manifest.content_hash,
        part_count=manifest.part_count,
        point_count=manifest.point_count,
        gap_count=manifest.gap_count,
        bounds=RouteBounds.model_validate(manifest.bounds) if manifest.bounds else None,
        source_provider=manifest.source_provider,
        source_fetched_at=manifest.source_fetched_at,
        source_expires_at=manifest.source_expires_at,
        observed_at=manifest.observed_at,
        received_at=manifest.received_at,
    )


def _stream_family(manifest: WorkoutStreamManifest | None) -> StreamFamilyManifest | None:
    if manifest is None:
        return None
    return StreamFamilyManifest(
        availability=cast(AvailabilityState, manifest.availability),
        content_hash=manifest.content_hash,
        sample_count=manifest.sample_count,
        unit=manifest.canonical_unit,
        axis=cast(Any, manifest.axis),
        source_key=manifest.source_key,
        sensor_source=SensorSource.model_validate(manifest.provenance) if manifest.provenance else None,
        coverage=StreamCoverage.model_validate(manifest.coverage) if manifest.coverage else None,
        gaps=[StreamGap.model_validate(gap) for gap in (manifest.gaps or [])],
        source_provider=manifest.source_provider,
        source_fetched_at=manifest.source_fetched_at,
        source_expires_at=manifest.source_expires_at,
        observed_at=manifest.observed_at,
    )


def _identity(resolved: ResolvedOwnedDetail, row: WorkoutSourceIdentity | None) -> OwnedDetailIdentity:
    """Provenance from the identity row, falling back to the data source.

    A workout imported before identities existed has no row yet. Its provider
    still comes from the data source it arrived through, so the consumer gets an
    honest partial answer rather than a missing field.
    """
    if _provider_value(resolved.data_source.provider) == "garmin":
        return OwnedDetailIdentity(
            provider="garmin",
            source_name=resolved.data_source.source,
            device_model=resolved.data_source.device_model,
            original_timezone_offset=resolved.event_record.zone_offset,
        )
    if resolved.is_strava_source:
        return OwnedDetailIdentity(
            provider=ProviderName.STRAVA.value,
            source_name=resolved.data_source.original_source_name or resolved.data_source.source,
            device_model=resolved.data_source.device_model,
            original_timezone_offset=None,
        )

    if row is None:
        return OwnedDetailIdentity(
            provider=str(resolved.data_source.provider),
            source_name=resolved.data_source.source,
            device_model=resolved.data_source.device_model,
            original_timezone_offset=resolved.event_record.zone_offset,
            healthkit_workout_uuid=resolved.event_record.external_id,
        )

    return OwnedDetailIdentity(
        provider=row.provider,
        source_name=row.source_name,
        source_bundle_id=row.source_bundle_id,
        device_manufacturer=row.device_manufacturer,
        device_model=row.device_model,
        device_product_type=row.device_product_type,
        original_timezone_offset=row.original_timezone_offset,
        healthkit_workout_uuid=row.healthkit_workout_uuid,
        healthkit_sync_identifier=row.healthkit_sync_identifier,
        healthkit_sync_version=row.healthkit_sync_version,
    )


@dataclass(frozen=True)
class _UpstreamWorkoutParts:
    """What the summary takes from upstream's workout read path."""

    statistics: dict[str, Decimal | None]
    avg_heart_rate_bpm: int | None
    source: SourceMetadata


def _upstream_workout_parts(
    db_session: DbSession, record: EventRecord, data_source: DataSource
) -> _UpstreamWorkoutParts:
    """The only place this module reaches into ``EventRecordService`` internals.

    ``/events/workouts`` builds its rows from these same calls; an upstream rename breaks here alone.
    """
    statistics = event_record_service.crud.get_workout_statistics(db_session, [record.id])
    return _UpstreamWorkoutParts(
        statistics=statistics.get(record.id, {}),
        avg_heart_rate_bpm=event_record_service._resolve_avg_hr(db_session, [record], statistics).get(record.id),
        source=event_record_service._map_source(data_source),
    )


def _first_set(*values: Decimal | None) -> float | None:
    """The first value that is set, so a provider's 0 kcal is kept rather than skipped."""
    return next((float(value) for value in values if value is not None), None)


def _zero_as_unset(value: float | None) -> float | None:
    """The 0.10 fork's served rule for the non-Strava, non-Garmin summary's calories, distance and elevation
    gain: a zero total is served as null. A provider's 0 kcal still wins over the workout's own energy in
    ``_first_set`` and is then served as null, as 0.10 served its stored 0."""
    return value or None


def strava_receipt_calories(calories: float | None, kilojoules: float | None) -> float | None:
    """Calories as upstream's Strava import takes them: ``calories`` when positive, else ``kilojoules`` 1:1
    as kcal (the ~25 % efficiency of human work cancels the unit factor), else none."""
    if calories is not None and calories > 0:
        return float(calories)
    return float(kilojoules) if kilojoules is not None else None


def _strava_workout_summary(resolved: ResolvedOwnedDetail) -> Workout:
    """A Strava workout's summary, from a live exact Strava detail receipt only.

    EventRecord is still the workout identity and its time window is required by the shared response
    schema. Every source-derived summary scalar is suppressed until a live receipt authorizes it;
    WorkoutDetails, event_record_aggregate and samples are legacy copies never read on the Strava path.
    """
    record = resolved.event_record
    receipt = resolved.strava_detail_receipt
    payload = receipt.detail_payload if receipt is not None else None
    source = event_record_service._map_source(resolved.data_source)
    if not isinstance(payload, dict):
        return Workout(
            id=record.id,
            type="unknown",
            name=None,
            start_time=record.start_datetime,
            end_time=record.end_datetime,
            zone_offset=None,
            duration_seconds=None,
            source=source,
        )

    from app.schemas.providers.strava.activity_import import ActivityJSON

    activity = ActivityJSON.model_validate(payload)
    start_time = _strava_start_time(activity.start_date, record.start_datetime)
    duration = activity.elapsed_time
    avg_speed = activity.average_speed
    return Workout(
        id=record.id,
        type=activity.sport_type or activity.type or "unknown",
        name=activity.name,
        start_time=start_time,
        end_time=start_time + timedelta(seconds=duration),
        zone_offset=offset_to_iso(round(activity.utc_offset)) if activity.utc_offset is not None else None,
        duration_seconds=duration,
        source=source,
        calories_kcal=strava_receipt_calories(activity.calories, activity.kilojoules),
        distance_meters=activity.distance,
        avg_heart_rate_bpm=round(activity.average_heartrate) if activity.average_heartrate is not None else None,
        max_heart_rate_bpm=round(activity.max_heartrate) if activity.max_heartrate is not None else None,
        avg_pace_sec_per_km=1000 / avg_speed if avg_speed is not None and avg_speed > 0 else None,
        elevation_gain_meters=activity.total_elevation_gain,
    )


def _workout_summary(db_session: DbSession, resolved: ResolvedOwnedDetail) -> Workout:
    """Build the shared workout summary without coupling to list pagination.

    Summary statistics come from event_record_aggregate, as ``/events/workouts`` reads them on 0.11;
    the field subset is the one the 0.10 fork served. Strava is served from its receipt only, Garmin from the
    published generation's recorder snapshot.
    """
    if resolved.garmin_snapshot is not None:
        return Workout.model_validate(resolved.garmin_snapshot.aggregates)
    if resolved.is_strava_source:
        return _strava_workout_summary(resolved)
    record = resolved.event_record
    data_source = resolved.data_source
    details = record.workout_detail
    parts = _upstream_workout_parts(db_session, record, data_source)
    stats = parts.statistics
    return Workout(
        id=record.id,
        type=record.type or "unknown",
        name=None,
        start_time=record.start_datetime,
        end_time=record.end_datetime,
        zone_offset=record.zone_offset,
        duration_seconds=record.duration_seconds,
        source=parts.source,
        calories_kcal=_zero_as_unset(
            _first_set(
                stats.get("provider_energy"), details.energy_burned if details else None, stats.get("own_energy")
            )
        ),
        distance_meters=_zero_as_unset(as_float(stats.get("distance"))),
        avg_heart_rate_bpm=parts.avg_heart_rate_bpm,
        max_heart_rate_bpm=as_int(stats.get("heart_rate_max")),
        avg_pace_sec_per_km=None,
        elevation_gain_meters=_zero_as_unset(as_float(stats.get("total_elevation_gain"))),
    )


def _source_detail(resolved: ResolvedOwnedDetail, row: WorkoutSourceIdentity | None) -> WorkoutSourceDetail | None:
    """The bounded Apple allowlist, or ``None`` when no provenance was stored."""
    if row is None or resolved.is_strava_source:
        return None

    workout_type = resolved.event_record.type
    return WorkoutSourceDetail(
        workout_type=workout_type,
        is_indoor=derive_indoor(workout_type),
        source_bundle_id=row.source_bundle_id,
        source_name=row.source_name,
        source_version=row.source_version,
        device_manufacturer=row.device_manufacturer,
        device_model=row.device_model,
        device_product_type=row.device_product_type,
        original_timezone_offset=row.original_timezone_offset,
    )


def _strava_start_time(start_date: str, fallback: datetime) -> datetime:
    """Parse a validated provider timestamp; retain event identity on bad legacy payloads."""
    try:
        value = datetime.fromisoformat(start_date.replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return fallback
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def _inter_part_gaps(parts: list[list[RoutePoint]]) -> list[StreamGap]:
    """The discontinuities the stored geometry actually exhibits.

    A route is split into parts precisely where recording stopped - a pause, a
    tunnel, a stretch of unusable accuracy - so the span between the last point
    of one part and the first of the next *is* the gap. The recorder's own
    ``gap_count`` is served alongside, unmodified; when the two disagree the
    consumer is seeing exactly that disagreement rather than a reconciled number
    neither side reported.
    """
    populated = [part for part in parts if part]
    return [
        StreamGap(
            start_elapsed_us=previous[-1].elapsed_us,
            end_elapsed_us=following[0].elapsed_us,
        )
        for previous, following in zip(populated, populated[1:])
    ]


owned_detail_read_service = OwnedDetailReadService()


def completion_resolution(resolved: ResolvedOwnedDetail) -> ResolvedOwnedDetail:
    """Recheck expiry after final facts/metadata reads using the same authority."""
    now = datetime.now(timezone.utc)
    detail = resolved.strava_detail_receipt
    if detail is not None and not _receipt_component_is_eligible(resolved, detail, "detail", now):
        detail = None
    return replace(resolved, read_at=now, strava_detail_receipt=detail)


def refresh_owned_resolution(
    db_session: DbSession, resolved: ResolvedOwnedDetail, *, native_streams_only: bool = False
) -> ResolvedOwnedDetail | None:
    """Refresh loaded facts, then reapply the maintained owner/source authority."""
    owner_id, event_id = resolved.owner_id, resolved.event_record.id
    identity = owned_detail_read_service.identities.for_event_record(db_session, event_id)
    WorkoutAnalyticsEvidenceRepository().expire_fence(
        db_session,
        [resolved.event_record, resolved.data_source, resolved.generation, *resolved.strava_refreshes]
        + ([identity] if identity is not None else []),
    )
    return owned_detail_read_service.resolve(db_session, owner_id, event_id, native_streams_only=native_streams_only)


__all__ = [
    "LOW_ACCURACY_HORIZONTAL_METRES",
    "ROUTE_FLAG_LOW_ACCURACY",
    "ROUTE_FLAG_TELEPORT",
    "OwnedDetailReadService",
    "ResolvedOwnedDetail",
    "build_etag",
    "owned_detail_read_service",
]
