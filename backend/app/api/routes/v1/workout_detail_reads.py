"""Stored reads of iOS workout-owned detail: route, streams, events, activities.

This is the consumer surface. Every handler resolves an owner-scoped workout,
reads the one atomically published generation, and returns a bounded projection
of it. There is no upstream call anywhere behind these paths - HealthKit is
device-local and push-only, so "fetch it live from Apple" is not a thing that
exists, and the cloud-provider proxy that does perform live requests is a
different route with different semantics.

Four deliberate choices show up in every handler:

* **404 means "no owned detail", full stop.** An unknown workout, another user's
  workout and a workout whose detail has never been published all return the
  same body. Anything more specific would let an API-key holder enumerate other
  users' records by reading error messages.
* **The whole surface 404s while the flag is off**, not 403 or 501. A consumer
  reads that as "this workout has no owned detail yet" and falls back to its
  existing rendering, which is exactly the behaviour wanted during rollout.
* **ETag and Cache-Control: private on every response.** These bodies are
  personal health data: revalidation by the client that fetched them is fine, a
  shared cache is not.
* **Handlers stay thin.** Parameter bounds, the metric allowlist and the
  conditional-request dance live here; everything about the data lives in the
  read service.
"""

from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status

from app.config import settings
from app.database import DbSession
from app.schemas.workout_owned_detail import (
    ROUTE_MAX_POINTS_CAP,
    ROUTE_MAX_POINTS_DEFAULT,
    ROUTE_MAX_POINTS_MIN,
    STREAM_MAX_POINTS_CAP,
    STREAM_MAX_POINTS_DEFAULT,
    STREAM_MAX_POINTS_MIN,
    STREAM_METRIC_ALLOWLIST,
    WorkoutOwnedDetailResponse,
    WorkoutRouteResponse,
    WorkoutStreamsResponse,
    WorkoutStructureResponse,
)
from app.schemas.workout_owned_detail.recorder import RECORDER_PAGE_LIMIT, RECORDER_SECTIONS
from app.services import ApiKeyDep
from app.services.workout_owned_detail.reads import (
    ResolvedOwnedDetail,
    build_etag,
    completion_resolution,
    has_ineligible_strava_component,
    owned_detail_read_service,
    refresh_owned_resolution,
)

_BASE = "/users/{user_id}/events/workouts/{event_record_id}"

# One body for every negative case. See the module docstring.
_NOT_FOUND = "no_owned_detail"

_CACHE_CONTROL = "private"


async def require_read_enabled() -> None:
    """Hide the whole surface while the read kill switch is off."""
    if not settings.workout_owned_detail_read_enabled:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=_NOT_FOUND)


# Router-level, so the flag is evaluated before authentication and before any
# work: with reads disabled these paths simply do not exist.
router = APIRouter(dependencies=[Depends(require_read_enabled)])

_RESPONSES: dict[int | str, dict] = {
    304: {"description": "Not Modified - the requested representation matches If-None-Match."},
    404: {"description": "No owned detail for this workout, or it is not this user's workout."},
    422: {"description": "`unknown_metric`, or `max_points_out_of_range`."},
}


def _resolve(
    db_session: DbSession, user_id: UUID, event_record_id: UUID, generation_id: UUID | None = None
) -> ResolvedOwnedDetail:
    resolved = owned_detail_read_service.resolve(db_session, user_id, event_record_id)
    if resolved is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=_NOT_FOUND)
    if generation_id is not None and resolved.generation.id != generation_id:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="evidence_generation_changed")
    return resolved


def _not_modified(request: Request, etag: str, *, allow_not_modified: bool = True) -> Response | None:
    """A 304 when the client already holds this representation.

    ``If-None-Match`` is compared weakly, as RFC 9110 requires for GET: these
    validators are weak by construction, so a strong comparison would never
    match and the conditional request would be pointless. ``*`` matches any
    representation, which for a resource that exists means "you have one".
    """
    header = request.headers.get("if-none-match")
    if not header or not allow_not_modified:
        return None

    candidates = [candidate.strip() for candidate in header.split(",")]
    if "*" in candidates or any(_opaque(candidate) == _opaque(etag) for candidate in candidates):
        return Response(
            status_code=status.HTTP_304_NOT_MODIFIED,
            headers={"ETag": etag, "Cache-Control": _CACHE_CONTROL},
        )
    return None


def _opaque(value: str) -> str:
    """Strip the weakness indicator so weak and strong forms compare equal."""
    return value[2:] if value.startswith("W/") else value


def _apply(response: Response, etag: str) -> None:
    response.headers["ETag"] = etag
    response.headers["Cache-Control"] = _CACHE_CONTROL


def _fence_response(db: DbSession, resolved: ResolvedOwnedDetail, endpoint: str, params: str, etag: str) -> None:
    """Discard a body or conditional response if current authority has changed."""
    fresh = refresh_owned_resolution(db, resolved)
    if fresh is None or build_etag(fresh, endpoint, params, db) != etag:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=_NOT_FOUND)


def _parse_metrics(metrics: str) -> list[str]:
    """CSV against a fixed allowlist, normalized to a sorted unique list.

    An unrecognized metric is a 422 rather than an omission: silently returning
    nothing would make a client typo indistinguishable from a workout that has
    no such stream. Sorting makes the ETag stable across ``a,b`` and ``b,a``.
    """
    requested = [item.strip() for item in metrics.split(",") if item.strip()]
    unknown = sorted(set(requested) - STREAM_METRIC_ALLOWLIST)
    if unknown or not requested:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="unknown_metric")
    return sorted(set(requested))


def _bounded(max_points: int, minimum: int, maximum: int) -> int:
    """Range-check the display budget, reporting 422 with a typed reason.

    Deliberately not expressed as ``Query(ge=..., le=...)``. This application
    maps every ``RequestValidationError`` to 400 app-wide, and the pinned
    contract requires 422 here - the same status a bad ``metrics`` value
    returns, so a consumer branches on one code for "your parameters are wrong"
    rather than two. The bounds are still published in the OpenAPI schema via
    ``json_schema_extra``, so a generated client enforces them before the
    request is made.
    """
    if not minimum <= max_points <= maximum:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail="max_points_out_of_range")
    return max_points


@router.get(f"{_BASE}/detail", response_model=WorkoutOwnedDetailResponse, responses=_RESPONSES)
def get_workout_owned_detail(
    user_id: UUID,
    event_record_id: UUID,
    request: Request,
    response: Response,
    db: DbSession,
    _api_key: ApiKeyDep,
) -> WorkoutOwnedDetailResponse | Response:
    """Stored detail for one workout: manifests, provenance and aggregates.

    Returns what the published generation *contains* - per-family availability,
    counts, coverage, declared gaps and content hashes - together with the same
    workout summary the events list route serves and a bounded, typed
    `source_detail` of Apple provenance.

    No route points and no samples are returned here, at any size. Fetch geometry
    from `/route`, series from `/streams` and recorder structure from
    `/structure`; this endpoint is cheap enough to call for every item in a list.

    `availability` per family is one of `available`, `partial`,
    `pending_enrichment`, `not_available_or_not_authorized` or `invalid`. There
    is deliberately no `permission_denied`: HealthKit makes a denied read
    indistinguishable from missing data, so claiming to know the difference
    would be a lie.
    """
    resolved = _resolve(db, user_id, event_record_id)
    etag = build_etag(resolved, "detail", "", db)
    resolved = completion_resolution(resolved)

    cached = _not_modified(
        request,
        etag,
        allow_not_modified=not has_ineligible_strava_component(db, resolved, "detail"),
    )
    if cached is not None:
        _fence_response(db, resolved, "detail", "", etag)
        return cached

    body = owned_detail_read_service.detail(db, resolved)
    _fence_response(db, resolved, "detail", "", etag)
    _apply(response, etag)
    return body


@router.get(f"{_BASE}/streams", response_model=WorkoutStreamsResponse, responses=_RESPONSES)
def get_workout_owned_streams(
    user_id: UUID,
    event_record_id: UUID,
    request: Request,
    response: Response,
    db: DbSession,
    _api_key: ApiKeyDep,
    metrics: Annotated[
        str,
        Query(
            description=(
                "Comma-separated metric names. Supported exact-workout metrics include heart rate, speed, cadence, "
                "power, elevation, distance and grade."
            )
        ),
    ] = "heart_rate",
    source_provider: Annotated[
        Literal["strava", "garmin"] | None,
        Query(description="Restrict each requested metric to one exact-workout provider generation."),
    ] = None,
    generation_id: UUID | None = None,
    max_points: Annotated[
        int,
        Query(
            description="Maximum points per metric. Defaults to 400; 600 is the display cap.",
            json_schema_extra={"minimum": STREAM_MAX_POINTS_MIN, "maximum": STREAM_MAX_POINTS_CAP},
        ),
    ] = STREAM_MAX_POINTS_DEFAULT,
) -> WorkoutStreamsResponse | Response:
    """Quantity streams for one workout, bounded to a display budget.

    Each metric keeps its own clock, unit, source and declared gaps - heart rate
    and any future metric are never resampled onto a shared axis.

    Downsampling preserves the first and last sample, the samples on both sides
    of every declared gap, interval boundaries, and the minimum and maximum of
    each bucket, so a peak or trough is never dropped. `downsampled` says whether
    anything was removed and `sample_count_full` gives the stored resolution.
    When the mandatory boundary samples alone exceed `max_points` they are all
    still returned: merging the two sides of a gap to respect a display limit
    would invent continuity that never existed.

    An unrecognized metric is a 422 (`unknown_metric`). A metric with no
    published stream is simply absent from `streams`; `/detail` reports
    availability.
    """
    resolved = _resolve(db, user_id, event_record_id, generation_id)
    requested = _parse_metrics(metrics)
    budget = _bounded(max_points, STREAM_MAX_POINTS_MIN, STREAM_MAX_POINTS_CAP)
    etag = build_etag(
        resolved,
        "streams",
        f"metrics={','.join(requested)}&max_points={budget}&source_provider={source_provider or ''}",
        db,
    )
    resolved = completion_resolution(resolved)

    cached = _not_modified(
        request,
        etag,
        allow_not_modified=not has_ineligible_strava_component(
            db,
            resolved,
            "streams",
            metrics=set(requested),
            source_provider=source_provider,
        ),
    )
    if cached is not None:
        _fence_response(
            db,
            resolved,
            "streams",
            f"metrics={','.join(requested)}&max_points={budget}&source_provider={source_provider or ''}",
            etag,
        )
        return cached

    body = owned_detail_read_service.streams(db, resolved, requested, budget, source_provider)
    _fence_response(
        db,
        resolved,
        "streams",
        f"metrics={','.join(requested)}&max_points={budget}&source_provider={source_provider or ''}",
        etag,
    )
    _apply(response, etag)
    return body


@router.get(f"{_BASE}/route", response_model=WorkoutRouteResponse, responses=_RESPONSES)
def get_workout_owned_route(
    user_id: UUID,
    event_record_id: UUID,
    request: Request,
    response: Response,
    db: DbSession,
    _api_key: ApiKeyDep,
    generation_id: UUID | None = None,
    max_points: Annotated[
        int,
        Query(
            description="Maximum coordinates in the encoded polyline. Defaults to 1500.",
            json_schema_extra={"minimum": ROUTE_MAX_POINTS_MIN, "maximum": ROUTE_MAX_POINTS_CAP},
        ),
    ] = ROUTE_MAX_POINTS_DEFAULT,
) -> WorkoutRouteResponse | Response:
    """The workout route as one encoded polyline, plus its structure.

    Geometry is returned only as a `google_polyline_5` string; raw coordinate
    arrays are never served by this API. `bounds`, `parts`, `gaps` and `quality`
    describe the line without exposing it point by point.

    Simplification is geometry-aware (Douglas-Peucker driven by the point
    budget), so switchbacks and hairpins survive while straight sections are
    thinned. The first and last coordinate of every part are always retained,
    which means a pause or a tunnel can never be smoothed into a leg the user did
    not travel. Parts are encoded contiguously in part order; break the decoded
    line at each entry in `gaps`.

    `polyline` is `null` when the route is absent or still pending enrichment - a
    missing route never fails the workout or its other families, and no route is
    ever fabricated for an indoor session.
    """
    resolved = _resolve(db, user_id, event_record_id, generation_id)
    budget = _bounded(max_points, ROUTE_MAX_POINTS_MIN, ROUTE_MAX_POINTS_CAP)
    etag = build_etag(resolved, "route", f"clock=2&max_points={budget}", db)
    resolved = completion_resolution(resolved)

    cached = _not_modified(
        request,
        etag,
        allow_not_modified=not has_ineligible_strava_component(db, resolved, "route"),
    )
    if cached is not None:
        _fence_response(db, resolved, "route", f"clock=2&max_points={budget}", etag)
        return cached

    body = owned_detail_read_service.route(db, resolved, budget)
    _fence_response(db, resolved, "route", f"clock=2&max_points={budget}", etag)
    _apply(response, etag)
    return body


@router.get(f"{_BASE}/structure", response_model=WorkoutStructureResponse, responses=_RESPONSES)
def get_workout_owned_structure(
    user_id: UUID,
    event_record_id: UUID,
    request: Request,
    response: Response,
    db: DbSession,
    _api_key: ApiKeyDep,
    generation_id: UUID | None = None,
    section: str | None = None,
    cursor: int = 0,
    limit: int = RECORDER_PAGE_LIMIT,
) -> WorkoutStructureResponse | Response:
    """Recorder-provided events and activities for one workout.

    Events are the native `HKWorkoutEvent` sequence - `pause`, `resume`,
    `automatic_pause`, `automatic_resume`, `lap`, `segment`, `marker` - in
    recorder order. These types are not interchangeable: laps normally do not
    overlap while segments may, and a legacy zero-duration lap keeps its `null`
    end rather than being handed a synthetic one.

    Activities are `HKWorkoutActivity` entries (iOS 16+): multisport legs,
    transitions and explicitly recorded interval activities, with the
    per-activity statistics the recorder reported. They are not laps, and a
    default whole-workout activity is not an interval session.

    Both families are bounded at ingest, so they are returned whole rather than
    paginated.
    """
    if section is not None and section not in RECORDER_SECTIONS:
        raise HTTPException(422, "unknown_recorder_section")
    if cursor < 0 or not 1 <= limit <= RECORDER_PAGE_LIMIT:
        raise HTTPException(422, "recorder_page_out_of_range")
    if cursor and generation_id is None:
        raise HTTPException(422, "recorder_generation_required")
    resolved = _resolve(db, user_id, event_record_id, generation_id)
    params = f"section={section or ''}&cursor={cursor}&limit={limit}"
    etag = build_etag(resolved, "structure", params, db)
    resolved = completion_resolution(resolved)

    cached = _not_modified(
        request,
        etag,
        allow_not_modified=not has_ineligible_strava_component(db, resolved, "structure"),
    )
    if cached is not None:
        _fence_response(db, resolved, "structure", params, etag)
        return cached

    body = owned_detail_read_service.structure(db, resolved, section=section, cursor=cursor, limit=limit)
    _fence_response(db, resolved, "structure", params, etag)
    _apply(response, etag)
    return body
