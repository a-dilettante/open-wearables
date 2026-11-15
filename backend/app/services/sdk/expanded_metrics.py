"""Circle fork: expanded HealthKit metric records, exact metric replacement and Apple running units.

The upstream ``ImportService`` keeps the shape of its 0.11 builders and calls into this module:

- ``expand_series_samples`` turns a record carrying ``seriesSamples`` into one plain record per
  child, so the upstream builder applies the same unit handling (the ``sdkVersion`` percentage
  gate, kcal/``cal``, glucose, hydration, ``window_seconds``) to children as to plain records;
- ``record_sample_fields`` / ``workout_statistic_sample_fields`` add the fork sample columns;
- ``normalize_running_unit`` converts Apple running dynamics to the series' canonical unit;
- ``replace_metric_identities`` deletes the exact parent/metric identities a payload replaces;
- ``reject_partial_expanded_snapshot`` keeps per-record salvage away from expanded records.
"""

from collections.abc import Iterable, Iterator
from datetime import datetime
from decimal import Decimal
from typing import Literal, TypedDict
from uuid import UUID

from pydantic import ValidationError

from app.constants.series_types.sdk import get_series_type_from_metric_type
from app.database import DbSession
from app.repositories.series_sample_identity_repository import MetricIdentity, delete_samples_for_metric_identities
from app.schemas.enums import SeriesType
from app.schemas.providers.mobile_sdk.expanded_metrics import DeletedMetric
from app.schemas.providers.mobile_sdk.sync_request import MetricRecord, SyncRequest

# Samples are written in bounded chunks inside one transaction, so a large expanded record
# never materialises every child at once and a failure still rolls back the whole payload.
SAMPLE_INSERT_CHUNK_SIZE = 5_000

_METERS = frozenset({"m", "meter", "meters"})
_CENTIMETERS = frozenset({"cm", "centimeter", "centimeters"})
_SECONDS = frozenset({"s", "sec", "second", "seconds"})
_MILLISECONDS = frozenset({"ms", "millisecond", "milliseconds"})

# Apple running quantities must declare one of these units; anything else is rejected rather
# than stored under a wrong scale.
_APPLE_RUNNING_UNITS: dict[SeriesType, frozenset[str]] = {
    SeriesType.distance_walking_running: _METERS,
    SeriesType.running_speed: frozenset({"m/s", "mps", "meter/second", "meters/second"}),
    SeriesType.running_power: frozenset({"w", "watt", "watts"}),
    SeriesType.running_stride_length: _METERS | _CENTIMETERS,
    SeriesType.running_vertical_oscillation: _METERS | _CENTIMETERS,
    SeriesType.running_ground_contact_time: _SECONDS | _MILLISECONDS,
}

_CENTIMETER_SERIES = frozenset({SeriesType.running_stride_length, SeriesType.running_vertical_oscillation})

SampleKind = Literal["continuous", "summary"]


class UnsupportedAppleMetricUnitError(ValueError):
    """A metric payload cannot be safely normalized to the OW canonical unit."""


class ForkSampleFields(TypedDict):
    """Fork columns on ``TimeSeriesSampleCreate`` set by the SDK import."""

    recorded_end_at: datetime | None
    parent_external_id: str | None
    sample_kind: SampleKind
    unit_normalized: bool


def _unit_key(unit: str | None) -> str:
    return (unit or "").strip().lower().replace(" ", "")


def has_supported_running_unit(series_type: SeriesType, unit: str | None) -> bool:
    """Whether an Apple running quantity declares a canonical unit; other series accept any unit."""
    accepted = _APPLE_RUNNING_UNITS.get(series_type)
    return accepted is None or _unit_key(unit) in accepted


def require_supported_apple_unit(series_type: SeriesType, unit: str | None, provider: str | None) -> None:
    if provider == "apple" and not has_supported_running_unit(series_type, unit):
        raise UnsupportedAppleMetricUnitError(f"Unsupported unit for Apple {series_type.value}: {unit!r}")


def require_supported_apple_units(records: Iterable[MetricRecord], provider: str | None) -> None:
    """Check the unit policy for a whole payload before anything is written."""
    if provider != "apple":
        return
    for record in records:
        series_type = get_series_type_from_metric_type(record.type or "")
        if series_type is None:
            continue
        units = [child.unit for child in record.seriesSamples] if record.seriesSamples is not None else [record.unit]
        for unit in units:
            require_supported_apple_unit(series_type, unit, provider)


def normalize_running_unit(series_type: SeriesType, value: Decimal, unit: str | None) -> Decimal:
    """Convert running dynamics declared in meters / seconds to the series' cm / ms."""
    key = _unit_key(unit)
    if series_type in _CENTIMETER_SERIES and key in _METERS:
        return value * 100
    if series_type == SeriesType.running_ground_contact_time and key in _SECONDS:
        return value * 1000
    return value


def is_unit_normalized(series_type: SeriesType, provider: str | None) -> bool:
    return provider == "apple" and series_type.value.startswith("running_")


def record_sample_fields(record: MetricRecord, series_type: SeriesType, provider: str | None) -> ForkSampleFields:
    """Fork columns for a sample built from one (possibly expanded) metric record."""
    return ForkSampleFields(
        recorded_end_at=record.endDate,
        parent_external_id=record.parentId,
        sample_kind="continuous",
        unit_normalized=is_unit_normalized(series_type, provider),
    )


def workout_statistic_external_id(parent_external_id: str | None, statistic_type: str) -> str | None:
    return f"{parent_external_id}:{statistic_type}" if parent_external_id else None


def workout_statistic_sample_fields(
    parent_external_id: str | None, series_type: SeriesType, provider: str | None
) -> ForkSampleFields:
    """Fork columns for a workout statistic: a point-in-time summary owned by its workout."""
    return ForkSampleFields(
        recorded_end_at=None,
        parent_external_id=parent_external_id,
        sample_kind="summary",
        unit_normalized=is_unit_normalized(series_type, provider),
    )


def expand_series_samples(records: Iterable[MetricRecord], provider: str | None) -> Iterator[MetricRecord]:
    """Yield one plain record per reading.

    A record with ``seriesSamples`` yields a copy per child carrying the child's identity, interval,
    value and unit, with the parent's id as ``parentId``; a plain record without a value is skipped.
    Apple running units are checked on every reading.
    """
    for record in records:
        series_type = get_series_type_from_metric_type(record.type or "")
        if record.seriesSamples is None:
            if record.value is None:
                continue
            if series_type is not None:
                require_supported_apple_unit(series_type, record.unit, provider)
            yield record
            continue
        for child in record.seriesSamples:
            if series_type is not None:
                require_supported_apple_unit(series_type, child.unit, provider)
            yield record.model_copy(
                update={
                    "id": child.id,
                    "parentId": record.id,
                    "startDate": child.startDate,
                    "endDate": child.endDate,
                    "value": child.value,
                    "unit": child.unit,
                    "seriesSamples": None,
                }
            )


def _readings(record: MetricRecord) -> int:
    return 1 if record.seriesSamples is None else len(record.seriesSamples)


def iter_record_chunks(
    records: Iterable[MetricRecord], size: int = SAMPLE_INSERT_CHUNK_SIZE
) -> Iterator[list[MetricRecord]]:
    """Group records into lists of at most ``size`` readings, slicing large expanded records."""
    chunk: list[MetricRecord] = []
    readings = 0
    for record in records:
        parts = (
            [record]
            if record.seriesSamples is None
            else [
                record.model_copy(update={"seriesSamples": record.seriesSamples[start : start + size]})
                for start in range(0, len(record.seriesSamples), size)
            ]
        )
        for part in parts:
            count = _readings(part)
            if chunk and readings + count > size:
                yield chunk
                chunk, readings = [], 0
            chunk.append(part)
            readings += count
    if chunk:
        yield chunk


def reject_partial_expanded_snapshot(raw: dict, key: str, item: object, error: ValidationError) -> None:
    """Refuse to salvage the rest of a payload around an invalid expanded record.

    An expanded record is a replacement snapshot. Salvaging its siblings would acknowledge an
    incomplete snapshot and advance the native anchor, so the envelope is rejected instead: full
    validation raises the envelope-level error, and the record's own error is the fallback.
    """
    if key != "records" or not isinstance(item, dict) or item.get("seriesSamples") is None:
        return
    SyncRequest(**raw)
    raise error


def replace_metric_identities(
    db_session: DbSession,
    records: Iterable[MetricRecord],
    deleted_metrics: Iterable[DeletedMetric],
    provider: str | None,
    user_id: UUID,
) -> None:
    """Delete what this payload replaces, before its samples are written.

    Every identified record is a complete snapshot of its parent/metric set (an expanded record
    with no children empties it); anchored HealthKit deletions remove an exact parent/metric.
    Both are owner-scoped and go out as one batched delete. The caller has already checked the
    payload's unit policy.
    """
    identities: list[MetricIdentity] = []
    for record in records:
        series_type = get_series_type_from_metric_type(record.type or "")
        if record.id and series_type is not None:
            identities.append((record.id, series_type))
    for deleted in deleted_metrics:
        series_type = get_series_type_from_metric_type(deleted.type)
        if series_type is not None:
            identities.append((deleted.id, series_type))
    delete_samples_for_metric_identities(db_session, user_id, identities, provider)
