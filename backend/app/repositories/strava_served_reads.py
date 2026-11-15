"""Circle fork: Strava retention masking on served reads.

Strava's API terms bound how long its data may be kept and shown. Legacy Strava samples, summaries and
workout scalars have no durable fetch receipt or exact read provenance, so Strava material is served only
through the expiring demand-refresh receipts (``strava_activity_refresh``) and the owned workout
generations published from them. Every other read either leaves Strava rows out or serves a Strava workout
with only its identity and window: type, duration, zone offset, details and session statistics
(``event_record_aggregate``) are withheld, and so are filters, sorts, groupings and sums that would
disclose them.

Each upstream reader carries a one-line call into this module; the predicate lives only here.
"""

from sqlalchemy import ColumnElement, case

from app.models import DataSource
from app.schemas.enums import ProviderName
from app.schemas.model_crud.activities import EventRecordQueryParams

# Event columns the workout responses mask for Strava. Filtering, sorting or grouping on the stored value
# would disclose what the response withholds.
STRAVA_MASKED_SORT_COLUMNS = frozenset({"type", "duration_seconds"})


def exclude_unreceipted_strava_source() -> ColumnElement[bool]:
    """Keep Strava-sourced rows out of a served read. Assumes ``DataSource`` is queried or joined."""
    return DataSource.provider != ProviderName.STRAVA


def strava_excluded_sql(data_source_alias: str) -> str:
    """The same predicate for raw SQL, on a ``data_source`` table aliased ``data_source_alias``."""
    return f"{data_source_alias}.provider <> '{ProviderName.STRAVA.value}'"


def served_event_column(column: ColumnElement) -> ColumnElement:
    """``column`` as a workout read serves it: NULL for Strava rows. Assumes ``DataSource`` is joined."""
    return case((DataSource.provider == ProviderName.STRAVA, None), else_=column)


def filters_on_masked_columns(query_params: EventRecordQueryParams) -> bool:
    """Whether an event read filters on a column Strava rows serve masked; such a read must leave them out,
    since matching on the stored value would disclose it through inclusion."""
    return bool(
        query_params.record_type
        or query_params.workout_type
        or query_params.min_duration is not None
        or query_params.max_duration is not None
    )


def is_masked_strava_source(data_source: DataSource) -> bool:
    """Whether a served row of this source has its Strava material withheld."""
    return data_source.provider == ProviderName.STRAVA
