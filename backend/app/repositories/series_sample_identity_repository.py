"""Circle fork: sample deletes keyed by HealthKit metric identities.

Kept out of the upstream ``DataPointSeriesRepository`` so upgrades do not conflict on it.
"""

from collections import defaultdict
from collections.abc import Iterable
from datetime import date
from uuid import UUID

from sqlalchemy import String, cast, delete, func, select
from sqlalchemy.dialects import postgresql

from app.database import DbSession
from app.integrations.rollup_queue import mark_dirty_days
from app.models import DataSource, SeriesSample
from app.schemas.enums import SeriesType, get_series_type_id
from app.utils.dates import local_date

# Parent ids per DELETE: one array bind each, so the statement size stays bounded however
# many identities a payload replaces.
IDENTITY_DELETE_BATCH_SIZE = 5_000

type MetricIdentity = tuple[str, SeriesType]


def delete_samples_for_metric_identities(
    db_session: DbSession,
    user_id: UUID,
    identities: Iterable[MetricIdentity],
    provider: str | None = None,
) -> int:
    """Delete exact HealthKit metric identities (parent id, series type) for one owner.

    A sample belongs to an identity when it is the parent record itself (``external_id``) or one
    of its expanded ``seriesSamples`` children (``parent_external_id``). One DELETE per series type
    and batch of parent ids; the local days the deleted samples fell on are queued for the rollup
    once, as upstream does for every write. Returns the number of samples deleted.
    """
    parents_by_type: dict[int, set[str]] = defaultdict(set)
    for parent_external_id, series_type in identities:
        parents_by_type[get_series_type_id(series_type)].add(parent_external_id)
    if not parents_by_type:
        return 0

    source_filter = [DataSource.user_id == user_id]
    if provider:
        source_filter.append(DataSource.provider == provider)
    source_ids = select(DataSource.id).where(*source_filter).scalar_subquery()

    deleted_total = 0
    dirty_days: set[tuple[UUID, date]] = set()
    for type_id, parents in parents_by_type.items():
        ordered = sorted(parents)
        for start in range(0, len(ordered), IDENTITY_DELETE_BATCH_SIZE):
            ids = cast(ordered[start : start + IDENTITY_DELETE_BATCH_SIZE], postgresql.ARRAY(String))
            deleted = (
                delete(SeriesSample)
                .where(
                    SeriesSample.data_source_id.in_(source_ids),
                    SeriesSample.series_type_definition_id == type_id,
                    (SeriesSample.parent_external_id == func.any(ids)) | (SeriesSample.external_id == func.any(ids)),
                )
                .returning(SeriesSample.data_source_id, SeriesSample.recorded_at, SeriesSample.zone_offset)
                .cte("deleted")
            )
            # Offsets are whole minutes, so a minute-truncated instant falls on the same local day:
            # one row per source, minute and offset instead of one per deleted sample.
            minute = func.date_trunc("minute", deleted.c.recorded_at)
            rows = db_session.execute(
                select(deleted.c.data_source_id, minute, deleted.c.zone_offset, func.count()).group_by(
                    deleted.c.data_source_id, minute, deleted.c.zone_offset
                )
            ).all()
            for source_id, recorded_minute, zone_offset, count in rows:
                deleted_total += count
                dirty_days.add((source_id, local_date(recorded_minute, zone_offset)))

    mark_dirty_days(db_session, dirty_days)
    return deleted_total
