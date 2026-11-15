from datetime import datetime
from uuid import UUID

from sqlalchemy import Index, UniqueConstraint, text
from sqlalchemy.orm import Mapped

from app.database import BaseDbModel
from app.mappings import (
    FKDataSource,
    FKEventRecordRef,
    PrimaryKey,
    str_10,
    str_50,
    str_100,
    str_255,
)


class WorkoutSourceIdentity(BaseDbModel):
    """Logical source identity and provenance for one workout event record.

    The parent ``event_record`` is keyed by (data_source, start, end), which is a
    time window and therefore cannot survive a provider correction. This table
    carries the identity the source actually owns so a replayed, corrected or
    late-enriched upload resolves back to the same workout:

        (data_source_id, source_bundle_id, healthkit_sync_identifier)  when trustworthy
        (data_source_id, healthkit_workout_uuid)                       otherwise

    Both are partial unique indexes so a row that only knows one of the two
    identities still constrains that one. ``source_bundle_id`` is folded through
    COALESCE because PostgreSQL treats NULLs as distinct in unique indexes, which
    would otherwise let two rows share a sync identifier whenever the bundle id
    is absent. Resolution logic lives with the ingest service, not here.
    """

    __tablename__ = "workout_source_identity"
    __table_args__ = (
        UniqueConstraint("event_record_id", name="uq_workout_source_identity_event_record"),
        # SQLAlchemy's UniqueConstraint doesn't support postgresql_where, so the
        # partial unique constraints are expressed as unique indexes.
        Index(
            "uq_workout_source_identity_sync",
            "data_source_id",
            text("COALESCE(source_bundle_id, '')"),
            "healthkit_sync_identifier",
            unique=True,
            postgresql_where=text("healthkit_sync_identifier IS NOT NULL"),
        ),
        Index(
            "uq_workout_source_identity_workout_uuid",
            "data_source_id",
            "healthkit_workout_uuid",
            unique=True,
            postgresql_where=text("healthkit_workout_uuid IS NOT NULL"),
        ),
    )

    id: Mapped[PrimaryKey[UUID]]
    event_record_id: Mapped[FKEventRecordRef]
    data_source_id: Mapped[FKDataSource]

    provider: Mapped[str_50]

    # HealthKit object identity. The UUID is always preserved as the current
    # source-object id even when the sync identifier is the logical identity.
    healthkit_workout_uuid: Mapped[str_100 | None]
    source_bundle_id: Mapped[str_100 | None]
    healthkit_sync_identifier: Mapped[str_255 | None]
    healthkit_sync_version: Mapped[int | None]
    external_uuid: Mapped[str_100 | None]

    # HKSourceRevision provenance: describes the writer/device, never content.
    source_name: Mapped[str_100 | None]
    source_version: Mapped[str_50 | None]
    device_manufacturer: Mapped[str_100 | None]
    device_model: Mapped[str_100 | None]
    device_product_type: Mapped[str_100 | None]

    original_timezone_offset: Mapped[str_10 | None]

    updated_at: Mapped[datetime]
