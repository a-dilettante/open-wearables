"""Column and foreign-key annotations used only by Circle fork models.

Kept apart from ``app.mappings`` (upstream-owned) so upgrades never conflict on it.
Upstream annotations such as ``FKEventRecordRef`` are imported from ``app.mappings``.
"""

from typing import Annotated
from uuid import UUID

from sqlalchemy import BigInteger, ForeignKey, LargeBinary
from sqlalchemy.orm import mapped_column

# Elapsed offsets are stored as integer microseconds from the workout start; a
# 32-bit column overflows for long events, so these always need BigInteger.
big_int = Annotated[int, mapped_column(BigInteger)]
# Immutable chunk payloads (gzip-compressed columnar JSON) stored as bytea.
large_binary = Annotated[bytes, mapped_column(LargeBinary)]

# A revision event has to outlive the workout it reports on. Cascading would let
# a deletion event be destroyed by the very cascade it announces, so the outbox
# detaches instead and keeps the identifiers in its payload.
FKEventRecordRefSetNull = Annotated[
    UUID | None,
    mapped_column(ForeignKey("event_record.id", ondelete="SET NULL"), nullable=True),
]
FKWorkoutDetailGeneration = Annotated[
    UUID,
    mapped_column(ForeignKey("workout_detail_generation.id", ondelete="CASCADE")),
]
# A staging row outlives the generation it published, so it detaches instead of
# cascading when that generation is superseded and removed.
FKWorkoutDetailGenerationSetNull = Annotated[
    UUID | None,
    mapped_column(ForeignKey("workout_detail_generation.id", ondelete="SET NULL"), nullable=True),
]
FKWorkoutStreamManifest = Annotated[
    UUID,
    mapped_column(ForeignKey("workout_stream_manifest.id", ondelete="CASCADE")),
]
FKWorkoutRouteManifest = Annotated[
    UUID,
    mapped_column(ForeignKey("workout_route_manifest.id", ondelete="CASCADE")),
]
FKWorkoutRoutePart = Annotated[
    UUID,
    mapped_column(ForeignKey("workout_route_part.id", ondelete="CASCADE")),
]
FKWorkoutDetailUpload = Annotated[
    UUID,
    mapped_column(ForeignKey("workout_detail_upload.id", ondelete="CASCADE")),
]
