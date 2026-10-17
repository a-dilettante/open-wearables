from decimal import Decimal
from typing import Annotated, Any, TypeVar
from uuid import UUID

from sqlalchemy import BigInteger, ForeignKey, LargeBinary, Numeric, String, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import mapped_column

T = TypeVar("T")

# Pre-defined indexes
Indexed = Annotated[T, mapped_column(index=True)]
PrimaryKey = Annotated[T, mapped_column(primary_key=True)]
PKAutoIncrement = Annotated[
    T,
    mapped_column(primary_key=True, autoincrement=True),
]  # use for composite integer primary keys (single PK int will have it auto enabled)
Unique = Annotated[T, mapped_column(unique=True)]

# Relationship types
type OneToMany[T] = list[T]
type ManyToOne[T] = T
type OneToOne[T] = T

# Custom types
json_binary = Annotated[list[dict[str, Any]], mapped_column(JSONB)]
json_object = Annotated[dict[str, Any], mapped_column(JSONB)]
int_zero = Annotated[int, mapped_column(server_default=text("0"))]
# Elapsed offsets are stored as integer microseconds from the workout start; a
# 32-bit column overflows for long events, so these always need BigInteger.
big_int = Annotated[int, mapped_column(BigInteger)]
# Immutable chunk payloads (gzip-compressed columnar JSON) stored as bytea.
large_binary = Annotated[bytes, mapped_column(LargeBinary)]
email = Annotated[str, mapped_column(String)]
str_10 = Annotated[str, mapped_column(String(10))]
str_32 = Annotated[str, mapped_column(String(32))]
str_50 = Annotated[str, mapped_column(String(50))]
str_64 = Annotated[str, mapped_column(String(64))]
str_100 = Annotated[str, mapped_column(String(100))]
str_255 = Annotated[str, mapped_column(String(255))]
numeric_5_2 = Annotated[Decimal, mapped_column(Numeric(5, 2))]
numeric_6_3 = Annotated[Decimal, mapped_column(Numeric(6, 3))]
numeric_10_3 = Annotated[Decimal, mapped_column(Numeric(10, 3))]
# Sample values carry raw provider units, including GPS degrees: 3 decimals quantize a
# coordinate to ~100 m, so the time-series value column keeps 6 (~0.1 m) at the same
# 7 integer digits.
numeric_13_6 = Annotated[Decimal, mapped_column(Numeric(13, 6))]
numeric_10_2 = Annotated[Decimal, mapped_column(Numeric(10, 2))]
numeric_15_5 = Annotated[Decimal, mapped_column(Numeric(15, 5))]

# Custom foreign keys
FKDeveloper = Annotated[UUID, mapped_column(ForeignKey("developer.id", ondelete="SET NULL"))]
FKApplication = Annotated[UUID, mapped_column(ForeignKey("application.id", ondelete="CASCADE"))]
FKUser = Annotated[UUID, mapped_column(ForeignKey("user.id", ondelete="CASCADE"))]
FKEventRecord = Annotated[
    UUID,
    mapped_column(ForeignKey("event_record.id", ondelete="CASCADE"), primary_key=True),
]
FKDataSource = Annotated[
    UUID,
    mapped_column(ForeignKey("data_source.id", ondelete="CASCADE")),
]
FKUserConnection = Annotated[
    UUID | None,
    mapped_column(ForeignKey("user_connection.id", ondelete="SET NULL"), nullable=True),
]
FKSeriesTypeDefinition = Annotated[
    int,
    mapped_column(ForeignKey("series_type_definition.id", ondelete="RESTRICT")),
]
FKSyncRun = Annotated[
    UUID,
    mapped_column(ForeignKey("sync_run.id", ondelete="CASCADE"), primary_key=True),
]
# Unlike FKEventRecord (the 1:1 detail primary key), this is a plain child
# reference: the row has its own primary key and only points at the parent
# workout, which owns it through ON DELETE CASCADE.
FKEventRecordRef = Annotated[
    UUID,
    mapped_column(ForeignKey("event_record.id", ondelete="CASCADE")),
]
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
