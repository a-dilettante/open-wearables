"""The bounded, typed Apple ``source_detail`` allowlist (version 1).

Brief 6.5 splits the read model in two: canonical workout-owned families carry
the route, streams, events and activities, and ``source_detail`` carries the
Apple-only metadata that cannot be represented honestly in a canonical field.

The split only stays useful if this half never grows a second copy of the dense
data. So the rules here are absolute:

* no route points, no sample arrays, no per-entry structures - those live in
  their own families and are served through their own endpoints;
* no free-text notes or workout titles in v1 - a recorder-supplied title is
  user-authored content with its own product and privacy decision, and nothing
  downstream needs it yet;
* every field is a bounded scalar drawn from what the ingest path already
  stored, so the serialized object has a small fixed ceiling.

Everything here comes from ``workout_source_identity`` (HKSourceRevision and
HKDevice provenance) plus the workout type the parent record was normalized to.
It describes the *writer* of the workout, never its content.
"""

from typing import Literal

from pydantic import Field

from app.schemas.enums.workout_types import WorkoutType
from app.schemas.workout_owned_detail.constants import SCHEMA_VERSION
from app.schemas.workout_owned_detail.manifest import OwnedDetailModel

# Unified types that are indoor by definition. HealthKit's own indoor answer is
# ``HKMetadataKeyIndoorWorkout``, which wire version 1 does not carry, so the
# only honest derivation available is the workout type itself: a treadmill run
# is indoors whatever else is unknown. Anything not listed here stays ``None``
# ("not derivable"), never ``False`` - missing is never zero, and an outdoor
# claim for a workout we cannot place is exactly the kind of plausible-looking
# fabrication the brief forbids.
INDOOR_WORKOUT_TYPES: frozenset[str] = frozenset(
    {
        WorkoutType.TREADMILL.value,
        WorkoutType.INDOOR_CYCLING.value,
        WorkoutType.POOL_SWIMMING.value,
        WorkoutType.INDOOR_CLIMBING.value,
    }
)


def derive_indoor(workout_type: str | None) -> bool | None:
    """``True`` for a type that is indoors by definition, otherwise ``None``.

    Never returns ``False``: not being on the indoor list means the type does
    not settle the question, not that the workout happened outdoors. An outdoor
    treadmill is impossible; an outdoor "strength_training" is not.
    """
    if workout_type is None:
        return None
    return True if workout_type in INDOOR_WORKOUT_TYPES else None


class WorkoutSourceDetail(OwnedDetailModel):
    """Apple-only provenance for one published generation.

    Versioned independently of the storage schema so a later release can add a
    field (weather, an unmapped configuration value) without implying that the
    canonical families changed shape.
    """

    schema_version: int = Field(default=SCHEMA_VERSION, ge=1)
    provider: Literal["apple"] = "apple"

    # The unified type the workout was normalized to. HealthKit's raw
    # ``HKWorkoutActivityType`` is not retained by the ingest path, so this is
    # the native type as far as anything stored can honestly report it.
    workout_type: str | None = Field(None, max_length=64)
    is_indoor: bool | None = None

    # HKSource / HKSourceRevision: which app wrote the workout.
    source_bundle_id: str | None = Field(None, max_length=100)
    source_name: str | None = Field(None, max_length=100)
    source_version: str | None = Field(None, max_length=50)

    # HKDevice: which hardware recorded it.
    device_manufacturer: str | None = Field(None, max_length=100)
    device_model: str | None = Field(None, max_length=100)
    device_product_type: str | None = Field(None, max_length=100)

    # The offset the workout was recorded in, so a consumer can render local
    # time without inferring it from coordinates it is not allowed to read.
    original_timezone_offset: str | None = Field(None, max_length=10)


__all__ = ["INDOOR_WORKOUT_TYPES", "WorkoutSourceDetail", "derive_indoor"]
