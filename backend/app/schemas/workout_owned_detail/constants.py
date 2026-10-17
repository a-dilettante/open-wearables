"""Pinned wire constants for the iOS workout-owned detail contract, version 1.

Every limit here is part of the contract: the native SDK chunks against the same
numbers, so changing one without bumping ``SCHEMA_VERSION`` silently breaks a
client that is already in the field.
"""

from datetime import timedelta
from enum import Enum
from typing import Literal

# Wire schema version. Present on the manifest, every chunk payload and the
# tombstone; a client sending anything else is rejected rather than coerced.
SCHEMA_VERSION = 1

# How far outside the declared workout window a sample, event or activity
# boundary may fall before it is treated as impossible.
#
# HealthKit does not guarantee that a route location, a quantity sample or a
# recorder event lands inside [startDate, endDate]: a watch can emit a final
# location after the user ends the workout, and third-party recorders round
# their own boundaries. Five minutes absorbs that without accepting a sample
# that clearly belongs to a different session. Out-of-range data is rejected
# with a typed reason - never clamped into the window.
BOUNDARY_TOLERANCE = timedelta(minutes=5)
BOUNDARY_TOLERANCE_US = int(BOUNDARY_TOLERANCE.total_seconds() * 1_000_000)

# Transport limits, enforced before and after decompression.
MAX_COMPRESSED_CHUNK_BYTES = 4 * 1024 * 1024
MAX_UNCOMPRESSED_CHUNK_BYTES = 16 * 1024 * 1024
# A gzip bomb decompresses far past this; legitimate columnar JSON of floats
# compresses to roughly 3-8x, so 20x is generous without being exploitable.
MAX_DECOMPRESSION_RATIO = 20
MAX_CHUNK_POINTS = 16_384

# Inline family limits. Events and activities travel inside the manifest rather
# than as chunks, so they need their own ceilings.
MAX_EVENT_ENTRIES = 2_000
MAX_ACTIVITY_ENTRIES = 200
MAX_CHUNKS_PER_FAMILY = 4_096
MAX_ROUTE_PARTS = 256

# Bounded free-form metadata (HKWorkoutEvent / HKWorkoutActivity payloads).
MAX_METADATA_DEPTH = 6
MAX_METADATA_BYTES = 8_192

# The manifest body itself, measured before parsing.
MAX_MANIFEST_BYTES = 4 * 1024 * 1024

# Only the first eight hex characters of an upload id ever reach a log line.
LOG_ID_PREFIX_LENGTH = 8

HEX_64 = r"^[0-9a-f]{64}$"
UPLOAD_ID_PATTERN = r"^[A-Za-z0-9_-]{8,64}$"

type AvailabilityState = Literal[
    "available",
    "partial",
    "pending_enrichment",
    "not_available_or_not_authorized",
    "invalid",
]

# Only these two states replace a published family. Everything else is a
# non-authoritative report: HealthKit cannot distinguish "denied" from "empty",
# so a pending or unavailable read must never clear data that is already
# published. Such a block carries no chunks and leaves the family unchanged.
AUTHORITATIVE_AVAILABILITY: frozenset[str] = frozenset({"available", "partial"})

type WorkoutEventType = Literal[
    "pause",
    "resume",
    "automatic_pause",
    "automatic_resume",
    "lap",
    "segment",
    "marker",
]

# Wire family names. "heart_rate" is both the family name on the wire and the
# metric it carries; the server stores it as a stream manifest keyed by metric,
# so adding "power" later needs no new storage shape.
type FamilyName = Literal["route", "heart_rate", "events", "activities"]
type ChunkedFamilyName = Literal["route", "heart_rate"]

FAMILY_NAMES: tuple[str, ...] = ("route", "heart_rate", "events", "activities")
CHUNKED_FAMILY_NAMES: tuple[str, ...] = ("route", "heart_rate")

# Wire family name -> (metric, canonical unit).
STREAM_FAMILIES: dict[str, tuple[str, str]] = {"heart_rate": ("heart_rate", "count/min")}

STORAGE_FAMILY_STREAM = "stream"
STORAGE_FAMILY_ROUTE = "route"

type UploadState = Literal["staging", "validating", "published", "noop", "failed", "expired"]

# The stored column is a plain string, so a value read back from the database
# has to be narrowed before it can be returned as the typed contract value.
UPLOAD_STATES: frozenset[str] = frozenset({"staging", "validating", "published", "noop", "failed", "expired"})

TERMINAL_UPLOAD_STATES: frozenset[str] = frozenset({"published", "noop", "failed", "expired"})

# How long a staging row (and its staged chunk payloads) survives without
# reaching a terminal state.
UPLOAD_STAGING_TTL = timedelta(days=7)


class FailureReason(str, Enum):
    """Typed terminal failure reasons.

    These are contract values: the device branches on them to decide between
    retrying, re-reading HealthKit, and dead-lettering. Impossible data is
    rejected with one of these rather than being clamped, interpolated or
    zero-filled into something that looks plausible.
    """

    AMBIGUOUS_IDENTITY = "ambiguous_identity"
    IDENTITY_CONFLICT = "identity_conflict"
    STALE_SYNC_VERSION = "stale_sync_version"

    MISSING_CHUNKS = "missing_chunks"
    CHUNK_COUNT_MISMATCH = "chunk_count_mismatch"
    CHUNK_CHECKSUM_MISMATCH = "chunk_checksum_mismatch"
    POINT_COUNT_MISMATCH = "point_count_mismatch"
    BYTE_COUNT_MISMATCH = "byte_count_mismatch"
    FAMILY_HASH_MISMATCH = "family_hash_mismatch"
    ROUTE_PART_HASH_MISMATCH = "route_part_hash_mismatch"

    INVALID_CHUNK_PAYLOAD = "invalid_chunk_payload"
    VALUE_OUT_OF_RANGE = "value_out_of_range"
    NON_MONOTONIC_ORDERING = "non_monotonic_ordering"
    BOUNDARY_OUT_OF_RANGE = "boundary_out_of_range"
    LAP_OVERLAP = "lap_overlap"

    DECOMPRESSION_LIMIT_EXCEEDED = "decompression_limit_exceeded"
    PAYLOAD_TOO_LARGE = "payload_too_large"

    INTERNAL_ERROR = "internal_error"
