"""Canonical content-hash rules for workout-owned detail, schema version 1.

These are contract, not an implementation detail: the device computes the family
hashes it declares in the manifest with exactly these rules, and the server
recomputes them from what actually arrived. A mismatch means the upload is not
what it claimed to be.

Every recipe is domain-separated by a version-tagged prefix so a hash of one
family can never collide with a hash of another, and so a future schema version
can change a recipe without silently matching a v1 digest.

Nothing here ever hashes a coordinate or a sample value directly - a family hash
is built from its chunk checksums, which the transport layer already computed
over the uncompressed bytes.
"""

import hashlib
import json
from collections.abc import Iterable, Mapping
from datetime import datetime, timezone
from typing import Any

_PREFIX = "owd1"


def _digest(*parts: str) -> str:
    return hashlib.sha256("|".join(parts).encode()).hexdigest()


def stream_family_hash(
    metric: str,
    source_key: str,
    point_count: int,
    chunk_checksums: Iterable[str],
    provenance: Mapping[str, Any] | None = None,
) -> str:
    """Identity of one metric stream.

    ``source_key`` is inside the hash because the same metric from a watch and
    from a chest strap are different series, not two versions of one.
    """
    parts = [
        f"{_PREFIX}:stream",
        metric,
        source_key,
        str(point_count),
        ":".join(chunk_checksums),
    ]
    if provenance is not None:
        parts.append(json.dumps(_normalize(provenance), sort_keys=True, separators=(",", ":"), ensure_ascii=False))
    return _digest(*parts)


def route_part_hash(part_index: int, point_count: int, chunk_checksums: Iterable[str]) -> str:
    """Identity of one ``HKWorkoutRoute`` object."""
    return _digest(f"{_PREFIX}:routepart", str(part_index), str(point_count), ":".join(chunk_checksums))


def route_family_hash(point_count: int, part_hashes: Mapping[int, str]) -> str:
    """Identity of the whole route family, ordered by part index."""
    ordered = ";".join(f"{index}:{part_hashes[index]}" for index in sorted(part_hashes))
    return _digest(f"{_PREFIX}:route", str(point_count), ordered)


def events_family_hash(content_ids: Iterable[str]) -> str:
    """Identity of the recorder event list, in recorder order."""
    return _digest(f"{_PREFIX}:events", ";".join(content_ids))


def activities_family_hash(content_hashes: Iterable[str]) -> str:
    """Identity of the recorder activity list, in recorder order."""
    return _digest(f"{_PREFIX}:activities", ";".join(content_hashes))


def root_hash(family_hashes: Mapping[str, str]) -> str:
    """Identity of a whole generation's content.

    Computed over the *effective* family set - families this upload replaced
    plus families carried forward from the previous published generation. That
    is what makes "same content" detectable: re-uploading an unchanged workout
    produces the same effective set and therefore the same root hash, so
    publication is a no-op instead of an endless ladder of identical
    generations.
    """
    ordered = ";".join(f"{name}={family_hashes[name]}" for name in sorted(family_hashes))
    return _digest(f"{_PREFIX}:root", ordered)


def _normalize(value: Any) -> Any:
    """Make a manifest dump order-stable and timezone-stable before hashing.

    Two devices can describe the same instant as ``09:00:00-04:00`` and
    ``13:00:00Z``. Hashing the literal strings would call a legitimate retry a
    conflicting manifest, so instants are normalized to UTC first.
    """
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat()
    if isinstance(value, dict):
        return {key: _normalize(item) for key, item in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_normalize(item) for item in value]
    return value


def manifest_hash(manifest: Any) -> str:
    """Content identity of a manifest, used to detect a conflicting re-PUT.

    Hashing the *validated model* rather than the raw request body means an
    omitted optional field and an explicitly-null one are the same manifest,
    which is what a retry from a different SDK build actually looks like.
    """
    payload = _normalize(manifest.model_dump(mode="python"))
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return _digest(f"{_PREFIX}:manifest", canonical)


def identity_hash_prefix(identity_key: str, length: int) -> str:
    """A short, non-reversible tag for logs and outbox payloads.

    HealthKit UUIDs, sync identifiers and source names never reach a log line.
    This is the correlation handle that replaces them.
    """
    return hashlib.sha256(f"{_PREFIX}:identity|{identity_key}".encode()).hexdigest()[:length]
