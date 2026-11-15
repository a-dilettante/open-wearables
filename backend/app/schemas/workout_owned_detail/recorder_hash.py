"""Versioned recorder hashes stable across PostgreSQL JSONB numeric spelling.

JSONB expands exponent-form integral numbers to decimal integers. Use the
shortest decimal spelling of a float, not int(float), which can introduce
binary rounding digits absent from the serialized source. Other floats retain
their full precision, including fractional values and ordinary 1.0 fields.
"""

import hashlib
import json
from decimal import Decimal
from typing import Any

RECORDER_HASH_VERSION = 2


def canonical_recorder_value(value: Any) -> Any:
    """Match the JSONB round trip without rounding or removing source fields."""
    if isinstance(value, float) and value.is_integer() and "e" in str(value).lower():
        return int(Decimal(str(value)))
    if isinstance(value, dict):
        return {key: canonical_recorder_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [canonical_recorder_value(item) for item in value]
    return value


def recorder_digest(value: Any, version: int) -> str:
    """Legacy receipts stay strict; only new v2 receipts canonicalize numbers."""
    if version not in (1, RECORDER_HASH_VERSION):
        raise ValueError("Unsupported recorder hash version")
    if version == RECORDER_HASH_VERSION:
        value = canonical_recorder_value(value)
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), default=str, allow_nan=False).encode()
    ).hexdigest()
