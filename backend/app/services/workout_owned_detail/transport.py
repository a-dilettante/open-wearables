"""Bounded gzip decoding and checksum verification for chunk uploads.

Decompression is the one place where a small request can cost unbounded memory,
so the ceiling is applied *while* inflating rather than after. A 4 MiB request
that expands to gigabytes never gets the chance to allocate them.
"""

import hashlib
import zlib
from dataclasses import dataclass

from app.schemas.workout_owned_detail import (
    MAX_DECOMPRESSION_RATIO,
    MAX_UNCOMPRESSED_CHUNK_BYTES,
    FailureReason,
)

# 16 + MAX_WBITS selects gzip framing rather than raw or zlib-wrapped deflate.
_GZIP_WINDOW = 16 + zlib.MAX_WBITS
_INFLATE_BLOCK = 64 * 1024


class ChunkTransportError(Exception):
    """A chunk failed transport-level checks: framing, size, or checksum."""

    def __init__(self, reason: FailureReason, detail: str) -> None:
        super().__init__(detail)
        self.reason = reason
        self.detail = detail


@dataclass(frozen=True)
class DecodedChunk:
    """A verified chunk body, ready to parse."""

    raw: bytes
    checksum: str
    uncompressed_bytes: int


def decompress_bounded(compressed: bytes) -> bytes:
    """Inflate gzip bytes, refusing to exceed the absolute and ratio ceilings.

    The ratio cap is the anti-bomb control: legitimate columnar JSON of floats
    compresses around 3-8x, so anything past 20x is not a real workout.
    """
    ceiling = min(MAX_UNCOMPRESSED_CHUNK_BYTES, len(compressed) * MAX_DECOMPRESSION_RATIO)

    decompressor = zlib.decompressobj(_GZIP_WINDOW)
    produced = bytearray()
    try:
        pending: bytes = compressed
        while not decompressor.eof:
            block = decompressor.decompress(pending, _INFLATE_BLOCK)
            produced += block
            if len(produced) > ceiling:
                raise ChunkTransportError(
                    FailureReason.DECOMPRESSION_LIMIT_EXCEEDED,
                    "decompressed payload exceeds the ratio or absolute ceiling",
                )
            pending = decompressor.unconsumed_tail
            if not pending and not block:
                break
    except zlib.error as error:
        raise ChunkTransportError(FailureReason.INVALID_CHUNK_PAYLOAD, "payload is not valid gzip") from error

    if not decompressor.eof:
        raise ChunkTransportError(FailureReason.INVALID_CHUNK_PAYLOAD, "gzip stream is truncated")
    return bytes(produced)


def decode_and_verify(
    compressed: bytes,
    declared_checksum: str,
    declared_uncompressed_bytes: int,
) -> DecodedChunk:
    """Inflate and prove the body is exactly what the client said it was.

    The checksum covers the *uncompressed* bytes. That is deliberate: two gzip
    encoders produce different compressed bytes for identical input, so hashing
    the wire form would make a legitimate retry from a different SDK build look
    like a conflicting chunk.
    """
    raw = decompress_bounded(compressed)

    if len(raw) != declared_uncompressed_bytes:
        raise ChunkTransportError(
            FailureReason.BYTE_COUNT_MISMATCH,
            f"declared {declared_uncompressed_bytes} uncompressed bytes, received {len(raw)}",
        )

    checksum = hashlib.sha256(raw).hexdigest()
    if checksum != declared_checksum.lower():
        raise ChunkTransportError(FailureReason.CHUNK_CHECKSUM_MISMATCH, "chunk checksum does not match its body")

    return DecodedChunk(raw=raw, checksum=checksum, uncompressed_bytes=len(raw))
