"""Response contracts for the workout-owned detail upload surface.

The device treats only a terminal state as a publication receipt. HTTP
acceptance of a manifest or a chunk means "staged", never "published", which is
why every response carries the upload state rather than a bare 200.
"""

from pydantic import Field

from app.schemas.workout_owned_detail.constants import UploadState
from app.schemas.workout_owned_detail.manifest import OwnedDetailModel


class MissingChunk(OwnedDetailModel):
    """A chunk the manifest promised that has not been staged yet.

    ``chunk_index`` is family-global, including for route: a route chunk names
    its part inside its own payload and via the ``part_index`` query parameter,
    so the index alone identifies what is still outstanding.
    """

    family: str
    chunk_index: int


class UploadManifestResponse(OwnedDetailModel):
    """Reply to a manifest PUT. Idempotent: an identical re-PUT returns current state."""

    upload_id: str
    state: UploadState
    missing_chunks: list[MissingChunk] = Field(default_factory=list)
    generation_number: int | None = None
    failure_reason: str | None = None


class ChunkAcceptedResponse(OwnedDetailModel):
    """Reply to a chunk PUT. ``received`` is about staging, not publication."""

    received: bool
    state: UploadState


class UploadCompleteResponse(OwnedDetailModel):
    """Reply to completion. Retry-safe: a repeated complete returns the same state."""

    state: UploadState
    generation_number: int | None = None
    failure_reason: str | None = None


class UploadStateResponse(OwnedDetailModel):
    """The publication receipt the device checkpoint waits for.

    ``missing_chunks`` is additive to the three pinned fields: a completion that
    failed because staging was incomplete is recoverable, and the device needs
    to know precisely what to re-send without re-deriving it.
    """

    state: UploadState
    generation_number: int | None = None
    failure_reason: str | None = None
    missing_chunks: list[MissingChunk] = Field(default_factory=list)


class TombstoneResponse(OwnedDetailModel):
    """Reply to a tombstone. ``not_found`` is success for the device: already gone."""

    state: str = Field(pattern=r"^(deleted|not_found)$")


__all__ = [
    "ChunkAcceptedResponse",
    "MissingChunk",
    "TombstoneResponse",
    "UploadCompleteResponse",
    "UploadManifestResponse",
    "UploadStateResponse",
]
