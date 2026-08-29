"""iOS workout-owned detail ingest: staging, validation and atomic publication.

Split by concern rather than by layer so each rule has one home:

* ``transport``   - bounded gzip decoding and checksum verification
* ``hashing``     - the canonical content-hash recipes, shared with the device
* ``validation``  - completion-time proof that staged data matches the manifest
* ``identity``    - resolving an upload onto the workout it belongs to
* ``publication`` - the single-transaction generation flip and outbox write
* ``service``     - the request-facing orchestration the routes call
"""

from .service import (
    SweepSummary,
    UploadRejectedError,
    WorkoutOwnedDetailService,
    workout_owned_detail_service,
)

__all__ = [
    "SweepSummary",
    "UploadRejectedError",
    "WorkoutOwnedDetailService",
    "workout_owned_detail_service",
]
