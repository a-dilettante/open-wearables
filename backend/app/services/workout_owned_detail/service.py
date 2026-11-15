"""Orchestration for the iOS workout-owned detail upload surface.

Three request shapes, one durable state machine:

    PUT manifest  -> staging      (idempotent by manifest content hash)
    PUT chunk     -> staging      (idempotent by chunk checksum)
    POST complete -> published | noop | failed

Only a terminal state is a publication receipt. HTTP acceptance of a manifest or
a chunk means "staged", nothing more, because the device must not check off its
durable outbox entry until the workout is actually readable.

``missing_chunks`` is the single recoverable failure. Incomplete staging is a
transport condition, not impossible data, so a later chunk re-opens the upload;
every other failure reason is terminal and the device should stop retrying it.

Completion validates and publishes synchronously inside the request. That is a
deliberate departure from the existing ``/sync`` path, which hands a whole
unbounded batch to Celery: here the work is already bounded by the chunk limits
(4 MiB compressed, 16 384 points per chunk), the device is holding a durable
outbox entry open waiting for a terminal state, and a queue hop would only add a
second place for that receipt to get lost.
"""

from dataclasses import dataclass, replace
from datetime import datetime, timezone
from logging import Logger, getLogger
from typing import Any, cast
from uuid import UUID, uuid4

from app.database import DbSession
from app.models import DataSource, WorkoutDetailStagedChunk, WorkoutDetailUpload
from app.repositories.data_source_repository import DataSourceRepository
from app.repositories.data_type_coverage_repository import data_type_coverage_repository
from app.repositories.workout_detail_generation_repository import (
    WorkoutClockConflictError,
    WorkoutDetailGenerationRepository,
)
from app.repositories.workout_detail_upload_repository import WorkoutDetailUploadRepository
from app.repositories.workout_source_identity_repository import WorkoutSourceIdentityRepository
from app.schemas.data_type_coverage import CoverageSpan
from app.schemas.enums import EventCategory, ProviderName
from app.schemas.sync_status import DataTypeKind
from app.schemas.workout_owned_detail import (
    CHUNKED_FAMILY_NAMES,
    LOG_ID_PREFIX_LENGTH,
    MAX_COMPRESSED_CHUNK_BYTES,
    SCHEMA_VERSION,
    STORAGE_FAMILY_ROUTE,
    UPLOAD_STAGING_TTL,
    UPLOAD_STATES,
    ChunkAcceptedResponse,
    FailureReason,
    MissingChunk,
    TombstoneResponse,
    UploadCompleteResponse,
    UploadManifest,
    UploadManifestResponse,
    UploadState,
    UploadStateResponse,
    WorkoutDetailTombstone,
)
from app.services import workout_lifecycle
from app.services.outgoing_webhooks.workout_lifecycle_events import WorkoutRestoration, on_workout_deleted
from app.services.workout_owned_detail import identity as identity_rules
from app.services.workout_owned_detail import publication
from app.services.workout_owned_detail.hashing import identity_hash_prefix, manifest_hash
from app.services.workout_owned_detail.transport import ChunkTransportError, decode_and_verify
from app.services.workout_owned_detail.validation import (
    ValidationFailure,
    authoritative_chunked_families,
    missing_chunks,
    storage_key,
    validate_completion,
)
from app.utils.structured_logging import log_structured

STATE_STAGING = "staging"
STATE_PUBLISHED = "published"
STATE_NOOP = "noop"
STATE_FAILED = "failed"

# How many staging rows one sweep may retire. Bounded so a first run against a
# long-neglected table cannot hold a single transaction open across everything;
# the hourly schedule drains the rest.
SWEEP_BATCH_LIMIT = 500


@dataclass(frozen=True)
class SweepSummary:
    """What one TTL sweep retired. Counts only - never an id, never a payload."""

    uploads_expired: int
    chunks_deleted: int
    compressed_bytes_deleted: int
    batch_full: bool


def _as_upload_state(stored_state: str) -> UploadState:
    """Narrow a stored state string to the typed contract value.

    The column is a plain string, so this is where an unrecognized state stops:
    a value storage should never hold is a data-integrity bug, not something to
    pass through to a client that branches on it. Only the state name is
    interpolated here - it is drawn from a fixed vocabulary and carries no
    health data.
    """
    if stored_state not in UPLOAD_STATES:
        raise ValueError(f"unrecognized upload state '{stored_state}'")
    return cast(UploadState, stored_state)


class UploadRejectedError(Exception):
    """A request the transport layer refuses outright, before any staging."""

    def __init__(self, status_code: int, detail: str) -> None:
        super().__init__(detail)
        self.status_code = status_code
        self.detail = detail


@dataclass(frozen=True)
class ChunkTarget:
    """A validated chunk address: which family, which part, which index."""

    wire_family: str
    family: str
    metric: str
    part_index: int
    chunk_index: int


class WorkoutOwnedDetailService:
    """Staging and atomic publication of device-owned workout detail."""

    def __init__(self, log: Logger) -> None:
        self.logger = log
        self.uploads = WorkoutDetailUploadRepository()
        self.generations = WorkoutDetailGenerationRepository()
        self.identities = WorkoutSourceIdentityRepository()
        self.data_sources = DataSourceRepository()

    # --- helpers ---------------------------------------------------------

    def _log(self, level: str, message: str, upload_id: str, trace_id: str, **fields: Any) -> None:
        """Structured logging with an allowlist, not a denylist.

        Only these fields ever reach a log line. Coordinates, sample values,
        HealthKit UUIDs, source names and user identifiers are absent by
        construction rather than by remembering to strip them.
        """
        log_structured(
            self.logger,
            level,
            message,
            provider=ProviderName.APPLE.value,
            schema_version=SCHEMA_VERSION,
            upload=upload_id[:LOG_ID_PREFIX_LENGTH],
            trace_id=trace_id,
            **fields,
        )

    def _apple_data_sources(self, db_session: DbSession, user_id: UUID) -> list[DataSource]:
        return [
            source
            for source in self.data_sources.get_user_data_sources(db_session, user_id)
            if source.provider == ProviderName.APPLE
        ]

    def _candidate_ids(self, db_session: DbSession, user_id: UUID) -> list[UUID]:
        return [source.id for source in self._apple_data_sources(db_session, user_id)]

    def _resolve_data_source(self, db_session: DbSession, user_id: UUID, manifest: UploadManifest) -> DataSource:
        """Derive the data source the same way the SDK import path does.

        ``device_model`` falls back to the product type and ``source`` to the
        bundle id, mirroring ``extract_device_info``; the bundle id is also the
        writer app id that keys the data source, mirroring ``extract_device_ids``.
        An upload therefore lands on the same data source a legacy sync would
        have created rather than forking a near-duplicate.
        """
        envelope = manifest.identity
        return self.data_sources.ensure_data_source(
            db_session,
            user_id=user_id,
            provider=ProviderName.APPLE,
            device_model=envelope.device_model or envelope.device_product_type,
            software_version=envelope.source_version,
            source=envelope.source_name or envelope.source_bundle_id,
            original_source_name=envelope.source_name,
            source_app_id=envelope.source_bundle_id,
            device_manufacturer=envelope.device_manufacturer,
        )

    def _load_upload(
        self,
        db_session: DbSession,
        user_id: UUID,
        upload_id: str,
        for_update: bool = False,
    ) -> WorkoutDetailUpload:
        upload = self.uploads.get(db_session, self._candidate_ids(db_session, user_id), upload_id, for_update)
        if upload is None:
            # 404 rather than 403: an upload belonging to another user must not
            # be distinguishable from one that does not exist.
            raise UploadRejectedError(404, "Upload not found")
        return upload

    @staticmethod
    def _stored_manifest(upload: WorkoutDetailUpload) -> UploadManifest:
        return UploadManifest.model_validate(upload.expected_families["manifest"])

    @staticmethod
    def _is_recoverable(upload: WorkoutDetailUpload) -> bool:
        """Only incomplete staging can be resumed; every other failure is final."""
        return upload.state == STATE_FAILED and upload.failure_reason == FailureReason.MISSING_CHUNKS.value

    def _generation_number(self, db_session: DbSession, upload: WorkoutDetailUpload) -> int | None:
        if upload.published_generation_id is None:
            return None
        generation = self.generations.get(db_session, upload.published_generation_id)
        return generation.generation_number if generation else None

    def _outstanding(self, db_session: DbSession, upload: WorkoutDetailUpload) -> list[MissingChunk]:
        if upload.state in (STATE_PUBLISHED, STATE_NOOP):
            return []
        manifest = self._stored_manifest(upload)
        return missing_chunks(manifest, self.uploads.staged_chunks(db_session, upload.id))

    # --- manifest --------------------------------------------------------

    def accept_manifest(
        self,
        db_session: DbSession,
        user_id: UUID,
        upload_id: str,
        manifest: UploadManifest,
    ) -> UploadManifestResponse:
        """Register (or re-confirm) the parent manifest of a chunked upload."""
        trace_id = uuid4().hex
        now = datetime.now(timezone.utc)
        content_hash = manifest_hash(manifest)

        existing = self.uploads.get(db_session, self._candidate_ids(db_session, user_id), upload_id, for_update=True)
        if existing is not None:
            if existing.expected_families.get("manifest_content_hash") != content_hash:
                # The upload id is derived from identity plus content, so the
                # same id with different content means the client changed what
                # it is uploading without changing its idempotency key.
                self._log("warning", "Manifest conflict", upload_id, trace_id, reason="manifest_conflict")
                raise UploadRejectedError(409, "This upload_id was already staged with different manifest content")

            return UploadManifestResponse(
                upload_id=upload_id,
                state=_as_upload_state(existing.state),
                missing_chunks=self._outstanding(db_session, existing),
                generation_number=self._generation_number(db_session, existing),
                failure_reason=existing.failure_reason,
            )

        data_source = self._resolve_data_source(db_session, user_id, manifest)
        upload = self.uploads.add(
            db_session,
            WorkoutDetailUpload(
                id=uuid4(),
                upload_id=upload_id,
                data_source_id=data_source.id,
                identity_envelope=manifest.identity.model_dump(mode="json"),
                # The whole validated manifest is retained, not just the
                # per-family counts: completion has to re-validate against
                # exactly what the client declared, and the client is long gone
                # by then.
                expected_families={
                    "manifest_content_hash": content_hash,
                    "manifest": manifest.model_dump(mode="json"),
                },
                schema_version=SCHEMA_VERSION,
                state=STATE_STAGING,
                failure_reason=None,
                published_generation_id=None,
                updated_at=now,
                expires_at=now + UPLOAD_STAGING_TTL,
            ),
        )
        db_session.commit()

        expected = authoritative_chunked_families(manifest)
        self._log(
            "info",
            "Workout detail manifest staged",
            upload_id,
            trace_id,
            families=sorted(manifest.families.present_names()),
            omitted_families=sorted(manifest.omitted_families),
            expected_chunks=sum(expected.values()),
        )

        return UploadManifestResponse(
            upload_id=upload_id,
            state=_as_upload_state(upload.state),
            missing_chunks=missing_chunks(manifest, []),
        )

    # --- chunks ----------------------------------------------------------

    def _chunk_target(
        self,
        manifest: UploadManifest,
        wire_family: str,
        chunk_index: int,
        part_index: int | None,
    ) -> ChunkTarget:
        if wire_family not in CHUNKED_FAMILY_NAMES:
            raise UploadRejectedError(422, f"Unknown chunked family '{wire_family}'")

        expected = authoritative_chunked_families(manifest)
        if wire_family not in expected:
            raise UploadRejectedError(422, f"This manifest declares no chunks for family '{wire_family}'")
        if not 0 <= chunk_index < expected[wire_family]:
            raise UploadRejectedError(422, "chunk_index is outside the declared chunk_count")

        family, metric = storage_key(wire_family)

        if wire_family == STORAGE_FAMILY_ROUTE:
            if part_index is None:
                raise UploadRejectedError(422, "part_index is required for route chunks")
            route = manifest.families.route
            declared = {part.part_index for part in route.parts} if route else set()
            if part_index not in declared:
                raise UploadRejectedError(422, "part_index is not declared by this manifest")
        elif part_index is not None:
            raise UploadRejectedError(422, f"part_index does not apply to family '{wire_family}'")

        return ChunkTarget(
            wire_family=wire_family,
            family=family,
            metric=metric,
            part_index=part_index or 0,
            chunk_index=chunk_index,
        )

    def stage_chunk(
        self,
        db_session: DbSession,
        user_id: UUID,
        upload_id: str,
        wire_family: str,
        chunk_index: int,
        part_index: int | None,
        body: bytes,
        declared_checksum: str,
        declared_uncompressed_bytes: int,
    ) -> ChunkAcceptedResponse:
        """Stage one columnar chunk. Idempotent by checksum, conflicting otherwise."""
        trace_id = uuid4().hex
        now = datetime.now(timezone.utc)

        if len(body) > MAX_COMPRESSED_CHUNK_BYTES:
            raise UploadRejectedError(413, "Compressed chunk exceeds the maximum request size")

        upload = self._load_upload(db_session, user_id, upload_id, for_update=True)
        if upload.state != STATE_STAGING and not self._is_recoverable(upload):
            raise UploadRejectedError(409, f"Upload is {upload.state} and no longer accepts chunks")

        manifest = self._stored_manifest(upload)
        target = self._chunk_target(manifest, wire_family, chunk_index, part_index)

        existing = self.uploads.staged_chunk_at_index(
            db_session, upload.id, target.family, target.metric, target.chunk_index
        )
        if existing is not None:
            # A replay of the identical chunk is success; the same slot with
            # different bytes is a client bug that must not silently overwrite
            # data another request already validated.
            if existing.checksum == declared_checksum.lower() and existing.part_index == target.part_index:
                return ChunkAcceptedResponse(received=True, state=_as_upload_state(upload.state))
            raise UploadRejectedError(409, "This chunk index was already staged with different content")

        try:
            decoded = decode_and_verify(body, declared_checksum, declared_uncompressed_bytes)
        except ChunkTransportError as error:
            self._log(
                "warning",
                "Chunk rejected",
                upload_id,
                trace_id,
                family=target.wire_family,
                chunk_index=target.chunk_index,
                compressed_bytes=len(body),
                reason=error.reason.value,
            )
            raise UploadRejectedError(422, error.reason.value) from error

        self.uploads.add_staged_chunk(
            db_session,
            WorkoutDetailStagedChunk(
                id=uuid4(),
                upload_pk=upload.id,
                family=target.family,
                metric=target.metric,
                part_index=target.part_index,
                chunk_index=target.chunk_index,
                checksum=decoded.checksum,
                payload=body,
                uncompressed_bytes=decoded.uncompressed_bytes,
                received_at=now,
            ),
        )

        if self._is_recoverable(upload):
            # A chunk arriving after an incomplete completion re-opens staging.
            self.uploads.mark_state(db_session, upload, STATE_STAGING, now)

        db_session.commit()

        self._log(
            "info",
            "Chunk staged",
            upload_id,
            trace_id,
            family=target.wire_family,
            chunk_index=target.chunk_index,
            compressed_bytes=len(body),
            uncompressed_bytes=decoded.uncompressed_bytes,
        )
        return ChunkAcceptedResponse(received=True, state=STATE_STAGING)

    # --- completion ------------------------------------------------------

    def complete(self, db_session: DbSession, user_id: UUID, upload_id: str) -> UploadCompleteResponse:
        """Validate everything, then publish atomically. Retry-safe."""
        trace_id = uuid4().hex
        now = datetime.now(timezone.utc)

        upload = self._load_upload(db_session, user_id, upload_id, for_update=True)
        if upload.state in (STATE_PUBLISHED, STATE_NOOP) or (
            upload.state == STATE_FAILED and not self._is_recoverable(upload)
        ):
            return UploadCompleteResponse(
                state=_as_upload_state(upload.state),
                generation_number=self._generation_number(db_session, upload),
                failure_reason=upload.failure_reason,
            )

        manifest = self._stored_manifest(upload)
        staged = self.uploads.staged_chunks(db_session, upload.id)

        validated = validate_completion(manifest, staged)
        if isinstance(validated, ValidationFailure):
            return self._fail(db_session, upload, validated.reason, validated.detail, now, trace_id)

        # A stream may be produced by a different HealthKit writer/device than
        # the workout recorder.  Keep that lineage, but reject a forged UUID
        # that claims ownership of another workout.
        workout_uuid = manifest.identity.healthkit_workout_uuid
        if workout_uuid:
            for stream in validated.streams:
                provenance = stream.block.provenance
                if provenance and provenance.healthkit_workout_uuid not in (None, workout_uuid):
                    return self._fail(
                        db_session,
                        upload,
                        FailureReason.IDENTITY_CONFLICT,
                        f"family={stream.metric} sensor workout identity conflicts with workout identity",
                        now,
                        trace_id,
                    )

        data_source = self._resolve_data_source(db_session, user_id, manifest)
        candidates = self._candidate_ids(db_session, user_id)

        resolved = identity_rules.resolve(
            db_session,
            self.identities,
            manifest.identity,
            candidates,
            preferred_data_source_id=data_source.id,
            # Detail for a workout the source previously deleted is a restore,
            # not a new workout: it belongs on the original id.
            include_deleted=True,
        )
        if isinstance(resolved, identity_rules.IdentityFailure):
            return self._fail(db_session, upload, resolved.reason, resolved.detail, now, trace_id)
        if resolved is None:
            created = identity_rules.create_workout(db_session, manifest.identity, data_source)
            if isinstance(created, identity_rules.IdentityFailure):
                return self._fail(db_session, upload, created.reason, created.detail, now, trace_id)
            resolved = created

        # Serialize identity/version checks with publication. A waiting upload
        # must assess the identity that committed before it, not its cached row.
        locked_record = self.generations.lock_event_record(db_session, resolved.event_record.id)
        if locked_record is None:
            return self._fail(
                db_session,
                upload,
                FailureReason.IDENTITY_CONFLICT,
                "workout disappeared before publication",
                now,
                trace_id,
            )
        resolved.event_record = locked_record
        resolved.identity_row = self.identities.for_event_record(db_session, locked_record.id, refresh=True)

        revived_record_id: UUID | None = None
        restoration: WorkoutRestoration | None = None
        if resolved.event_record.deleted_at is not None:
            # Stamped from the tombstone it clears, so consumers can order this
            # revival against the deletion they were told about.
            restoration = WorkoutRestoration.after(resolved.event_record.deleted_at, now)
            resolved.event_record.deleted_at = None
            db_session.flush()
            revived_record_id = resolved.event_record.id
        if revived_record_id is not None or resolved.created:
            # The workout is held again (or for the first time): widen coverage
            # the way the summary ingest path does.
            data_type_coverage_repository.record(
                db_session,
                [
                    CoverageSpan(
                        user_id=data_source.user_id,
                        provider=str(data_source.provider),
                        data_type=EventCategory.WORKOUT,
                        kind=DataTypeKind.EVENT,
                        start=resolved.event_record.start_datetime,
                        end=resolved.event_record.end_datetime,
                    )
                ],
            )

        stored_identity = resolved.identity_row or self.identities.for_event_record(
            db_session, resolved.event_record.id
        )
        stale = identity_rules.check_sync_version(stored_identity, manifest.identity)
        if stale is not None:
            return self._fail(db_session, upload, stale.reason, stale.detail, now, trace_id)

        current_uuid = stored_identity.healthkit_workout_uuid if stored_identity else resolved.event_record.external_id
        try:
            outcome = publication.publish(
                db_session,
                self.generations,
                manifest,
                validated,
                resolved.event_record,
                provenance=self._provenance(manifest),
                now=now,
                same_workout_uuid=bool(current_uuid and current_uuid == manifest.identity.healthkit_workout_uuid),
            )
        except WorkoutClockConflictError:
            return self._fail(
                db_session,
                upload,
                FailureReason.IDENTITY_CONFLICT,
                "precise end belongs to another workout",
                now,
                trace_id,
            )

        identity_rules.upsert_identity_row(db_session, self.identities, resolved, manifest.identity, data_source, now)

        if revived_record_id is not None and outcome.state != STATE_PUBLISHED:
            # A restore is never a no-op. Consumers were told this workout's
            # detail was gone; identical bytes coming back still have to be
            # announced, or the deletion they already applied would be permanent
            # and no later upload of the same content would ever correct it. The
            # generation itself is unchanged - only its availability is news.
            outcome = replace(outcome, state=STATE_PUBLISHED)

        identity_value = identity_rules.identity_key(manifest.identity)
        if outcome.state == STATE_PUBLISHED:
            publication.write_outbox_event(
                db_session,
                self.generations,
                event_record_id=resolved.event_record.id,
                generation_id=outcome.generation_id,
                event_type="published",
                payload=publication.publication_payload(outcome, resolved.event_record.id, identity_value, user_id),
            )

        self.uploads.mark_state(
            db_session,
            upload,
            outcome.state,
            now,
            failure_reason=None,
            published_generation_id=outcome.generation_id,
        )
        # Staged payloads are a second copy of precise location and
        # physiological data; they have served their purpose once the
        # generation owns them.
        self.uploads.purge_staged_chunks(db_session, upload.id)

        db_session.commit()

        if revived_record_id is not None or outcome.parent_clock_changed:
            # Consumers need the same workout identity with its current dates,
            # both after a restore and after an exact end-precision refinement.
            workout_lifecycle.emit_workout_lifecycle_event(
                db_session, resolved.event_record.id, "updated", restoration=restoration
            )

        self._log(
            "info",
            "Workout detail generation published",
            upload_id,
            trace_id,
            state=_as_upload_state(outcome.state),
            generation_number=outcome.generation_number,
            replaced_families=outcome.replaced_families,
            carried_families=outcome.carried_families,
            identity=identity_hash_prefix(identity_value, LOG_ID_PREFIX_LENGTH),
        )

        return UploadCompleteResponse(
            state=_as_upload_state(outcome.state),
            generation_number=outcome.generation_number,
            failure_reason=None,
        )

    # --- TTL sweep -------------------------------------------------------

    def sweep_expired_uploads(
        self,
        db_session: DbSession,
        now: datetime | None = None,
        limit: int = SWEEP_BATCH_LIMIT,
    ) -> SweepSummary:
        """Expire staging rows past their TTL and delete their staged chunks.

        Staged chunks are a second copy of precise location and physiological
        points. Completion deletes them; nothing else did, so an upload that was
        abandoned mid-transfer or that failed validation kept its payloads
        forever. This is the only thing that reads ``expires_at``.

        Every non-resolved state is swept, not only ``staging``. A ``failed``
        row is terminal to the *device* - it should stop retrying - but its
        chunks are just as sensitive and just as orphaned as an abandoned one's,
        and ``failed`` with ``missing_chunks`` is explicitly resumable, so
        leaving it alone would keep a resumable upload open indefinitely. Only
        ``published`` and ``noop`` are exempt: they hold no chunks and their row
        is the receipt a replaying device reads.

        Runs in its own transaction and commits, because the caller is a beat
        task rather than a request.
        """
        moment = now or datetime.now(timezone.utc)
        trace_id = uuid4().hex

        stale = self.uploads.stale_upload_ids(db_session, moment, limit)
        if not stale:
            return SweepSummary(uploads_expired=0, chunks_deleted=0, compressed_bytes_deleted=0, batch_full=False)

        chunks, compressed_bytes = self.uploads.staged_chunk_totals(db_session, stale)
        expired = self.uploads.expire(db_session, stale, moment)
        db_session.commit()

        summary = SweepSummary(
            uploads_expired=expired,
            chunks_deleted=chunks,
            compressed_bytes_deleted=compressed_bytes,
            # The next hourly run continues; saying so beats inferring a backlog
            # from a count that happens to equal the limit.
            batch_full=len(stale) == limit,
        )
        log_structured(
            self.logger,
            "info",
            "Workout detail staging swept",
            provider=ProviderName.APPLE.value,
            schema_version=SCHEMA_VERSION,
            trace_id=trace_id,
            uploads_expired=summary.uploads_expired,
            chunks_expired=summary.chunks_deleted,
            compressed_bytes_expired=summary.compressed_bytes_deleted,
            batch_full=summary.batch_full,
        )
        return summary

    def _fail(
        self,
        db_session: DbSession,
        upload: WorkoutDetailUpload,
        reason: FailureReason,
        detail: str,
        now: datetime,
        trace_id: str,
    ) -> UploadCompleteResponse:
        """Record a typed failure and discard anything the attempt created.

        The rollback matters: a failure discovered after the workout was created
        must not leave an empty workout behind. Only the failure state itself is
        then committed.
        """
        upload_pk = upload.id
        upload_id = upload.upload_id

        db_session.rollback()
        fresh = db_session.get(WorkoutDetailUpload, upload_pk)
        if fresh is not None:
            self.uploads.mark_state(db_session, fresh, STATE_FAILED, now, failure_reason=reason.value)
            db_session.commit()

        self._log(
            "warning",
            "Workout detail upload failed validation",
            upload_id,
            trace_id,
            state=STATE_FAILED,
            reason=reason.value,
            detail=detail,
        )
        return UploadCompleteResponse(state=STATE_FAILED, generation_number=None, failure_reason=reason.value)

    @staticmethod
    def _provenance(manifest: UploadManifest) -> dict[str, Any] | None:
        """Bounded writer/device provenance, stored on the stream manifest.

        Preserved on the record because the brief requires provenance to
        survive; kept out of every log line for the same reason.
        """
        envelope = manifest.identity
        fields = {
            "source_name": envelope.source_name,
            "source_version": envelope.source_version,
            "device_manufacturer": envelope.device_manufacturer,
            "device_model": envelope.device_model,
            "device_product_type": envelope.device_product_type,
        }
        present = {key: value for key, value in fields.items() if value is not None}
        return present or None

    # --- state read ------------------------------------------------------

    def get_state(self, db_session: DbSession, user_id: UUID, upload_id: str) -> UploadStateResponse:
        """The publication receipt the device checkpoint waits for."""
        upload = self._load_upload(db_session, user_id, upload_id)
        return UploadStateResponse(
            state=_as_upload_state(upload.state),
            generation_number=self._generation_number(db_session, upload),
            failure_reason=upload.failure_reason,
            missing_chunks=self._outstanding(db_session, upload),
        )

    # --- tombstone -------------------------------------------------------

    def tombstone(
        self,
        db_session: DbSession,
        user_id: UUID,
        tombstone: WorkoutDetailTombstone,
    ) -> TombstoneResponse:
        """Delete a workout the source says is gone, and record that durably."""
        trace_id = uuid4().hex
        candidates = self._candidate_ids(db_session, user_id)

        resolved = identity_rules.resolve(
            db_session,
            self.identities,
            tombstone.identity,
            candidates,
            # An already-tombstoned workout still has to be reachable: a source
            # that corrects the deletion time of a workout it already deleted is
            # sending a correction, not addressing a workout that never existed.
            include_deleted=True,
        )
        if isinstance(resolved, identity_rules.IdentityFailure):
            # Never guess which workout to destroy.
            raise UploadRejectedError(409, resolved.reason.value)
        if resolved is None:
            return TombstoneResponse(state="not_found")

        event_record = resolved.event_record
        if event_record.deleted_at is not None and event_record.deleted_at == tombstone.deleted_at:
            # Same deletion, said twice. Stay idempotent: no second outbox row,
            # no second announcement.
            return TombstoneResponse(state="not_found")

        event_record_id = event_record.id
        published = self.generations.published(db_session, event_record_id)
        identity_value = identity_rules.identity_key(tombstone.identity)

        # Written with null foreign keys on purpose: the row has to outlive the
        # cascade that is about to remove the workout and every generation it
        # owned, so the identifiers live in the payload instead.
        publication.write_outbox_event(
            db_session,
            self.generations,
            event_record_id=None,
            generation_id=None,
            event_type="deleted",
            payload={
                "event_record_id": str(event_record_id),
                "user_id": str(user_id),
                "provider": "apple",
                "deleted": True,
                "generation_number": published.generation_number if published else 0,
                "root_content_hash": published.root_content_hash if published else None,
                "identity_hash_prefix": identity_hash_prefix(identity_value, LOG_ID_PREFIX_LENGTH),
                "deleted_at": tombstone.deleted_at.isoformat(),
            },
        )

        # Tombstoned, never destroyed: the id is referenced by everything already
        # delivered downstream, and a later re-upload of the same source workout
        # has to land back on it rather than fork a duplicate.
        external_id = event_record.external_id
        data_source_id = event_record.data_source_id
        event_record.deleted_at = tombstone.deleted_at
        db_session.flush()
        # A tombstone is a removal as far as coverage is concerned, as upstream's
        # delete_by_external_id treats a hard delete.
        record_source = db_session.get(DataSource, data_source_id)
        if record_source is not None:
            data_type_coverage_repository.refresh_events(
                db_session, [(record_source.user_id, str(record_source.provider), EventCategory.WORKOUT.value)]
            )
        db_session.commit()

        on_workout_deleted(
            record_id=event_record_id,
            user_id=user_id,
            provider="apple",
            data_source_id=data_source_id,
            external_id=external_id,
            deleted_at=tombstone.deleted_at.isoformat(),
        )

        self._log(
            "info",
            "Workout detail tombstone applied",
            identity_hash_prefix(identity_value, LOG_ID_PREFIX_LENGTH),
            trace_id,
            state="deleted",
        )
        return TombstoneResponse(state="deleted")


workout_owned_detail_service = WorkoutOwnedDetailService(log=getLogger(__name__))
