"""Publication under genuine contention, not simulated contention.

Every other test in this suite runs inside the shared ``db`` fixture: one
connection, one transaction, rolled back at the end. That is exactly the wrong
shape for proving serialization, because a single connection can never contend
with itself and a transaction that never commits can never be observed by
another. ``SELECT ... FOR UPDATE`` would look like it worked even if it had been
deleted from the code.

So this module opts out. It builds its own sessions on the same testcontainers
database, commits for real, drives two upload flows from two threads through two
application clients, and cleans up by hand afterwards.

Three claims are proven. Publication-only races run both with a deterministic
barrier and unsynchronized; the cross-lifecycle race uses the barrier to force
the precise ordering under test:

1. **Same upload, two completions.** One published generation, and both callers
   receive the same terminal receipt.
2. **Different content, same workout.** Two generations with distinct
   server-assigned numbers, exactly one of them published, and the later
   publication is the one that survives.
3. **Publication against tombstone.** A tombstone waiting behind an N+1
   publication reads and reports N+1 before deleting the workout atomically.

The barrier variants assert against ``pg_locks`` rather than against elapsed
time: a sleep proves nothing, whereas an ungranted lock row *is* the second
transaction waiting on the first. Contention that never actually happened would
fail these tests.
"""

import threading
import time
from collections.abc import Callable, Generator, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import timedelta
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session
from starlette.testclient import TestClient

from app.config import settings
from app.database import _get_db_dependency
from app.main import api as fastapi_app
from app.models import User
from app.repositories.workout_detail_generation_repository import WorkoutDetailGenerationRepository
from app.services.sdk_token_service import create_sdk_user_token
from app.services.workout_owned_detail import service as service_module
from tests.api.v1.workout_detail_builders import (
    BUNDLE_ID,
    WORKOUT_END,
    StagedChunk,
    Upload,
    UploadApi,
    build_upload,
    heart_rate_chunk,
)

# Generous: these only ever bound a hang. A healthy run trips none of them.
BARRIER_TIMEOUT = 30.0
LOCK_WAIT_TIMEOUT = 15.0


def _hr(values: tuple[float, ...]) -> list[StagedChunk]:
    points = [(index * 1_000_000, value, index) for index, value in enumerate(values)]
    return [heart_rate_chunk(0, points)]


class FirstCallerBarrier:
    """Pin the first caller inside its transaction while a second contends.

    The wrapped callable runs to completion for everyone; only the caller that
    got there first is then parked, still holding whatever row locks the call
    took and still uncommitted. That is the window in which a second caller must
    block - and the window in which this test can look at ``pg_locks`` and see it
    blocking.

    Which thread arrives first is deliberately not controlled. Either ordering
    proves the same property, so pinning "the first one, whoever that is" keeps
    the test free of a scheduling assumption it cannot enforce.
    """

    def __init__(self) -> None:
        self.entered = threading.Event()
        self.release = threading.Event()
        self._lock = threading.Lock()
        self._claimed = False

    def wrap(self, target: Callable[..., Any]) -> Callable[..., Any]:
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            with self._lock:
                first = not self._claimed
                self._claimed = True

            result = target(*args, **kwargs)

            if first:
                self.entered.set()
                assert self.release.wait(BARRIER_TIMEOUT), "barrier was never released"
            return result

        return wrapper


class Contention:
    """Sessions and lock introspection for one concurrency test."""

    def __init__(self, session_factory: Any) -> None:
        self._sessions = session_factory

    def session(self) -> Session:
        return self._sessions()

    def blocked_locks(self) -> list[tuple[str, str]]:
        """Lock waits currently outstanding anywhere in the test database.

        The container is dedicated to this test session and the suite runs
        serially, so any ungranted lock here belongs to the contention under
        test. Returning the rows rather than a boolean makes a failure legible.
        """
        with self.session() as probe:
            rows = probe.execute(text("SELECT locktype, mode FROM pg_locks WHERE NOT granted")).all()
        return [(row[0], row[1]) for row in rows]

    def await_lock_wait(self) -> list[tuple[str, str]]:
        deadline = time.monotonic() + LOCK_WAIT_TIMEOUT
        while time.monotonic() < deadline:
            blocked = self.blocked_locks()
            if blocked:
                return blocked
            time.sleep(0.02)
        return []

    def scalar(self, sql: str, **params: Any) -> Any:
        with self.session() as probe:
            return probe.execute(text(sql), params).scalar_one()

    def rows(self, sql: str, **params: Any) -> list[Any]:
        with self.session() as probe:
            return list(probe.execute(text(sql), params).all())


@pytest.fixture
def contention(session_factory: Any) -> Contention:
    return Contention(session_factory)


@pytest.fixture
def committed_user(contention: Contention) -> Generator[User, None, None]:
    """A user that really exists on disk, removed again afterwards.

    Nothing this module writes is inside the rollback-per-test transaction, so
    teardown is explicit and has to cover everything, not just the obvious
    tree. Three kinds of row survive a naive cleanup:

    * the user's own data cascades from ``user``, which is the easy part;
    * the revision outbox detaches by design (``ON DELETE SET NULL``) so it
      outlives the cascade it announces, and has to be deleted by hand; and
    * ``ensure_data_source`` upserts a **global** ``provider_priority`` row for
      the provider. It belongs to no user, so nothing cascades it away, and
      leaving it behind fails every later test that asserts an empty table.

    That last one is why the teardown snapshots the priority ids first and
    removes only rows this test introduced, rather than truncating a table it
    does not own.
    """
    user = User(id=uuid4(), email=f"concurrency-{uuid4().hex}@example.test")
    with contention.session() as setup:
        priorities_before = {row[0] for row in setup.execute(text("SELECT id FROM provider_priority")).all()}
        setup.add(user)
        setup.commit()
        user_id = user.id

    yield user

    with contention.session() as teardown:
        teardown.execute(
            text(
                """
                DELETE FROM workout_detail_revision_outbox
                WHERE event_record_id IS NULL
                   OR event_record_id IN (
                        SELECT er.id FROM event_record er
                        JOIN data_source ds ON ds.id = er.data_source_id
                        WHERE ds.user_id = :user_id
                   )
                """
            ),
            {"user_id": user_id},
        )
        teardown.execute(text('DELETE FROM "user" WHERE id = :user_id'), {"user_id": user_id})

        surviving = {row[0] for row in teardown.execute(text("SELECT id FROM provider_priority")).all()}
        introduced = surviving - priorities_before
        if introduced:
            teardown.execute(
                text("DELETE FROM provider_priority WHERE id = ANY(:ids)"),
                {"ids": list(introduced)},
            )
        teardown.commit()


@pytest.fixture
def real_session_clients(
    session_factory: Any,
    committed_user: User,
) -> Generator[tuple[UploadApi, UploadApi], None, None]:
    """Two application clients whose requests get their own committed sessions.

    The shared ``client`` fixture hands every request the same rolled-back
    session, which would make two "concurrent" requests share one transaction
    and quietly serialize. Here each request opens and closes its own session,
    exactly as the deployed dependency does.
    """

    def override_get_db() -> Iterator[Session]:
        db = session_factory()
        try:
            yield db
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    fastapi_app.dependency_overrides[_get_db_dependency] = override_get_db
    token = create_sdk_user_token("app_test", str(committed_user.id))

    with (
        patch.object(settings, "workout_owned_detail_ingest_enabled", True),
        TestClient(fastapi_app) as first,
        TestClient(fastapi_app) as second,
    ):
        yield (
            UploadApi(first, "/api/v1", committed_user.id, token),
            UploadApi(second, "/api/v1", committed_user.id, token),
        )

    fastapi_app.dependency_overrides.pop(_get_db_dependency, None)


def _stage(api: UploadApi, upload_id: str, upload: Upload) -> None:
    """Manifest plus every chunk, stopping short of completion."""
    assert api.put_manifest(upload_id, upload.manifest).status_code == 200
    for chunk in upload.chunks:
        assert api.put_chunk(upload_id, chunk).status_code == 200


def _race(calls: list[Callable[[], Any]]) -> list[Any]:
    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        futures = [pool.submit(call) for call in calls]
        return [future.result(timeout=BARRIER_TIMEOUT) for future in futures]


def _race_with_barrier(
    barrier: FirstCallerBarrier,
    contention: Contention,
    calls: list[Callable[[], Any]],
) -> list[Any]:
    """Run the calls, prove the loser is genuinely blocked, then let go."""
    with ThreadPoolExecutor(max_workers=len(calls)) as pool:
        futures: list[Future] = [pool.submit(call) for call in calls]

        assert barrier.entered.wait(BARRIER_TIMEOUT), "no caller reached the locked section"

        blocked = contention.await_lock_wait()
        assert blocked, (
            "the second caller never waited on a lock: publication is not serialized "
            "by the database, it just happened not to overlap"
        )
        assert not any(future.done() for future in futures), (
            "a caller finished while the winner still held its transaction open"
        )

        barrier.release.set()
        return [future.result(timeout=BARRIER_TIMEOUT) for future in futures]


class TestSameUploadCompletedTwice:
    """Two completions of one staged upload converge on one generation."""

    def test_barrier_proves_the_upload_row_lock_blocks_the_second_caller(
        self,
        real_session_clients: tuple[UploadApi, UploadApi],
        contention: Contention,
        committed_user: User,
    ) -> None:
        first_api, second_api = real_session_clients
        upload_id = "concurrent-same-upload-1"
        _stage(first_api, upload_id, build_upload(heart_rate_chunks=_hr((131.0, 132.0, 133.0))))

        barrier = FirstCallerBarrier()
        # publish() runs after complete() has already taken FOR UPDATE on the
        # upload row, so parking here parks a caller that holds that lock.
        with patch.object(service_module.publication, "publish", barrier.wrap(service_module.publication.publish)):
            responses = _race_with_barrier(
                barrier,
                contention,
                [lambda: first_api.complete(upload_id), lambda: second_api.complete(upload_id)],
            )

        assert [response.status_code for response in responses] == [200, 200]
        bodies = [response.json() for response in responses]
        assert bodies[0] == bodies[1] == {"state": "published", "generation_number": 1, "failure_reason": None}, (
            "both callers must receive the same terminal receipt"
        )

        assert _generation_count(contention, committed_user.id) == 1
        assert _published_numbers(contention, committed_user.id) == [1]
        assert _outbox_count(contention, committed_user.id) == 1
        assert _staged_chunk_count(contention, committed_user.id) == 0

    def test_unsynchronized_race_publishes_exactly_once(
        self,
        real_session_clients: tuple[UploadApi, UploadApi],
        contention: Contention,
        committed_user: User,
    ) -> None:
        """The same claim without a barrier: nothing is staged for the test."""
        first_api, second_api = real_session_clients
        upload_id = "concurrent-same-upload-2"
        _stage(first_api, upload_id, build_upload(heart_rate_chunks=_hr((140.0, 141.0))))

        responses = _race([lambda: first_api.complete(upload_id), lambda: second_api.complete(upload_id)])

        assert [response.status_code for response in responses] == [200, 200]
        assert [response.json() for response in responses] == [
            {"state": "published", "generation_number": 1, "failure_reason": None},
            {"state": "published", "generation_number": 1, "failure_reason": None},
        ]
        assert _generation_count(contention, committed_user.id) == 1
        assert _outbox_count(contention, committed_user.id) == 1


class TestDifferentContentSameWorkout:
    """Two uploads of different content race for one workout's timeline."""

    def test_barrier_proves_the_workout_lock_orders_two_publications(
        self,
        real_session_clients: tuple[UploadApi, UploadApi],
        contention: Contention,
        committed_user: User,
    ) -> None:
        first_api, second_api = real_session_clients

        # Establish the workout first. Racing its creation is a different
        # question (identity resolution) and would blur what this test proves.
        seed = first_api.publish("concurrent-seed-000001", build_upload(heart_rate_chunks=_hr((100.0, 101.0))))
        assert seed.json()["state"] == "published"

        _stage(first_api, "concurrent-diff-aaa1", build_upload(heart_rate_chunks=_hr((150.0, 151.0, 152.0))))
        _stage(second_api, "concurrent-diff-bbb1", build_upload(heart_rate_chunks=_hr((160.0, 161.0, 162.0, 163.0))))

        barrier = FirstCallerBarrier()
        original = WorkoutDetailGenerationRepository.lock_event_record
        # The workout row lock is taken *inside* this call, so wrapping it parks
        # the winner holding it and forces the loser to wait for it.
        with patch.object(WorkoutDetailGenerationRepository, "lock_event_record", barrier.wrap(original)):
            responses = _race_with_barrier(
                barrier,
                contention,
                [
                    lambda: first_api.complete("concurrent-diff-aaa1"),
                    lambda: second_api.complete("concurrent-diff-bbb1"),
                ],
            )

        assert [response.status_code for response in responses] == [200, 200], (
            "a constraint violation must never surface to a caller"
        )
        bodies = [response.json() for response in responses]
        assert {body["state"] for body in bodies} == {"published"}
        assert sorted(body["generation_number"] for body in bodies) == [2, 3], (
            "each publication must get its own server-assigned generation number"
        )

        assert _generation_count(contention, committed_user.id) == 3
        # Exactly one published, and it is the highest number: the publication
        # that committed second is the one that survives.
        assert _published_numbers(contention, committed_user.id) == [3]

    def test_unsynchronized_race_leaves_one_published_generation(
        self,
        real_session_clients: tuple[UploadApi, UploadApi],
        contention: Contention,
        committed_user: User,
    ) -> None:
        first_api, second_api = real_session_clients
        first_api.publish("concurrent-seed-000002", build_upload(heart_rate_chunks=_hr((100.0, 101.0))))

        _stage(first_api, "concurrent-diff-aaa2", build_upload(heart_rate_chunks=_hr((170.0, 171.0, 172.0))))
        _stage(second_api, "concurrent-diff-bbb2", build_upload(heart_rate_chunks=_hr((180.0, 181.0, 182.0, 183.0))))

        responses = _race(
            [
                lambda: first_api.complete("concurrent-diff-aaa2"),
                lambda: second_api.complete("concurrent-diff-bbb2"),
            ]
        )

        assert [response.status_code for response in responses] == [200, 200]
        bodies = [response.json() for response in responses]
        assert {body["state"] for body in bodies} == {"published"}
        assert sorted(body["generation_number"] for body in bodies) == [2, 3]

        published = _published_numbers(contention, committed_user.id)
        assert published == [3], "the later publication wins; the earlier one is demoted, not deleted"
        assert _generation_count(contention, committed_user.id) == 3
        # One revision event per publication, including the seed.
        assert _outbox_count(contention, committed_user.id) == 3


class TestPublicationAgainstTombstone:
    def test_tombstone_waiting_for_publish_reports_the_generation_it_deletes(
        self,
        real_session_clients: tuple[UploadApi, UploadApi],
        contention: Contention,
        committed_user: User,
    ) -> None:
        publisher_api, tombstone_api = real_session_clients
        seeded = publisher_api.publish(
            "concurrent-delete-seed-1",
            build_upload(heart_rate_chunks=_hr((100.0, 101.0))),
        )
        assert seeded.json()["generation_number"] == 1
        event_record_id = contention.scalar(
            """
            SELECT er.id FROM event_record er
            JOIN data_source ds ON ds.id = er.data_source_id
            WHERE ds.user_id = :user_id AND er.category = 'workout'
            """,
            user_id=committed_user.id,
        )

        upload_id = "concurrent-delete-publish-1"
        _stage(
            publisher_api,
            upload_id,
            build_upload(heart_rate_chunks=_hr((150.0, 151.0, 152.0))),
        )
        tombstone = {
            "schema_version": 1,
            "identity": {
                "provider": "apple",
                "healthkit_workout_uuid": "00000000-0000-4000-8000-000000000001",
                "source_bundle_id": BUNDLE_ID,
                "healthkit_sync_identifier": None,
            },
            "deleted_at": (WORKOUT_END + timedelta(hours=1)).isoformat(),
        }

        barrier = FirstCallerBarrier()
        original = WorkoutDetailGenerationRepository.lock_event_record
        with (
            patch.object(
                WorkoutDetailGenerationRepository,
                "lock_event_record",
                barrier.wrap(original),
            ),
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            publish_future = pool.submit(publisher_api.complete, upload_id)
            assert barrier.entered.wait(BARRIER_TIMEOUT), "publisher never acquired the workout lock"
            tombstone_future = pool.submit(tombstone_api.tombstone, tombstone)
            try:
                blocked = contention.await_lock_wait()
                assert blocked, "tombstone did not wait behind the publisher's workout lock"
                assert not publish_future.done()
                assert not tombstone_future.done()
            finally:
                barrier.release.set()

            publish_response = publish_future.result(timeout=BARRIER_TIMEOUT)
            tombstone_response = tombstone_future.result(timeout=BARRIER_TIMEOUT)

        assert publish_response.status_code == 200
        assert publish_response.json() == {
            "state": "published",
            "generation_number": 2,
            "failure_reason": None,
        }
        assert tombstone_response.status_code == 200
        assert tombstone_response.json() == {"state": "deleted"}

        revisions = contention.rows(
            """
            SELECT event_type, payload
            FROM workout_detail_revision_outbox
            WHERE payload ->> 'event_record_id' = :event_record_id
            ORDER BY created_at, id
            """,
            event_record_id=str(event_record_id),
        )
        assert [(event_type, payload["generation_number"]) for event_type, payload in revisions] == [
            ("published", 1),
            ("published", 2),
            ("deleted", 2),
        ]
        assert _generation_count(contention, committed_user.id) == 0


# --- owner-scoped counters, read straight out of SQL ----------------------
#
# Deliberately not via the ORM: these assertions are about what is on disk after
# two transactions committed, and a session with its own identity map could
# answer from cache.

_OWNED = """
    JOIN event_record er ON er.id = g.event_record_id
    JOIN data_source ds ON ds.id = er.data_source_id
    WHERE ds.user_id = :user_id
"""


def _generation_count(contention: Contention, user_id: UUID) -> int:
    return int(contention.scalar(f"SELECT count(*) FROM workout_detail_generation g {_OWNED}", user_id=user_id))


def _published_numbers(contention: Contention, user_id: UUID) -> list[int]:
    rows = contention.rows(
        f"SELECT g.generation_number FROM workout_detail_generation g {_OWNED} AND g.is_published"
        " ORDER BY g.generation_number",
        user_id=user_id,
    )
    return [int(row[0]) for row in rows]


def _outbox_count(contention: Contention, user_id: UUID) -> int:
    return int(
        contention.scalar(
            """
            SELECT count(*) FROM workout_detail_revision_outbox o
            JOIN event_record er ON er.id = o.event_record_id
            JOIN data_source ds ON ds.id = er.data_source_id
            WHERE ds.user_id = :user_id
            """,
            user_id=user_id,
        )
    )


def _staged_chunk_count(contention: Contention, user_id: UUID) -> int:
    return int(
        contention.scalar(
            """
            SELECT count(*) FROM workout_detail_staged_chunk c
            JOIN workout_detail_upload u ON u.id = c.upload_pk
            JOIN data_source ds ON ds.id = u.data_source_id
            WHERE ds.user_id = :user_id
            """,
            user_id=user_id,
        )
    )
