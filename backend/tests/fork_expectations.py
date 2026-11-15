"""Upstream tests whose scenario the Circle fork makes impossible.

Each entry is an upstream test that builds a database state a fork invariant forbids. It is
marked as a strict expected failure (with the exact error), not skipped: if the fork invariant
is ever dropped the test starts passing and the run fails, so this list cannot go stale silently.
Keep it short; a fork change that breaks an upstream behaviour belongs in the fork code, not here.
"""

from dataclasses import dataclass

import pytest
from sqlalchemy.exc import IntegrityError


@dataclass(frozen=True)
class ForkExpectation:
    node_id: str
    reason: str
    raises: type[BaseException]


FORK_EXPECTED_FAILURES: tuple[ForkExpectation, ...] = (
    ForkExpectation(
        node_id=(
            "tests/scripts/test_fix_polar_workout_utc_offset.py::TestAlreadySyncedCopy"
            "::test_drops_the_stale_row_instead_of_colliding"
        ),
        reason=(
            "Fork index uq_event_record_source_external_id (data_source_id, external_id WHERE external_id IS NOT "
            "NULL) forbids two records of one source sharing an external_id, so the 'already synced copy' state "
            "this test builds cannot exist on a fork database; the fork upserts by external_id instead."
        ),
        raises=IntegrityError,
    ),
    ForkExpectation(
        node_id="tests/providers/strava/test_strava_workout_samples.py::TestBuildWorkoutSamples::test_distance_not_in_samples",
        reason=(
            "Fork maps Strava's cumulative 'distance' stream to SeriesType.distance_cumulative (id 9002) in "
            "strava/coverage.py::STREAM_KEY_SERIES_TYPE, so _build_workout_samples returns distance_cumulative "
            "samples next to heart_rate and the test's 'only heart_rate' assertion fails."
        ),
        raises=AssertionError,
    ),
    ForkExpectation(
        node_id="tests/providers/strava/test_strava_workout_samples.py::TestIngestionWiring::test_flag_on_calls_bulk_create_samples",
        reason=(
            "Fork makes StravaWorkouts._ingest_workout_streams return 0 before the ingest_workout_samples check "
            "(Strava samples are never stored), so bulk_create_samples is never called even with the flag on."
        ),
        raises=AssertionError,
    ),
    ForkExpectation(
        node_id="tests/services/test_summaries_service.py::TestGetActivitySummaries::test_includes_days_with_only_a_workout",
        reason=(
            "The test's only workout is a Strava one. Fork Strava retention masking "
            "(repositories/strava_served_reads.py, hooked into EventRecordRepository.get_daily_workout_aggregates) "
            "keeps Strava workouts out of activity summaries, so the day it expects is absent. The fork's own "
            "tests/repositories/test_strava_served_reads.py runs the same scenario with a Polar workout beside it."
        ),
        raises=AssertionError,
    ),
)


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    by_node = {expectation.node_id: expectation for expectation in FORK_EXPECTED_FAILURES}
    for item in items:
        expectation = by_node.get(item.nodeid)
        if expectation is not None:
            item.add_marker(pytest.mark.xfail(reason=expectation.reason, raises=expectation.raises, strict=True))
