"""Contract tests for the versioned workout-detail Svix envelope."""

from datetime import datetime, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from app.schemas.workout_detail_revision import WorkoutDetailRevisionEnvelope


def _common() -> dict[str, object]:
    return {
        "schema_version": 1,
        "event_id": uuid4(),
        "occurred_at": datetime(2026, 8, 29, 12, tzinfo=timezone.utc),
        "event_record_id": uuid4(),
        "generation_number": 3,
        "detail_schema_version": 1,
    }


def test_published_revision_serializes_the_exact_v1_shape() -> None:
    generation_id = uuid4()
    envelope = WorkoutDetailRevisionEnvelope.model_validate(
        {
            "type": "workout_detail.revision.v1",
            "data": {
                **_common(),
                "event_type": "published",
                "generation_id": generation_id,
                "root_content_hash": "a" * 64,
            },
        }
    )

    payload = envelope.model_dump(mode="json")
    assert payload["type"] == "workout_detail.revision.v1"
    assert payload["data"]["event_type"] == "published"
    assert payload["data"]["generation_id"] == str(generation_id)
    assert set(payload["data"]) == {
        "schema_version",
        "event_id",
        "event_type",
        "occurred_at",
        "event_record_id",
        "generation_id",
        "generation_number",
        "root_content_hash",
        "detail_schema_version",
    }


def test_deleted_revision_keeps_the_same_keys_with_nullable_revision_fields() -> None:
    envelope = WorkoutDetailRevisionEnvelope.model_validate(
        {
            "type": "workout_detail.revision.v1",
            "data": {
                **_common(),
                "event_type": "deleted",
                "generation_id": None,
                "root_content_hash": None,
            },
        }
    )

    data = envelope.model_dump(mode="json")["data"]
    assert data["event_type"] == "deleted"
    assert data["generation_id"] is None
    assert data["root_content_hash"] is None


@pytest.mark.parametrize(
    "change",
    [
        {"event_type": "revoked"},
        {"schema_version": 2},
        {"user_id": str(uuid4())},
    ],
)
def test_v1_rejects_unknown_variants_versions_and_extra_fields(change: dict[str, object]) -> None:
    data = {
        **_common(),
        "event_type": "published",
        "generation_id": uuid4(),
        "root_content_hash": "b" * 64,
        **change,
    }

    with pytest.raises(ValidationError):
        WorkoutDetailRevisionEnvelope.model_validate(
            {"type": "workout_detail.revision.v1", "data": data}
        )

