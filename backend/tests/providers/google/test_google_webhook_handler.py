from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from app.services.providers.google.health_api.webhook_handler import GoogleWebhookHandler


def test_notification_fans_out_to_every_linked_connection() -> None:
    first_user_id = uuid4()
    second_user_id = uuid4()
    connections = [
        SimpleNamespace(user_id=first_user_id),
        SimpleNamespace(user_id=second_user_id),
    ]
    data_247 = MagicMock()
    handler = GoogleWebhookHandler(data_247, MagicMock())
    handler.connection_repo = MagicMock()
    handler.connection_repo.get_all_by_provider_user_id.return_value = connections
    handler._fetch_and_save = MagicMock(side_effect=[2, 3])
    db = MagicMock()
    payload = {
        "data": {
            "healthUserId": "shared-google-user",
            "operation": "UPSERT",
            "dataType": "steps",
            "intervals": [
                {
                    "physicalTimeInterval": {
                        "startTime": "2026-08-11T00:00:00Z",
                        "endTime": "2026-08-12T00:00:00Z",
                    }
                }
            ],
        }
    }

    result = handler._process_one(db, payload, "trace-1")

    handler.connection_repo.get_all_by_provider_user_id.assert_called_once_with(db, "google", "shared-google-user")
    assert [call.args[1] for call in handler._fetch_and_save.call_args_list] == [first_user_id, second_user_id]
    assert handler.connection_repo.update_last_synced_at.call_count == 2
    assert result == {
        "status": "processed",
        "data_type": "steps",
        "records_saved": 5,
        "user_id": str(first_user_id),
        "users": [
            {"user_id": str(first_user_id), "status": "processed", "records_saved": 2},
            {"user_id": str(second_user_id), "status": "processed", "records_saved": 3},
        ],
    }


def test_linked_user_failure_does_not_block_remaining_users() -> None:
    failed_user_id = uuid4()
    successful_user_id = uuid4()
    handler = GoogleWebhookHandler(MagicMock(), MagicMock())
    handler.connection_repo = MagicMock()
    handler.connection_repo.get_all_by_provider_user_id.return_value = [
        SimpleNamespace(user_id=failed_user_id),
        SimpleNamespace(user_id=successful_user_id),
    ]
    handler._fetch_and_save = MagicMock(side_effect=[RuntimeError("upstream unavailable"), 4])
    payload = {
        "data": {
            "healthUserId": "shared-google-user",
            "operation": "UPSERT",
            "dataType": "steps",
            "intervals": [
                {
                    "physicalTimeInterval": {
                        "startTime": "2026-08-11T00:00:00Z",
                        "endTime": "2026-08-12T00:00:00Z",
                    }
                }
            ],
        }
    }

    result = handler._process_one(MagicMock(), payload, "trace-2")

    assert handler._fetch_and_save.call_count == 2
    assert result["status"] == "partial"
    assert result["records_saved"] == 4
    assert result["user_id"] == str(failed_user_id)
    assert [user["status"] for user in result["users"]] == ["error", "processed"]


def test_partial_fan_out_raises_after_all_users_are_attempted() -> None:
    handler = GoogleWebhookHandler(MagicMock(), MagicMock())
    handler._process_one = MagicMock(return_value={"status": "partial", "records_saved": 4})

    with pytest.raises(RuntimeError, match="fan-out was incomplete"):
        handler.process_payload(MagicMock(), {"data": {}}, "trace-3")

    handler._process_one.assert_called_once()
