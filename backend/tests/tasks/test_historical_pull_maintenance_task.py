from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch
from uuid import uuid4

from sqlalchemy.orm import Session

from app.integrations.celery.tasks.historical_pull_maintenance_task import (
    expire_stale_historical_pull_requests,
)
from app.schemas.enums import ProviderName
from app.services.providers.historical_pull_orchestration import create_or_join_historical_pull
from tests.factories import UserConnectionFactory, UserFactory


@patch("app.integrations.celery.tasks.historical_pull_maintenance_task._enqueue")
@patch("app.integrations.celery.tasks.historical_pull_maintenance_task.SessionLocal")
def test_maintenance_republishes_a_stale_pending_row_while_session_is_open(
    mock_session_local: MagicMock,
    mock_enqueue: MagicMock,
    db: Session,
) -> None:
    user = UserFactory()
    UserConnectionFactory(user=user, provider="strava")
    with patch("app.services.providers.historical_pull_orchestration.celery_app"):
        dispatch = create_or_join_historical_pull(
            db,
            user_id=user.id,
            provider=ProviderName.STRAVA,
            circle_request_id=uuid4(),
            days=7,
        )
    stored = dispatch.request
    stored.updated_at = datetime.now(timezone.utc) - timedelta(minutes=2)
    db.commit()
    mock_session_local.return_value.__enter__.return_value = db
    mock_session_local.return_value.__exit__.return_value = None

    outcome = expire_stale_historical_pull_requests(limit=10)

    assert outcome == {"expired": 0, "republished": 1}
    mock_enqueue.assert_called_once()
    assert mock_enqueue.call_args.args[0].id == dispatch.request.id
