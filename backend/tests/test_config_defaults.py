"""Safety-critical shipped configuration defaults."""

import pytest

from app.config import Settings


def test_oauth_historical_sync_is_opt_in_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HISTORICAL_SYNC_ON_CONNECT", raising=False)
    configured = Settings(secret_key="test-only", _env_file=None)  # type: ignore[call-arg]
    assert configured.historical_sync_on_connect is False
