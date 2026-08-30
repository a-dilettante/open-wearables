"""Safety-critical shipped configuration defaults."""

import pytest

from app.config import Settings


def test_oauth_historical_sync_is_opt_in_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HISTORICAL_SYNC_ON_CONNECT", raising=False)
    configured = Settings(secret_key="test-only", _env_file=None)  # type: ignore[call-arg]
    assert configured.historical_sync_on_connect is False


def test_wellness_invalidation_destination_is_stripped() -> None:
    configured = Settings(
        secret_key="test-only",
        wellness_source_invalidation_svix_application_id="  app_circle-prod.1  ",
        _env_file=None,
    )  # type: ignore[call-arg]

    assert configured.wellness_source_invalidation_svix_application_id == "app_circle-prod.1"


@pytest.mark.parametrize("value", ["", "   ", "app circle", "app/circle", "app_💚"])
def test_wellness_invalidation_destination_rejects_unsafe_values(value: str) -> None:
    with pytest.raises(ValueError, match="Wellness invalidation Svix application ID"):
        Settings(
            secret_key="test-only",
            wellness_source_invalidation_svix_application_id=value,
            _env_file=None,
        )  # type: ignore[call-arg]
