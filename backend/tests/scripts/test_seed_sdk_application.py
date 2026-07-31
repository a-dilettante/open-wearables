"""Tests for optional SDK application startup bootstrap configuration."""

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest
from pydantic import SecretStr

_SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "init" / "seed_sdk_application.py"


def _load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("seed_sdk_application", _SCRIPT_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


seed_sdk_application_module = _load_module()


def test_skips_without_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_if_database_is_opened() -> None:
        raise AssertionError("Database should not be opened when bootstrap is disabled")

    monkeypatch.setattr(seed_sdk_application_module, "SessionLocal", fail_if_database_is_opened)

    seed_sdk_application_module.seed_sdk_application(None, None, "Local Mobile App")


@pytest.mark.parametrize(
    ("app_id", "app_secret"),
    [
        ("app_stable_local_id", None),
        (None, SecretStr("secret_stable_local_value")),
    ],
)
def test_rejects_partial_credentials_without_opening_database(
    monkeypatch: pytest.MonkeyPatch,
    app_id: str | None,
    app_secret: SecretStr | None,
) -> None:
    def fail_if_database_is_opened() -> None:
        raise AssertionError("Database should not be opened for invalid bootstrap configuration")

    monkeypatch.setattr(seed_sdk_application_module, "SessionLocal", fail_if_database_is_opened)

    with pytest.raises(RuntimeError, match="must be configured together"):
        seed_sdk_application_module.seed_sdk_application(app_id, app_secret, "Local Mobile App")
