from unittest.mock import MagicMock, patch

from app.schemas.enums import ProviderName
from scripts.init_provider_settings import init_provider_settings


@patch("scripts.init_provider_settings.has_required_cloud_credentials")
@patch("scripts.init_provider_settings.ProviderSettingsRepository")
@patch("scripts.init_provider_settings.SessionLocal")
def test_init_provider_settings_uses_credential_safe_enabled_defaults(
    session_local: MagicMock,
    repository_class: MagicMock,
    has_credentials: MagicMock,
) -> None:
    has_credentials.side_effect = lambda provider: provider not in {"google", "sensorbio"}
    repository = repository_class.return_value
    repository.get_all.return_value = {}

    init_provider_settings()

    providers = [provider.value for provider in ProviderName if provider.value not in {"unknown", "internal"}]
    default_enabled = repository.ensure_all_providers_exist.call_args.args[3]
    assert default_enabled == {provider: provider not in {"google", "sensorbio"} for provider in providers}
    session_local.return_value.__enter__.assert_called_once_with()
