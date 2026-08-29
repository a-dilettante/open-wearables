import pytest

from tests.conftest import _assert_safe_test_database_url


@pytest.mark.parametrize(
    "database_url",
    [
        "postgresql+psycopg://user:pass@localhost/open_wearables_test",
        "postgresql+psycopg://user:pass@localhost/test",
    ],
)
def test_destructive_fixture_accepts_test_designated_database(database_url: str) -> None:
    _assert_safe_test_database_url(database_url)


@pytest.mark.parametrize(
    "database_url",
    [
        "postgresql+psycopg://user:pass@localhost/open-wearables",
        "postgresql+psycopg://user:pass@localhost/postgres",
        "postgresql+psycopg://user:pass@localhost/contest",
        "postgresql+psycopg://user:pass@localhost/",
    ],
)
def test_destructive_fixture_rejects_non_test_database(database_url: str) -> None:
    with pytest.raises(pytest.UsageError, match="Refusing to run destructive database fixtures"):
        _assert_safe_test_database_url(database_url)
