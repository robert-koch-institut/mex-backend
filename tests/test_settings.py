import warnings
from typing import TYPE_CHECKING

import pytest
from pytest import MonkeyPatch

from mex.backend.settings import BackendSettings
from mex.backend.types import CacheConnectorType
from mex.common.types import IdentityProvider

if TYPE_CHECKING:
    from pathlib import Path


def test_settings_require_graph_identity_provider(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setenv("MEX_IDENTITY_PROVIDER", IdentityProvider.MEMORY.value)
    with pytest.raises(ValueError, match=r"Identity provider must be set to graph\."):
        BackendSettings()


def test_settings_require_shared_cache_when_parallelized(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("MEX_BACKEND_API_PARALLELIZATION", "2")
    monkeypatch.setenv("MEX_BACKEND_CACHE_CONNECTOR", CacheConnectorType.MEMORY.value)
    with pytest.raises(ValueError, match=r"cache connector must be set to valkey\."):
        BackendSettings()


def test_settings_refuse_graph_flush_when_parallelized(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("MEX_BACKEND_API_PARALLELIZATION", "2")
    monkeypatch.setenv("MEX_BACKEND_CACHE_CONNECTOR", CacheConnectorType.VALKEY.value)
    monkeypatch.setenv("MEX_BACKEND_ENABLE_GRAPH_FLUSH", "true")
    with pytest.raises(
        NotImplementedError,
        match=r"Flushing the graph is not implemented for parallelization > 1\.",
    ):
        BackendSettings()


@pytest.fixture
def without_ldap_env(monkeypatch: MonkeyPatch) -> None:
    for name in (
        "MEX_LDAP_URL",
        "MEX_LDAP_SEARCH_BASE",
        "MEX_BACKEND_LDAP_URL",
        "MEX_BACKEND_LDAP_SEARCH_BASE",
    ):
        monkeypatch.delenv(name, raising=False)


@pytest.mark.usefixtures("without_ldap_env")
def test_settings_ldap_from_new_env_vars(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setenv("MEX_BACKEND_LDAP_URL", "ldap://user:pw@new:636")
    monkeypatch.setenv("MEX_BACKEND_LDAP_SEARCH_BASE", "dc=new")

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        settings = BackendSettings()

    assert settings.backend_ldap_url.get_secret_value() == "ldap://user:pw@new:636"
    assert settings.backend_ldap_search_base == "dc=new"


@pytest.mark.usefixtures("without_ldap_env")
def test_settings_ldap_defaults() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        settings = BackendSettings()

    assert settings.backend_ldap_url.get_secret_value() == "ldap://user:pw@ldap:636"
    assert settings.backend_ldap_search_base == "dc=ldapmock,dc=local"


@pytest.mark.usefixtures("without_ldap_env")
def test_settings_ldap_falls_back_to_deprecated_env_vars(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("MEX_LDAP_URL", "ldap://user:pw@old:636")
    monkeypatch.setenv("MEX_LDAP_SEARCH_BASE", "dc=old")

    with pytest.warns(FutureWarning) as record:
        settings = BackendSettings()

    assert settings.backend_ldap_url.get_secret_value() == "ldap://user:pw@old:636"
    assert settings.backend_ldap_search_base == "dc=old"
    assert sorted(str(w.message) for w in record) == [
        (
            "MEX_LDAP_SEARCH_BASE is deprecated for mex-backend, "
            "use MEX_BACKEND_LDAP_SEARCH_BASE instead"
        ),
        "MEX_LDAP_URL is deprecated for mex-backend, use MEX_BACKEND_LDAP_URL instead",
    ]


@pytest.mark.usefixtures("without_ldap_env")
def test_settings_ldap_falls_back_to_deprecated_dotenv_entries(
    monkeypatch: MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / ".env").write_text(
        "MEX_LDAP_URL=ldap://user:pw@old-dotenv:636\n"
        "MEX_LDAP_SEARCH_BASE=dc=old-dotenv\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)

    with pytest.warns(FutureWarning) as record:
        settings = BackendSettings()

    assert sorted(str(w.message).split()[0] for w in record) == [
        "MEX_LDAP_SEARCH_BASE",
        "MEX_LDAP_URL",
    ]

    assert (
        settings.backend_ldap_url.get_secret_value() == "ldap://user:pw@old-dotenv:636"
    )
    assert settings.backend_ldap_search_base == "dc=old-dotenv"


@pytest.mark.usefixtures("without_ldap_env")
def test_settings_ldap_prefers_new_over_deprecated_env_vars(
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setenv("MEX_LDAP_URL", "ldap://user:pw@old:636")
    monkeypatch.setenv("MEX_BACKEND_LDAP_URL", "ldap://user:pw@new:636")

    with pytest.warns(
        FutureWarning,
        match=r"MEX_LDAP_URL is deprecated for mex-backend and ignored, "
        r"because MEX_BACKEND_LDAP_URL is set",
    ):
        settings = BackendSettings()

    assert settings.backend_ldap_url.get_secret_value() == "ldap://user:pw@new:636"
