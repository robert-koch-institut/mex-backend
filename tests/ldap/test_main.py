from typing import TYPE_CHECKING
from unittest.mock import MagicMock, patch

import ldap
import pytest
from fastapi import HTTPException
from fastapi.security import HTTPBasicCredentials

from mex.backend.security import is_ldap_authenticated
from mex.common.models import MergedPerson
from mex.common.types import MergedPersonIdentifier

if TYPE_CHECKING:
    from fastapi.testclient import TestClient


def test_get_merged_person_from_login(
    client_that_is_ldap_authenticated: TestClient,
) -> None:
    with (
        patch("mex.backend.security.ldap.initialize"),
        patch("mex.backend.ldap.main.LDAPConnector.get") as mock_ldap_connector_get,
        patch("mex.backend.ldap.main.get_provider") as mock_get_provider,
        patch("mex.backend.ldap.main.get_merged_item") as mock_get_merged_item,
        patch(
            "mex.backend.ldap.main.cached_primary_source"
        ) as mock_cached_primary_source,
    ):
        mock_ldap_connector = MagicMock()
        mock_ldap_connector.get_person.return_value = MagicMock(
            objectGUID="bFQoRhcVH5DHUI"
        )
        mock_ldap_connector_get.return_value = mock_ldap_connector
        mock_cached_primary_source.return_value = MagicMock(
            stableTargetId="mocked-primary-source-id"
        )
        mock_provider = MagicMock()
        mock_provider.fetch.side_effect = [
            [MagicMock(stableTargetId="bFQoRhcVH5DHUI")],
        ]
        mock_get_provider.return_value = mock_provider

        mock_person = MergedPerson(
            email=["person_1@example.com"],
            fullName=["Bernd, Brot"],
            identifier=MergedPersonIdentifier("bFQoRhcVH5DHUI"),
            entityType="MergedPerson",
        )
        mock_get_merged_item.return_value = mock_person

        response = client_that_is_ldap_authenticated.post(
            "/v0/merged-person-from-login",
        )
        assert response.status_code == 200
        result = response.json()
        assert result is not None
        assert result["identifier"] == "bFQoRhcVH5DHUI"
        assert result["email"] == ["person_1@example.com"]
        assert result["fullName"] == ["Bernd, Brot"]


@pytest.mark.usefixtures("ldap_server")
@pytest.mark.integration
@pytest.mark.ldap
def test_login_uses_tls_settings_integration() -> None:
    # logins bind as `user@rki.local`, which only Active Directory supports. The mock
    # server rejects that name, which proves that the TLS connection was established.
    with pytest.raises(HTTPException) as error:
        is_ldap_authenticated(
            HTTPBasicCredentials(username="MaxM", password="MaxM_password")  # noqa: S106
        )
    assert isinstance(error.value.__cause__, ldap.INVALID_DN_SYNTAX)
