from typing import TYPE_CHECKING
from unittest.mock import MagicMock, patch

import pytest
from starlette import status

from mex.backend.main import app
from mex.backend.security import has_oidc_access
from mex.common.exceptions import EmptySearchResultError
from mex.common.models import MergedPerson
from mex.common.types import MergedPersonIdentifier

if TYPE_CHECKING:
    from collections.abc import Iterator

    from fastapi.testclient import TestClient


@pytest.fixture
def authenticated_client(client: TestClient) -> Iterator[TestClient]:
    """Return a client whose OIDC dependency resolves to the user `Writer`.

    Token verification itself is covered in `tests/test_security.py` and against
    a real dex in `tests/test_oidc_integration.py`.
    """
    app.dependency_overrides[has_oidc_access] = lambda: "Writer"
    yield client
    app.dependency_overrides.pop(has_oidc_access)


@pytest.fixture
def mocked_lookups() -> Iterator[dict[str, MagicMock]]:
    with (
        patch("mex.backend.person.main.LDAPConnector.get") as ldap_connector_get,
        patch("mex.backend.person.main.cached_primary_source") as primary_source,
        patch("mex.backend.person.main.get_provider") as get_provider,
        patch("mex.backend.person.main.get_merged_item") as get_merged_item,
    ):
        ldap_connector = ldap_connector_get.return_value
        ldap_connector.get_person.return_value = MagicMock(objectGUID="guid-1")
        primary_source.return_value = MagicMock(stableTargetId="ldapPrimarySource")
        provider = get_provider.return_value
        provider.fetch.return_value = [MagicMock(stableTargetId="bFQoRhcVH5DHUI")]
        get_merged_item.return_value = MergedPerson(
            email=["person_1@example.com"],
            fullName=["Bernd, Brot"],
            identifier=MergedPersonIdentifier("bFQoRhcVH5DHUI"),
            entityType="MergedPerson",
        )
        yield {
            "ldap_connector": ldap_connector,
            "provider": provider,
            "get_merged_item": get_merged_item,
        }


def test_get_current_person(
    authenticated_client: TestClient, mocked_lookups: dict[str, MagicMock]
) -> None:
    response = authenticated_client.get("/v0/merged-person/self")

    assert response.status_code == status.HTTP_200_OK, response.text
    result = response.json()
    assert result["identifier"] == "bFQoRhcVH5DHUI"
    assert result["email"] == ["person_1@example.com"]
    assert result["fullName"] == ["Bernd, Brot"]
    mocked_lookups["ldap_connector"].get_person.assert_called_once_with(
        sam_account_name="Writer"
    )
    mocked_lookups["provider"].fetch.assert_called_once_with(
        identifier_in_primary_source="guid-1",
        had_primary_source="ldapPrimarySource",
    )
    mocked_lookups["get_merged_item"].assert_called_once_with("bFQoRhcVH5DHUI")


def test_get_current_person_not_in_ldap(
    authenticated_client: TestClient, mocked_lookups: dict[str, MagicMock]
) -> None:
    mocked_lookups["ldap_connector"].get_person.side_effect = EmptySearchResultError(
        "no such person"
    )

    response = authenticated_client.get("/v0/merged-person/self")

    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text
    assert response.json() == {"detail": "User is not authorized for MEx."}


def test_get_current_person_without_identity(
    authenticated_client: TestClient, mocked_lookups: dict[str, MagicMock]
) -> None:
    mocked_lookups["provider"].fetch.return_value = []

    response = authenticated_client.get("/v0/merged-person/self")

    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text
    assert response.json() == {"detail": "User is not authorized for MEx."}
    mocked_lookups["get_merged_item"].assert_not_called()


def test_get_current_person_unauthenticated(client: TestClient) -> None:
    response = client.get("/v0/merged-person/self")

    assert response.status_code == status.HTTP_401_UNAUTHORIZED, response.text
    assert response.headers["WWW-Authenticate"] == "Bearer"
