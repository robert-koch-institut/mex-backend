"""End-to-end tests for the slapd -> dex -> backend authentication path.

Tokens are obtained from the dex container via the password grant, which makes dex
bind against slapd with the user's credentials and read their groups from it.
The tokens are then sent to the real (not the testing) app, so JWKS discovery,
signature and claim verification and the group mapping all run unmocked.
"""

import json
from collections import deque
from typing import TYPE_CHECKING, cast

import httpx
import jwt
import pytest
from starlette import status

from mex.backend.auxiliary.helpers import cached_primary_source
from mex.backend.graph.connector import GraphConnector
from mex.backend.settings import BackendSettings
from mex.common.models import MEX_PRIMARY_SOURCE_STABLE_TARGET_ID, ExtractedPerson
from tests.conftest import (
    MAX_M_OBJECT_GUID,
    bearer,
    dex_access_token,
    fetch_dex_tokens,
)

if TYPE_CHECKING:
    from fastapi.testclient import TestClient


def assign_identity(client: TestClient, token: str) -> httpx.Response:
    """Call a write-protected endpoint."""
    return cast(
        "httpx.Response",
        client.post(
            "/v0/identity",
            json={
                "hadPrimarySource": MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
                "identifierInPrimarySource": "oidc-integration-test",
            },
            headers=bearer(token),
        ),
    )


def read_items(client: TestClient, token: str) -> httpx.Response:
    """Call a read-protected endpoint."""
    return cast("httpx.Response", client.get("/v0/merged-item", headers=bearer(token)))


@pytest.mark.integration
def test_dex_login_page_is_branded() -> None:
    settings = BackendSettings.get()
    issuer_url = str(settings.oidc_issuer_url).rstrip("/")

    response = httpx.get(
        f"{issuer_url}/auth",
        params={
            "client_id": settings.oidc_client_id,
            "redirect_uri": "http://localhost:8080/docs/oauth2-redirect",
            "response_type": "code",
            "scope": "openid",
            "state": "branding-test",
        },
        follow_redirects=True,
        timeout=10,
    )

    assert response.status_code == status.HTTP_200_OK, response.text
    page = response.text
    assert "<title>MEx | Login</title>" in page
    assert "theme/logo.svg" in page
    assert '<span data-lang="de">Bei MEx anmelden</span>' in page
    assert '<span data-lang="en">Log in to MEx</span>' in page
    assert 'name="login"' in page
    assert 'name="password"' in page
    logo = httpx.get(f"{issuer_url}/theme/logo.svg", timeout=10)
    assert logo.status_code == status.HTTP_200_OK
    assert logo.headers["content-type"].startswith("image/svg+xml")


@pytest.mark.integration
def test_dex_rejects_wrong_ldap_password() -> None:
    response = fetch_dex_tokens("MaxM", "wrong_password")
    assert response.status_code == status.HTTP_401_UNAUTHORIZED, response.text


@pytest.mark.integration
def test_dex_token_carries_ldap_identity_and_groups() -> None:
    claims = jwt.decode(dex_access_token("MaxM"), options={"verify_signature": False})
    assert claims["preferred_username"] == "MaxM"
    assert claims["groups"] == ["Abteilung_21"]
    assert claims["aud"] == BackendSettings.get().oidc_client_id


@pytest.mark.integration
def test_write_group_member_can_read_and_write(client: TestClient) -> None:
    token = dex_access_token("MaxM")

    assert read_items(client, token).status_code == status.HTTP_200_OK
    response = assign_identity(client, token)
    assert response.status_code == status.HTTP_200_OK, response.text


@pytest.mark.integration
def test_read_group_member_can_read_but_not_write(client: TestClient) -> None:
    token = dex_access_token("MoritzE")

    assert read_items(client, token).status_code == status.HTTP_200_OK
    response = assign_identity(client, token)
    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text
    assert response.json() == {"detail": "No write-level group membership."}


@pytest.mark.integration
def test_dex_id_token_is_accepted(client: TestClient) -> None:
    response = fetch_dex_tokens("MoritzE", "MoritzE_password")
    id_token = response.json()["id_token"]

    assert read_items(client, id_token).status_code == status.HTTP_200_OK


@pytest.mark.integration
def test_tampered_dex_token_is_rejected(client: TestClient) -> None:
    header, payload, signature = dex_access_token("MoritzE").split(".")
    claims = json.loads(jwt.utils.base64url_decode(payload))
    claims["groups"] = ["Abteilung_21"]  # escalate to the write group
    forged_payload = jwt.utils.base64url_encode(json.dumps(claims).encode()).decode()
    forged = f"{header}.{forged_payload}.{signature}"

    response = assign_identity(client, forged)

    assert response.status_code == status.HTTP_401_UNAUTHORIZED, response.text
    assert response.json() == {"detail": "Invalid token."}


@pytest.mark.integration
@pytest.mark.usefixtures("slapd_tls_unverified")
def test_get_current_person_via_dex(client: TestClient) -> None:
    person = ExtractedPerson(
        hadPrimarySource=cached_primary_source("ldap").stableTargetId,
        identifierInPrimarySource=MAX_M_OBJECT_GUID,
        fullName=["Mueller, Max"],
    )
    deque(GraphConnector.get().ingest_items([person]))

    response = client.get(
        "/v0/merged-person/self", headers=bearer(dex_access_token("MaxM"))
    )

    assert response.status_code == status.HTTP_200_OK, response.text
    data = response.json()
    assert data["identifier"] == str(person.stableTargetId)
    assert data["fullName"] == ["Mueller, Max"]


@pytest.mark.integration
@pytest.mark.usefixtures("slapd_tls_unverified")
def test_get_current_person_via_dex_without_mex_identity(client: TestClient) -> None:
    response = client.get(
        "/v0/merged-person/self", headers=bearer(dex_access_token("MoritzE"))
    )

    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text
    assert response.json() == {"detail": "User is not authorized for MEx."}
