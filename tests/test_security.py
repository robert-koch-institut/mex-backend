from typing import Annotated
from unittest.mock import MagicMock, patch

import ldap
import pytest
from fastapi import Depends, FastAPI, HTTPException
from fastapi.security import HTTPBasicCredentials
from starlette.testclient import TestClient

from mex.backend.security import (
    HTTP_BASIC_AUTH,
    X_API_KEY,
    has_admin_access,
    has_read_access,
    has_write_access,
    is_ldap_authenticated,
)

ldap_credentials = HTTPBasicCredentials(
    username="ldap_user",
    password="ldap_user_password",  # noqa: S106
)


app = FastAPI()


@app.get("/test_x_api_key_dependency")
def route_for_testing_x_api_key_dependency(
    auth: Annotated[str, Depends(X_API_KEY)], expected_x_api_key: str
) -> dict[str, str]:
    assert auth == expected_x_api_key
    return {"status": "ok"}


@app.get("/test_http_basic_auth_dependency")
def route_for_testing_http_basic_auth_dependency(
    credentials: Annotated[HTTPBasicCredentials, Depends(HTTP_BASIC_AUTH)],
    expected_username: str,
    expected_password: str,
) -> dict[str, str]:
    assert credentials.username == expected_username
    assert credentials.password == expected_password
    return {"status": "ok"}


client = TestClient(
    app,
)


def test_missing_x_api_key_header_returns_401() -> None:
    response = client.get("/test_x_api_key_dependency")  # No X-API-Key header
    assert response.status_code == 401, response.text


def test_present_x_api_key_header_returns_200() -> None:
    """Only tests if header is correctly set, not if the credentials are valid."""
    key = "foo"
    response = client.get(
        "/test_x_api_key_dependency",
        params={"expected_x_api_key": key},
        headers={"X-API-Key": key},
    )
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_missing_http_basic_auth_returns_401() -> None:
    response = client.get("/test_http_basic_auth_dependency")  # No Basic auth header
    assert response.status_code == 401, response.text


def test_present_http_basic_auth_returns_200() -> None:
    """Only tests if header is correctly set, not if the credentials are valid."""
    response = client.get(
        "/test_http_basic_auth_dependency",
        params={
            "expected_username": ldap_credentials.username,
            "expected_password": ldap_credentials.password,
        },
        auth=(ldap_credentials.username, ldap_credentials.password),
    )
    assert response.status_code == 200, response.text
    assert response.json() == {"status": "ok"}


def test_has_admin_access_with_api_key() -> None:
    has_admin_access("admin_key")

    for key in ("write_key", "read_key", "moop"):
        with pytest.raises(HTTPException) as error:
            has_admin_access(key)
        assert "Unauthorized API Key" in error.value.detail


def test_has_write_access_with_api_key() -> None:
    has_write_access("admin_key")
    has_write_access("write_key")

    with pytest.raises(HTTPException) as error:
        has_write_access("read_key")
    assert "Unauthorized API Key" in error.value.detail

    with pytest.raises(HTTPException) as error:
        has_write_access("moop")
    assert "Unauthorized API Key" in error.value.detail


def test_has_read_access_with_api_key() -> None:
    has_read_access("admin_key")
    has_read_access("write_key")
    has_read_access("read_key")

    with pytest.raises(HTTPException) as error:
        has_read_access("moop")
    assert "Unauthorized API Key" in error.value.detail


def test_is_ldap_authenticated_success() -> None:
    with patch("mex.backend.security.BackendSettings.get") as mock_settings:
        mock_settings.return_value.backend_ldap_url.get_secret_value.return_value = (
            "ldaps://ldap.example.com:636"
        )
        with patch("mex.backend.security.ldap.initialize") as mock_initialize:
            mock_initialize.return_value = MagicMock()
            assert ldap_credentials.username == is_ldap_authenticated(
                credentials=ldap_credentials
            )


def test_is_ldap_authenticated_bind_error() -> None:
    user_wrong_pw = HTTPBasicCredentials(
        username="ldap_user",
        password="wrong_password",  # noqa: S106
    )
    with patch("mex.backend.security.BackendSettings.get") as mock_settings:
        mock_settings.return_value.backend_ldap_url.get_secret_value.return_value = (
            "ldaps://ldap.example.com:636"
        )
        with patch("mex.backend.security.ldap.initialize") as mock_initialize:
            mock_connection = MagicMock()
            mock_connection.simple_bind_s.side_effect = ldap.INVALID_CREDENTIALS("fail")
            mock_initialize.return_value = mock_connection
            with pytest.raises(HTTPException) as error:
                is_ldap_authenticated(credentials=user_wrong_pw)
            assert error.value.status_code == 401
            assert "LDAP bind failed." in error.value.detail


def test_is_ldap_authenticated_rejects_empty_password() -> None:
    # binding with a user name but no password is an "unauthenticated bind", which
    # servers may answer with success without checking anything (RFC 4513, 5.1.2)
    with patch("mex.backend.security.ldap.initialize") as mock_initialize:
        with pytest.raises(HTTPException) as error:
            is_ldap_authenticated(
                credentials=HTTPBasicCredentials(username="ldap_user", password="")
            )
        assert error.value.status_code == 401
        assert "LDAP bind failed." in error.value.detail
        mock_initialize.assert_not_called()


def test_is_ldap_authenticated_server_not_available() -> None:
    with patch("mex.backend.security.BackendSettings.get") as mock_settings:
        mock_settings.return_value.backend_ldap_url.get_secret_value.return_value = (
            "ldaps://ldap.example.com:636"
        )
        with patch("mex.backend.security.ldap.initialize") as mock_initialize:
            mock_connection = MagicMock()
            mock_connection.simple_bind_s.side_effect = ldap.SERVER_DOWN("server down")
            mock_initialize.return_value = mock_connection
            with pytest.raises(HTTPException) as error:
                is_ldap_authenticated(credentials=ldap_credentials)
            assert error.value.status_code == 503
            assert "LDAP server not available." in error.value.detail
