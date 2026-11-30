import logging
from typing import TYPE_CHECKING

import pytest
from pytest import LogCaptureFixture, MonkeyPatch
from starlette import status

if TYPE_CHECKING:
    from fastapi.testclient import TestClient

    from mex.backend.settings import BackendSettings


@pytest.mark.integration
def test_flush_graph_database_unauthorized(testing_app_client: TestClient) -> None:
    response = testing_app_client.delete("/v0/_system/graph")
    assert response.status_code == status.HTTP_401_UNAUTHORIZED, response.text
    assert response.json() == {"detail": "Not authenticated"}


@pytest.mark.integration
def test_flush_graph_database_forbidden(
    testing_app_client_with_api_key_read_permission: TestClient,
) -> None:
    response = testing_app_client_with_api_key_read_permission.delete(
        "/v0/_system/graph"
    )
    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text
    assert response.json() == {"detail": "Unauthorized API Key."}


def test_flush_graph_database_refused(
    testing_app_client_with_api_key_write_permission: TestClient,
) -> None:
    response = testing_app_client_with_api_key_write_permission.delete(
        "/v0/_system/graph"
    )
    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text
    assert response.json() == {"detail": "refusing to flush the database"}
    assert "Deprecation" not in response.headers


@pytest.mark.integration
def test_flush_graph_database_with_write_key_is_deprecated(
    testing_app_client_with_api_key_write_permission: TestClient,
    settings: BackendSettings,
    monkeypatch: MonkeyPatch,
    caplog: LogCaptureFixture,
) -> None:
    monkeypatch.setattr(settings, "debug", True)
    with caplog.at_level(logging.WARNING, logger="mex"):
        response = testing_app_client_with_api_key_write_permission.delete(
            "/v0/_system/graph"
        )
    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok"}
    assert "DEPRECATED: flushing the graph with a write key" in caplog.text
    assert response.headers["Deprecation"] == "@1795996800"
    assert response.headers["Link"] == (
        "<https://github.com/robert-koch-institut/mex-backend/blob/main/CHANGELOG.md>"
        '; rel="deprecation"; type="text/html"'
    )


@pytest.mark.integration
def test_flush_graph_database_with_admin_key(
    testing_app_client_with_api_key_admin_permission: TestClient,
    settings: BackendSettings,
    monkeypatch: MonkeyPatch,
    caplog: LogCaptureFixture,
) -> None:
    monkeypatch.setattr(settings, "debug", False)
    with caplog.at_level(logging.WARNING, logger="mex"):
        response = testing_app_client_with_api_key_admin_permission.delete(
            "/v0/_system/graph"
        )
    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok"}
    assert "DEPRECATED" not in caplog.text
    assert "Deprecation" not in response.headers
