from typing import TYPE_CHECKING, cast

import pytest
from fastapi.testclient import TestClient
from packaging.version import Version
from pytest import MonkeyPatch
from starlette import status

from mex.backend.graph import connector as connector_module
from mex.backend.graph.exceptions import IncompatibleVersionError
from mex.backend.main import app
from tests.conftest import get_graph

if TYPE_CHECKING:
    from fastapi import FastAPI


def test_all_endpoints_require_authorization(entrypoint_app: TestClient) -> None:
    excluded_routes = [
        "/v0/_system/check",
        "/v0/_system/metrics",
        "/v0/_system/neo4j",
        "/v0/_system/valkey",
    ]
    app = cast("FastAPI", entrypoint_app.app)
    for path, operations in app.openapi()["paths"].items():
        if path in excluded_routes:
            continue
        for method in operations:
            client_method = getattr(entrypoint_app, method.lower())
            assert client_method(path).status_code == status.HTTP_401_UNAUTHORIZED


def test_openapi_documents_oidc_login(entrypoint_app: TestClient) -> None:
    app = cast("FastAPI", entrypoint_app.app)
    schema = app.openapi()

    oauth2 = schema["components"]["securitySchemes"]["OAuth2AuthorizationCodeBearer"]
    flow = oauth2["flows"]["authorizationCode"]
    assert flow["authorizationUrl"] == "http://localhost:5556/dex/auth"
    assert flow["tokenUrl"] == "http://localhost:5556/dex/token"
    assert set(flow["scopes"]) == {"openid", "profile", "groups", "email"}
    assert schema["paths"]["/v0/merged-item"]["get"]["security"] == [
        {"APIKeyHeader": []},
        {"OAuth2AuthorizationCodeBearer": []},
    ]
    assert app.swagger_ui_init_oauth == {
        "clientId": "mex-backend",
        "scopes": "openid profile groups email",
        "usePkceWithAuthorizationCodeGrant": True,
    }


def test_app_startup_fails_on_incompatible_neo4j_version(
    monkeypatch: MonkeyPatch,
) -> None:
    """Guard the `GraphConnector.get` entry in `main.startup_tasks`.

    Without that entry, the neo4j version check only runs lazily on the first
    graph-touching request, where `IncompatibleVersionError` gets caught by the
    `BackendError` exception handler and turned into a 400 response instead of
    failing application startup.
    """
    monkeypatch.setattr(connector_module, "MIN_NEO4J_VERSION", Version("9999.1.0"))
    with pytest.raises(IncompatibleVersionError), TestClient(app):
        pass


@pytest.mark.integration
def test_database_is_seeded() -> None:
    assert get_graph() == [
        {
            "end": "00000000000000",
            "label": "hadPrimarySource",
            "position": 0,
            "start": "00000000000001",
        },
        {
            "end": "00000000000000",
            "label": "hadPrimarySource",
            "position": 0,
            "start": "00000000000003",
        },
        {
            "end": "00000000000000",
            "label": "stableTargetId",
            "position": 0,
            "start": "00000000000001",
        },
        {
            "end": "00000000000002",
            "label": "stableTargetId",
            "position": 0,
            "start": "00000000000003",
        },
        {
            "end": "Text",
            "label": "title",
            "position": 0,
            "start": "00000000000001",
        },
        {
            "end": "Text",
            "label": "title",
            "position": 0,
            "start": "00000000000003",
        },
        {
            "identifier": "00000000000000",
            "label": "MergedPrimarySource",
        },
        {
            "identifier": "00000000000001",
            "identifierInPrimarySource": "mex",
            "label": "ExtractedPrimarySource",
        },
        {
            "identifier": "00000000000002",
            "label": "MergedPrimarySource",
        },
        {
            "identifier": "00000000000003",
            "identifierInPrimarySource": "mex-editor",
            "label": "ExtractedPrimarySource",
        },
        {
            "label": "Text",
            "value": "MEx Editor",
        },
        {
            "label": "Text",
            "value": "MEx",
        },
    ]


@pytest.mark.parametrize(
    ("endpoint", "payload"),
    [
        ("/v0/extracted-item/_search", {}),
        ("/v0/merged-item/_search", {}),
        ("/v0/preview-item/_search", {}),
        ("/v0/publishable-merged-item/_search", {"publishingTarget": "invenio"}),
        ("/v0/rule-item/_search", {}),
    ],
)
@pytest.mark.integration
def test_advanced_search_accepts_null_query(
    client_with_api_key_read_permission: TestClient,
    endpoint: str,
    payload: dict[str, str],
) -> None:
    response = client_with_api_key_read_permission.post(
        endpoint, json={"q": None, **payload}
    )
    assert response.status_code == status.HTTP_200_OK, response.text
