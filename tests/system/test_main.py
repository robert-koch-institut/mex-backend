from typing import TYPE_CHECKING
from unittest.mock import Mock

import pytest
from neo4j.exceptions import ServiceUnavailable
from starlette import status
from valkey import Valkey
from valkey.exceptions import ConnectionError as ValkeyConnectionError

from mex.backend.auxiliary.constants import WIKIDATA_SOURCE_NAME
from mex.backend.auxiliary.helpers import cached_primary_source
from mex.backend.cache import (
    MemoryCacheConnector,
    ValkeyCacheConnector,
    get_cache_connector,
)
from mex.backend.graph.connector import GraphConnector
from mex.backend.types import CacheConnectorType
from mex.common.models import VersionStatus
from mex.common.testing import Joker
from tests.conftest import get_graph

if TYPE_CHECKING:
    from fastapi.testclient import TestClient
    from pytest import MonkeyPatch

    from mex.backend.settings import BackendSettings
    from tests.conftest import DummyData, MockedGraph


@pytest.fixture
def mocked_valkey_client(monkeypatch: MonkeyPatch, settings: BackendSettings) -> Mock:
    """Configure the valkey cache connector and point it at a mocked client."""
    client = Mock(spec=Valkey)
    monkeypatch.setattr(settings, "cache_connector", CacheConnectorType.VALKEY)
    monkeypatch.setattr(Valkey, "from_url", lambda _url: client)
    return client


def test_openapi(client: TestClient) -> None:
    response = client.get("/openapi.json")
    assert response.status_code == status.HTTP_200_OK, response.text
    response_json = response.json()
    assert "/v0/extracted-item/{identifier}" in response_json["paths"]
    assert "PreventiveOrganizationalUnit" in response_json["components"]["schemas"]


def test_health_check(client: TestClient) -> None:
    response = client.get("/v0/_system/check")
    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok", "version": Joker()}


def test_check_neo4j_status(client: TestClient, mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = [{"version": "2026.07.1"}]

    response = client.get("/v0/_system/neo4j")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok", "version": "2026.07.1"}


def test_check_neo4j_status_unreachable(
    client: TestClient, mocked_graph: MockedGraph
) -> None:
    mocked_graph.run.side_effect = ServiceUnavailable("cannot connect to neo4j")

    response = client.get("/v0/_system/neo4j")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "offline", "version": "unknown"}


@pytest.mark.integration
def test_check_neo4j_status_integration(client: TestClient) -> None:
    response = client.get("/v0/_system/neo4j")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok", "version": Joker()}


def test_check_valkey_status_with_memory_cache(
    client: TestClient, monkeypatch: MonkeyPatch, settings: BackendSettings
) -> None:
    monkeypatch.setattr(settings, "cache_connector", CacheConnectorType.MEMORY)

    response = client.get("/v0/_system/valkey")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok", "version": Joker()}


def test_check_valkey_status(client: TestClient, mocked_valkey_client: Mock) -> None:
    mocked_valkey_client.info.return_value = {"valkey_version": "9.1.1"}

    response = client.get("/v0/_system/valkey")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok", "version": "9.1.1"}


def test_check_valkey_status_without_version(
    client: TestClient, mocked_valkey_client: Mock
) -> None:
    mocked_valkey_client.info.return_value = {"used_memory": 1024}

    response = client.get("/v0/_system/valkey")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok", "version": "unknown"}


def test_check_valkey_status_unreachable(
    client: TestClient, mocked_valkey_client: Mock
) -> None:
    mocked_valkey_client.info.side_effect = ValkeyConnectionError(
        "cannot connect to valkey"
    )

    response = client.get("/v0/_system/valkey")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "offline", "version": "unknown"}


@pytest.mark.integration
def test_check_valkey_status_integration(client: TestClient) -> None:
    response = client.get("/v0/_system/valkey")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok", "version": Joker()}


def parse_metrics(text: str) -> dict[str, tuple[str, int]]:
    metric_types = {}
    metrics = {}
    for line in text.splitlines():
        if line.startswith("# TYPE "):
            _, _, name, metric_type = line.split(" ")
            metric_types[name] = metric_type
        elif line:
            name, value = line.split(" ")
            metrics[name] = (metric_types[name], int(value))
    return metrics


@pytest.mark.integration
def test_prometheus_metrics_for_valkey_cache(client: TestClient) -> None:
    connector = get_cache_connector()
    assert isinstance(connector, ValkeyCacheConnector)
    connector.set_value("test_key", VersionStatus(status="ok", version="1"))
    assert connector.get_value("test_key") is not None
    assert connector.get_value("missing_key") is None

    response = client.get("/v0/_system/metrics")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert parse_metrics(response.text) == {
        "valkey_cache_connector_dbsize": ("gauge", 1),
        "valkey_cache_connector_connected_clients": ("gauge", Joker()),
        "valkey_cache_connector_evicted_keys_total": ("counter", 0),
        "valkey_cache_connector_keyspace_hits_total": ("counter", Joker()),
        "valkey_cache_connector_keyspace_misses_total": ("counter", Joker()),
        "valkey_cache_connector_uptime_in_seconds": ("gauge", Joker()),
        "valkey_cache_connector_used_memory_bytes": ("gauge", Joker()),
    }


@pytest.mark.integration
def test_prometheus_metrics_for_memory_cache(
    client: TestClient, monkeypatch: MonkeyPatch, settings: BackendSettings
) -> None:
    monkeypatch.setattr(settings, "cache_connector", CacheConnectorType.MEMORY)
    connector = get_cache_connector()
    assert isinstance(connector, MemoryCacheConnector)
    connector.set_value("test_key", VersionStatus(status="ok", version="1"))
    assert connector.get_value("test_key") is not None
    assert connector.get_value("missing_key") is None

    response = client.get("/v0/_system/metrics")

    assert response.status_code == status.HTTP_200_OK, response.text
    assert parse_metrics(response.text) == {
        "memory_cache_connector_dbsize": ("gauge", 1),
        "memory_cache_connector_keyspace_hits_total": ("counter", 1),
        "memory_cache_connector_keyspace_misses_total": ("counter", 1),
    }


def test_flush_graph_database_unauthorized(client: TestClient) -> None:
    response = client.delete("/v0/_system/graph")
    assert response.status_code == status.HTTP_401_UNAUTHORIZED, response.text
    assert response.json() == {"detail": "Not authenticated"}


@pytest.mark.parametrize(
    "client_fixture",
    ["client_with_api_key_read_permission", "client_with_api_key_write_permission"],
)
def test_flush_graph_database_forbidden(
    client_fixture: str,
    request: pytest.FixtureRequest,
    mocked_graph: MockedGraph,
) -> None:
    client: TestClient = request.getfixturevalue(client_fixture)
    response = client.delete("/v0/_system/graph")
    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text
    assert response.json() == {"detail": "Unauthorized API Key."}
    assert mocked_graph.call_args_list == []


def test_flush_graph_database_disabled(
    client_with_api_key_admin_permission: TestClient,
    mocked_graph: MockedGraph,
    settings: BackendSettings,
) -> None:
    assert settings.backend_enable_graph_flush is False

    response = client_with_api_key_admin_permission.delete("/v0/_system/graph")

    assert response.status_code == status.HTTP_403_FORBIDDEN, response.text
    assert response.json() == {"detail": "flushing the graph database is disabled"}
    assert mocked_graph.call_args_list == []


def test_flush_graph_database_flushes_caches(
    client_with_api_key_admin_permission: TestClient,
    mocked_graph: MockedGraph,  # noqa: ARG001
    monkeypatch: MonkeyPatch,
    settings: BackendSettings,
) -> None:
    monkeypatch.setattr(settings, "backend_enable_graph_flush", True)
    flush_graph = Mock()
    monkeypatch.setattr(GraphConnector, "flush", flush_graph)
    cache = get_cache_connector()
    cache.set_value("identity_key", VersionStatus(status="ok", version="1"))
    helper_caches: dict[str, Mock] = {}
    for name in ("cached_primary_source", "cached_organization"):
        helper_caches[name] = Mock()
        monkeypatch.setattr(f"mex.backend.system.main.{name}", helper_caches[name])

    response = client_with_api_key_admin_permission.delete("/v0/_system/graph")

    assert response.status_code == status.HTTP_200_OK, response.text
    flush_graph.assert_called_once_with()
    assert cache.get_value("identity_key") is None
    for helper_cache in helper_caches.values():
        helper_cache.cache_clear.assert_called_once_with()


@pytest.mark.integration
def test_flush_graph_database(
    client_with_api_key_admin_permission: TestClient,
    loaded_dummy_data: DummyData,
    monkeypatch: MonkeyPatch,
    settings: BackendSettings,
) -> None:
    monkeypatch.setattr(settings, "backend_enable_graph_flush", True)
    cache = get_cache_connector()
    cache.set_value("identity_key", VersionStatus(status="ok", version="1"))
    cached_primary_source(WIKIDATA_SOURCE_NAME)
    dummy_identifiers = {
        str(loaded_dummy_data["activity_1"].identifier),
        str(loaded_dummy_data["unit_1"].identifier),
    }
    graph_identifiers = {node.get("identifier") for node in get_graph()}
    assert dummy_identifiers <= graph_identifiers

    response = client_with_api_key_admin_permission.delete("/v0/_system/graph")
    assert response.status_code == status.HTTP_200_OK, response.text
    assert response.json() == {"status": "ok"}

    # the next connector re-seeds the primary sources, but the dummy data is gone
    graph_identifiers = {node.get("identifier") for node in get_graph()}
    assert dummy_identifiers.isdisjoint(graph_identifiers)

    # caches derived from the graph are gone as well
    assert cache.get_value("identity_key") is None
    assert cached_primary_source.cache_info().currsize == 0
