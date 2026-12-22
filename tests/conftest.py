import json
import logging
from collections import deque
from functools import partial
from itertools import count
from typing import TYPE_CHECKING, Any, Literal, TypedDict
from unittest.mock import MagicMock, Mock

import pytest
from fastapi.testclient import TestClient
from neo4j import Driver, Session, SummaryCounters, Transaction
from pytest import FixtureRequest, LogCaptureFixture, MonkeyPatch

from mex.artificial.helpers import create_artificial_items_and_rule_sets
from mex.backend import main as main_module
from mex.backend.auxiliary.helpers import cached_organization, cached_primary_source
from mex.backend.cache import get_cache_connector
from mex.backend.graph.connector import GraphConnector
from mex.backend.identity.provider import GraphIdentityProvider
from mex.backend.main import app
from mex.backend.settings import BackendSettings
from mex.backend.testing.main import app as testing_app
from mex.backend.types import CacheConnectorType
from mex.common.identity import MemoryIdentityProvider
from mex.common.identity.registry import _PROVIDER_REGISTRY
from mex.common.logging import logger
from mex.common.models import (
    MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
    AdditiveOrganizationalUnit,
    AnyExtractedModel,
    AnyRuleSetResponse,
    ExtractedActivity,
    ExtractedContactPoint,
    ExtractedOrganization,
    ExtractedOrganizationalUnit,
    ExtractedPrimarySource,
    OrganizationalUnitRuleSetResponse,
    SubtractiveOrganizationalUnit,
)
from mex.common.primary_source.extract import extract_seed_primary_sources
from mex.common.transform import MExEncoder
from mex.common.types import (
    Identifier,
    IdentityProvider,
    Link,
    Text,
    TextLanguage,
    Theme,
    YearMonthDay,
)

if TYPE_CHECKING:
    from collections.abc import Generator

pytest_plugins = ("mex.common.testing.plugin",)


@pytest.fixture(autouse=True)
def settings(
    caplog: LogCaptureFixture,
    monkeypatch: MonkeyPatch,
    is_integration_test: bool,  # noqa: FBT001
    log_level: int,
    isolate_settings: None,  # noqa: ARG001
) -> BackendSettings:
    """Load the settings for this pytest session."""
    monkeypatch.setenv(
        "MEX_BACKEND_API_KEY_DATABASE",
        json.dumps(
            {
                "read": ["read_key"],
                "write": ["write_key"],
                "admin": ["admin_key"],
            }
        ),
    )
    monkeypatch.setenv(
        "MEX_IDENTITY_PROVIDER",
        IdentityProvider.GRAPH.value,
    )
    if is_integration_test:
        monkeypatch.setenv(
            "MEX_BACKEND_CACHE_CONNECTOR",
            CacheConnectorType.VALKEY.value,
        )
    else:
        monkeypatch.setenv(
            "MEX_BACKEND_CACHE_CONNECTOR",
            CacheConnectorType.MEMORY.value,
        )
    # temporarily reduce log-level because the settings emit their configuration
    # on every instantiation or value-change. this would flood the test logs with noise,
    # especially because this fixture is used by *every* test.
    with caplog.at_level(log_level, logger=logger.name):
        return BackendSettings.get()


@pytest.fixture
def log_level(request: FixtureRequest) -> int:
    """Returns a sensible log-level for the current pytest verbosity.

    This can be controlled by adding more "v"s to `pytest -v`.
    """
    levels_by_verbosity = {
        0: logging.ERROR,  # always shown
        1: logging.WARNING,  # -v
        2: logging.INFO,  # -vv
    }
    return levels_by_verbosity.get(
        request.config.option.verbose,
        logging.DEBUG,  # `-vvv` and above
    )


@pytest.fixture
def client() -> TestClient:
    """Return a fastAPI test client initialized with our app."""
    with TestClient(app, raise_server_exceptions=False) as test_client:
        return test_client


@pytest.fixture
def client_with_api_key_write_permission(client: TestClient) -> TestClient:
    """Return a fastAPI test client with write permission initialized with our app."""
    client.headers.update({"X-API-Key": "write_key"})
    return client


@pytest.fixture
def client_with_api_key_admin_permission(client: TestClient) -> TestClient:
    """Return a fastAPI test client with admin permission initialized with our app."""
    client.headers.update({"X-API-Key": "admin_key"})
    return client


@pytest.fixture
def client_with_api_key_read_permission(client: TestClient) -> TestClient:
    """Return a fastAPI test client with read permission granted by API key."""
    client.headers.update({"X-API-Key": "read_key"})
    return client


@pytest.fixture
def client_that_is_ldap_authenticated(client: TestClient) -> TestClient:
    """Return a fastAPI test client with write permission granted by basic auth."""
    client.auth = ("Writer", "write_password")
    return client


@pytest.fixture(autouse=True)
def patch_test_client_json_encoder(monkeypatch: MonkeyPatch) -> None:
    """Automatically allow the test client to encode our models to JSON."""
    monkeypatch.setattr(
        "httpx._content.json_dumps", partial(json.dumps, cls=MExEncoder)
    )


@pytest.fixture(params=["main", "testing"])
def entrypoint_app(request: FixtureRequest) -> TestClient:
    """Parametrized fixture to run tests against main or testing app."""
    if request.param == "testing":
        with TestClient(testing_app, raise_server_exceptions=False) as test_client:
            return test_client
    with TestClient(app, raise_server_exceptions=False) as test_client:
        return test_client


class MockedGraph:
    @property
    def return_value(self) -> list[Any]:  # pragma: no cover
        raise NotImplementedError

    @return_value.setter
    def return_value(self, value: list[dict[str, Any]]) -> None:
        self.run.return_value = Mock(
            to_eager_result=MagicMock(
                return_value=(
                    [Mock(items=v.items) for v in value],
                    Mock(counters=SummaryCounters({}), gql_status_objects=[]),
                    None,
                ),
            ),
        )

    @property
    def side_effect(self) -> list[Any]:  # pragma: no cover
        raise NotImplementedError

    @side_effect.setter
    def side_effect(self, values: list[list[dict[str, Any]]]) -> None:
        self.run.side_effect = [
            Mock(
                to_eager_result=MagicMock(
                    return_value=(
                        [Mock(items=v.items) for v in value],
                        Mock(counters=SummaryCounters({}), gql_status_objects=[]),
                        None,
                    ),
                ),
            )
            for value in values
        ]

    @property
    def call_args_list(self) -> list[Any]:
        return self.run.call_args_list

    def __init__(self, run: MagicMock, session: MagicMock) -> None:
        self.run = run
        self.session = session
        self.return_value = []


@pytest.fixture
def mocked_graph(monkeypatch: MonkeyPatch) -> MockedGraph:
    """Mock the graph connector and return the mocked `run` for easy manipulation."""
    run = MagicMock(spec=Session.run)
    tx = MagicMock(spec=Transaction, run=run)
    tx.__enter__ = MagicMock(spec=Transaction.__enter__, return_value=tx)
    begin_transaction = MagicMock(spec=Session.begin_transaction, return_value=tx)
    session = MagicMock(spec=Session, run=run, begin_transaction=begin_transaction)
    session.__enter__ = MagicMock(spec=Session.__enter__, return_value=session)
    begin_session = MagicMock(spec=Driver.session, return_value=session)
    driver = Mock(spec=Driver, session=begin_session)
    monkeypatch.setattr(
        GraphConnector, "__init__", lambda self: setattr(self, "driver", driver)
    )
    return MockedGraph(run, session)


@pytest.fixture(autouse=True)
def isolate_auxiliary_caches() -> None:
    """Clear the auxiliary helper caches to avoid cross-test pollution."""
    cached_primary_source.cache_clear()
    cached_organization.cache_clear()
    extract_seed_primary_sources.cache_clear()


@pytest.fixture(autouse=True)
def isolate_identifier_seeds(monkeypatch: MonkeyPatch) -> None:
    """Ensure the identifier class produces deterministic IDs."""
    counter = count()
    original_generate = Identifier.generate

    def generate(cls: type[Identifier], seed: int | None = None) -> Identifier:
        return cls(original_generate(seed or next(counter)))

    monkeypatch.setattr(Identifier, "generate", classmethod(generate))


@pytest.fixture(autouse=True)
def isolate_identity_provider(
    is_integration_test: bool,  # noqa: FBT001
    monkeypatch: MonkeyPatch,
) -> None:
    """Back the graph identity provider with an in-memory one for unit tests.

    The settings only allow the graph identity provider, but unit tests must not
    talk to a real graph database, so we swap the implementation registered for
    `IdentityProvider.GRAPH` instead of configuring a different provider.
    """
    if not is_integration_test:
        monkeypatch.setitem(
            _PROVIDER_REGISTRY, IdentityProvider.GRAPH, MemoryIdentityProvider
        )


@pytest.fixture
def graph_identity_provider(monkeypatch: MonkeyPatch) -> None:
    """Undo `isolate_identity_provider` for unit tests that mock the graph."""
    monkeypatch.setitem(
        _PROVIDER_REGISTRY, IdentityProvider.GRAPH, GraphIdentityProvider
    )


@pytest.fixture(autouse=True)
def isolate_graph_database(
    is_integration_test: bool,  # noqa: FBT001
    settings: BackendSettings,
    monkeypatch: MonkeyPatch,
) -> Generator[None]:
    """Flush the graph for integration tests and block access to it for unit tests.

    Unit tests get an unusable graph URL and fail when they try to connect, unless they
    use the `mocked_graph` fixture. Starting the app does not count as using the graph,
    so the eager connection in `main.startup_tasks` is skipped for unit tests.

    Constraints and indexes are schema, not test data, and `GraphConnector`
    already seeds them exactly once per test session (see `_schema_seeded`).
    Dropping and recreating that schema for every single test was the single
    biggest contributor to slow integration test runs, so this only clears
    out data between tests and re-seeds the two primary source nodes that
    most tests rely on.
    """
    if is_integration_test:
        monkeypatch.setattr(settings, "debug", True)
        connector = GraphConnector.get()
        connector.flush_data()
        connector._seed_data()
        yield
        return

    msg = (
        "unit test tried to connect to the graph database: use the `mocked_graph` "
        "fixture or mark the test with `@pytest.mark.integration`"
    )
    refused_connections: list[str] = []

    def refuse_to_connect(_self: GraphConnector) -> Driver:
        refused_connections.append(msg)
        raise RuntimeError(msg)

    monkeypatch.setattr(settings, "graph_url", "neo4j://not-configured")
    monkeypatch.setattr(GraphConnector, "_init_driver", refuse_to_connect)
    monkeypatch.setattr(
        main_module,
        "startup_tasks",
        [task for task in main_module.startup_tasks if task != GraphConnector.get],
    )
    yield
    # the app turns errors during requests into 500 responses, so fail here as well
    if refused_connections:
        pytest.fail(msg)


@pytest.fixture(autouse=True)
def isolate_cache_connector(
    is_integration_test: bool,  # noqa: FBT001
) -> None:
    """Automatically flush the identity cache for integration testing."""
    if is_integration_test:
        connector = get_cache_connector()
        # skip the flush safety net: tests reset the cache unconditionally
        connector._flush()


def get_graph() -> list[dict[str, Any]]:
    connector = GraphConnector.get()
    result = connector.driver.execute_query(
        """
CALL () {
    MATCH (n)
    RETURN collect(n{
        .*, label: head(labels(n))
    }) AS nodes
}
CALL () {
    MATCH ()-[r]->()
    RETURN collect({
        label: type(r), position: r.position,
        start: coalesce(startNode(r).identifier, head(labels(startNode(r)))),
        end: coalesce(endNode(r).identifier, head(labels(endNode(r))))
    }) as relations
}
RETURN nodes, relations;
"""
    )
    return sorted(
        result.records[0]["nodes"] + result.records[0]["relations"],
        key=lambda i: json.dumps(i, sort_keys=True),
    )


class DummyData(TypedDict):
    primary_source_1: ExtractedPrimarySource
    primary_source_2: ExtractedPrimarySource
    contact_point_1: ExtractedContactPoint
    contact_point_2: ExtractedContactPoint
    organization_1: ExtractedOrganization
    organization_2: ExtractedOrganization
    unit_1: ExtractedOrganizationalUnit
    unit_2: ExtractedOrganizationalUnit
    unit_2_rule_set: OrganizationalUnitRuleSetResponse
    unit_3_standalone_rule_set: OrganizationalUnitRuleSetResponse
    activity_1: ExtractedActivity


DummyDataName = Literal[
    "primary_source_1",
    "primary_source_2",
    "contact_point_1",
    "contact_point_2",
    "organization_1",
    "organization_2",
    "unit_1",
    "unit_2",
    "unit_2_rule_set",
    "unit_3_standalone_rule_set",
    "activity_1",
]


@pytest.fixture
def dummy_data(
    settings: BackendSettings,  # noqa: ARG001
) -> DummyData:
    """Create interlinked dummy data and return a lookup by memorable names."""
    primary_source_1 = ExtractedPrimarySource(
        hadPrimarySource=MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
        identifierInPrimarySource="ps-1",
        title=[Text(value="Primary Source One", language=TextLanguage.EN)],
    )
    primary_source_2 = ExtractedPrimarySource(
        hadPrimarySource=MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
        identifierInPrimarySource="ps-2",
        title=[Text(value="Primary Source Two", language=TextLanguage.EN)],
        version="Cool Version v2.13",
    )
    contact_point_1 = ExtractedContactPoint(
        email=["info@contact-point.one"],
        hadPrimarySource=primary_source_1.stableTargetId,
        identifierInPrimarySource="cp-1",
    )
    contact_point_2 = ExtractedContactPoint(
        email=["help@contact-point.two"],
        hadPrimarySource=primary_source_1.stableTargetId,
        identifierInPrimarySource="cp-2",
    )
    organization_1 = ExtractedOrganization(
        hadPrimarySource=primary_source_1.stableTargetId,
        identifierInPrimarySource="rki",
        officialName=[
            Text(value="RKI", language=TextLanguage.DE),
        ],
    )
    organization_2 = ExtractedOrganization(
        hadPrimarySource=primary_source_2.stableTargetId,
        identifierInPrimarySource="robert-koch-institute",
        officialName=[
            Text(value="RKI", language=TextLanguage.DE),
            Text(value="Robert Koch Institute", language=TextLanguage.EN),
        ],
    )
    unit_1 = ExtractedOrganizationalUnit(
        hadPrimarySource=primary_source_2.stableTargetId,
        identifierInPrimarySource="ou-1",
        name=[Text(value="Unit 1", language=TextLanguage.EN)],
        unitOf=[organization_1.stableTargetId],
        website=[Link(url="https://ou-1")],
    )
    unit_2 = ExtractedOrganizationalUnit(
        hadPrimarySource=primary_source_2.stableTargetId,
        identifierInPrimarySource="ou-1.6",
        name=[Text(value="Unit 1.6", language=TextLanguage.EN)],
        unitOf=[organization_1.stableTargetId],
    )
    unit_2_rule_set = OrganizationalUnitRuleSetResponse(
        additive=AdditiveOrganizationalUnit(
            name=[Text(value="Abteilung 1.6", language=TextLanguage.DE)],
            website=[Link(title="Unit Homepage", url="https://unit-1-6")],
            parentUnit=unit_1.stableTargetId,
        ),
        subtractive=SubtractiveOrganizationalUnit(
            name=[Text(value="Unit 1.6", language=TextLanguage.EN)],
        ),
        stableTargetId=unit_2.stableTargetId,
    )
    unit_3_standalone_rule_set = OrganizationalUnitRuleSetResponse(
        additive=AdditiveOrganizationalUnit(
            name=[Text(value="Abteilung 1.7", language=TextLanguage.DE)],
            parentUnit=unit_1.stableTargetId,
            email="1.7@rki.de",
        ),
        stableTargetId=Identifier("StandaloneRule"),
    )
    activity_1 = ExtractedActivity(
        abstract=[
            Text(value="An active activity.", language=TextLanguage.EN),
            Text(value="Eng aktiv Aktivitéit.", language=None),
        ],
        contact=[
            contact_point_1.stableTargetId,
            contact_point_2.stableTargetId,
            unit_1.stableTargetId,
        ],
        hadPrimarySource=primary_source_1.stableTargetId,
        identifierInPrimarySource="a-1",
        responsibleUnit=[unit_1.stableTargetId],
        start=[YearMonthDay("2014-08-24")],
        theme=[Theme["INFECTIOUS_DISEASES_AND_EPIDEMIOLOGY"]],
        title=[Text(value="Aktivität 1", language=TextLanguage.DE)],
        website=[Link(title="Activity Homepage", url="https://activity-1")],
    )
    return DummyData(
        primary_source_1=primary_source_1,
        primary_source_2=primary_source_2,
        contact_point_1=contact_point_1,
        contact_point_2=contact_point_2,
        organization_1=organization_1,
        organization_2=organization_2,
        unit_1=unit_1,
        unit_2=unit_2,
        unit_2_rule_set=unit_2_rule_set,
        unit_3_standalone_rule_set=unit_3_standalone_rule_set,
        activity_1=activity_1,
    )


def await_search_index_refresh() -> None:
    """Wait until the full text search index has caught up with all ingested items.

    The search index is eventually consistent (see `GraphConnector._seed_indices`),
    so tests that search right after ingesting would otherwise race the index refresh
    and intermittently find nothing.
    """
    connector = GraphConnector.get()
    connector.driver.execute_query(
        "CALL db.index.fulltext.awaitEventuallyConsistentIndexRefresh();"
    )


@pytest.fixture
def loaded_dummy_data(dummy_data: DummyData) -> DummyData:
    """Ingest dummy data into the graph."""
    connector = GraphConnector.get()
    deque(connector.ingest_items(dummy_data.values()))  # type: ignore[arg-type]
    await_search_index_refresh()
    return dummy_data


@pytest.fixture
def artificial_data() -> list[AnyExtractedModel | AnyRuleSetResponse]:
    """Return artificial dummy data."""
    return [
        item
        for container in create_artificial_items_and_rule_sets(
            locale="de_DE",
            seed=1,
            count=42,
            chattiness=8,
        )
        for item in [container.extracted_item, container.rule_set]
        if item
    ]


@pytest.fixture
def loaded_artificial_data(
    artificial_data: list[AnyExtractedModel | AnyRuleSetResponse],
) -> list[AnyExtractedModel | AnyRuleSetResponse]:
    """Ingest artificial data into the graph."""
    connector = GraphConnector.get()
    deque(connector.ingest_items(artificial_data))
    await_search_index_refresh()
    return artificial_data
