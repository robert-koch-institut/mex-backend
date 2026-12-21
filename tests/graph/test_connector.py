import re
import threading
import time
from collections import deque
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock, Mock, call

import pytest
from neo4j import WRITE_ACCESS
from neo4j.exceptions import (
    AuthError,
    ClientError,
    Neo4jError,
    ServiceUnavailable,
    TransientError,
)
from pytest import FixtureRequest, MonkeyPatch
from valkey.exceptions import ValkeyError

from mex.backend.cache import get_cache_connector
from mex.backend.graph import connector as connector_module
from mex.backend.graph.connector import GraphConnector, get_graph_status
from mex.backend.graph.constants import NO_REFERENCE_SENTINEL
from mex.backend.graph.exceptions import (
    IncompatibleVersionError,
    IngestionError,
    MergingError,
    SupersededItemError,
)
from mex.backend.graph.models import IngestParams, RawReferenceFilter
from mex.backend.graph.query import Query
from mex.backend.identity.helpers import get_identity_cache_key
from mex.backend.identity.provider import GraphIdentityProvider
from mex.backend.models import ReferenceFilter
from mex.backend.rules.transform import transform_raw_rule_set_to_rule_set_response
from mex.backend.settings import BackendSettings
from mex.backend.types import MergedType, ReferenceFieldName
from mex.common.exceptions import MExError
from mex.common.merged.main import create_merged_item
from mex.common.models import (
    EXTRACTED_MODEL_CLASSES_BY_NAME,
    MERGED_MODEL_CLASSES_BY_NAME,
    MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID,
    AdditiveOrganization,
    AdditiveOrganizationalUnit,
    AnyExtractedModel,
    AnyMergedModel,
    ExtractedOrganization,
    ExtractedOrganizationalUnit,
    OrganizationalUnitRuleSetResponse,
    OrganizationRuleSetResponse,
    PreventiveOrganization,
    VersionStatus,
)
from mex.common.types import (
    Identifier,
    MergedOrganizationalUnitIdentifier,
    MergedOrganizationIdentifier,
    MergedPrimarySourceIdentifier,
    Text,
    TextLanguage,
    Validation,
)
from tests.conftest import DummyData, MockedGraph, get_graph

if TYPE_CHECKING:
    from neo4j import Transaction

    from mex.backend.settings import BackendSettings
    from mex.common.identity import Identity


@pytest.fixture
def mocked_query_class(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(Query, "render", lambda s: call(s.name, **s.kwargs))


@pytest.mark.usefixtures("mocked_query_class")
def test_check_connectivity_and_authentication(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = [{"version": "2026.11.0"}]
    graph = GraphConnector.get()
    graph._check_connectivity_and_authentication()

    assert mocked_graph.call_args_list[-1] == call(
        call("get_database_status"), {}, timeout=None
    )


def test_check_connectivity_and_authentication_error(mocked_graph: MockedGraph) -> None:
    mocked_graph.run.side_effect = ServiceUnavailable("cannot connect to neo4j")
    graph = GraphConnector.get()
    with pytest.raises(ServiceUnavailable, match="cannot connect to neo4j"):
        graph._check_connectivity_and_authentication()


def test_check_connectivity_and_authentication_incompatible_version(
    mocked_graph: MockedGraph,
) -> None:
    mocked_graph.return_value = [{"version": "2026.10.2"}]
    graph = GraphConnector.get()
    with pytest.raises(
        IncompatibleVersionError,
        match=re.escape("requires 2026.11.0 or newer, but connected to 2026.10.2"),
    ):
        graph._check_connectivity_and_authentication()


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_seed_constraints(mocked_graph: MockedGraph) -> None:
    graph = GraphConnector.get()
    graph._seed_constraints()

    create_identifier_constraint_calls = [
        c
        for c in mocked_graph.call_args_list
        if c.args[0].args[0].startswith("create_identifier_constraint")
    ]
    assert len(create_identifier_constraint_calls) == len(
        EXTRACTED_MODEL_CLASSES_BY_NAME
    ) + len(MERGED_MODEL_CLASSES_BY_NAME)

    create_provenance_constraint_calls = [
        c
        for c in mocked_graph.call_args_list
        if c.args[0].args[0].startswith("create_provenance_constraint")
    ]
    assert len(create_provenance_constraint_calls) == len(
        EXTRACTED_MODEL_CLASSES_BY_NAME
    )

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "create_provenance_constraint",
            node_label="ExtractedVariableGroup",
        ),
        {},
        timeout=None,
    )


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_seed_indices(
    mocked_graph: MockedGraph, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr(
        connector_module,
        "SEARCHABLE_CLASSES",
        ["ExtractedThis", "ExtractedThat"],
    )
    monkeypatch.setattr(
        connector_module,
        "SEARCHABLE_FIELDS",
        ["title", "name", "keyword", "description"],
    )
    graph = GraphConnector.get()
    graph._seed_indices()

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "create_full_text_search_index",
            node_labels=["ExtractedThis", "ExtractedThat"],
            search_fields=["title", "name", "keyword", "description"],
        ),
        {
            "index_config": {
                "fulltext.eventually_consistent": True,
                "fulltext.analyzer": "german",
            }
        },
        timeout=None,
    )

    mocked_graph.return_value = [
        {
            "node_labels": ["ExtractedThis", "ExtractedThat"],
            "search_fields": ["title", "name", "keyword", "description"],
        }
    ]
    monkeypatch.setattr(
        connector_module,
        "SEARCHABLE_CLASSES",
        ["ExtractedThis", "ExtractedThat", "ExtractedOther"],
    )

    graph._seed_indices()

    assert mocked_graph.call_args_list[-2] == call(
        call("drop_full_text_search_index"),
        {},
        timeout=None,
    )
    assert mocked_graph.call_args_list[-1] == call(
        call(
            "create_full_text_search_index",
            node_labels=["ExtractedThis", "ExtractedThat", "ExtractedOther"],
            search_fields=["title", "name", "keyword", "description"],
        ),
        {
            "index_config": {
                "fulltext.eventually_consistent": True,
                "fulltext.analyzer": "german",
            }
        },
        timeout=None,
    )


@pytest.mark.usefixtures("mocked_query_class")
def test_seed_indices_excludes_preview_models(
    mocked_graph: MockedGraph,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        connector_module,
        "SEARCHABLE_CLASSES",
        ["ExtractedThis", "PreviewThing", "ExtractedThat"],
    )
    monkeypatch.setattr(
        connector_module,
        "PREVIEW_MODEL_CLASSES_BY_NAME",
        {"PreviewThing": object},
    )
    monkeypatch.setattr(
        connector_module,
        "SEARCHABLE_FIELDS",
        ["title", "name"],
    )

    graph = GraphConnector.get()
    graph._seed_indices()

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "create_full_text_search_index",
            node_labels=["ExtractedThis", "ExtractedThat"],
            search_fields=["title", "name"],
        ),
        {
            "index_config": {
                "fulltext.eventually_consistent": True,
                "fulltext.analyzer": "german",
            }
        },
        timeout=None,
    )


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_seed_data(mocked_graph: MockedGraph) -> None:
    mocked_graph.side_effect = [
        [{"superseded": []}],
        [
            {
                "identifier": "00000000000001",
                "stableTargetId": "00000000000000",
                "entityType": "ExtractedPrimarySource",
                "linkRels": [
                    {
                        "nodeProps": {"identifier": "00000000000000"},
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    }
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "MEx", "language": None},
                        "edgeLabel": "title",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    }
                ],
                "nodeProps": {
                    "identifierInPrimarySource": "mex",
                    "identifier": "00000000000001",
                },
            }
        ],
        [{"superseded": []}],
        [
            {
                "identifier": "00000000000003",
                "stableTargetId": "00000000000002",
                "entityType": "ExtractedPrimarySource",
                "linkRels": [
                    {
                        "nodeProps": {"identifier": "00000000000000"},
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    }
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "MEx Editor", "language": None},
                        "edgeLabel": "title",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    }
                ],
                "nodeProps": {
                    "identifierInPrimarySource": "mex-editor",
                    "identifier": "00000000000003",
                },
            }
        ],
    ]
    graph = GraphConnector.get()
    graph._seed_data()

    assert mocked_graph.call_args_list[0] == call(
        call("fetch_superseded_items"),
        {"identifiers": ["00000000000000", "00000000000000"]},
    )
    assert mocked_graph.call_args_list[1] == call(
        call(
            "merge_item",
            params=IngestParams(
                merged_label="MergedPrimarySource",
                node_label="ExtractedPrimarySource",
                used_referenced_labels=[
                    "MergedContactPoint",
                    "MergedOrganizationalUnit",
                    "MergedPerson",
                    "MergedPrimarySource",
                ],
                used_nested_labels=["Link", "Text"],
                detach_node_edges=[
                    "contact",
                    "contributor",
                    "hadPrimarySource",
                    "unitInCharge",
                ],
                delete_node_edges=[
                    "alternativeTitle",
                    "description",
                    "documentation",
                    "locatedAt",
                    "title",
                ],
                has_link_rels=True,
                has_create_rels=True,
            ),
        ),
        data={
            "stableTargetId": "00000000000000",
            "identifier": "00000000000001",
            "entityType": "ExtractedPrimarySource",
            "nodeProps": {
                "version": None,
                "identifier": "00000000000001",
                "identifierInPrimarySource": "mex",
            },
            "linkRels": [
                {
                    "nodeLabels": ["MergedPrimarySource"],
                    "nodeProps": {"identifier": "00000000000000"},
                    "edgeLabel": "hadPrimarySource",
                    "edgeProps": {"position": 0},
                }
            ],
            "createRels": [
                {
                    "nodeLabels": ["Text"],
                    "nodeProps": {"value": "MEx", "language": None},
                    "edgeLabel": "title",
                    "edgeProps": {"position": 0},
                }
            ],
        },
    )


def test_mocked_graph_commit_raises_error(mocked_graph: MockedGraph) -> None:
    mocked_graph.run.side_effect = Exception("query failed")
    graph = GraphConnector.get()
    with pytest.raises(Exception, match="query failed"):
        graph._check_connectivity_and_authentication()


@pytest.mark.parametrize(
    ("raw_reference_filters", "expected"),
    [
        pytest.param([], None, id="no-filters"),
        pytest.param(
            [{"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]}],
            {"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]},
            id="single-usable-filter",
        ),
        pytest.param(
            [
                {"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]},
                {"field": "unitInCharge", "identifiers": ["bFQoRhcVH5DHUC"]},
            ],
            {"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]},
            id="first-usable-filter-wins",
        ),
        pytest.param(
            [{"field": "hadPrimarySource", "identifiers": ["bFQoRhcVH5DHUB"]}],
            {"field": "hadPrimarySource", "identifiers": ["bFQoRhcVH5DHUB"]},
            id="lone-had-primary-source-filter",
        ),
        pytest.param(
            [
                {"field": "hadPrimarySource", "identifiers": ["bFQoRhcVH5DHUB"]},
                {"field": "contact", "identifiers": ["bFQoRhcVH5DHUC"]},
            ],
            {"field": "contact", "identifiers": ["bFQoRhcVH5DHUC"]},
            id="had-primary-source-picked-last",
        ),
        pytest.param(
            [{"field": "contact", "identifiers": [NO_REFERENCE_SENTINEL]}],
            None,
            id="lone-sentinel-filter",
        ),
        pytest.param(
            [
                {"field": "hadPrimarySource", "identifiers": ["bFQoRhcVH5DHUB"]},
                {"field": "contact", "identifiers": [NO_REFERENCE_SENTINEL]},
                {"field": "unitInCharge", "identifiers": ["bFQoRhcVH5DHUC"]},
            ],
            {"field": "unitInCharge", "identifiers": ["bFQoRhcVH5DHUC"]},
            id="skips-unusable-filters",
        ),
    ],
)
def test_pick_anchor_filter(
    raw_reference_filters: list[RawReferenceFilter],
    expected: RawReferenceFilter | None,
) -> None:
    assert GraphConnector.pick_anchor_filter(raw_reference_filters) == expected


@pytest.mark.parametrize(
    ("raw_reference_filters", "anchor_filter", "query_string", "expected"),
    [
        pytest.param([], None, None, False, id="no-filters"),
        pytest.param(
            [{"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]}],
            {"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]},
            None,
            False,
            id="lone-anchor-filter",
        ),
        pytest.param(
            [{"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]}],
            {"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]},
            "my-query",
            True,
            id="search-ignores-anchor",
        ),
        pytest.param(
            [{"field": "contact", "identifiers": [NO_REFERENCE_SENTINEL]}],
            None,
            None,
            True,
            id="no-anchor",
        ),
        pytest.param(
            [
                {"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]},
                {"field": "unitInCharge", "identifiers": ["bFQoRhcVH5DHUC"]},
            ],
            {"field": "contact", "identifiers": ["bFQoRhcVH5DHUB"]},
            None,
            True,
            id="more-filters-than-anchor",
        ),
    ],
)
def test_must_check_reference_filters(
    raw_reference_filters: list[RawReferenceFilter],
    anchor_filter: RawReferenceFilter | None,
    query_string: str | None,
    expected: bool,  # noqa: FBT001
) -> None:
    assert (
        GraphConnector.must_check_reference_filters(
            raw_reference_filters, anchor_filter, query_string
        )
        is expected
    )


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_fetch_extracted_items(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = [
        {
            "items": [
                {
                    "entityType": "ExtractedThis",
                    "inlineProperty": ["foo", "bar"],
                    "_refs": [
                        {"value": "second", "position": 1, "label": "nestedProperty"},
                        {"value": "first", "position": 0, "label": "nestedProperty"},
                    ],
                }
            ],
            "total": 1,
        }
    ]
    graph = GraphConnector.get()
    result = graph.fetch_extracted_items(
        query_string="my-query",
        identifier=None,
        entity_type=["ExtractedFoo", "ExtractedBar", "ExtractedBatz"],
        reference_filters=[
            ReferenceFilter(
                field=ReferenceFieldName("stableTargetId"),
                identifiers=[Identifier.generate(99)],
            )
        ],
        skip=10,
        limit=100,
    )

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "fetch_extracted_or_rule_items",
            filter_by_query_string=True,
            filter_by_identifier=False,
            filter_by_references=True,
            reference_fields=["stableTargetId"],
            anchor_field="stableTargetId",
            merged_labels=None,
        ),
        {
            "labels": [
                "ExtractedFoo",
                "ExtractedBar",
                "ExtractedBatz",
            ],
            "limit": 100,
            "query_string": "my-query",
            "reference_filters": [
                {
                    "field": "stableTargetId",
                    "identifiers": [str(Identifier.generate(99))],
                }
            ],
            "reference_fields": ["stableTargetId"],
            "anchor_identifiers": [str(Identifier.generate(99))],
            "skip": 10,
            "identifier": None,
        },
        timeout=None,
    )

    assert result.one() == {
        "items": [
            {
                "entityType": "ExtractedThis",
                "inlineProperty": ["foo", "bar"],
                "nestedProperty": ["first", "second"],
            }
        ],
        "total": 1,
    }


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_fetch_extracted_items_none_identifier_sentinel(
    mocked_graph: MockedGraph,
) -> None:
    mocked_graph.return_value = [{"items": [], "total": 0}]
    graph = GraphConnector.get()
    graph.fetch_extracted_items(
        query_string=None,
        identifier=None,
        entity_type=["ExtractedOrganization"],
        reference_filters=[
            ReferenceFilter(
                field=ReferenceFieldName("hadPrimarySource"),
                identifiers=[None],
            )
        ],
        skip=0,
        limit=10,
    )

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "fetch_extracted_or_rule_items",
            filter_by_query_string=False,
            filter_by_identifier=False,
            filter_by_references=True,
            reference_fields=["hadPrimarySource"],
            anchor_field=None,
            merged_labels=None,
        ),
        {
            "query_string": None,
            "identifier": None,
            "labels": ["ExtractedOrganization"],
            "limit": 10,
            "reference_filters": [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [NO_REFERENCE_SENTINEL],
                }
            ],
            "reference_fields": ["hadPrimarySource"],
            "anchor_identifiers": [],
            "skip": 0,
        },
        timeout=None,
    )


@pytest.mark.parametrize(
    ("query_parameters", "expected"),
    [
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("stableTargetId"),
                        identifiers=["thisIdDoesNotExist"],
                    )
                ],
            },
            {"items": [], "total": 0},
            id="id-not-found",
        ),
        pytest.param(
            {"query_string": "this_search_term_is_not_findable"},
            {"items": [], "total": 0},
            id="search-not-found",
        ),
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=[MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID],
                    )
                ],
            },
            {
                "items": [
                    {
                        "identifierInPrimarySource": "ou-1.6",
                        "email": [],
                        "entityType": "ExtractedOrganizationalUnit",
                        "identifier": "bFQoRhcVH5DHUy",
                        "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                        "name": [{"value": "Unit 1.6", "language": "en"}],
                        "stableTargetId": ["bFQoRhcVH5DHUz"],
                        "unitOf": ["bFQoRhcVH5DHUv"],
                    }
                ],
                "total": 1,
            },
            id="extracted-items-of-composite-when-filtering-for-primary-source-mex-editor",
        ),
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=["bFQoRhcVH5DHUt"],  # primary_source_2
                    )
                ],
                "limit": 1,
            },
            {
                "items": [
                    {
                        "rorId": [],
                        "gndId": [],
                        "wikidataId": [],
                        "identifierInPrimarySource": "robert-koch-institute",
                        "viafId": [],
                        "geprisId": [],
                        "isniId": [],
                        "entityType": "ExtractedOrganization",
                        "identifier": "bFQoRhcVH5DHUE",
                        "stableTargetId": ["bFQoRhcVH5DHUF"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                        "officialName": [
                            {"value": "RKI", "language": "de"},
                            {"value": "Robert Koch Institute", "language": "en"},
                        ],
                    },
                ],
                "total": 3,
            },
            id="get-all-extracted-items-connected-to-primary-source-ps2",
        ),
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=[
                            MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID,
                            "bFQoRhcVH5DHUt",
                        ],
                    )
                ],
                "limit": 1,
            },
            {
                "items": [
                    {
                        "rorId": [],
                        "gndId": [],
                        "wikidataId": [],
                        "identifierInPrimarySource": "robert-koch-institute",
                        "viafId": [],
                        "geprisId": [],
                        "isniId": [],
                        "entityType": "ExtractedOrganization",
                        "identifier": "bFQoRhcVH5DHUE",
                        "stableTargetId": ["bFQoRhcVH5DHUF"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                        "officialName": [
                            {"value": "RKI", "language": "de"},
                            {"value": "Robert Koch Institute", "language": "en"},
                        ],
                    },
                ],
                "total": 3,
            },
            id="get-all-extracted-items-connected-to-either-referenced-primary-source",
        ),
        pytest.param(
            {"limit": 1},
            {
                "items": [
                    {
                        "identifierInPrimarySource": "mex",
                        "entityType": "ExtractedPrimarySource",
                        "identifier": "00000000000001",
                        "title": [{"value": "MEx", "language": None}],
                        "stableTargetId": ["00000000000000"],
                        "hadPrimarySource": ["00000000000000"],
                    }
                ],
                "total": 11,
            },
            id="no-filters",
        ),
        pytest.param(
            {"entity_type": ["ExtractedOrganization"], "limit": 1},
            {
                "items": [
                    {
                        "rorId": [],
                        "gndId": [],
                        "wikidataId": [],
                        "identifierInPrimarySource": "robert-koch-institute",
                        "viafId": [],
                        "geprisId": [],
                        "isniId": [],
                        "entityType": "ExtractedOrganization",
                        "identifier": "bFQoRhcVH5DHUE",
                        "stableTargetId": ["bFQoRhcVH5DHUF"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                        "officialName": [
                            {"value": "RKI", "language": "de"},
                            {"value": "Robert Koch Institute", "language": "en"},
                        ],
                    },
                ],
                "total": 2,
            },
            id="entity-type-filter",
        ),
        pytest.param(
            {  # find exact matches. without the quotes this might also match the second
                # contact point's email `help@contact-point.two`
                "query_string": '"info@contact-point.one"',
            },
            {
                "items": [
                    {
                        "identifierInPrimarySource": "cp-1",
                        "email": ["info@contact-point.one"],
                        "entityType": "ExtractedContactPoint",
                        "identifier": "bFQoRhcVH5DHUA",
                        "stableTargetId": ["bFQoRhcVH5DHUB"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                    }
                ],
                "total": 1,
            },
            id="find-exact",
        ),
        pytest.param(
            {"query_string": "contact point"},
            {
                "items": [
                    {
                        "identifierInPrimarySource": "cp-1",
                        "email": ["info@contact-point.one"],
                        "entityType": "ExtractedContactPoint",
                        "identifier": "bFQoRhcVH5DHUA",
                        "stableTargetId": ["bFQoRhcVH5DHUB"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                    },
                    {
                        "identifierInPrimarySource": "cp-2",
                        "email": ["help@contact-point.two"],
                        "entityType": "ExtractedContactPoint",
                        "identifier": "bFQoRhcVH5DHUC",
                        "stableTargetId": ["bFQoRhcVH5DHUD"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                    },
                ],
                "total": 2,
            },
            id="find-fuzzy",
        ),
        pytest.param(
            {"query_string": "RKI"},
            {
                "items": [
                    {
                        "rorId": [],
                        "gndId": [],
                        "wikidataId": [],
                        "identifierInPrimarySource": "robert-koch-institute",
                        "viafId": [],
                        "geprisId": [],
                        "isniId": [],
                        "entityType": "ExtractedOrganization",
                        "identifier": "bFQoRhcVH5DHUE",
                        "stableTargetId": ["bFQoRhcVH5DHUF"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                        "officialName": [
                            {"value": "RKI", "language": "de"},
                            {"value": "Robert Koch Institute", "language": "en"},
                        ],
                    },
                    {
                        "rorId": [],
                        "identifierInPrimarySource": "rki",
                        "gndId": [],
                        "wikidataId": [],
                        "viafId": [],
                        "geprisId": [],
                        "isniId": [],
                        "entityType": "ExtractedOrganization",
                        "identifier": "bFQoRhcVH5DHUu",
                        "stableTargetId": ["bFQoRhcVH5DHUv"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                        "officialName": [
                            {"value": "RKI", "language": "de"},
                        ],
                    },
                ],
                "total": 2,
            },
            id="find-Text",
        ),
        pytest.param(
            {"query_string": "Homepage"},
            {
                "items": [
                    {
                        "fundingProgram": [],
                        "identifierInPrimarySource": "a-1",
                        "start": ["2014-08-24"],
                        "theme": ["https://mex.rki.de/item/theme-11"],
                        "entityType": "ExtractedActivity",
                        "activityType": [],
                        "identifier": "bFQoRhcVH5DHUG",
                        "end": [],
                        "stableTargetId": ["bFQoRhcVH5DHUH"],
                        "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                        "contact": [
                            "bFQoRhcVH5DHUB",
                            "bFQoRhcVH5DHUD",
                            "bFQoRhcVH5DHUx",
                        ],
                        "responsibleUnit": ["bFQoRhcVH5DHUx"],
                        "title": [{"value": "Aktivität 1", "language": "de"}],
                        "abstract": [
                            {"value": "An active activity.", "language": "en"},
                            {"value": "Eng aktiv Aktivitéit.", "language": None},
                        ],
                        "website": [
                            {
                                "title": "Activity Homepage",
                                "url": "https://activity-1",
                                "language": None,
                            }
                        ],
                    }
                ],
                "total": 1,
            },
            id="find-Link",
        ),
    ],
)
@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_fetch_extracted_items(
    query_parameters: dict[str, Any],
    expected: dict[str, Any],
) -> None:
    query_parameter_defaults: dict[str, Any] = {
        "query_string": None,
        "identifier": None,
        "entity_type": None,
        "reference_filters": None,
        "skip": 0,
        "limit": 10,
    }
    query_kwargs = query_parameter_defaults | query_parameters
    graph = GraphConnector.get()
    result = graph.fetch_extracted_items(**query_kwargs)

    assert result.one() == expected


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_fetch_rule_items(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = [
        {
            "items": [
                {
                    "entityType": "AdditiveThis",
                    "inlineProperty": ["foo", "bar"],
                    "_refs": [
                        {"value": "second", "position": 1, "label": "nestedProperty"},
                        {"value": "first", "position": 0, "label": "nestedProperty"},
                    ],
                }
            ],
            "total": 1,
        }
    ]
    graph = GraphConnector.get()
    result = graph.fetch_rule_items(
        query_string="my-query",
        identifier=None,
        entity_type=["AdditiveFoo", "SubtractiveBar", "PreventiveBatz"],
        reference_filters=[
            ReferenceFilter(
                field=ReferenceFieldName("stableTargetId"),
                identifiers=[Identifier.generate(99)],
            )
        ],
        skip=10,
        limit=100,
    )

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "fetch_extracted_or_rule_items",
            filter_by_query_string=True,
            filter_by_identifier=False,
            filter_by_references=True,
            reference_fields=["stableTargetId"],
            anchor_field="stableTargetId",
            merged_labels=None,
        ),
        {
            "labels": [
                "AdditiveFoo",
                "SubtractiveBar",
                "PreventiveBatz",
            ],
            "limit": 100,
            "query_string": "my-query",
            "reference_filters": [
                {
                    "field": "stableTargetId",
                    "identifiers": [str(Identifier.generate(99))],
                }
            ],
            "reference_fields": ["stableTargetId"],
            "anchor_identifiers": [str(Identifier.generate(99))],
            "skip": 10,
            "identifier": None,
        },
        timeout=None,
    )

    assert result.one() == {
        "items": [
            {
                "entityType": "AdditiveThis",
                "inlineProperty": ["foo", "bar"],
                "nestedProperty": ["first", "second"],
            }
        ],
        "total": 1,
    }


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_fetch_rule_set_response(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = [
        {
            "additive": {
                "entityType": "AdditiveThis",
                "inlineProperty": ["foo", "bar"],
                "stableTargetId": ["thisIsAStableTargetId"],
                "_refs": [
                    {"value": "second", "position": 1, "label": "nestedProperty"},
                    {"value": "first", "position": 0, "label": "nestedProperty"},
                ],
            },
            "subtractive": None,
            "preventive": None,
            "workflow": None,
            "stableTargetId": "thisIsAStableTargetId",
        }
    ]
    graph = GraphConnector.get()
    result = graph.fetch_rule_set_response("thisIsAStableTargetId")

    assert mocked_graph.call_args_list[-1] == call(
        call("get_rule_set_response"),
        {"identifier": "thisIsAStableTargetId"},
        timeout=None,
    )

    assert result.one_or_none() == {
        "additive": {
            "entityType": "AdditiveThis",
            "inlineProperty": ["foo", "bar"],
            "nestedProperty": ["first", "second"],
        },
        "subtractive": None,
        "preventive": None,
        "workflow": None,
        "stableTargetId": "thisIsAStableTargetId",
    }


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_fetch_rule_set_response_not_found(
    mocked_graph: MockedGraph,
) -> None:
    mocked_graph.return_value = []
    graph = GraphConnector.get()
    result = graph.fetch_rule_set_response("thisIdDoesNotExist")

    assert result.one_or_none() is None


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_run_in_transaction(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = []
    graph = GraphConnector.get()
    tx = Mock(run=mocked_graph.run)

    result = graph.fetch_rule_set_response("thisIsAStableTargetId", tx=tx)

    # the query joined the given transaction instead of opening a session of its own
    assert tx.run.call_args_list[-1] == call(
        call("get_rule_set_response"),
        {"identifier": "thisIsAStableTargetId"},
    )
    cast("MagicMock", graph.driver.session).assert_not_called()
    assert result.one_or_none() is None


@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_fetch_rule_set_response() -> None:
    graph = GraphConnector.get()

    result = graph.fetch_rule_set_response("StandaloneRule")

    assert result.one_or_none() == {
        "additive": {
            "entityType": "AdditiveOrganizationalUnit",
            "email": ["1.7@rki.de"],
            "name": [{"language": "de", "value": "Abteilung 1.7"}],
            "parentUnit": ["bFQoRhcVH5DHUx"],
        },
        "subtractive": {
            "entityType": "SubtractiveOrganizationalUnit",
            "email": [],
        },
        "preventive": {"entityType": "PreventiveOrganizationalUnit"},
        "workflow": {
            "entityType": "WorkflowOrganizationalUnit",
            "forbiddenPublishingTarget": [],
        },
        "stableTargetId": "StandaloneRule",
    }

    assert graph.fetch_rule_set_response("thisIdDoesNotExist").one_or_none() is None


@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_fetch_rule_set_response_in_transaction_sees_uncommitted_write() -> None:
    graph = GraphConnector.get()

    with (
        graph.driver.session(default_access_mode=WRITE_ACCESS) as session,
        session.begin_transaction() as tx,
    ):
        summary = tx.run(
            "MATCH (rule:AdditiveOrganizationalUnit)"
            "-[:stableTargetId]->(:MergedOrganizationalUnit {identifier: $identifier}) "
            "SET rule.email = $email",
            identifier="StandaloneRule",
            email=["uncommitted@rki.de"],
        ).consume()
        assert summary.counters.properties_set == 1  # the write hit the rule node

        # reading in the transaction sees the write that is not committed yet
        in_tx = graph.fetch_rule_set_response("StandaloneRule", tx=tx)
        assert in_tx.one()["additive"]["email"] == ["uncommitted@rki.de"]

        # whereas reading outside of it still sees the committed state
        assert graph.fetch_rule_set_response("StandaloneRule").one()["additive"][
            "email"
        ] == ["1.7@rki.de"]

        tx.rollback()

    assert graph.fetch_rule_set_response("StandaloneRule").one()["additive"][
        "email"
    ] == ["1.7@rki.de"]


@pytest.mark.parametrize(
    ("query_parameters", "expected"),
    [
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("stableTargetId"),
                        identifiers=["thisIdDoesNotExist"],
                    )
                ],
            },
            {"items": [], "total": 0},
            id="id-not-found",
        ),
        pytest.param(
            {"query_string": "this_search_term_is_not_findable"},
            {"items": [], "total": 0},
            id="search-not-found",
        ),
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=[MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID],
                    )
                ],
            },
            {
                "items": [
                    {
                        "email": ["1.7@rki.de"],
                        "entityType": "AdditiveOrganizationalUnit",
                        "name": [{"language": "de", "value": "Abteilung 1.7"}],
                        "parentUnit": ["bFQoRhcVH5DHUx"],
                        "stableTargetId": ["StandaloneRule"],
                    }
                ],
                "total": 8,
            },
            id="get-all-rules-when-filtering-for-primary-source-mex-editor",
        ),
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=[
                            MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID,
                            "thisIdDoesNotExist",
                        ],
                    )
                ],
            },
            {
                "items": [
                    {
                        "email": ["1.7@rki.de"],
                        "entityType": "AdditiveOrganizationalUnit",
                        "name": [{"language": "de", "value": "Abteilung 1.7"}],
                        "parentUnit": ["bFQoRhcVH5DHUx"],
                        "stableTargetId": ["StandaloneRule"],
                    }
                ],
                "total": 8,
            },
            id="get-all-rules-when-filtering-for-primary-source-mex-editor-and-another-primary-source",
        ),
        pytest.param(
            {},
            {
                "items": [
                    {
                        "email": ["1.7@rki.de"],
                        "entityType": "AdditiveOrganizationalUnit",
                        "name": [{"language": "de", "value": "Abteilung 1.7"}],
                        "parentUnit": ["bFQoRhcVH5DHUx"],
                        "stableTargetId": ["StandaloneRule"],
                    }
                ],
                "total": 8,
            },
            id="no-filters",
        ),
        pytest.param(
            {"query_string": '"Unit Homepage"'},
            {
                "items": [
                    {
                        "email": [],
                        "entityType": "AdditiveOrganizationalUnit",
                        "stableTargetId": ["bFQoRhcVH5DHUz"],
                        "parentUnit": ["bFQoRhcVH5DHUx"],
                        "name": [{"value": "Abteilung 1.6", "language": "de"}],
                        "website": [
                            {
                                "title": "Unit Homepage",
                                "url": "https://unit-1-6",
                                "language": None,
                            }
                        ],
                    }
                ],
                "total": 1,
            },
            id="find-Link",
        ),
    ],
)
@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_fetch_rule_items(
    query_parameters: dict[str, Any],
    expected: dict[str, Any],
) -> None:
    query_parameter_defaults: dict[str, Any] = {
        "query_string": None,
        "identifier": None,
        "entity_type": None,
        "reference_filters": None,
        "skip": 0,
        "limit": 1,
    }
    query_kwargs = query_parameter_defaults | query_parameters
    graph = GraphConnector.get()
    result = graph.fetch_rule_items(**query_kwargs)

    assert result.one() == expected


@pytest.mark.integration
def test_fetch_rule_items_empty() -> None:
    graph = GraphConnector.get()

    result = graph.fetch_rule_items(
        query_string=None,
        identifier=None,
        entity_type=None,
        reference_filters=[
            ReferenceFilter(
                field=ReferenceFieldName("stableTargetId"),
                identifiers=["thisIdDoesNotExist"],
            )
        ],
        skip=0,
        limit=1,
    )

    assert result.one() == {"items": [], "total": 0}


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_fetch_merged_items(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = [
        {
            "items": [
                {
                    "_components": [
                        {
                            "inlineProperty": "foo",
                            "entityType": "ExtractedThis",
                            "_refs": [
                                {
                                    "label": "nestedProperty",
                                    "position": 0,
                                    "value": "first",
                                },
                                {
                                    "label": "nestedProperty",
                                    "position": 1,
                                    "value": "second",
                                },
                            ],
                        },
                        {
                            "entityType": "PreventiveThis",
                            "_refs": [
                                {
                                    "label": "stableTargetId",
                                    "position": 0,
                                    "value": "bFQoRhcVH5DHUB",
                                }
                            ],
                        },
                    ],
                    "entityType": "MergedThis",
                    "identifier": "bFQoRhcVH5DHV1",
                }
            ],
            "total": 1,
        }
    ]
    graph = GraphConnector.get()
    result = graph.fetch_merged_items(
        query_string="my-query",
        identifier=Identifier.generate(99),
        entity_type=["MergedFoo", "MergedBar", "MergedBatz"],
        reference_filters=[
            ReferenceFilter(
                field=ReferenceFieldName("hadPrimarySource"),
                identifiers=[Identifier.generate(100)],
            )
        ],
        skip=10,
        limit=100,
    )

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "fetch_merged_items",
            filter_by_query_string=True,
            filter_by_identifier=True,
            filter_by_references=True,
            reference_fields=["hadPrimarySource"],
            anchor_field="hadPrimarySource",
            merged_labels=["MergedFoo", "MergedBar", "MergedBatz"],
        ),
        {
            "labels": [
                "MergedFoo",
                "MergedBar",
                "MergedBatz",
            ],
            "limit": 100,
            "query_string": "my-query",
            "reference_filters": [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [str(Identifier.generate(100))],
                }
            ],
            "reference_fields": ["hadPrimarySource"],
            "anchor_identifiers": [str(Identifier.generate(100))],
            "skip": 10,
            "identifier": "bFQoRhcVH5DHV1",
        },
        timeout=None,
    )

    assert result.one() == {
        "items": [
            {
                "_components": [
                    {
                        "entityType": "ExtractedThis",
                        "inlineProperty": "foo",
                        "nestedProperty": ["first", "second"],
                    },
                    {
                        "entityType": "PreventiveThis",
                        "stableTargetId": ["bFQoRhcVH5DHUB"],
                    },
                ],
                "entityType": "MergedThis",
                "identifier": "bFQoRhcVH5DHV1",
            }
        ],
        "total": 1,
    }


@pytest.mark.parametrize(
    (
        "query_parameters",
        "expected",
    ),
    [
        pytest.param(
            {
                "identifier": "thisIdDoesNotExist",
            },
            {"items": [], "total": 0},
            id="id-not-found",
        ),
        pytest.param(
            {
                "query_string": "this_search_term_is_not_findable",
            },
            {"items": [], "total": 0},
            id="search-not-found",
        ),
        pytest.param(
            {
                "limit": 1,
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "identifierInPrimarySource": "mex",
                                "entityType": "ExtractedPrimarySource",
                                "identifier": "00000000000001",
                                "title": [{"value": "MEx", "language": None}],
                                "stableTargetId": ["00000000000000"],
                                "hadPrimarySource": ["00000000000000"],
                            }
                        ],
                        "entityType": "MergedPrimarySource",
                        "identifier": "00000000000000",
                    }
                ],
                "total": 12,
            },
            id="no-filters",
        ),
        pytest.param(
            {
                "entity_type": ["MergedOrganization"],
                "limit": 1,
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "rorId": [],
                                "gndId": [],
                                "wikidataId": [],
                                "identifierInPrimarySource": "robert-koch-institute",
                                "viafId": [],
                                "geprisId": [],
                                "isniId": [],
                                "entityType": "ExtractedOrganization",
                                "identifier": "bFQoRhcVH5DHUE",
                                "stableTargetId": ["bFQoRhcVH5DHUF"],
                                "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                                "officialName": [
                                    {"value": "RKI", "language": "de"},
                                    {
                                        "value": "Robert Koch Institute",
                                        "language": "en",
                                    },
                                ],
                            }
                        ],
                        "entityType": "MergedOrganization",
                        "identifier": "bFQoRhcVH5DHUF",
                    }
                ],
                "total": 2,
            },
            id="entity-type-filter",
        ),
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=["bFQoRhcVH5DHUt"],
                    )
                ],
                "limit": 1,
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "entityType": "ExtractedOrganization",
                                "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                                "identifier": "bFQoRhcVH5DHUE",
                                "identifierInPrimarySource": "robert-koch-institute",
                                "stableTargetId": ["bFQoRhcVH5DHUF"],
                                "officialName": [
                                    {"value": "RKI", "language": "de"},
                                    {
                                        "value": "Robert Koch Institute",
                                        "language": "en",
                                    },
                                ],
                                "isniId": [],
                                "geprisId": [],
                                "gndId": [],
                                "rorId": [],
                                "viafId": [],
                                "wikidataId": [],
                            }
                        ],
                        "entityType": "MergedOrganization",
                        "identifier": "bFQoRhcVH5DHUF",
                    }
                ],
                "total": 3,
            },
            id="primary-source-filter",
        ),
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=[MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID],
                    )
                ],
                "limit": 1,
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "email": ["1.7@rki.de"],
                                "entityType": "AdditiveOrganizationalUnit",
                                "name": [{"language": "de", "value": "Abteilung 1.7"}],
                                "parentUnit": ["bFQoRhcVH5DHUx"],
                                "stableTargetId": ["StandaloneRule"],
                            },
                            {
                                "entityType": "PreventiveOrganizationalUnit",
                                "stableTargetId": ["StandaloneRule"],
                            },
                            {
                                "email": [],
                                "entityType": "SubtractiveOrganizationalUnit",
                                "stableTargetId": ["StandaloneRule"],
                            },
                            {
                                "entityType": "WorkflowOrganizationalUnit",
                                "forbiddenPublishingTarget": [],
                                "stableTargetId": [
                                    "StandaloneRule",
                                ],
                            },
                        ],
                        "entityType": "MergedOrganizationalUnit",
                        "identifier": "StandaloneRule",
                    }
                ],
                # the standalone rule item and the edited unit are both linked to editor
                "total": 2,
            },
            id="primary-source-mex-editor-filter",
        ),
        pytest.param(
            {
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=[
                            MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID,
                            "bFQoRhcVH5DHUr",  # ps-1
                        ],
                    )
                ],
                "limit": 1,
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "email": ["1.7@rki.de"],
                                "entityType": "AdditiveOrganizationalUnit",
                                "name": [{"language": "de", "value": "Abteilung 1.7"}],
                                "parentUnit": ["bFQoRhcVH5DHUx"],
                                "stableTargetId": ["StandaloneRule"],
                            },
                            {
                                "entityType": "PreventiveOrganizationalUnit",
                                "stableTargetId": ["StandaloneRule"],
                            },
                            {
                                "email": [],
                                "entityType": "SubtractiveOrganizationalUnit",
                                "stableTargetId": ["StandaloneRule"],
                            },
                            {
                                "entityType": "WorkflowOrganizationalUnit",
                                "forbiddenPublishingTarget": [],
                                "stableTargetId": ["StandaloneRule"],
                            },
                        ],
                        "entityType": "MergedOrganizationalUnit",
                        "identifier": "StandaloneRule",
                    }
                ],
                # 4 from ps-1 plus 2 items touched in editor (standalone rule item
                # and the edited unit) from mex-editor
                "total": 6,
            },
            id="filter-for-had-primary-sources-mex-editor-and-primary-source-ps-1",
        ),
        pytest.param(
            {
                "query_string": "Unit",
                "reference_filters": [
                    ReferenceFilter(
                        field=ReferenceFieldName("hadPrimarySource"),
                        identifiers=["bFQoRhcVH5DHUt"],
                    )
                ],
                "limit": 1,
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "email": [],
                                "entityType": "ExtractedOrganizationalUnit",
                                "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                                "identifier": "bFQoRhcVH5DHUw",
                                "identifierInPrimarySource": "ou-1",
                                "name": [{"value": "Unit 1", "language": "en"}],
                                "stableTargetId": ["bFQoRhcVH5DHUx"],
                                "unitOf": ["bFQoRhcVH5DHUv"],
                                "website": [{"url": "https://ou-1", "language": None}],
                            }
                        ],
                        "entityType": "MergedOrganizationalUnit",
                        "identifier": "bFQoRhcVH5DHUx",
                    }
                ],
                "total": 2,
            },
            id="primary-source-filter-with-query",
        ),
        pytest.param(
            {
                # without the quotes this might also match the second
                # contact point's email `help@contact-point.two`
                "query_string": '"info@contact-point.one"',
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "identifierInPrimarySource": "cp-1",
                                "email": ["info@contact-point.one"],
                                "entityType": "ExtractedContactPoint",
                                "identifier": "bFQoRhcVH5DHUA",
                                "stableTargetId": ["bFQoRhcVH5DHUB"],
                                "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                            }
                        ],
                        "entityType": "MergedContactPoint",
                        "identifier": "bFQoRhcVH5DHUB",
                    }
                ],
                "total": 1,
            },
            id="find-exact",
        ),
        pytest.param(
            {
                "query_string": "contact point",
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "identifierInPrimarySource": "cp-1",
                                "email": ["info@contact-point.one"],
                                "entityType": "ExtractedContactPoint",
                                "identifier": "bFQoRhcVH5DHUA",
                                "stableTargetId": ["bFQoRhcVH5DHUB"],
                                "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                            }
                        ],
                        "entityType": "MergedContactPoint",
                        "identifier": "bFQoRhcVH5DHUB",
                    },
                    {
                        "_components": [
                            {
                                "identifierInPrimarySource": "cp-2",
                                "email": ["help@contact-point.two"],
                                "entityType": "ExtractedContactPoint",
                                "identifier": "bFQoRhcVH5DHUC",
                                "stableTargetId": ["bFQoRhcVH5DHUD"],
                                "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                            }
                        ],
                        "entityType": "MergedContactPoint",
                        "identifier": "bFQoRhcVH5DHUD",
                    },
                ],
                "total": 2,
            },
            id="find-fuzzy",
        ),
        pytest.param(
            {
                "query_string": "RKI",
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "rorId": [],
                                "gndId": [],
                                "wikidataId": [],
                                "identifierInPrimarySource": "robert-koch-institute",
                                "viafId": [],
                                "geprisId": [],
                                "isniId": [],
                                "entityType": "ExtractedOrganization",
                                "identifier": "bFQoRhcVH5DHUE",
                                "stableTargetId": ["bFQoRhcVH5DHUF"],
                                "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                                "officialName": [
                                    {"value": "RKI", "language": "de"},
                                    {
                                        "value": "Robert Koch Institute",
                                        "language": "en",
                                    },
                                ],
                            },
                        ],
                        "entityType": "MergedOrganization",
                        "identifier": "bFQoRhcVH5DHUF",
                    },
                    {
                        "_components": [
                            {
                                "rorId": [],
                                "gndId": [],
                                "wikidataId": [],
                                "identifierInPrimarySource": "rki",
                                "viafId": [],
                                "geprisId": [],
                                "isniId": [],
                                "entityType": "ExtractedOrganization",
                                "identifier": "bFQoRhcVH5DHUu",
                                "stableTargetId": ["bFQoRhcVH5DHUv"],
                                "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                                "officialName": [
                                    {"value": "RKI", "language": "de"},
                                ],
                            },
                        ],
                        "entityType": "MergedOrganization",
                        "identifier": "bFQoRhcVH5DHUv",
                    },
                ],
                "total": 2,
            },
            id="find-Text",
        ),
        pytest.param(
            {
                "query_string": "Homepage",
            },
            {
                "items": [
                    {
                        "_components": [
                            {
                                "fundingProgram": [],
                                "identifierInPrimarySource": "a-1",
                                "start": ["2014-08-24"],
                                "theme": ["https://mex.rki.de/item/theme-11"],
                                "entityType": "ExtractedActivity",
                                "activityType": [],
                                "identifier": "bFQoRhcVH5DHUG",
                                "end": [],
                                "stableTargetId": ["bFQoRhcVH5DHUH"],
                                "hadPrimarySource": ["bFQoRhcVH5DHUr"],
                                "contact": [
                                    "bFQoRhcVH5DHUB",
                                    "bFQoRhcVH5DHUD",
                                    "bFQoRhcVH5DHUx",
                                ],
                                "responsibleUnit": ["bFQoRhcVH5DHUx"],
                                "title": [{"value": "Aktivität 1", "language": "de"}],
                                "abstract": [
                                    {"value": "An active activity.", "language": "en"},
                                    {
                                        "value": "Eng aktiv Aktivitéit.",
                                        "language": None,
                                    },
                                ],
                                "website": [
                                    {
                                        "title": "Activity Homepage",
                                        "url": "https://activity-1",
                                        "language": None,
                                    }
                                ],
                            }
                        ],
                        "entityType": "MergedActivity",
                        "identifier": "bFQoRhcVH5DHUH",
                    },
                    {
                        "_components": [
                            {
                                "identifierInPrimarySource": "ou-1.6",
                                "email": [],
                                "entityType": "ExtractedOrganizationalUnit",
                                "identifier": "bFQoRhcVH5DHUy",
                                "stableTargetId": ["bFQoRhcVH5DHUz"],
                                "hadPrimarySource": ["bFQoRhcVH5DHUt"],
                                "unitOf": ["bFQoRhcVH5DHUv"],
                                "name": [{"value": "Unit 1.6", "language": "en"}],
                            },
                            {
                                "email": [],
                                "entityType": "AdditiveOrganizationalUnit",
                                "stableTargetId": ["bFQoRhcVH5DHUz"],
                                "parentUnit": ["bFQoRhcVH5DHUx"],
                                "name": [{"value": "Abteilung 1.6", "language": "de"}],
                                "website": [
                                    {
                                        "title": "Unit Homepage",
                                        "url": "https://unit-1-6",
                                        "language": None,
                                    }
                                ],
                            },
                            {
                                "entityType": "PreventiveOrganizationalUnit",
                                "stableTargetId": ["bFQoRhcVH5DHUz"],
                            },
                            {
                                "email": [],
                                "entityType": "SubtractiveOrganizationalUnit",
                                "stableTargetId": ["bFQoRhcVH5DHUz"],
                                "name": [
                                    {
                                        "language": "en",
                                        "value": "Unit 1.6",
                                    },
                                ],
                            },
                            {
                                "entityType": "WorkflowOrganizationalUnit",
                                "forbiddenPublishingTarget": [],
                                "stableTargetId": [
                                    "bFQoRhcVH5DHUz",
                                ],
                            },
                        ],
                        "entityType": "MergedOrganizationalUnit",
                        "identifier": "bFQoRhcVH5DHUz",
                    },
                ],
                "total": 2,
            },
            id="find-Link",
        ),
    ],
)
@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_fetch_merged_items(
    query_parameters: dict[str, Any],
    expected: dict[str, Any],
) -> None:
    query_parameter_defaults: dict[str, Any] = {
        "query_string": None,
        "identifier": None,
        "entity_type": None,
        "reference_filters": None,
        "skip": 0,
        "limit": 10,
    }
    query_kwargs = query_parameter_defaults | query_parameters
    graph = GraphConnector.get()

    result = graph.fetch_merged_items(**query_kwargs)

    assert result.one() == expected


@pytest.mark.parametrize(
    ("query_string", "entity_type", "expected_identifiers"),
    [
        pytest.param(
            "Homepage",
            None,
            ["bFQoRhcVH5DHUH", "bFQoRhcVH5DHUz"],
            id="all-types",
        ),
        pytest.param(
            "Homepage",
            ["MergedOrganizationalUnit"],
            ["bFQoRhcVH5DHUz"],
            id="narrowed-to-units",
        ),
        pytest.param(
            "Homepage",
            ["MergedPerson"],
            [],
            id="narrowed-to-type-without-hits",
        ),
        pytest.param(
            # `Abteilung 1.6` only lives on the additive rule of `unit_2`, and
            # `Abteilung 1.7` on a rule for an item without extracted components
            "Abteilung",
            ["MergedOrganizationalUnit"],
            ["StandaloneRule", "bFQoRhcVH5DHUz"],
            id="hit-on-rule-component",
        ),
    ],
)
@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_fetch_merged_items_search_with_entity_type(
    query_string: str,
    entity_type: list[str] | None,
    expected_identifiers: list[str],
) -> None:
    graph = GraphConnector.get()

    result = graph.fetch_merged_items(
        query_string=query_string,
        identifier=None,
        entity_type=entity_type,
        reference_filters=None,
        skip=0,
        limit=10,
    ).one()

    assert [item["identifier"] for item in result["items"]] == expected_identifiers
    assert result["total"] == len(expected_identifiers)


@pytest.mark.integration
def test_fetch_merged_items_reference_filter_combination_across_components(
    loaded_dummy_data: DummyData,
) -> None:
    # when multiple reference filters are combined (AND), the references may live on
    # different components of the same merged item: `unit_2` carries its
    # `hadPrimarySource` on the extracted component, while `parentUnit` was added by
    # an editor via an additive rule. each filter matches the merged item on its own,
    # so their AND-combination must match it too.
    unit_1 = loaded_dummy_data["unit_1"]
    unit_2 = loaded_dummy_data["unit_2"]
    primary_source_2 = loaded_dummy_data["primary_source_2"]
    graph = GraphConnector.get()

    parent_unit_filter = ReferenceFilter(
        field=ReferenceFieldName("parentUnit"),
        identifiers=[unit_1.stableTargetId],  # only on unit_2's additive rule
    )
    primary_source_filter = ReferenceFilter(
        field=ReferenceFieldName("hadPrimarySource"),
        identifiers=[primary_source_2.stableTargetId],  # only on unit_2's extracted
    )

    # sanity check: each filter matches the merged unit on its own
    for reference_filter in (parent_unit_filter, primary_source_filter):
        result = graph.fetch_merged_items(
            query_string=None,
            identifier=None,
            entity_type=None,
            reference_filters=[reference_filter],
            skip=0,
            limit=10,
        ).one()
        identifiers = [item["identifier"] for item in result["items"]]
        assert str(unit_2.stableTargetId) in identifiers, reference_filter

    # combining the rule-added `parentUnit` filter with the extracted
    # `hadPrimarySource` filter must still match the merged unit -- and only it
    result = graph.fetch_merged_items(
        query_string=None,
        identifier=None,
        entity_type=None,
        reference_filters=[parent_unit_filter, primary_source_filter],
        skip=0,
        limit=10,
    ).one()
    assert result["total"] == 1
    assert [item["identifier"] for item in result["items"]] == [
        str(unit_2.stableTargetId)
    ]


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_fetch_identities(mocked_graph: MockedGraph) -> None:
    graph = GraphConnector.get()
    graph.fetch_identities(stable_target_id=Identifier.generate(99))

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "fetch_identities",
            filter_by_had_primary_source=False,
            filter_by_identifier_in_primary_source=False,
            filter_by_stable_target_id=True,
        ),
        {
            "had_primary_source": None,
            "identifier_in_primary_source": None,
            "stable_target_id": Identifier.generate(99),
            "limit": 1000,
        },
        timeout=None,
    )

    graph.fetch_identities(
        had_primary_source=Identifier.generate(101),
        identifier_in_primary_source="one",
    )

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "fetch_identities",
            filter_by_had_primary_source=True,
            filter_by_identifier_in_primary_source=True,
            filter_by_stable_target_id=False,
        ),
        {
            "had_primary_source": Identifier.generate(101),
            "identifier_in_primary_source": "one",
            "stable_target_id": None,
            "limit": 1000,
        },
        timeout=None,
    )

    graph.fetch_identities(identifier_in_primary_source="two")

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "fetch_identities",
            filter_by_had_primary_source=False,
            filter_by_identifier_in_primary_source=True,
            filter_by_stable_target_id=False,
        ),
        {
            "had_primary_source": None,
            "identifier_in_primary_source": "two",
            "stable_target_id": None,
            "limit": 1000,
        },
        timeout=None,
    )


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_exists_item(
    mocked_graph: MockedGraph,
    monkeypatch: MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        connector_module,
        "ALL_MODEL_CLASSES_BY_NAME",
        {"MergedFoo": Mock(), "MergedBar": Mock(), "MergedBatz": Mock()},
    )
    mocked_graph.return_value = [{"exists": True}]

    graph = GraphConnector.get()
    graph.exists_item(Identifier.generate(99), ["MergedFoo"])

    assert mocked_graph.call_args_list[-1] == call(
        call(
            "exists_item",
            node_labels=["MergedFoo"],
        ),
        {"identifier": Identifier.generate(99)},
        timeout=None,
    )


@pytest.mark.parametrize(
    ("stable_target_id", "entity_types", "exists"),
    [
        pytest.param(
            "bFQoRhcVH5DHUB",
            ["MergedContactPoint"],
            True,
            id="found-with-type",
        ),
        pytest.param(
            "bFQoRhcVH5DHUB",
            ["MergedPerson", "MergedContactPoint"],
            True,
            id="found-multiple-types",
        ),
        pytest.param(
            "bFQoRhcVH5DHUB",
            ["MergedActivity"],
            False,
            id="missed-due-to-filter",
        ),
        pytest.param(
            "thisIdDoesNotExist",
            ["MergedActivity"],
            False,
            id="missed-due-to-id",
        ),
    ],
)
@pytest.mark.usefixtures("loaded_dummy_data")
@pytest.mark.integration
def test_graph_exists_item(
    stable_target_id: Identifier,
    entity_types: list[str],
    exists: bool,  # noqa: FBT001
) -> None:
    graph = GraphConnector.get()

    assert graph.exists_item(stable_target_id, entity_types) == exists


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_run_ingest_in_transaction_rule_set(
    mocked_graph: MockedGraph,
    dummy_data: DummyData,
    organizational_unit_rule_set_ingest_result: list[list[dict[str, Any]]],
    organizational_unit_rule_set_ingest_call_expectation: list[object],
) -> None:
    mocked_graph.side_effect = organizational_unit_rule_set_ingest_result
    graph = GraphConnector.get()

    with graph.driver.session() as session, session.begin_transaction() as tx:
        graph._run_ingest_in_transaction(
            tx,
            dummy_data["unit_2_rule_set"],
        )

    assert (
        mocked_graph.call_args_list
        == organizational_unit_rule_set_ingest_call_expectation
    )


@pytest.mark.integration
def test_graph_merge_rule_edges_fails_inconsistent(
    loaded_dummy_data: DummyData,
) -> None:
    graph = GraphConnector.get()
    consistent_org = ExtractedOrganization(
        identifierInPrimarySource="10000000",
        hadPrimarySource=loaded_dummy_data["primary_source_2"].stableTargetId,
        officialName=[Text(value="Consistent Org", language=TextLanguage.EN)],
    )
    inconsistent_unit = ExtractedOrganizationalUnit(
        identifierInPrimarySource="199999",
        hadPrimarySource="whatPrimarySource",  # inconsistent identifier
        name=[Text(value="Inconsistent Unit", language=TextLanguage.EN)],
        unitOf=[
            loaded_dummy_data["organization_1"].stableTargetId,  # consistent identifier
            "whatOrganizationalUnit",  # inconsistent identifier
            consistent_org.stableTargetId,  # consistent identifier
        ],
    )

    with pytest.raises(
        IngestionError,
        match=re.escape(
            "IngestionError: Could not merge "
            "ExtractedOrganizationalUnit(stableTargetId='bFQoRhcVH5DHUL', ...)"
        ),
    ):
        deque(graph.ingest_items([consistent_org, inconsistent_unit]))


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_ingests_rule_set(
    mocked_graph: MockedGraph,
    dummy_data: DummyData,
    organizational_unit_rule_set_ingest_result: list[list[dict[str, Any]]],
    organizational_unit_rule_set_ingest_call_expectation: list[Any],
) -> None:
    mocked_graph.side_effect = [
        [{"superseded": []}],
        *organizational_unit_rule_set_ingest_result,
    ]

    graph = GraphConnector.get()
    rule_set = dummy_data["unit_2_rule_set"]
    deque(graph.ingest_items([rule_set]))

    assert mocked_graph.call_args_list == [
        call(
            call("fetch_superseded_items"),
            {
                "identifiers": [
                    str(rule_set.stableTargetId),
                    str(rule_set.additive.parentUnit),
                ]
            },
        ),
        *organizational_unit_rule_set_ingest_call_expectation,
    ]


def test_mocked_graph_ingest_rejects_superseded_by(
    mocked_graph: MockedGraph,
) -> None:
    rule_set = OrganizationRuleSetResponse(
        stableTargetId=MergedOrganizationIdentifier("goneritem00000"),
        additive=AdditiveOrganization(
            supersededBy=MergedOrganizationIdentifier("keeperitem0000")
        ),
    )
    graph = GraphConnector.get()

    with pytest.raises(
        SupersededItemError, match="supersededBy can only be set by merging items"
    ):
        deque(graph.ingest_items([rule_set]))

    # nothing was written, not even the check for superseded items ran
    assert mocked_graph.call_args_list == []


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_ingest_rejects_superseded_target(
    mocked_graph: MockedGraph,
) -> None:
    mocked_graph.side_effect = [
        [
            {
                "superseded": [
                    {"identifier": "goneritem00000", "supersededBy": "keeperitem0000"}
                ]
            }
        ],
    ]
    rule_set = OrganizationRuleSetResponse(
        stableTargetId=MergedOrganizationIdentifier("goneritem00000"),
    )
    graph = GraphConnector.get()

    with pytest.raises(
        SupersededItemError,
        match=re.escape(
            "OrganizationRuleSetResponse(stableTargetId='goneritem00000', ...) cannot be "
            "edited, because it was merged into keeperitem0000, edit that item instead"
        ),
    ) as raised:
        deque(graph.ingest_items([rule_set]))
    assert not raised.value.is_retryable()

    # only the check ran, nothing was ingested
    assert mocked_graph.call_args_list == [
        call(call("fetch_superseded_items"), {"identifiers": ["goneritem00000"]})
    ]


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_ingest_forgets_stale_identity_of_superseded_target(
    mocked_graph: MockedGraph,
) -> None:
    unit = ExtractedOrganizationalUnit(
        identifierInPrimarySource="unit",
        hadPrimarySource=MergedPrimarySourceIdentifier("primarysource0"),
        name=[Text(value="Unit")],
    )
    stale_target_id = str(unit.stableTargetId)
    cache = get_cache_connector()
    cache_key = get_identity_cache_key("primarysource0", "unit")
    cache.set_value(cache_key, unit)
    mocked_graph.side_effect = [
        [
            {
                "superseded": [
                    {"identifier": stale_target_id, "supersededBy": "keeperitem0000"}
                ]
            }
        ],
    ]
    graph = GraphConnector.get()

    with pytest.raises(
        SupersededItemError,
        match=re.escape(
            f"ExtractedOrganizationalUnit(stableTargetId='{stale_target_id}', ...) "
            "has a stale identity, because it was merged into keeperitem0000, the "
            "identity was reset, so assigning it again resolves to that item"
        ),
    ) as raised:
        deque(graph.ingest_items([unit]))
    assert raised.value.is_retryable()

    # the stale entry was deleted, so the next lookup goes to the identity source
    assert cache.get_value(cache_key) is None


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_ingest_rejects_superseded_references(
    mocked_graph: MockedGraph,
) -> None:
    mocked_graph.side_effect = [
        [
            {
                "superseded": [
                    {"identifier": "goneritem00002", "supersededBy": "keeperitem0000"},
                    {"identifier": "goneritem00001", "supersededBy": "keeperitem0000"},
                ]
            }
        ],
    ]
    unit = ExtractedOrganizationalUnit(
        identifierInPrimarySource="unit",
        hadPrimarySource=MergedPrimarySourceIdentifier("primarysource0"),
        name=[Text(value="Unit")],
        parentUnit=MergedOrganizationalUnitIdentifier("goneritem00001"),
        unitOf=[
            MergedOrganizationIdentifier("goneritem00002"),
            MergedOrganizationIdentifier("otheritem00000"),
        ],
    )
    graph = GraphConnector.get()

    with pytest.raises(
        SupersededItemError,
        match=re.escape(
            "goneritem00001 cannot be referenced, because it was merged into keeperitem0000, "
            "reference that item instead. "
            "goneritem00002 cannot be referenced, because it was merged into keeperitem0000, "
            "reference that item instead"
        ),
    ) as raised:
        deque(graph.ingest_items([unit]))
    assert not raised.value.is_retryable()

    assert mocked_graph.call_args_list == [
        call(
            call("fetch_superseded_items"),
            {
                "identifiers": [
                    str(unit.stableTargetId),
                    "primarysource0",
                    "goneritem00001",
                    "goneritem00002",
                    "otheritem00000",
                ]
            },
        )
    ]


def test_mocked_graph_ingests_extracted_models(
    mocked_graph: MockedGraph,
    dummy_data: DummyData,
) -> None:
    ingest_results: list[list[dict[str, Any]]] = [
        [
            {
                "identifier": dummy_data["primary_source_1"].identifier,
                "stableTargetId": dummy_data["primary_source_1"].stableTargetId,
                "entityType": "ExtractedPrimarySource",
                "linkRels": [
                    {
                        "nodeProps": {"identifier": "00000000000000"},
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    }
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "Primary Source One", "language": "en"},
                        "edgeLabel": "title",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    }
                ],
                "nodeProps": {
                    "identifierInPrimarySource": "ps-1",
                    "identifier": dummy_data["primary_source_1"].identifier,
                },
            }
        ],
        [
            {
                "identifier": dummy_data["primary_source_2"].identifier,
                "stableTargetId": dummy_data["primary_source_2"].stableTargetId,
                "entityType": "ExtractedPrimarySource",
                "linkRels": [
                    {
                        "nodeProps": {"identifier": "00000000000000"},
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    }
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "Primary Source Two", "language": "en"},
                        "edgeLabel": "title",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    }
                ],
                "nodeProps": {
                    "identifierInPrimarySource": "ps-2",
                    "identifier": dummy_data["primary_source_2"].identifier,
                    "version": "Cool Version v2.13",
                },
            }
        ],
        [
            {
                "identifier": dummy_data["contact_point_1"].identifier,
                "stableTargetId": dummy_data["contact_point_1"].stableTargetId,
                "entityType": "ExtractedContactPoint",
                "linkRels": [
                    {
                        "nodeProps": {
                            "identifier": dummy_data["primary_source_1"].stableTargetId
                        },
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    }
                ],
                "nodeProps": {
                    "identifierInPrimarySource": "cp-1",
                    "email": ["info@contact-point.one"],
                    "identifier": dummy_data["contact_point_1"].identifier,
                },
            }
        ],
        [
            {
                "identifier": dummy_data["contact_point_2"].identifier,
                "stableTargetId": dummy_data["contact_point_2"].stableTargetId,
                "entityType": "ExtractedContactPoint",
                "linkRels": [
                    {
                        "nodeProps": {
                            "identifier": dummy_data["primary_source_1"].stableTargetId
                        },
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    }
                ],
                "nodeProps": {
                    "identifierInPrimarySource": "cp-2",
                    "email": ["help@contact-point.two"],
                    "identifier": dummy_data["contact_point_2"].identifier,
                },
            }
        ],
        [
            {
                "identifier": dummy_data["organization_1"].identifier,
                "stableTargetId": dummy_data["organization_1"].stableTargetId,
                "entityType": "ExtractedOrganization",
                "linkRels": [
                    {
                        "nodeProps": {
                            "identifier": dummy_data["primary_source_1"].stableTargetId
                        },
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    }
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "RKI", "language": "de"},
                        "edgeLabel": "officialName",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    },
                ],
                "nodeProps": {
                    "rorId": [],
                    "identifierInPrimarySource": "rki",
                    "gndId": [],
                    "wikidataId": [],
                    "geprisId": [],
                    "viafId": [],
                    "isniId": [],
                    "identifier": dummy_data["organization_1"].identifier,
                },
            }
        ],
        [
            {
                "identifier": dummy_data["organization_2"].identifier,
                "stableTargetId": dummy_data["organization_2"].stableTargetId,
                "entityType": "ExtractedOrganization",
                "linkRels": [
                    {
                        "nodeProps": {
                            "identifier": dummy_data["primary_source_2"].stableTargetId
                        },
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    }
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "RKI", "language": "de"},
                        "edgeLabel": "officialName",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    },
                    {
                        "nodeProps": {
                            "value": "Robert Koch Institute",
                            "language": "en",
                        },
                        "edgeLabel": "officialName",
                        "edgeProps": {"position": 1},
                        "nodeLabels": ["Text"],
                    },
                ],
                "nodeProps": {
                    "rorId": [],
                    "identifierInPrimarySource": "robert-koch-institute",
                    "gndId": [],
                    "wikidataId": [],
                    "geprisId": [],
                    "viafId": [],
                    "isniId": [],
                    "identifier": dummy_data["organization_2"].identifier,
                },
            }
        ],
        [
            {
                "identifier": dummy_data["unit_1"].identifier,
                "stableTargetId": dummy_data["unit_1"].stableTargetId,
                "entityType": "ExtractedOrganizationalUnit",
                "linkRels": [
                    {
                        "nodeProps": {
                            "identifier": dummy_data["primary_source_2"].stableTargetId
                        },
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    },
                    {
                        "nodeProps": {
                            "identifier": dummy_data["organization_1"].stableTargetId
                        },
                        "edgeLabel": "unitOf",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedOrganization"],
                    },
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "Unit 1", "language": "en"},
                        "edgeLabel": "name",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    },
                    {
                        "nodeProps": {"url": "https://ou-1"},
                        "edgeLabel": "website",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Link"],
                    },
                ],
                "nodeProps": {
                    "identifierInPrimarySource": "ou-1",
                    "email": [],
                    "identifier": dummy_data["unit_1"].identifier,
                },
            }
        ],
        [
            {
                "identifier": dummy_data["unit_2"].identifier,
                "stableTargetId": dummy_data["unit_2"].stableTargetId,
                "entityType": "ExtractedOrganizationalUnit",
                "linkRels": [
                    {
                        "nodeProps": {
                            "identifier": dummy_data["primary_source_2"].stableTargetId
                        },
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    },
                    {
                        "nodeProps": {
                            "identifier": dummy_data["organization_1"].stableTargetId
                        },
                        "edgeLabel": "unitOf",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedOrganization"],
                    },
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "Unit 1.6", "language": "en"},
                        "edgeLabel": "name",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    }
                ],
                "nodeProps": {
                    "identifierInPrimarySource": "ou-1.6",
                    "email": [],
                    "identifier": dummy_data["unit_2"].identifier,
                },
            }
        ],
        [
            {
                "identifier": dummy_data["activity_1"].identifier,
                "stableTargetId": dummy_data["activity_1"].stableTargetId,
                "entityType": "ExtractedActivity",
                "linkRels": [
                    {
                        "nodeProps": {
                            "identifier": dummy_data["contact_point_1"].stableTargetId
                        },
                        "edgeLabel": "contact",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedContactPoint"],
                    },
                    {
                        "nodeProps": {
                            "identifier": dummy_data["contact_point_2"].stableTargetId
                        },
                        "edgeLabel": "contact",
                        "edgeProps": {"position": 1},
                        "nodeLabels": ["MergedContactPoint"],
                    },
                    {
                        "nodeProps": {
                            "identifier": dummy_data["unit_1"].stableTargetId
                        },
                        "edgeLabel": "contact",
                        "edgeProps": {"position": 2},
                        "nodeLabels": ["MergedOrganizationalUnit"],
                    },
                    {
                        "nodeProps": {
                            "identifier": dummy_data["primary_source_1"].stableTargetId
                        },
                        "edgeLabel": "hadPrimarySource",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedPrimarySource"],
                    },
                    {
                        "nodeProps": {
                            "identifier": dummy_data["unit_1"].stableTargetId
                        },
                        "edgeLabel": "responsibleUnit",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["MergedOrganizationalUnit"],
                    },
                ],
                "createRels": [
                    {
                        "nodeProps": {"value": "An active activity.", "language": "en"},
                        "edgeLabel": "abstract",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    },
                    {
                        "nodeProps": {"value": "Eng aktiv Aktivitéit."},
                        "edgeLabel": "abstract",
                        "edgeProps": {"position": 1},
                        "nodeLabels": ["Text"],
                    },
                    {
                        "nodeProps": {"value": "Aktivität 1", "language": "de"},
                        "edgeLabel": "title",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Text"],
                    },
                    {
                        "nodeProps": {
                            "title": "Activity Homepage",
                            "url": "https://activity-1",
                        },
                        "edgeLabel": "website",
                        "edgeProps": {"position": 0},
                        "nodeLabels": ["Link"],
                    },
                ],
                "nodeProps": {
                    "fundingProgram": [],
                    "identifierInPrimarySource": "a-1",
                    "start": ["2014-08-24"],
                    "theme": ["https://mex.rki.de/item/theme-11"],
                    "activityType": [],
                    "identifier": dummy_data["activity_1"].identifier,
                    "end": [],
                },
            }
        ],
    ]
    # every ingestion is preceded by the check for superseded merged items
    no_superseded: list[dict[str, Any]] = [{"superseded": []}]
    mocked_graph.side_effect = [
        result
        for ingest_result in ingest_results
        for result in (no_superseded, ingest_result)
    ]
    graph = GraphConnector.get()
    extracted_models = [
        v for v in dummy_data.values() if isinstance(v, AnyExtractedModel)
    ]
    deque(graph.ingest_items(extracted_models))
    assert len(mocked_graph.call_args_list) == 2 * len(extracted_models)


@pytest.mark.integration
def test_graph_merge_items_preconditions_pass(loaded_dummy_data: DummyData) -> None:
    graph = GraphConnector.get()
    # `stableTargetId` is computed by the identity provider on every access, so the
    # goner's id has to be captured before the merge re-points it at the keeper
    extracted_identifier = str(loaded_dummy_data["organization_1"].identifier)
    goner_identifier = str(loaded_dummy_data["organization_1"].stableTargetId)
    keeper_identifier = str(loaded_dummy_data["organization_2"].stableTargetId)
    goner = create_merged_item(
        loaded_dummy_data["organization_1"].stableTargetId,
        [loaded_dummy_data["organization_1"]],
        None,
        Validation.STRICT,
    )
    keeper = create_merged_item(
        loaded_dummy_data["organization_2"].stableTargetId,
        [loaded_dummy_data["organization_2"]],
        None,
        Validation.STRICT,
    )

    graph.merge_items(goner, keeper)

    # the goner's extracted item now belongs to the keeper instead of the goner
    stable_target_id_edges = {
        (edge["start"], edge["end"])
        for edge in get_graph()
        if edge.get("label") == "stableTargetId"
    }
    assert (extracted_identifier, keeper_identifier) in stable_target_id_edges
    assert (extracted_identifier, goner_identifier) not in stable_target_id_edges

    # the goner's rule set carries nothing but the reference to the keeper
    rule_set = graph.fetch_rule_set_response(goner_identifier).one()
    assert rule_set["additive"]["supersededBy"] == [keeper_identifier]


@pytest.mark.integration
def test_graph_merge_items_relinks_references_and_migrates_rules(
    loaded_dummy_data: DummyData,
) -> None:
    graph = GraphConnector.get()
    goner_id = loaded_dummy_data["organization_1"].stableTargetId
    keeper_id = loaded_dummy_data["organization_2"].stableTargetId
    primary_source_id = loaded_dummy_data["primary_source_1"].stableTargetId
    unit_1_id = loaded_dummy_data["unit_1"].stableTargetId
    deque(
        graph.ingest_items(
            [
                OrganizationRuleSetResponse(
                    additive=AdditiveOrganization(
                        alternativeName=[Text(value="Goner Alias")]
                    ),
                    preventive=PreventiveOrganization(officialName=[primary_source_id]),
                    stableTargetId=goner_id,
                ),
                OrganizationRuleSetResponse(
                    additive=AdditiveOrganization(
                        alternativeName=[Text(value="Keeper Alias")]
                    ),
                    stableTargetId=keeper_id,
                ),
                # a third item whose rules reference both merge participants
                OrganizationalUnitRuleSetResponse(
                    additive=AdditiveOrganizationalUnit(unitOf=[goner_id, keeper_id]),
                    stableTargetId=unit_1_id,
                ),
            ]
        )
    )
    goner, keeper = _create_merge_participants(loaded_dummy_data)

    graph.merge_items(goner, keeper)

    # extracted items of other merged items now reference the keeper
    extracted_units = graph.fetch_extracted_items(
        query_string=None,
        identifier=None,
        entity_type=["ExtractedOrganizationalUnit"],
        reference_filters=None,
        skip=0,
        limit=10,
    ).one()["items"]
    assert [unit["unitOf"] for unit in extracted_units] == [
        [str(keeper_id)],
        [str(keeper_id)],
    ]

    # rules of other merged items are redirected and de-duplicated
    unit_rule_set = cast(
        "OrganizationalUnitRuleSetResponse",
        transform_raw_rule_set_to_rule_set_response(
            graph.fetch_rule_set_response(str(unit_1_id)).one()
        ),
    )
    assert unit_rule_set.additive.unitOf == [keeper_id]

    # the goner's rule values were appended to the keeper's rule set, and the
    # preventive value survives because its primary source now feeds the keeper
    keeper_rule_set = cast(
        "OrganizationRuleSetResponse",
        transform_raw_rule_set_to_rule_set_response(
            graph.fetch_rule_set_response(str(keeper_id)).one()
        ),
    )
    assert [text.value for text in keeper_rule_set.additive.alternativeName] == [
        "Keeper Alias",
        "Goner Alias",
    ]
    assert keeper_rule_set.preventive.officialName == [primary_source_id]


@pytest.mark.integration
def test_graph_fetch_items_referencing_paginates(
    loaded_dummy_data: DummyData,
) -> None:
    graph = GraphConnector.get()
    goner, _ = _create_merge_participants(loaded_dummy_data)

    with graph.driver.session() as session, session.begin_transaction() as tx:
        items = graph._fetch_items_referencing_tx(tx, goner, page_size=1)

    # both units reference organization_1, so a page size of one needs two pages
    assert sorted(str(item["identifier"]) for item in items) == sorted(
        [
            str(loaded_dummy_data["unit_1"].stableTargetId),
            str(loaded_dummy_data["unit_2"].stableTargetId),
        ]
    )


def _create_merge_participants(
    dummy_data: DummyData,
) -> tuple[AnyMergedModel, AnyMergedModel]:
    """Return organization_1 as goner and organization_2 as keeper."""
    return tuple(  # type: ignore[return-value]
        create_merged_item(
            dummy_data[name].stableTargetId,
            [dummy_data[name]],
            None,
            Validation.STRICT,
        )
        for name in ("organization_1", "organization_2")
    )


def _sabotage_relinking(*_: Any, **__: Any) -> None:  # noqa: ANN401
    """Stand in for a relinking step that misses every reference to the goner."""


def _sabotage_tombstone(
    goner: AnyMergedModel, keeper: AnyMergedModel
) -> OrganizationRuleSetResponse:
    """Stand in for a tombstone that still carries a value of its own."""
    return OrganizationRuleSetResponse(
        additive=AdditiveOrganization(
            officialName=[Text(value="Leftover")],
            supersededBy=MergedOrganizationIdentifier(keeper.identifier),
        ),
        stableTargetId=MergedOrganizationIdentifier(goner.identifier),
    )


@pytest.mark.integration
@pytest.mark.parametrize(
    ("target", "sabotage", "expected"),
    [
        (
            "GraphConnector._relink_referencing_items_tx",
            _sabotage_relinking,
            "Merging postcondition check failed. Violated: no_dangling_references",
        ),
        (
            "build_tombstone_rule_set",
            _sabotage_tombstone,
            "Merging postcondition check failed. Invalid tombstone for MergedItem",
        ),
    ],
    ids=["dangling-references", "leftover-values"],
)
def test_graph_merge_items_rolls_back_unclean_tombstone(
    monkeypatch: MonkeyPatch,
    loaded_dummy_data: DummyData,
    target: str,
    sabotage: Any,  # noqa: ANN401
    expected: str,
) -> None:
    graph = GraphConnector.get()
    goner, keeper = _create_merge_participants(loaded_dummy_data)
    graph_before = get_graph()
    owner, _, attribute = target.rpartition(".")
    monkeypatch.setattr(
        getattr(connector_module, owner) if owner else connector_module,
        attribute,
        sabotage,
    )

    with pytest.raises(MergingError, match=re.escape(expected)):
        graph.merge_items(goner, keeper)

    # the whole merge was rolled back, the goner is not superseded
    assert get_graph() == graph_before


@pytest.mark.integration
def test_graph_merge_items_resets_identity_cache(
    loaded_dummy_data: DummyData,
) -> None:
    graph = GraphConnector.get()
    cache = get_cache_connector()
    provider = GraphIdentityProvider.get()

    goner_extracted = loaded_dummy_data["organization_1"]
    keeper_extracted = loaded_dummy_data["organization_2"]

    # warm the cache with the goner's stable target id
    identity = provider.assign(
        goner_extracted.hadPrimarySource,
        goner_extracted.identifierInPrimarySource,
    )
    assert identity.stableTargetId == goner_extracted.stableTargetId
    cache_key = get_identity_cache_key(
        goner_extracted.hadPrimarySource,
        goner_extracted.identifierInPrimarySource,
    )
    assert cache.get_value(cache_key) is not None

    goner = create_merged_item(
        goner_extracted.stableTargetId, [goner_extracted], None, Validation.STRICT
    )
    keeper = create_merged_item(
        keeper_extracted.stableTargetId, [keeper_extracted], None, Validation.STRICT
    )
    graph.merge_items(goner, keeper)

    assert cache.get_value(cache_key) is None
    # the next lookup resolves to the keeper, so extractors stop resurrecting the goner
    assert (
        provider.assign(
            goner_extracted.hadPrimarySource,
            goner_extracted.identifierInPrimarySource,
        ).stableTargetId
        == keeper_extracted.stableTargetId
    )


@pytest.mark.integration
def test_graph_ingest_heals_stale_identity_after_merge(
    loaded_dummy_data: DummyData,
) -> None:
    graph = GraphConnector.get()
    cache = get_cache_connector()
    goner_extracted = loaded_dummy_data["organization_1"]
    keeper_extracted = loaded_dummy_data["organization_2"]
    stale_identity = GraphIdentityProvider.get().assign(
        goner_extracted.hadPrimarySource,
        goner_extracted.identifierInPrimarySource,
    )
    goner_id = goner_extracted.stableTargetId
    keeper_id = keeper_extracted.stableTargetId
    goner = create_merged_item(goner_id, [goner_extracted], None, Validation.STRICT)
    keeper = create_merged_item(keeper_id, [keeper_extracted], None, Validation.STRICT)
    graph.merge_items(goner, keeper)

    # simulate a lookup that re-cached the goner after the merge reset the cache
    cache_key = get_identity_cache_key(
        goner_extracted.hadPrimarySource,
        goner_extracted.identifierInPrimarySource,
    )
    cache.set_value(cache_key, stale_identity)
    assert goner_extracted.stableTargetId == goner_id

    # the first attempt is rejected and deletes the stale entry
    with pytest.raises(SupersededItemError, match="has a stale identity") as raised:
        deque(graph.ingest_items([goner_extracted]))
    assert raised.value.is_retryable()
    assert cache.get_value(cache_key) is None

    # `stableTargetId` is computed on every access, so assigning it again lands on the keeper
    assert goner_extracted.stableTargetId == keeper_id
    deque(graph.ingest_items([goner_extracted]))


@pytest.mark.integration
def test_graph_merge_items_survives_failing_identity_cache_reset(
    loaded_dummy_data: DummyData,
    monkeypatch: MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def failing_reset(_: list[Any]) -> None:
        msg = "valkey is unreachable"
        raise ValkeyError(msg)

    monkeypatch.setattr(connector_module, "reset_identity_cache", failing_reset)
    graph = GraphConnector.get()
    goner_extracted = loaded_dummy_data["organization_1"]
    keeper_extracted = loaded_dummy_data["organization_2"]
    goner_id = goner_extracted.stableTargetId
    keeper_id = keeper_extracted.stableTargetId
    goner = create_merged_item(goner_id, [goner_extracted], None, Validation.STRICT)
    keeper = create_merged_item(keeper_id, [keeper_extracted], None, Validation.STRICT)

    # the committed merge is not reported as failed
    graph.merge_items(goner, keeper)

    assert "could not reset identity cache" in caplog.text
    rule_set = transform_raw_rule_set_to_rule_set_response(
        graph.fetch_rule_set_response(str(goner_id)).one()
    )
    assert rule_set.additive.supersededBy == keeper_id


@pytest.mark.integration
@pytest.mark.parametrize(
    ("max_referencing_items", "expected_failed"),
    [
        pytest.param(
            1,
            "Merging precondition check failed. "
            "Violated: goner_referencing_items_within_limit",
            id="too many referencing items",
        ),
        pytest.param(2, None, id="referencing items within limit"),
    ],
)
def test_graph_merge_items_limits_referencing_items(
    loaded_dummy_data: DummyData,
    monkeypatch: MonkeyPatch,
    settings: BackendSettings,
    max_referencing_items: int,
    expected_failed: str | None,
) -> None:
    # organization_1 is referenced by unit_1 and unit_2
    monkeypatch.setattr(settings, "merge_max_referencing_items", max_referencing_items)
    graph = GraphConnector.get()
    goner_id = loaded_dummy_data["organization_1"].stableTargetId
    keeper_id = loaded_dummy_data["organization_2"].stableTargetId
    goner = create_merged_item(
        goner_id, [loaded_dummy_data["organization_1"]], None, Validation.STRICT
    )
    keeper = create_merged_item(
        keeper_id, [loaded_dummy_data["organization_2"]], None, Validation.STRICT
    )

    if expected_failed is None:
        graph.merge_items(goner, keeper)
        rule_set = transform_raw_rule_set_to_rule_set_response(
            graph.fetch_rule_set_response(str(goner_id)).one()
        )
        assert rule_set.additive.supersededBy == keeper_id
        return

    with pytest.raises(MergingError, match=re.escape(expected_failed)):
        graph.merge_items(goner, keeper)
    # nothing was merged
    assert graph.fetch_rule_set_response(str(goner_id)).one_or_none() is None


@pytest.mark.usefixtures("mocked_graph")
@pytest.mark.parametrize(
    ("error", "retryable"),
    [
        pytest.param(TransientError("deadlock"), True, id="transient"),
        pytest.param(ClientError("timeout"), False, id="client"),
    ],
)
def test_mocked_graph_merge_items_maps_neo4j_errors(
    monkeypatch: MonkeyPatch,
    error: Neo4jError,
    retryable: bool,  # noqa: FBT001
) -> None:
    monkeypatch.setattr(GraphConnector, "_merge_items_tx", Mock(side_effect=error))
    graph = GraphConnector.get()
    goner = Mock(identifier="goneritem00000")
    keeper = Mock(identifier="keeperitem0000")

    with pytest.raises(
        MergingError,
        match=re.escape(
            f"{type(error).__name__} caused by merging goneritem00000 into "
            "keeperitem0000"
        ),
    ) as raised:
        graph.merge_items(goner, keeper)

    assert raised.value.is_retryable() is retryable


@pytest.mark.integration
def test_graph_merge_items_drops_goner_references_to_keeper(
    loaded_dummy_data: DummyData,
) -> None:
    graph = GraphConnector.get()
    keeper_extracted = loaded_dummy_data["unit_1"]
    keeper_id = keeper_extracted.stableTargetId
    # the goner references the keeper, but not itself
    goner_extracted = ExtractedOrganizationalUnit(
        hadPrimarySource=keeper_extracted.hadPrimarySource,
        identifierInPrimarySource="ou-sub",
        name=[Text(value="Sub Unit", language=TextLanguage.EN)],
        parentUnit=keeper_id,
    )
    deque(graph.ingest_items([goner_extracted]))
    goner_id = goner_extracted.stableTargetId
    goner = create_merged_item(goner_id, [goner_extracted], None, Validation.STRICT)
    keeper = create_merged_item(keeper_id, [keeper_extracted], None, Validation.STRICT)

    graph.merge_items(goner, keeper)

    # the moved item does not reference the keeper it belongs to now
    with graph.driver.session() as session:
        record = session.run(
            "MATCH (extracted:ExtractedOrganizationalUnit {identifier: $identifier}) "
            "RETURN "
            "[(extracted)-[:stableTargetId]->(m) | m.identifier] AS owners, "
            "[(extracted)-[:parentUnit]->(m) | m.identifier] AS parents",
            identifier=str(goner_extracted.identifier),
        ).single()
    assert record is not None
    assert record["owners"] == [str(keeper_id)]
    assert record["parents"] == []


@pytest.mark.integration
def test_graph_merge_items_does_not_overwrite_concurrent_ingestion(
    loaded_dummy_data: DummyData,
    monkeypatch: MonkeyPatch,
) -> None:
    """A referencing item changed by a concurrent ingestion must not be overwritten.

    The ingestion starts after the merge has read unit_2, but before it rewrites it.
    The lock the merge holds on unit_2 keeps the ingestion from committing in between.
    Merging and ingestion lock in a different order, so neo4j may resolve a deadlock
    by aborting one of them, which is fine as long as that is reported as retryable
    and retrying it lands the new version, instead of it being silently overwritten.
    """
    graph = GraphConnector.get()
    goner_extracted = loaded_dummy_data["organization_1"]
    keeper_extracted = loaded_dummy_data["organization_2"]
    goner_id = goner_extracted.stableTargetId
    keeper_id = keeper_extracted.stableTargetId
    goner = create_merged_item(goner_id, [goner_extracted], None, Validation.STRICT)
    keeper = create_merged_item(keeper_id, [keeper_extracted], None, Validation.STRICT)
    unit = loaded_dummy_data["unit_2"]
    # the new version drops its reference to the goner
    updated_unit = ExtractedOrganizationalUnit(
        hadPrimarySource=unit.hadPrimarySource,
        identifierInPrimarySource=unit.identifierInPrimarySource,
        name=[Text(value="Unit 1.6 renamed", language=TextLanguage.EN)],
    )
    errors: dict[str, BaseException] = {}

    def ingest_updated_unit() -> None:
        try:
            deque(graph.ingest_items([updated_unit]))
        except BaseException as error:  # noqa: BLE001
            errors["ingest"] = error

    ingest = threading.Thread(target=ingest_updated_unit)
    move_extracted_items = graph._move_extracted_items_tx

    def ingest_between_read_and_rewrite(
        tx: Transaction, goner: AnyMergedModel, keeper: AnyMergedModel
    ) -> list[Identity]:
        if ingest.ident is None:
            ingest.start()
            ingest.join(timeout=1.0)
        return move_extracted_items(tx, goner, keeper)

    monkeypatch.setattr(
        graph, "_move_extracted_items_tx", ingest_between_read_and_rewrite
    )

    try:
        graph.merge_items(goner, keeper)
    except MergingError as error:
        assert error.is_retryable(), error  # noqa: PT017
        graph.merge_items(goner, keeper)
    ingest.join(timeout=30)
    if ingest_error := errors.get("ingest"):
        assert isinstance(ingest_error, IngestionError), ingest_error
        assert ingest_error.is_retryable(), ingest_error
        deque(graph.ingest_items([updated_unit]))

    # the goner was merged and the new version of unit_2 survived
    rule_set = transform_raw_rule_set_to_rule_set_response(
        graph.fetch_rule_set_response(str(goner_id)).one()
    )
    assert rule_set.additive.supersededBy == keeper_id
    with graph.driver.session() as session:
        record = session.run(
            "MATCH (extracted:ExtractedOrganizationalUnit {identifier: $identifier}) "
            "RETURN "
            "[(extracted)-[:name]->(text) | text.value] AS names, "
            "[(extracted)-[:unitOf]->(m) | m.identifier] AS unit_of",
            identifier=str(unit.identifier),
        ).single()
    assert record is not None
    assert record["names"] == ["Unit 1.6 renamed"]
    assert record["unit_of"] == []


@pytest.mark.parametrize(
    ("goner_ref", "keeper_ref", "expected_failed"),
    [
        pytest.param(
            "fakeGoner",
            "unit_1",
            "Merging precondition check failed. "
            "Violated: goner_exists. "
            "Unverifiable: goner_not_superseded, goner_referencing_items_within_limit, "
            "not_self_merge, same_merged_type",
            id="goner item does not exist",
        ),
        pytest.param(
            "unit_2",
            "fakeKeeper",
            "Merging precondition check failed. "
            "Violated: keeper_exists. "
            "Unverifiable: keeper_not_superseded, merging_of_type_is_allowed, "
            "not_self_merge, same_merged_type",
            id="keeper item does not exist",
        ),
        pytest.param(
            "fakeGoner",
            "fakeKeeper",
            "Merging precondition check failed. "
            "Violated: goner_exists, keeper_exists. "
            "Unverifiable: goner_not_superseded, goner_referencing_items_within_limit, "
            "keeper_not_superseded, merging_of_type_is_allowed, not_self_merge, "
            "same_merged_type",
            id="nothing exists",
        ),
        pytest.param(
            "unit_2",
            "unit_2",
            "Merging precondition check failed. Violated: not_self_merge",
            id="attempted self-merge",
        ),
        pytest.param(
            "unit_2",
            "organization_1",
            "Merging precondition check failed. Violated: same_merged_type",
            id="entity types do not match",
        ),
        pytest.param(
            "unit_2",
            "unit_1",
            "Merging precondition check failed. Violated: merging_of_type_is_allowed",
            id="entity type not allowed",
        ),
        pytest.param(
            "primary_source_1",
            "primary_source_2",
            "Merging precondition check failed. Violated: merging_of_type_is_allowed",
            id="primary sources are not mergeable by default",
        ),
    ],
)
@pytest.mark.integration
def test_graph_merge_items_preconditions_failed(  # noqa: PLR0913, PLR0917
    monkeypatch: MonkeyPatch,
    goner_ref: str,
    keeper_ref: str,
    expected_failed: str,
    settings: BackendSettings,
    loaded_dummy_data: DummyData,
    request: FixtureRequest,
) -> None:
    if "entity type not allowed" in request.node.name:
        monkeypatch.setattr(
            settings,
            "non_mergeable_types",
            [MergedType("MergedOrganizationalUnit")],
        )

    def resolve(ref: str) -> str:
        if ref in loaded_dummy_data:
            return str(loaded_dummy_data[ref].stableTargetId)  # type: ignore[literal-required]
        return ref

    graph = GraphConnector.get()
    goner = Mock(identifier=resolve(goner_ref))
    keeper = Mock(identifier=resolve(keeper_ref))
    with pytest.raises(
        MergingError,
        match=re.escape(expected_failed),
    ):
        graph.merge_items(goner, keeper)


def _supersede(
    graph: GraphConnector,
    stable_target_id: Identifier,
    superseded_by: Identifier,
) -> None:
    """Turn the given merged item into a tombstone pointing at the other item.

    Ingesting `supersededBy` is reserved for merging, so this writes the tombstone
    with the same unguarded ingestion the merging operation uses.
    """
    with (
        graph.driver.session(default_access_mode=WRITE_ACCESS) as session,
        session.begin_transaction() as tx,
    ):
        graph._run_ingest_in_transaction(
            tx,
            OrganizationalUnitRuleSetResponse(
                additive=AdditiveOrganizationalUnit(
                    supersededBy=MergedOrganizationalUnitIdentifier(superseded_by),
                ),
                stableTargetId=MergedOrganizationalUnitIdentifier(stable_target_id),
            ),
        )
        tx.commit()


@pytest.mark.integration
def test_graph_merge_items_goner_already_superseded(
    loaded_dummy_data: DummyData,
) -> None:
    graph = GraphConnector.get()
    _supersede(
        graph,
        loaded_dummy_data["unit_1"].stableTargetId,
        loaded_dummy_data["unit_2"].stableTargetId,
    )

    goner = Mock(identifier=loaded_dummy_data["unit_1"].stableTargetId)
    keeper = Mock(identifier=loaded_dummy_data["unit_2"].stableTargetId)
    with pytest.raises(
        MergingError,
        match=re.escape(
            "Merging precondition check failed. Violated: goner_not_superseded"
        ),
    ):
        graph.merge_items(goner, keeper)


@pytest.mark.integration
def test_graph_merge_items_keeper_already_superseded(
    loaded_dummy_data: DummyData,
) -> None:
    graph = GraphConnector.get()
    _supersede(
        graph,
        loaded_dummy_data["unit_2"].stableTargetId,
        loaded_dummy_data["unit_1"].stableTargetId,
    )

    goner = Mock(identifier=loaded_dummy_data["unit_1"].stableTargetId)
    keeper = Mock(identifier=loaded_dummy_data["unit_2"].stableTargetId)
    with pytest.raises(
        MergingError,
        match=re.escape(
            "Merging precondition check failed. Violated: keeper_not_superseded"
        ),
    ):
        graph.merge_items(goner, keeper)


def _write_tombstone(tx: Transaction, goner: Identifier, keeper: Identifier) -> None:
    """Stand in for the tombstone write of the merge."""
    tx.run(
        "MATCH (goner:MergedOrganizationalUnit {identifier: $goner})"
        "<-[:stableTargetId]-(rule:AdditiveOrganizationalUnit) "
        "MATCH (keeper:MergedOrganizationalUnit {identifier: $keeper}) "
        "CREATE (rule)-[:supersededBy {position: 0}]->(keeper)",
        goner=str(goner),
        keeper=str(keeper),
    ).consume()


@pytest.mark.integration
def test_graph_merge_items_locks_out_concurrent_merge_of_same_goner(
    loaded_dummy_data: DummyData,
) -> None:
    """A merge must not pass its checks on state a competing merge has moved on from.

    Neo4j reads take no locks under read-committed isolation, so without the lock
    acquired by `_lock_merge_participants_tx` both merges would read an un-superseded
    goner and both would commit a tombstone for it.
    """
    graph = GraphConnector.get()
    goner_id = loaded_dummy_data["unit_1"].stableTargetId
    keeper_id = loaded_dummy_data["unit_2"].stableTargetId
    # the goner needs a rule node, that the tombstone can be attached to
    deque(
        graph.ingest_items(
            [
                OrganizationalUnitRuleSetResponse(
                    stableTargetId=MergedOrganizationalUnitIdentifier(goner_id)
                )
            ]
        )
    )

    goner = Mock(identifier=goner_id)
    keeper = Mock(identifier=keeper_id)
    hold_seconds = 1.0
    first_is_holding = threading.Event()
    blocked_for: list[float] = []
    errors: dict[str, BaseException] = {}

    def merge_and_hold() -> None:
        """Pass the checks, then keep the transaction open before committing."""
        try:
            with (
                graph.driver.session(default_access_mode=WRITE_ACCESS) as session,
                session.begin_transaction() as tx,
            ):
                graph._lock_merge_participants_tx(tx, goner, keeper)
                graph._check_merge_preconditions_tx(tx, goner, keeper)
                _write_tombstone(tx, goner_id, keeper_id)
                first_is_holding.set()
                time.sleep(hold_seconds)
                tx.commit()
        except BaseException as error:  # noqa: BLE001
            first_is_holding.set()
            errors["holder"] = error

    def merge_concurrently() -> None:
        """Run into the lock held by the other merge and re-read once it is free."""
        first_is_holding.wait(timeout=10)
        try:
            with (
                graph.driver.session(default_access_mode=WRITE_ACCESS) as session,
                session.begin_transaction() as tx,
            ):
                start = time.monotonic()
                graph._lock_merge_participants_tx(tx, goner, keeper)
                blocked_for.append(time.monotonic() - start)
                graph._check_merge_preconditions_tx(tx, goner, keeper)
                tx.rollback()
        except BaseException as error:  # noqa: BLE001
            errors["contender"] = error

    holder = threading.Thread(target=merge_and_hold)
    contender = threading.Thread(target=merge_concurrently)
    holder.start()
    contender.start()
    holder.join(timeout=30)
    contender.join(timeout=30)

    assert "holder" not in errors, errors.get("holder")
    # the second merge waited for the lock instead of reading straight away
    assert blocked_for
    assert blocked_for[0] > hold_seconds / 2
    # and then saw the committed tombstone of the first merge
    assert isinstance(errors.get("contender"), MergingError)
    assert "Merging precondition check failed. Violated: goner_not_superseded" in str(
        errors["contender"]
    )
    # so the goner is superseded exactly once
    with graph.driver.session() as session:
        record = session.run(
            "MATCH (:MergedOrganizationalUnit {identifier: $goner})"
            "<-[:stableTargetId]-(:AdditiveOrganizationalUnit)"
            "-[:supersededBy]->(keeper) "
            "RETURN collect(keeper.identifier) AS keepers",
            goner=str(goner_id),
        ).single()
    assert record is not None
    assert record["keepers"] == [str(keeper_id)]


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_delete_item(mocked_graph: MockedGraph) -> None:
    deletion_summary = {
        "deleted_merged_count": 1,
        "deleted_extracted_count": 2,
        "deleted_rule_count": 1,
        "deleted_nested_count": 3,
    }
    mocked_graph.side_effect = [[{"superseded": []}], [deletion_summary]]
    graph = GraphConnector.get()
    result = graph.delete_item(Identifier.generate(99))

    # the superseded check runs in the same transaction, before the deletion
    assert mocked_graph.call_args_list == [
        call(
            call("fetch_superseded_items"),
            {"identifiers": [str(Identifier.generate(99))]},
        ),
        call(
            call("delete_merged_item"),
            {"identifier": str(Identifier.generate(99))},
        ),
    ]

    assert result.one() == deletion_summary


@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_delete_rule_set(mocked_graph: MockedGraph) -> None:
    deletion_summary = {
        "deleted_merged_count": 0,
        "deleted_extracted_count": 0,
        "deleted_rule_count": 2,
        "deleted_nested_count": 5,
    }
    mocked_graph.side_effect = [[{"superseded": []}], [deletion_summary]]
    graph = GraphConnector.get()
    result = graph.delete_rule_set(Identifier.generate(99))

    # the superseded check runs in the same transaction, before the deletion
    assert mocked_graph.call_args_list == [
        call(
            call("fetch_superseded_items"),
            {"identifiers": [str(Identifier.generate(99))]},
        ),
        call(
            call("delete_rule_set"),
            {"stable_target_id": str(Identifier.generate(99))},
        ),
    ]

    assert result.one() == deletion_summary


@pytest.mark.parametrize("method", ["delete_item", "delete_rule_set"])
@pytest.mark.usefixtures("mocked_query_class")
def test_mocked_graph_delete_rejects_superseded_item(
    mocked_graph: MockedGraph, method: str
) -> None:
    mocked_graph.side_effect = [
        [
            {
                "superseded": [
                    {"identifier": "goneritem00000", "supersededBy": "keeperitem0000"}
                ]
            }
        ],
    ]
    graph = GraphConnector.get()

    with pytest.raises(
        SupersededItemError,
        match=re.escape(
            "goneritem00000 was merged into keeperitem0000, edit that item instead"
        ),
    ):
        getattr(graph, method)("goneritem00000")

    # only the check ran, nothing was deleted
    assert mocked_graph.call_args_list == [
        call(call("fetch_superseded_items"), {"identifiers": ["goneritem00000"]})
    ]


@pytest.mark.integration
@pytest.mark.parametrize("method", ["delete_item", "delete_rule_set"])
def test_graph_delete_rejects_superseded_item(
    loaded_dummy_data: DummyData, method: str
) -> None:
    goner_id = loaded_dummy_data["unit_1"].stableTargetId
    keeper_id = loaded_dummy_data["unit_2"].stableTargetId
    graph = GraphConnector.get()
    _supersede(graph, goner_id, keeper_id)

    with pytest.raises(SupersededItemError, match=f"was merged into {keeper_id}"):
        getattr(graph, method)(str(goner_id))

    # the tombstone was left intact
    rule_set = transform_raw_rule_set_to_rule_set_response(
        graph.fetch_rule_set_response(str(goner_id)).one()
    )
    assert rule_set.additive.supersededBy == keeper_id


@pytest.mark.integration
@pytest.mark.usefixtures("loaded_dummy_data")
def test_connector_flush(monkeypatch: MonkeyPatch, settings: BackendSettings) -> None:
    assert len(get_graph()) >= 10

    monkeypatch.setattr(settings, "debug", False)
    monkeypatch.setattr(settings, "backend_enable_graph_flush", True)
    graph = GraphConnector.get()
    graph.flush()

    assert len(get_graph()) == 0


@pytest.mark.parametrize("method", ["flush", "flush_data"])
def test_connector_flush_not_allowed(
    mocked_graph: MockedGraph,
    monkeypatch: MonkeyPatch,
    settings: BackendSettings,
    method: str,
) -> None:
    monkeypatch.setattr(settings, "debug", False)
    monkeypatch.setattr(settings, "backend_enable_graph_flush", False)
    graph = GraphConnector.get()

    with pytest.raises(MExError, match="flush was attempted without"):
        getattr(graph, method)()

    assert mocked_graph.call_args_list == []


def test_get_graph_status(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = [{"version": "2026.07.1"}]

    assert get_graph_status() == VersionStatus(status="ok", version="2026.07.1")


def test_get_graph_status_unreachable(mocked_graph: MockedGraph) -> None:
    mocked_graph.run.side_effect = ServiceUnavailable("cannot connect to neo4j")

    assert get_graph_status() == VersionStatus(status="offline", version="unknown")


def test_get_graph_status_misconfigured(mocked_graph: MockedGraph) -> None:
    mocked_graph.run.side_effect = AuthError("invalid credentials")

    assert get_graph_status() == VersionStatus(status="error", version="unknown")


@pytest.mark.integration
def test_get_graph_status_integration() -> None:
    status = get_graph_status()

    assert status.status == "ok"
    assert status.version
