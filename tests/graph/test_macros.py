from collections import defaultdict
from typing import TYPE_CHECKING, Any

import pytest
from jinja2 import ChoiceLoader, FileSystemLoader
from pytest import MonkeyPatch

from mex.backend.graph.connector import GraphConnector
from mex.backend.graph.constants import NO_REFERENCE_SENTINEL
from mex.backend.graph.models import (
    MEX_EDITOR_PRIMARY_SOURCE,
    MEX_PRIMARY_SOURCE,
    RawReferenceFilter,
)
from mex.backend.graph.query import QueryBuilder
from mex.common.models import AnyRuleSetResponse

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.conftest import DummyData


@pytest.fixture
def query_builder(monkeypatch: MonkeyPatch) -> QueryBuilder:
    builder = QueryBuilder.get()
    assert builder._env.loader
    monkeypatch.setattr(
        builder._env,
        "loader",
        ChoiceLoader(
            [
                FileSystemLoader("tests/graph/cypher"),
                FileSystemLoader("mex/backend/graph/cypher"),
            ]
        ),
    )
    monkeypatch.setitem(
        builder._env.globals,
        "any_extracted_or_rule_label",
        "ExtractedThis|AdditiveThis",
    )
    monkeypatch.setitem(builder._env.globals, "any_rule_label", "AdditiveThis")
    monkeypatch.setitem(builder._env.globals, "any_extracted_label", "ExtractedThis")
    monkeypatch.setitem(builder._env.globals, "any_additive_label", "AdditiveThis")
    monkeypatch.setitem(
        builder._env.globals, "any_subtractive_label", "SubtractiveThis"
    )
    monkeypatch.setitem(builder._env.globals, "any_merged_label", "MergedThis")
    monkeypatch.setitem(builder._env.globals, "any_nested_label", "Link|Text")
    return builder


@pytest.mark.parametrize(
    (
        "filter_by_query_string",
        "anchor_field",
        "merged_labels",
        "bind_all_components",
        "expected",
    ),
    [
        pytest.param(
            True,
            None,
            None,
            False,
            """\
OPTIONAL CALL db.index.fulltext.queryNodes("search_index", $query_string)
YIELD node AS hit, score
CALL (hit) {
    MATCH (hit:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node:MergedThis)
    RETURN hit as extracted_or_rule_node, merged_node
UNION
    MATCH (hit:Link|Text)<-[]-(extracted_or_rule_node:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node:MergedThis)
    RETURN extracted_or_rule_node, merged_node
}
WITH DISTINCT extracted_or_rule_node, merged_node
ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
RETURN extracted_or_rule_node, merged_node;""",
            id="search",
        ),
        pytest.param(
            True,
            "contact",
            None,
            False,
            """\
OPTIONAL CALL db.index.fulltext.queryNodes("search_index", $query_string)
YIELD node AS hit, score
CALL (hit) {
    MATCH (hit:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node:MergedThis)
    RETURN hit as extracted_or_rule_node, merged_node
UNION
    MATCH (hit:Link|Text)<-[]-(extracted_or_rule_node:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node:MergedThis)
    RETURN extracted_or_rule_node, merged_node
}
WITH DISTINCT extracted_or_rule_node, merged_node
ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
RETURN extracted_or_rule_node, merged_node;""",
            id="search-wins-over-anchor",
        ),
        pytest.param(
            False,
            None,
            None,
            False,
            """\
OPTIONAL MATCH (extracted_or_rule_node:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node:MergedThis)
ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
RETURN extracted_or_rule_node, merged_node;""",
            id="match",
        ),
        pytest.param(
            False,
            None,
            ["MergedThat"],
            False,
            """\
OPTIONAL MATCH (extracted_or_rule_node:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node:MergedThat)
ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
RETURN extracted_or_rule_node, merged_node;""",
            id="match-with-merged-labels",
        ),
        pytest.param(
            False,
            "contact",
            None,
            False,
            """\
MATCH (anchor_node:MergedThis)
WHERE anchor_node.identifier IN $anchor_identifiers
MATCH (anchor_node)<-[:contact]-(anchor_component:ExtractedThis|AdditiveThis)
MATCH (anchor_component)-[:stableTargetId]->(merged_node:MergedThis)
WITH DISTINCT merged_node
ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
RETURN extracted_or_rule_node, merged_node;""",
            id="anchor",
        ),
        pytest.param(
            False,
            "contact",
            ["MergedThat"],
            True,
            """\
MATCH (anchor_node:MergedThis)
WHERE anchor_node.identifier IN $anchor_identifiers
MATCH (anchor_node)<-[:contact]-(anchor_component:ExtractedThis|AdditiveThis)
MATCH (anchor_component)-[:stableTargetId]->(merged_node:MergedThat)
WITH DISTINCT merged_node
MATCH (extracted_or_rule_node:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node)
ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
RETURN extracted_or_rule_node, merged_node;""",
            id="anchor-with-all-components",
        ),
        pytest.param(
            False,
            "hadPrimarySource",
            None,
            True,
            """\
CALL () {
    MATCH (anchor_node:MergedThis)
    WHERE anchor_node.identifier IN $anchor_identifiers
    MATCH (anchor_node)<-[:hadPrimarySource]-(anchor_component:ExtractedThis|AdditiveThis)
    MATCH (anchor_component)-[:stableTargetId]->(merged_node:MergedThis)
    RETURN merged_node
UNION
    MATCH (:AdditiveThis)-[:stableTargetId]->(merged_node:MergedThis)
    WHERE "00000000000002" IN $anchor_identifiers
    RETURN merged_node
}
WITH DISTINCT merged_node
MATCH (extracted_or_rule_node:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node)
ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
RETURN extracted_or_rule_node, merged_node;""",
            id="anchor-on-had-primary-source-takes-in-rule-items",
        ),
    ],
)
def test_render_match_or_search_nodes(  # noqa: PLR0913, PLR0917
    query_builder: QueryBuilder,
    filter_by_query_string: bool,  # noqa: FBT001
    anchor_field: str | None,
    merged_labels: list[str] | None,
    bind_all_components: bool,  # noqa: FBT001
    expected: str,
) -> None:
    query = query_builder.test_match_or_search_nodes(
        filter_by_query_string=filter_by_query_string,
        anchor_field=anchor_field,
        merged_labels=merged_labels,
        bind_all_components=bind_all_components,
    )
    rendered = query.render()

    assert rendered == expected
    if anchor_field and not filter_by_query_string:
        assert "OPTIONAL MATCH" not in rendered


def test_render_collect_references_and_nested(
    query_builder: QueryBuilder,
) -> None:
    query = query_builder.test_collect_references_and_nested()
    assert (
        query.render()
        == """\
MATCH (extracted_or_rule_node:ExtractedThis|AdditiveThis)
WHERE extracted_or_rule_node.identifier = $identifier
ORDER BY extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
RETURN [
    (extracted_or_rule_node)-[r]->(referenced_merged_node:MergedThis) |
    {value: referenced_merged_node.identifier, position:r.position, label: type(r)}
] + [
    (extracted_or_rule_node)-[r]->(referenced_nested_node:Link|Text) |
    {value: referenced_nested_node{.*, language: referenced_nested_node.language}, position:r.position, label: type(r)}
] AS refs;"""
    )


def test_render_filter_nodes_by_reference_filters(
    query_builder: QueryBuilder,
) -> None:
    query = query_builder.test_filter_nodes_by_reference_filters(
        reference_fields=["hadPrimarySource", "unitOf"],
    )
    assert (
        query.render()
        == """\
MATCH (merged_node:MergedThis)
MATCH (component:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node)
OPTIONAL MATCH (component)-[reference:hadPrimarySource|unitOf]->(referenced_merged_node:MergedThis)
WITH
    merged_node,
    collect(CASE WHEN reference IS NOT NULL THEN type(reference) END) AS found_fields,
    collect(CASE WHEN reference IS NOT NULL
        THEN {field: type(reference), identifier: referenced_merged_node.identifier} END
    ) AS existing_refs
WITH
    merged_node,
    existing_refs
    + [f IN $reference_fields WHERE NOT f IN found_fields | {field: f, identifier: "__NO_REF__"}]
    + CASE
        WHEN "hadPrimarySource" IN $reference_fields
         AND EXISTS {
            MATCH (component:AdditiveThis)-[:stableTargetId]->(merged_node)
        }
        THEN [{field: "hadPrimarySource", identifier: "00000000000002"}]
        ELSE []
      END
    AS ref_matches
WHERE ALL(rf IN $reference_filters WHERE
    ANY(m IN ref_matches WHERE m.field = rf.field AND m.identifier IN rf.identifiers)
)
RETURN merged_node;"""
    )


@pytest.fixture
def integration_query_builder(monkeypatch: MonkeyPatch) -> QueryBuilder:
    builder = QueryBuilder.get()
    monkeypatch.setattr(
        builder._env,
        "loader",
        ChoiceLoader(
            [
                FileSystemLoader("tests/graph/cypher"),
                FileSystemLoader("mex/backend/graph/cypher"),
            ]
        ),
    )
    return builder


@pytest.mark.integration
def test_match_or_search_nodes_match(
    integration_query_builder: QueryBuilder, loaded_dummy_data: DummyData
) -> None:
    query = integration_query_builder.test_match_or_search_nodes(
        filter_by_query_string=False,
        anchor_field=None,
        merged_labels=None,
        bind_all_components=False,
    )
    connector = GraphConnector.get()
    result = connector.commit(query)
    rows = result.all()

    seeded_extracted_or_rule_item_count = sum(
        4 if isinstance(v, AnyRuleSetResponse) else 1
        for v in [
            *loaded_dummy_data.values(),
            MEX_PRIMARY_SOURCE,
            MEX_EDITOR_PRIMARY_SOURCE,
        ]
    )

    assert len(rows) == seeded_extracted_or_rule_item_count
    assert rows[0] == {
        "extracted_or_rule_node": {
            "identifier": "00000000000001",
            "identifierInPrimarySource": "mex",
        },
        "merged_node": {"identifier": "00000000000000"},
    }


@pytest.mark.integration
@pytest.mark.usefixtures("loaded_dummy_data")
def test_match_or_search_nodes_search(
    integration_query_builder: QueryBuilder,
) -> None:
    query = integration_query_builder.test_match_or_search_nodes(
        filter_by_query_string=True,
        anchor_field=None,
        merged_labels=None,
        bind_all_components=False,
    )
    connector = GraphConnector.get()
    result = connector.commit(query, query_string="Aktivität")
    rows = result.all()

    assert len(rows) == 1
    assert rows[0] == {
        "extracted_or_rule_node": {
            "identifier": "bFQoRhcVH5DHUG",
            "identifierInPrimarySource": "a-1",
            "fundingProgram": [],
            "start": ["2014-08-24"],
            "end": [],
            "theme": ["https://mex.rki.de/item/theme-11"],
            "activityType": [],
        },
        "merged_node": {"identifier": "bFQoRhcVH5DHUH"},
    }


@pytest.mark.integration
def test_match_or_search_nodes_anchored(
    integration_query_builder: QueryBuilder, loaded_dummy_data: DummyData
) -> None:
    # `unit_2` carries `parentUnit` only on its additive rule, not on its extracted
    # item, so this is the case that `bind_all_components` exists to get right
    query = integration_query_builder.test_match_or_search_nodes(
        filter_by_query_string=False,
        anchor_field="parentUnit",
        merged_labels=None,
        bind_all_components=True,
    )
    connector = GraphConnector.get()
    result = connector.commit(
        query,
        anchor_identifiers=[str(loaded_dummy_data["unit_1"].stableTargetId)],
    )
    rows = result.all()

    components_by_merged_identifier: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        components_by_merged_identifier[row["merged_node"]["identifier"]].append(
            row["extracted_or_rule_node"]
        )

    unit_2_components = components_by_merged_identifier[
        str(loaded_dummy_data["unit_2"].stableTargetId)
    ]
    standalone_components = components_by_merged_identifier["StandaloneRule"]

    assert set(components_by_merged_identifier) == {
        str(loaded_dummy_data["unit_2"].stableTargetId),
        "StandaloneRule",
    }
    # one extracted item plus the four rule nodes of its rule set
    assert len(unit_2_components) == 5
    assert len(standalone_components) == 4
    assert {
        "identifier": str(loaded_dummy_data["unit_2"].identifier),
        "identifierInPrimarySource": "ou-1.6",
    }.items() <= next(
        component
        for component in unit_2_components
        if component.get("identifierInPrimarySource")
    ).items()


@pytest.mark.integration
def test_collect_references_and_nested(
    integration_query_builder: QueryBuilder,
    loaded_dummy_data: DummyData,
) -> None:
    query = integration_query_builder.test_collect_references_and_nested()
    connector = GraphConnector.get()
    result = connector.commit(
        query,
        identifier=str(loaded_dummy_data["activity_1"].identifier),
    )
    row = result.one()
    refs = row["refs"]

    assert len(refs) == 10
    assert {"position": 0, "value": "bFQoRhcVH5DHUH", "label": "stableTargetId"} in refs


@pytest.mark.integration
@pytest.mark.parametrize(
    ("reference_fields", "make_filters", "expected_count"),
    [
        pytest.param(
            ["hadPrimarySource"],
            lambda d: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [d["primary_source_1"].stableTargetId],
                },
            ],
            4,
            id="single field valid reference",
        ),
        pytest.param(
            ["hadPrimarySource"],
            lambda _: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": ["nonExistentIdentifier"],
                },
            ],
            0,
            id="single field nonexistent reference",
        ),
        pytest.param(
            ["hadPrimarySource"],
            lambda _: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [NO_REFERENCE_SENTINEL],
                },
            ],
            1,
            id="single field no_reference_sentinel",
        ),
        pytest.param(
            ["hadPrimarySource"],
            lambda d: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [
                        NO_REFERENCE_SENTINEL,
                        d["primary_source_1"].stableTargetId,
                    ],
                },
            ],
            5,
            id="single field no_reference_sentinel or valid",
        ),
        pytest.param(
            ["hadPrimarySource"],
            lambda _: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [str(MEX_EDITOR_PRIMARY_SOURCE.stableTargetId)],
                },
            ],
            2,
            id="single field mex-editor matches items touched in editor",
        ),
        pytest.param(
            ["hadPrimarySource"],
            lambda d: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [
                        d["primary_source_1"].stableTargetId,
                        d["primary_source_2"].stableTargetId,
                    ],
                },
            ],
            7,
            id="single field two valid identifiers",
        ),
        pytest.param(
            ["hadPrimarySource", "unitOf"],
            lambda d: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [d["primary_source_1"].stableTargetId],
                },
                {
                    "field": "unitOf",
                    "identifiers": [NO_REFERENCE_SENTINEL],
                },
            ],
            4,
            id="multiple fields valid and no_reference_sentinel",
        ),
        pytest.param(
            ["hadPrimarySource", "unitOf"],
            lambda d: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [d["primary_source_1"].stableTargetId],
                },
                {
                    "field": "unitOf",
                    "identifiers": ["nonExistentIdentifier"],
                },
            ],
            0,
            id="multiple fields valid and nonexistent",
        ),
        pytest.param(
            ["hadPrimarySource", "unitOf", "contact"],
            lambda d: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [d["primary_source_1"].stableTargetId],
                },
                {
                    "field": "unitOf",
                    "identifiers": ["nonExistentIdentifier"],
                },
                {
                    "field": "contact",
                    "identifiers": [NO_REFERENCE_SENTINEL],
                },
            ],
            0,
            id="multiple fields valid and nonexistent and no_reference_sentinel",
        ),
        pytest.param(
            ["hadPrimarySource", "responsibleUnit"],
            lambda d: [
                {
                    "field": "hadPrimarySource",
                    "identifiers": [d["primary_source_1"].stableTargetId],
                },
                {
                    "field": "responsibleUnit",
                    "identifiers": [d["unit_1"].stableTargetId],
                },
            ],
            1,
            id="multiple fields valid and valid",
        ),
    ],
)
def test_filter_nodes_by_reference_filters(
    integration_query_builder: QueryBuilder,
    loaded_dummy_data: DummyData,
    reference_fields: list[str],
    make_filters: Callable[[DummyData], list[RawReferenceFilter]],
    expected_count: int,
) -> None:
    query = integration_query_builder.test_filter_nodes_by_reference_filters(
        reference_fields=reference_fields,
    )
    connector = GraphConnector.get()
    result = connector.commit(
        query,
        reference_fields=reference_fields,
        reference_filters=make_filters(loaded_dummy_data),
    )
    rows = result.all()
    assert len(rows) == expected_count


def test_normalize_vocabulary_values(query_builder: QueryBuilder) -> None:
    query = query_builder.test_normalize_vocabulary_values()

    assert (
        query.render()
        == """\
MATCH (node:ExtractedThis)
WHERE node.identifier = $identifier
UNWIND $vocabulary_fields AS field
RETURN field, CASE
    WHEN node[field] IS NULL THEN []
    WHEN node[field] IS :: LIST<ANY> THEN node[field]
    ELSE [node[field]]
END AS values;"""
    )


def test_collect_effective_values(query_builder: QueryBuilder) -> None:
    query = query_builder.test_collect_effective_values()

    assert (
        query.render()
        == """\
MATCH (merged_node:MergedThis)
MATCH (component:ExtractedThis|AdditiveThis|SubtractiveThis)-[:stableTargetId]->(merged_node)
UNWIND $fields AS field
WITH
    merged_node,
    field,
    head(labels(component)) IN $subtractive_labels AS is_negative,
    CASE
        WHEN component[field] IS NULL THEN []
        WHEN component[field] IS :: LIST<ANY> THEN component[field]
        ELSE [component[field]]
    END + [
        (component)-[reference]->(referenced_node:MergedThis)
        WHERE type(reference) = field | referenced_node.identifier
    ] AS values_on_component
UNWIND values_on_component AS value
WITH
    merged_node,
    field,
    value,
    max(CASE WHEN is_negative THEN 0 ELSE 1 END) AS added,
    max(CASE WHEN is_negative THEN 1 ELSE 0 END) AS removed
WHERE added = 1 AND removed = 0
WITH merged_node, field, collect(value) AS values_on_item
RETURN merged_node.identifier AS identifier, field, values_on_item
ORDER BY identifier, field ASC;"""
    )


def test_search_nodes_with_score(query_builder: QueryBuilder) -> None:
    query = query_builder.test_search_nodes_with_score()

    assert (
        query.render()
        == """\
CALL db.index.fulltext.queryNodes("search_index", $query_string, {limit: $hit_limit})
YIELD node AS hit, score
CALL (hit, score) {
    MATCH (hit:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node:MergedThis)
    RETURN merged_node, score AS hit_score
UNION
    MATCH (hit:Link|Text)<-[]-(:ExtractedThis|AdditiveThis)-[:stableTargetId]->(merged_node:MergedThis)
    RETURN merged_node, score AS hit_score
}
WITH merged_node, max(hit_score) AS score
ORDER BY score DESC, merged_node.identifier ASC
RETURN merged_node.identifier AS identifier, score;"""
    )
