import pytest
from pydantic import ValidationError

from mex.backend.graph.query import QueryBuilder, component_labels, render_constraints


@pytest.fixture
def query_builder() -> QueryBuilder:
    builder = QueryBuilder.get()
    builder._env.globals.update(
        any_extracted_label="ExtractedPerson|ExtractedVariable|ExtractedDistribution",
        any_merged_label="MergedPerson|MergedVariable|MergedDistribution",
        any_nested_label="Link|Text|Location",
        any_rule_label="AdditivePerson|AdditiveVariable|AdditiveDistribution",
        any_extracted_or_rule_label=(
            "ExtractedPerson|"
            "ExtractedVariable|"
            "ExtractedDistribution|"
            "AdditivePerson|"
            "AdditiveVariable|"
            "AdditiveDistribution"
        ),
        rule_set_fields=["additive", "subtractive", "preventive", "workflow"],
    )
    return builder


def test_render_constraints() -> None:
    with pytest.raises(ValidationError):
        render_constraints(["this-fi5ld doesn't match the p4tt3rn!", "thisIsOk"])

    assert render_constraints(["someField", "another"]) == (
        "someField: $someField, another: $another"
    )


def test_create_full_text_search_index(query_builder: QueryBuilder) -> None:
    query = query_builder.create_full_text_search_index(
        node_labels=["Apple", "Orange"],
        search_fields=["texture", "sugarContent", "color"],
    )
    assert (
        query.render()
        == """\
CREATE FULLTEXT INDEX search_index IF NOT EXISTS
FOR (n:Apple|Orange)
ON EACH [n.texture, n.sugarContent, n.color]
OPTIONS {indexConfig: $index_config};"""
    )


def test_create_identifier_constraint(query_builder: QueryBuilder) -> None:
    query = query_builder.create_identifier_constraint(node_label="BlueBerryPie")
    assert (
        query.render()
        == """\
CREATE CONSTRAINT blue_berry_pie_identifier_uniqueness IF NOT EXISTS
FOR (n:BlueBerryPie)
REQUIRE n.identifier IS UNIQUE;"""
    )


def test_create_provenance_constraint(query_builder: QueryBuilder) -> None:
    query = query_builder.create_provenance_constraint(node_label="BlueBerryPie")
    assert (
        query.render()
        == """\
CREATE CONSTRAINT blue_berry_pie_provenance_uniqueness IF NOT EXISTS
FOR (n:BlueBerryPie)
REQUIRE (n.hadPrimarySource, n.identifierInPrimarySource) IS UNIQUE;"""
    )


def test_delete_merged_item(query_builder: QueryBuilder) -> None:
    query = query_builder.delete_merged_item()
    assert (
        query.render()
        == """\
MATCH (merged:MergedPerson|MergedVariable|MergedDistribution {identifier: $identifier})
OPTIONAL MATCH (merged)<-[:stableTargetId]-(extracted:ExtractedPerson|ExtractedVariable|ExtractedDistribution)
OPTIONAL MATCH (merged)<-[:stableTargetId]-(rule:AdditivePerson|AdditiveVariable|AdditiveDistribution)
OPTIONAL MATCH (merged)-[outbound]->()
OPTIONAL MATCH (extracted)-[]->(extracted_nested:Link|Text|Location)
OPTIONAL MATCH (rule)-[]->(rule_nested:Link|Text|Location)

DETACH DELETE extracted_nested, rule_nested
DETACH DELETE extracted, rule
DELETE outbound
DELETE merged

RETURN
    count(DISTINCT merged) AS deleted_merged_count,
    count(DISTINCT extracted) AS deleted_extracted_count,
    count(DISTINCT rule) AS deleted_rule_count,
    count(DISTINCT extracted_nested) + count(DISTINCT rule_nested) AS deleted_nested_count;"""
    )


def test_get_database_status(query_builder: QueryBuilder) -> None:
    query = query_builder.get_database_status()
    assert (
        query.render()
        == """\
CALL dbms.components()
YIELD name, versions
WHERE name = "Neo4j Kernel"
RETURN versions[0] AS version;"""
    )


@pytest.mark.parametrize(
    (
        "enable_filters",
        "expected",
    ),
    [
        pytest.param(
            True,
            r"""CALL () {
    OPTIONAL CALL db.index.fulltext.queryNodes("search_index", $query_string)
    YIELD node AS hit, score
    CALL (hit) {
        MATCH (hit:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
        RETURN hit as extracted_or_rule_node, merged_node
    UNION
        MATCH (hit:Link|Text|Location)<-[]-(extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
        RETURN extracted_or_rule_node, merged_node
    }
    WITH DISTINCT extracted_or_rule_node, merged_node
    WHERE
        ANY(label IN labels(extracted_or_rule_node) WHERE label IN $labels)
        AND extracted_or_rule_node.identifier = $identifier
        AND EXISTS {
            MATCH (component:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
            OPTIONAL MATCH (component)-[reference:hadPrimarySource]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution)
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
                        MATCH (component:AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
                    }
                    THEN [{field: "hadPrimarySource", identifier: "00000000000002"}]
                    ELSE []
                  END
                AS ref_matches
            WHERE ALL(rf IN $reference_filters WHERE
                ANY(m IN ref_matches WHERE m.field = rf.field AND m.identifier IN rf.identifiers)
            )
        }
    RETURN COUNT(DISTINCT extracted_or_rule_node) AS total
}
CALL () {
    OPTIONAL CALL db.index.fulltext.queryNodes("search_index", $query_string)
    YIELD node AS hit, score
    CALL (hit) {
        MATCH (hit:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
        RETURN hit as extracted_or_rule_node, merged_node
    UNION
        MATCH (hit:Link|Text|Location)<-[]-(extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
        RETURN extracted_or_rule_node, merged_node
    }
    WITH DISTINCT extracted_or_rule_node, merged_node
    WHERE
        ANY(label IN labels(extracted_or_rule_node) WHERE label IN $labels)
        AND extracted_or_rule_node.identifier = $identifier
        AND EXISTS {
            MATCH (component:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
            OPTIONAL MATCH (component)-[reference:hadPrimarySource]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution)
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
                        MATCH (component:AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
                    }
                    THEN [{field: "hadPrimarySource", identifier: "00000000000002"}]
                    ELSE []
                  END
                AS ref_matches
            WHERE ALL(rf IN $reference_filters WHERE
                ANY(m IN ref_matches WHERE m.field = rf.field AND m.identifier IN rf.identifiers)
            )
        }
    ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
    SKIP $skip
    LIMIT $limit
    WITH
        extracted_or_rule_node,
        [
            (extracted_or_rule_node)-[r]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution) |
            {value: referenced_merged_node.identifier, position:r.position, label: type(r)}
        ] + [
            (extracted_or_rule_node)-[r]->(referenced_nested_node:Link|Text|Location) |
            {value: referenced_nested_node{.*, language: referenced_nested_node.language}, position:r.position, label: type(r)}
        ] AS refs
    WITH
        collect(
            extracted_or_rule_node{.*, entityType: head(labels(extracted_or_rule_node)), _refs: refs}
        ) AS items
    RETURN items
}
RETURN items, total;""",
            id="all-filters",
        ),
        pytest.param(
            False,
            r"""CALL () {
    OPTIONAL MATCH (extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
    WHERE
        ANY(label IN labels(extracted_or_rule_node) WHERE label IN $labels)
    RETURN COUNT(DISTINCT extracted_or_rule_node) AS total
}
CALL () {
    OPTIONAL MATCH (extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
    WHERE
        ANY(label IN labels(extracted_or_rule_node) WHERE label IN $labels)
    ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
    SKIP $skip
    LIMIT $limit
    WITH
        extracted_or_rule_node,
        [
            (extracted_or_rule_node)-[r]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution) |
            {value: referenced_merged_node.identifier, position:r.position, label: type(r)}
        ] + [
            (extracted_or_rule_node)-[r]->(referenced_nested_node:Link|Text|Location) |
            {value: referenced_nested_node{.*, language: referenced_nested_node.language}, position:r.position, label: type(r)}
        ] AS refs
    WITH
        collect(
            extracted_or_rule_node{.*, entityType: head(labels(extracted_or_rule_node)), _refs: refs}
        ) AS items
    RETURN items
}
RETURN items, total;""",
            id="no-filters",
        ),
    ],
)
def test_fetch_extracted_or_rule_items(
    query_builder: QueryBuilder,
    enable_filters: bool,  # noqa: FBT001
    expected: str,
) -> None:
    query = query_builder.fetch_extracted_or_rule_items(
        filter_by_query_string=enable_filters,
        filter_by_identifier=enable_filters,
        filter_by_references=enable_filters,
        reference_fields=["hadPrimarySource"],
        anchor_field=None,
        merged_labels=None,
    )
    assert query.render() == expected


@pytest.mark.parametrize(
    (
        "filter_by_query_string",
        "filter_by_identifier",
        "filter_by_references",
        "expected",
    ),
    [
        pytest.param(
            True,
            True,
            True,
            r"""CALL () {
    OPTIONAL CALL db.index.fulltext.queryNodes("search_index", $query_string)
    YIELD node AS hit, score
    CALL (hit) {
        MATCH (hit:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
        RETURN hit as extracted_or_rule_node, merged_node
    UNION
        MATCH (hit:Link|Text|Location)<-[]-(extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
        RETURN extracted_or_rule_node, merged_node
    }
    WITH DISTINCT extracted_or_rule_node, merged_node
    WHERE
        ANY(label IN labels(merged_node) WHERE label IN $labels)
        AND merged_node.identifier = $identifier
        AND EXISTS {
            MATCH (component:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
            OPTIONAL MATCH (component)-[reference:hadPrimarySource]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution)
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
                        MATCH (component:AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
                    }
                    THEN [{field: "hadPrimarySource", identifier: "00000000000002"}]
                    ELSE []
                  END
                AS ref_matches
            WHERE ALL(rf IN $reference_filters WHERE
                ANY(m IN ref_matches WHERE m.field = rf.field AND m.identifier IN rf.identifiers)
            )
        }
    RETURN COUNT(DISTINCT merged_node) AS total
}
CALL () {
    OPTIONAL CALL db.index.fulltext.queryNodes("search_index", $query_string)
    YIELD node AS hit, score
    CALL (hit) {
        MATCH (hit:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
        RETURN hit as extracted_or_rule_node, merged_node
    UNION
        MATCH (hit:Link|Text|Location)<-[]-(extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
        RETURN extracted_or_rule_node, merged_node
    }
    WITH DISTINCT extracted_or_rule_node, merged_node
    WHERE
        ANY(label IN labels(merged_node) WHERE label IN $labels)
        AND merged_node.identifier = $identifier
        AND EXISTS {
            MATCH (component:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
            OPTIONAL MATCH (component)-[reference:hadPrimarySource]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution)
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
                        MATCH (component:AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
                    }
                    THEN [{field: "hadPrimarySource", identifier: "00000000000002"}]
                    ELSE []
                  END
                AS ref_matches
            WHERE ALL(rf IN $reference_filters WHERE
                ANY(m IN ref_matches WHERE m.field = rf.field AND m.identifier IN rf.identifiers)
            )
        }
    WITH DISTINCT merged_node
    ORDER BY merged_node.identifier ASC
    SKIP $skip
    LIMIT $limit
    MATCH (extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
    WITH
        extracted_or_rule_node,
        merged_node,
        [
            (extracted_or_rule_node)-[r]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution) |
            {value: referenced_merged_node.identifier, position:r.position, label: type(r)}
        ] + [
            (extracted_or_rule_node)-[r]->(referenced_nested_node:Link|Text|Location) |
            {value: referenced_nested_node{.*, language: referenced_nested_node.language}, position:r.position, label: type(r)}
        ] AS refs
    ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
    WITH
        merged_node,
        collect(
            DISTINCT extracted_or_rule_node{.*, entityType: head(labels(extracted_or_rule_node)), _refs: refs}
        ) AS components
    WITH
        collect(
            merged_node{.*, entityType: head(labels(merged_node)), _components: components}
        ) AS items
    RETURN items
}
RETURN items, total;""",
            id="all-filters",
        ),
        pytest.param(
            False,
            False,
            False,
            r"""CALL () {
    OPTIONAL MATCH (extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
    WHERE
        ANY(label IN labels(merged_node) WHERE label IN $labels)
    RETURN COUNT(DISTINCT merged_node) AS total
}
CALL () {
    OPTIONAL MATCH (extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
    WHERE
        ANY(label IN labels(merged_node) WHERE label IN $labels)
    WITH DISTINCT merged_node
    ORDER BY merged_node.identifier ASC
    SKIP $skip
    LIMIT $limit
    MATCH (extracted_or_rule_node:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node)
    WITH
        extracted_or_rule_node,
        merged_node,
        [
            (extracted_or_rule_node)-[r]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution) |
            {value: referenced_merged_node.identifier, position:r.position, label: type(r)}
        ] + [
            (extracted_or_rule_node)-[r]->(referenced_nested_node:Link|Text|Location) |
            {value: referenced_nested_node{.*, language: referenced_nested_node.language}, position:r.position, label: type(r)}
        ] AS refs
    ORDER BY merged_node.identifier, extracted_or_rule_node.identifier, head(labels(extracted_or_rule_node)) ASC
    WITH
        merged_node,
        collect(
            DISTINCT extracted_or_rule_node{.*, entityType: head(labels(extracted_or_rule_node)), _refs: refs}
        ) AS components
    WITH
        collect(
            merged_node{.*, entityType: head(labels(merged_node)), _components: components}
        ) AS items
    RETURN items
}
RETURN items, total;""",
            id="no-filters",
        ),
    ],
)
def test_fetch_merged_items(
    query_builder: QueryBuilder,
    filter_by_query_string: bool,  # noqa: FBT001
    filter_by_identifier: bool,  # noqa: FBT001
    filter_by_references: bool,  # noqa: FBT001
    expected: str,
) -> None:
    query = query_builder.fetch_merged_items(
        filter_by_query_string=filter_by_query_string,
        filter_by_identifier=filter_by_identifier,
        filter_by_references=filter_by_references,
        reference_fields=["hadPrimarySource"],
        anchor_field=None,
        merged_labels=None,
    )
    assert query.render() == expected


def test_fetch_merged_items_anchored(query_builder: QueryBuilder) -> None:
    query = query_builder.fetch_merged_items(
        filter_by_query_string=False,
        filter_by_identifier=False,
        filter_by_references=True,
        reference_fields=["contact"],
        anchor_field="contact",
        merged_labels=["MergedVariable"],
    )
    rendered = query.render()

    assert "OPTIONAL MATCH (extracted_or_rule_node:" not in rendered
    assert (
        rendered.count(
            """\
    MATCH (anchor_node:MergedPerson|MergedVariable|MergedDistribution)
    WHERE anchor_node.identifier IN $anchor_identifiers
    MATCH (anchor_node)<-[:contact]-\
(anchor_component:ExtractedPerson|ExtractedVariable|ExtractedDistribution\
|AdditivePerson|AdditiveVariable|AdditiveDistribution)
    MATCH (anchor_component)-[:stableTargetId]->(merged_node:MergedVariable)
    WITH DISTINCT merged_node
    WHERE"""
        )
        == 2
    )


@pytest.mark.parametrize(
    ("merged_labels", "expected"),
    [
        pytest.param(
            ["MergedOrganizationalUnit"],
            "ExtractedOrganizationalUnit|AdditiveOrganizationalUnit"
            "|SubtractiveOrganizationalUnit|PreventiveOrganizationalUnit"
            "|WorkflowOrganizationalUnit",
            id="one-type",
        ),
        pytest.param(
            ["MergedPerson", "MergedVariable"],
            "ExtractedPerson|ExtractedVariable|AdditivePerson|AdditiveVariable"
            "|SubtractivePerson|SubtractiveVariable|PreventivePerson|PreventiveVariable"
            "|WorkflowPerson|WorkflowVariable",
            id="two-types",
        ),
    ],
)
def test_component_labels(merged_labels: list[str], expected: str) -> None:
    assert component_labels(merged_labels) == expected


def test_fetch_merged_items_search_narrows_components(
    query_builder: QueryBuilder,
) -> None:
    query = query_builder.fetch_merged_items(
        filter_by_query_string=True,
        filter_by_identifier=False,
        filter_by_references=False,
        reference_fields=[],
        anchor_field=None,
        merged_labels=["MergedVariable"],
    )
    rendered = query.render()

    components = (
        "ExtractedVariable|AdditiveVariable|SubtractiveVariable"
        "|PreventiveVariable|WorkflowVariable"
    )
    assert (
        rendered.count(
            f"MATCH (hit:{components})-[:stableTargetId]->(merged_node:MergedVariable)"
        )
        == 2
    )
    assert (
        rendered.count(
            f"(extracted_or_rule_node:{components})-[:stableTargetId]->"
            "(merged_node:MergedVariable)"
        )
        == 2
    )


def test_fetch_extracted_or_rule_items_anchored(query_builder: QueryBuilder) -> None:
    query = query_builder.fetch_extracted_or_rule_items(
        filter_by_query_string=False,
        filter_by_identifier=False,
        filter_by_references=True,
        reference_fields=["contact"],
        anchor_field="contact",
        merged_labels=None,
    )
    rendered = query.render()

    assert "OPTIONAL MATCH (extracted_or_rule_node:" not in rendered
    # all components must be bound, not just the one carrying the anchoring reference
    assert (
        rendered.count(
            """\
    WITH DISTINCT merged_node
    MATCH (extracted_or_rule_node:ExtractedPerson|ExtractedVariable\
|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)\
-[:stableTargetId]->(merged_node)"""
        )
        == 2
    )


@pytest.mark.parametrize(
    (
        "filter_by_had_primary_source",
        "filter_by_identifier_in_primary_source",
        "filter_by_stable_target_id",
        "expected",
    ),
    [
        pytest.param(
            True,
            True,
            True,
            """\
MATCH (n:ExtractedPerson|ExtractedVariable|ExtractedDistribution)-[:stableTargetId]->(merged:MergedPerson|MergedVariable|MergedDistribution)
MATCH (n)-[:hadPrimarySource]->(primary_source:MergedPrimarySource)
WHERE
    primary_source.identifier = $had_primary_source
    AND n.identifierInPrimarySource = $identifier_in_primary_source
    AND merged.identifier = $stable_target_id
RETURN
    merged.identifier AS stableTargetId,
    primary_source.identifier AS hadPrimarySource,
    n.identifierInPrimarySource AS identifierInPrimarySource,
    n.identifier AS identifier
ORDER BY n.identifier ASC
LIMIT $limit;""",
            id="all-filters",
        ),
        pytest.param(
            False,
            False,
            False,
            """\
MATCH (n:ExtractedPerson|ExtractedVariable|ExtractedDistribution)-[:stableTargetId]->(merged:MergedPerson|MergedVariable|MergedDistribution)
MATCH (n)-[:hadPrimarySource]->(primary_source:MergedPrimarySource)
RETURN
    merged.identifier AS stableTargetId,
    primary_source.identifier AS hadPrimarySource,
    n.identifierInPrimarySource AS identifierInPrimarySource,
    n.identifier AS identifier
ORDER BY n.identifier ASC
LIMIT $limit;""",
            id="no-filters",
        ),
        pytest.param(
            False,
            False,
            True,
            """\
MATCH (n:ExtractedPerson|ExtractedVariable|ExtractedDistribution)-[:stableTargetId]->(merged:MergedPerson|MergedVariable|MergedDistribution)
MATCH (n)-[:hadPrimarySource]->(primary_source:MergedPrimarySource)
WHERE
    merged.identifier = $stable_target_id
RETURN
    merged.identifier AS stableTargetId,
    primary_source.identifier AS hadPrimarySource,
    n.identifierInPrimarySource AS identifierInPrimarySource,
    n.identifier AS identifier
ORDER BY n.identifier ASC
LIMIT $limit;""",
            id="id-filter",
        ),
    ],
)
def test_fetch_identities(
    query_builder: QueryBuilder,
    filter_by_had_primary_source: bool,  # noqa: FBT001
    filter_by_identifier_in_primary_source: bool,  # noqa: FBT001
    filter_by_stable_target_id: bool,  # noqa: FBT001
    expected: str,
) -> None:
    query = query_builder.fetch_identities(
        filter_by_had_primary_source=filter_by_had_primary_source,
        filter_by_identifier_in_primary_source=filter_by_identifier_in_primary_source,
        filter_by_stable_target_id=filter_by_stable_target_id,
    )
    assert query.render() == expected


def test_get_rule_set_response(query_builder: QueryBuilder) -> None:
    query = query_builder.get_rule_set_response()
    assert (
        query.render()
        == r"""MATCH (extracted_or_rule_node:AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:stableTargetId]->(merged_node:MergedPerson|MergedVariable|MergedDistribution)
WHERE merged_node.identifier = $identifier
WITH
    merged_node,
    extracted_or_rule_node,
    [
        (extracted_or_rule_node)-[r]->(referenced_merged_node:MergedPerson|MergedVariable|MergedDistribution) |
        {value: referenced_merged_node.identifier, position:r.position, label: type(r)}
    ] + [
        (extracted_or_rule_node)-[r]->(referenced_nested_node:Link|Text|Location) |
        {value: referenced_nested_node{.*, language: referenced_nested_node.language}, position:r.position, label: type(r)}
    ] AS refs
WITH
    merged_node,
    collect(
        extracted_or_rule_node{.*, entityType: head(labels(extracted_or_rule_node)), _refs: refs}
    ) AS rules
RETURN
    head([rule IN rules WHERE rule.entityType STARTS WITH "Additive"]) AS additive,
    head([rule IN rules WHERE rule.entityType STARTS WITH "Subtractive"]) AS subtractive,
    head([rule IN rules WHERE rule.entityType STARTS WITH "Preventive"]) AS preventive,
    head([rule IN rules WHERE rule.entityType STARTS WITH "Workflow"]) AS workflow,
    merged_node.identifier AS stableTargetId;"""
    )


def test_delete_rule_set(query_builder: QueryBuilder) -> None:
    query = query_builder.delete_rule_set()
    assert (
        query.render()
        == """\
MATCH (merged:MergedPerson|MergedVariable|MergedDistribution {identifier: $stable_target_id})
OPTIONAL MATCH (merged)<-[:stableTargetId]-(rule:AdditivePerson|AdditiveVariable|AdditiveDistribution)
OPTIONAL MATCH (rule)-[outbound]->()
OPTIONAL MATCH (rule)-[]->(nested:Link|Text|Location)

DETACH DELETE nested
DELETE outbound
DETACH DELETE rule

RETURN
    0 as deleted_merged_count,
    0 as deleted_extracted_count,
    count(DISTINCT rule) AS deleted_rule_count,
    count(DISTINCT nested) AS deleted_nested_count;"""
    )


def test_fetch_referencing_identifiers(query_builder: QueryBuilder) -> None:
    query = query_builder.fetch_referencing_identifiers()
    assert (
        query.render()
        == """\
MATCH (referenced:MergedPerson|MergedVariable|MergedDistribution {identifier: $identifier})
OPTIONAL MATCH (component:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[edge]->(referenced)
WHERE type(edge) <> "stableTargetId"
OPTIONAL MATCH (component)-[:stableTargetId]->(referencing:MergedPerson|MergedVariable|MergedDistribution)
WITH DISTINCT referencing.identifier AS identifier ORDER BY identifier
RETURN collect(identifier) AS identifiers;"""
    )


def test_lock_merged_items(query_builder: QueryBuilder) -> None:
    query = query_builder.lock_merged_items()
    assert (
        query.render()
        == """\
UNWIND $identifiers AS lock_identifier
WITH DISTINCT lock_identifier ORDER BY lock_identifier
OPTIONAL MATCH (lock_node:MergedPerson|MergedVariable|MergedDistribution {identifier: lock_identifier})
FOREACH (_ IN CASE WHEN lock_node IS NULL THEN [] ELSE [1] END |
   SET lock_node._lock = true
   REMOVE lock_node._lock
);"""
    )


def test_fetch_superseded_items(query_builder: QueryBuilder) -> None:
    query = query_builder.fetch_superseded_items()
    assert (
        query.render()
        == """\
UNWIND $identifiers AS lock_identifier
WITH DISTINCT lock_identifier ORDER BY lock_identifier
OPTIONAL MATCH (merged:MergedPerson|MergedVariable|MergedDistribution {identifier: lock_identifier})
FOREACH (_ IN CASE WHEN merged IS NULL THEN [] ELSE [1] END |
   SET merged._lock = true
   REMOVE merged._lock
)
WITH merged WHERE merged IS NOT NULL
MATCH (merged)<-[:stableTargetId]-(:AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:supersededBy]->(keeper:MergedPerson|MergedVariable|MergedDistribution)
RETURN collect({identifier: merged.identifier, supersededBy: keeper.identifier}) AS superseded;"""
    )


def test_check_merge_preconditions(query_builder: QueryBuilder) -> None:
    query = query_builder.check_merge_preconditions()
    assert (
        query.render()
        == """\
OPTIONAL MATCH (goner:MergedPerson|MergedVariable|MergedDistribution {identifier: $goner_identifier})
OPTIONAL MATCH (keeper:MergedPerson|MergedVariable|MergedDistribution {identifier: $keeper_identifier})
WITH
   count(DISTINCT goner) = 1 AS goner_exists,
   count(DISTINCT keeper) = 1 AS keeper_exists,
   elementId(goner) <> elementId(keeper) AS not_self_merge,
   labels(goner) = labels(keeper) AS same_merged_type,
   NOT ANY(label IN labels(keeper) WHERE label IN $non_mergeable_types) AS merging_of_type_is_allowed,
   CASE WHEN goner IS NOT NULL THEN
      NOT EXISTS { (goner)<-[:stableTargetId]-(:AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:supersededBy]->() }
   END AS goner_not_superseded,
   CASE WHEN keeper IS NOT NULL THEN
      NOT EXISTS { (keeper)<-[:stableTargetId]-(:AdditivePerson|AdditiveVariable|AdditiveDistribution)-[:supersededBy]->() }
   END AS keeper_not_superseded,
   CASE WHEN goner IS NOT NULL THEN
      COUNT {
         MATCH (component:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[edge]->(goner)
         WHERE type(edge) <> "stableTargetId"
         MATCH (component)-[:stableTargetId]->(referencing:MergedPerson|MergedVariable|MergedDistribution)
         RETURN DISTINCT referencing
      } <= $max_referencing_items
   END AS goner_referencing_items_within_limit
RETURN *;"""
    )


def test_move_extracted_items(query_builder: QueryBuilder) -> None:
    query = query_builder.move_extracted_items()
    assert (
        query.render()
        == """\
MATCH (keeper:MergedPerson|MergedVariable|MergedDistribution {identifier: $keeper_identifier})
MATCH (extracted:ExtractedPerson|ExtractedVariable|ExtractedDistribution)-[old:stableTargetId]->(:MergedPerson|MergedVariable|MergedDistribution {identifier: $goner_identifier})

MERGE (extracted)-[:stableTargetId {position: 0}]->(keeper)
DELETE old

RETURN
    collect({
        identifier: extracted.identifier,
        hadPrimarySource: [(extracted)-[:hadPrimarySource]->(primary_source) | primary_source.identifier][0],
        identifierInPrimarySource: extracted.identifierInPrimarySource,
        stableTargetId: keeper.identifier
    }) AS moved_identities;"""
    )


def test_check_merge_postconditions(query_builder: QueryBuilder) -> None:
    query = query_builder.check_merge_postconditions()
    assert (
        query.render()
        == """\
OPTIONAL MATCH (goner:MergedPerson|MergedVariable|MergedDistribution {identifier: $goner_identifier})
RETURN
   CASE WHEN goner IS NOT NULL THEN
      NOT EXISTS {
         MATCH (source:ExtractedPerson|ExtractedVariable|ExtractedDistribution|AdditivePerson|AdditiveVariable|AdditiveDistribution)-[]->(goner)
         WHERE NOT (
            source:AdditivePerson|AdditiveVariable|AdditiveDistribution AND EXISTS { (source)-[:stableTargetId]->(goner) }
         )
      }
   END AS no_dangling_references;"""
    )


def test_merge_item(query_builder: QueryBuilder) -> None:
    query = query_builder.get_ingest_query_for_entity_type("ExtractedVariable")
    assert (
        query
        == """\
CYPHER 25

WITH $data AS data

MERGE (merged:MergedVariable {identifier: data.stableTargetId})
CALL (merged, data) {
  WHEN data.identifier IS NOT NULL THEN {
    MERGE (main:ExtractedVariable {identifier: data.identifier})-[:stableTargetId {position: 0}]->(merged)
    RETURN main
  }
  ELSE {
    MERGE (main:ExtractedVariable )-[:stableTargetId {position: 0}]->(merged)
    RETURN main
  }
}

SET main += data.nodeProps

WITH main, merged.identifier AS stableTargetId, data

CALL (main, data) {
    UNWIND data.createRels AS createRel
    MERGE (main)-[newCreateEdge:$(createRel.edgeLabel) {position: createRel.edgeProps.position}]->(creationTarget:$(createRel.nodeLabels))
    SET creationTarget += createRel.nodeProps
    RETURN collect(newCreateEdge) as newCreateEdges
}

CALL (main, data) {
    UNWIND data.linkRels AS linkRel
    MATCH (linkTarget:MergedPrimarySource|MergedResource|MergedVariable|MergedVariableGroup {identifier: linkRel.nodeProps.identifier})
    MERGE (main)-[newLinkEdge:$(linkRel.edgeLabel) {position: linkRel.edgeProps.position}]->(linkTarget)
    RETURN collect(newLinkEdge) as newLinkEdges
}

CALL (main, newCreateEdges) {
    OPTIONAL MATCH (main)-[gcEdge:description|label]->(gcNode:Text)
        WHERE NOT gcEdge IN newCreateEdges
    DETACH DELETE gcNode
}

CALL (main, newLinkEdges) {
    OPTIONAL MATCH (main)-[gcEdge:belongsTo|hadPrimarySource|usedIn]->(:MergedPrimarySource|MergedResource|MergedVariable|MergedVariableGroup)
    WHERE NOT gcEdge IN newLinkEdges
    DELETE gcEdge
}

CALL (main) {
    MATCH (main)-[createEdge]->(createNode:Text)
    ORDER BY type(createEdge), createEdge.position
    RETURN collect(
        {
            nodeLabels: labels(createNode),
            nodeProps: properties(createNode),
            edgeLabel: type(createEdge),
            edgeProps: properties(createEdge)
        }
    ) AS createRels
}

CALL (main) {
    MATCH (main)-[linkEdge]->(linkNode:MergedPrimarySource|MergedResource|MergedVariable|MergedVariableGroup)
    WHERE type(linkEdge) <> "stableTargetId"
    ORDER BY type(linkEdge), linkEdge.position
    RETURN collect(
        {
            nodeLabels: labels(linkNode),
            nodeProps: properties(linkNode),
            edgeLabel: type(linkEdge),
            edgeProps: properties(linkEdge)
        }
    ) AS linkRels
}

RETURN
    main.identifier AS identifier,
    stableTargetId,
    head(labels(main)) AS entityType,
    linkRels,
    createRels,
    properties(main) AS nodeProps;"""
    )
