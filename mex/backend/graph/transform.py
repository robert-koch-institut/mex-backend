from itertools import groupby
from typing import TYPE_CHECKING, TypedDict, cast

from pydantic_core import ErrorDetails

from mex.backend.graph.constants import NO_REFERENCE_SENTINEL
from mex.backend.graph.models import (
    ExtractedPrimarySourceWithHardcodedIdentifiers,
    GraphRel,
    IngestData,
)
from mex.common.fields import (
    FINAL_FIELDS_BY_CLASS_NAME,
    MUTABLE_FIELDS_BY_CLASS_NAME,
    NESTED_ENTITY_TYPES_BY_FIELD_BY_CLASS_NAME,
    REFERENCE_FIELDS_BY_CLASS_NAME,
    REFERENCED_ENTITY_TYPES_BY_FIELD_BY_CLASS_NAME,
)
from mex.common.models import (
    AnyExtractedModel,
    AnyRuleModel,
    AnyRuleSetResponse,
)
from mex.common.transform import clean_dict, to_key_and_values
from mex.common.utils import ensure_list

if TYPE_CHECKING:
    from collections.abc import Sequence

    from neo4j.exceptions import Neo4jError

    from mex.backend.graph.models import RawReferenceFilter
    from mex.backend.models import ReferenceFilter
    from mex.common.types import AnyPrimitiveType


class _SearchResultReference(TypedDict):
    """Helper class to show the structure of search result references."""

    label: str  # corresponds to the field name of the pydantic model
    position: int  # if the field in pydantic is a list this helps keep its order
    value: str | dict[str, str | None]  # this can be a raw Identifier, Text or Link


def expand_references_in_search_result(
    refs: list[_SearchResultReference],
) -> dict[str, list[str | dict[str, str | None]]]:
    """Expand the `_refs` collection in a search result item.

    Each item in a search result has a collection of `_refs` in the form of
    `_SearchResultReference`. Before parsing them into pydantic, we need to inline
    the references back into the `item` dictionary.
    """
    # TODO(ND): try to re-write directly in the cypher query, if we can use `apoc`
    sorted_refs = sorted(refs, key=lambda ref: (ref["label"], ref["position"]))
    groups = groupby(sorted_refs, lambda ref: ref["label"])
    return {label: [ref["value"] for ref in group] for label, group in groups}


def transform_reference_filters_to_raw_filters(
    reference_filters: Sequence[ReferenceFilter] | None,
) -> list[RawReferenceFilter]:
    """Convert reference filters to raw dicts for cypher query parameters.

    A ``None`` identifier is replaced with the no-reference sentinel so the cypher
    query can match items without that relationship.

    Args:
        reference_filters: Optional sequence of reference filters

    Returns:
        List of dictionaries containing field name and sanitized identifiers
    """
    reference_filter_list = reference_filters or []
    return [
        {
            "field": str(reference_filter.field.value),
            "identifiers": [
                NO_REFERENCE_SENTINEL if ref_id is None else str(ref_id)
                for ref_id in reference_filter.identifiers
            ],
        }
        for reference_filter in reference_filter_list
    ]


def transform_reference_filters_to_raw_fields(
    reference_filters: Sequence[ReferenceFilter] | None,
) -> list[str]:
    """Extract raw field names from reference filters.

    Args:
        reference_filters: Optional sequence of reference filters

    Returns:
        List of field names
    """
    reference_filter_list = reference_filters or []
    return [str(f.field.value) for f in reference_filter_list]


def transform_model_into_ingest_data(
    model: AnyExtractedModel
    | ExtractedPrimarySourceWithHardcodedIdentifiers
    | AnyRuleModel,
    stable_target_id: str,
) -> IngestData:
    """Transform the given model into an ingestion instruction.

    Converts an extracted or rule model into structured data ready for database
    ingestion. Handles field categorization (mutable vs final), reference
    field processing, and nested object preparation.

    Args:
        model: The extracted or rule model to transform for ingestion
        stable_target_id: Identifier of the associated merged item

    Returns:
        IngestData object containing query parameters and metadata
    """
    nested_types_by_field = NESTED_ENTITY_TYPES_BY_FIELD_BY_CLASS_NAME[model.entityType]
    nested_fields = sorted(
        field for field, types in nested_types_by_field.items() if types
    )
    mutable_fields = sorted(
        set(MUTABLE_FIELDS_BY_CLASS_NAME[model.entityType]) - set(nested_fields)
    )
    final_fields = FINAL_FIELDS_BY_CLASS_NAME[model.entityType]
    ref_fields_for_class = REFERENCE_FIELDS_BY_CLASS_NAME[model.entityType]
    ref_fields = sorted(set(ref_fields_for_class) - {"stableTargetId"})
    ref_field_types = REFERENCED_ENTITY_TYPES_BY_FIELD_BY_CLASS_NAME[model.entityType]

    mutable_values = model.model_dump(include=set(mutable_fields))
    final_values = model.model_dump(include=set(final_fields))
    all_values = {**mutable_values, **final_values}

    # nested values keep their model instances, because fields like `hasLegalBasis`
    # mix `Text` and `Link` and the node label depends on each value's type
    nested_values = {field: getattr(model, field) for field in nested_fields}

    ref_values = model.model_dump(include=set(ref_fields))

    create_rels = []
    for edge_label, nested_models in to_key_and_values(nested_values):
        for position, nested_model in enumerate(nested_models):
            create_rels.append(
                GraphRel(
                    edgeLabel=edge_label,
                    edgeProps={"position": position},
                    nodeLabels=[type(nested_model).__name__],
                    nodeProps=nested_model.model_dump(),
                )
            )

    link_rels = []
    for field, identifiers in to_key_and_values(ref_values):
        for position, identifier in enumerate(identifiers):
            link_rels.append(
                GraphRel(
                    edgeLabel=field,
                    edgeProps={"position": position},
                    nodeLabels=ref_field_types[field],
                    nodeProps={"identifier": identifier},
                )
            )

    return IngestData(
        identifier=None if isinstance(model, AnyRuleModel) else str(model.identifier),
        stableTargetId=stable_target_id,
        entityType=model.entityType,
        nodeProps=all_values,
        linkRels=link_rels,
        createRels=create_rels,
    )


def redirect_references[ModelT: AnyExtractedModel | AnyRuleModel](
    model: ModelT,
    old: str,
    new: str,
    owner: str,
) -> ModelT:
    """Point all references of the given model from one merged item at another.

    References to `old` are replaced with `new`. References that would end up pointing
    at the merged item the model itself belongs to are dropped, because an item must
    not reference itself. Duplicates are removed while preserving order, which also
    keeps the positions of the resulting relations contiguous once the model is
    ingested again.

    Args:
        model: Extracted or rule model whose references to rewrite
        old: Identifier of the merged item that should no longer be referenced
        new: Identifier of the merged item that should be referenced instead
        owner: Identifier of the merged item the given model belongs to

    Returns:
        A copy of the model with its references rewritten
    """
    ref_fields = set(REFERENCE_FIELDS_BY_CLASS_NAME[model.entityType]) - {
        "stableTargetId"
    }
    updates: dict[str, list[str]] = {}
    for field in sorted(ref_fields):
        redirected: list[str] = []
        for value in ensure_list(getattr(model, field)):
            identifier = new if str(value) == old else str(value)
            if identifier != owner and identifier not in redirected:
                redirected.append(identifier)
        updates[field] = redirected
    # empty lists are coerced back to `None` for single-valued reference fields
    return cast("ModelT", type(model).model_validate({**model.model_dump(), **updates}))


def get_referenced_identifiers(
    model: AnyExtractedModel
    | ExtractedPrimarySourceWithHardcodedIdentifiers
    | AnyRuleModel,
) -> list[str]:
    """Collect the identifiers of all merged items the given model references.

    Args:
        model: Extracted or rule model whose references to collect

    Returns:
        Identifiers of referenced merged items, excluding its own stable target id
    """
    ref_fields = set(REFERENCE_FIELDS_BY_CLASS_NAME[model.entityType]) - {
        "stableTargetId"
    }
    return [
        str(value)
        for field in sorted(ref_fields)
        for value in ensure_list(getattr(model, field))
    ]


def get_graph_rel_id(rel: GraphRel) -> tuple[str, int]:
    """Returns a string uniquely identifying the GraphRel."""
    return rel["edgeLabel"], cast("int", rel["edgeProps"]["position"])


def validate_ingested_data(
    data_in: IngestData, data_out: IngestData
) -> list[ErrorDetails]:
    """Validate that the ingestion has been executed successfully."""
    error_details = []
    for field in ("stableTargetId", "identifier", "entityType", "nodeProps"):
        value_in = clean_dict(getattr(data_in, field))
        value_out = clean_dict(getattr(data_out, field))
        if value_out != value_in:
            error_details.append(
                ErrorDetails(
                    type="transaction_failed",
                    msg="ingested data did not match expectation",
                    loc=(field,),
                    input=value_out,
                    ctx={"expected": value_in},
                )
            )
    for rel_field in ("linkRels", "createRels"):
        in_lookup = {
            get_graph_rel_id(rel): cast("GraphRel", rel)
            for rel in getattr(data_in, rel_field)
        }
        out_lookup = {
            get_graph_rel_id(rel): cast("GraphRel", rel)
            for rel in getattr(data_out, rel_field)
        }
        for rel_id, out_rel in out_lookup.items():
            in_rel = in_lookup.get(rel_id)
            if not in_rel:
                error_details.append(
                    ErrorDetails(
                        type="transaction_failed",
                        msg="ingestion would have created unexpected relation",
                        loc=(rel_field, *rel_id),
                        input=out_rel,
                        ctx={"expected": None},
                    )
                )
                continue
            if not set(out_rel["nodeLabels"]) <= set(in_rel["nodeLabels"]):
                error_details.append(
                    ErrorDetails(
                        type="transaction_failed",
                        msg="referenced node has unexpected labels",
                        loc=(rel_field, *rel_id, "nodeLabels"),
                        input=out_rel["nodeLabels"],
                        ctx={"expected": in_rel["nodeLabels"]},
                    )
                )
            if clean_dict(out_rel["nodeProps"]) != clean_dict(in_rel["nodeProps"]):
                error_details.append(
                    ErrorDetails(
                        type="transaction_failed",
                        msg="referenced node has unexpected properties",
                        loc=(rel_field, *rel_id, "nodeProps"),
                        input=out_rel["nodeProps"],
                        ctx={"expected": in_rel["nodeProps"]},
                    )
                )
        for rel_id, in_rel in in_lookup.items():
            if rel_id not in out_lookup:
                error_details.append(
                    ErrorDetails(
                        type="transaction_failed",
                        msg="ingestion failed to create expected relation",
                        loc=(rel_field, *rel_id),
                        input=None,
                        ctx={"expected": in_rel},
                    )
                )
    return error_details


def get_error_details_from_neo4j_error(
    input_: AnyExtractedModel
    | AnyRuleSetResponse
    | ExtractedPrimarySourceWithHardcodedIdentifiers
    | AnyPrimitiveType,
    error: Neo4jError,
) -> list[ErrorDetails]:
    """Convert an input context and a neo4j error into error details."""
    return [
        ErrorDetails(
            type=error.code or "unknown",
            msg=error.message or "unknown",
            loc=(),
            input=input_,
            ctx={"meta": error.metadata},
        )
    ]
