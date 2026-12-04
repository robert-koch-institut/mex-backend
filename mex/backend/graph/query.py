from functools import cache
from itertools import chain
from typing import TYPE_CHECKING, Annotated, Any

from jinja2 import (
    Environment,
    PackageLoader,
    StrictUndefined,
    Template,
    select_autoescape,
)
from pydantic import StringConstraints, validate_call

from mex.backend.graph.constants import NO_REFERENCE_SENTINEL
from mex.backend.graph.models import IngestParams
from mex.backend.settings import BackendSettings
from mex.common.connector import BaseConnector
from mex.common.fields import (
    NESTED_ENTITY_TYPES_BY_CLASS_NAME,
    NESTED_ENTITY_TYPES_BY_FIELD_BY_CLASS_NAME,
    REFERENCE_FIELDS_BY_CLASS_NAME,
    REFERENCED_ENTITY_TYPES_BY_CLASS_NAME,
)
from mex.common.models import (
    ADDITIVE_MODEL_CLASSES_BY_NAME,
    EXTRACTED_AND_RULE_MODEL_CLASSES_BY_NAME,
    EXTRACTED_MODEL_CLASSES_BY_NAME,
    MERGED_MODEL_CLASSES_BY_NAME,
    MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID,
    RULE_MODEL_CLASSES_BY_NAME,
    RULE_MODEL_CLASSES_BY_TYPE_BY_NAME,
    SUBTRACTIVE_MODEL_CLASSES_BY_NAME,
)
from mex.common.transform import (
    dromedary_to_kebab,
    dromedary_to_snake,
    ensure_postfix,
    ensure_prefix,
    kebab_to_camel,
    snake_to_dromedary,
)
from mex.common.types import NESTED_MODEL_CLASSES_BY_NAME

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping


@validate_call
def render_constraints(
    fields: list[Annotated[str, StringConstraints(pattern=r"^[a-zA-Z]{1,255}$")]],
) -> str:
    """Convert a list of field names into cypher node/edge constraints."""
    return ", ".join(f"{f}: ${f}" for f in fields)


def component_labels(merged_labels: list[str]) -> str:
    """Convert merged labels into the labels of their extracted and rule components.

    Args:
        merged_labels: Merged class names, e.g. `["MergedPerson"]`

    Returns:
        Pipe-delimited extracted and rule class names sharing their stem types,
        e.g. `ExtractedPerson|AdditivePerson|SubtractivePerson|PreventivePerson`
    """
    stem_types = {MERGED_MODEL_CLASSES_BY_NAME[name].stemType for name in merged_labels}
    return "|".join(
        name
        for name, model in chain(
            EXTRACTED_MODEL_CLASSES_BY_NAME.items(), RULE_MODEL_CLASSES_BY_NAME.items()
        )
        if model.stemType in stem_types
    )


class Query:
    """Wrapper for queries that can be rendered."""

    def __init__(
        self, name: str, template: Template, kwargs: Mapping[str, Any]
    ) -> None:
        """Create a new query instance."""
        self.name = name
        self.template = template
        self.kwargs = kwargs

    def render(self) -> str:
        """Render the query for database execution."""
        return self.template.render(**self.kwargs)


class QueryBuilder(BaseConnector):
    """Wrapper around jinja template loading and rendering."""

    def __init__(self) -> None:
        """Create a new jinja environment with template loader, filters and globals."""
        settings = BackendSettings.get()
        self._env = Environment(
            loader=PackageLoader(__package__, package_path="cypher"),
            autoescape=select_autoescape(),
            auto_reload=settings.debug,
            undefined=StrictUndefined,
            block_start_string="<%",
            block_end_string="%>",
            variable_start_string="<<",
            variable_end_string=">>",
            comment_start_string="<#",
            comment_end_string="#>",
        )
        self._env.filters.update(
            snake_to_dromedary=snake_to_dromedary,
            dromedary_to_snake=dromedary_to_snake,
            dromedary_to_kebab=dromedary_to_kebab,
            kebab_to_camel=kebab_to_camel,
            ensure_prefix=ensure_prefix,
            ensure_postfix=ensure_postfix,
            render_constraints=render_constraints,
            component_labels=component_labels,
        )
        self._env.globals.update(
            any_additive_label="|".join(ADDITIVE_MODEL_CLASSES_BY_NAME),
            any_extracted_label="|".join(EXTRACTED_MODEL_CLASSES_BY_NAME),
            any_merged_label="|".join(MERGED_MODEL_CLASSES_BY_NAME),
            any_nested_label="|".join(NESTED_MODEL_CLASSES_BY_NAME),
            any_rule_label="|".join(RULE_MODEL_CLASSES_BY_NAME),
            any_subtractive_label="|".join(SUBTRACTIVE_MODEL_CLASSES_BY_NAME),
            any_extracted_or_rule_label="|".join(
                chain(EXTRACTED_MODEL_CLASSES_BY_NAME, RULE_MODEL_CLASSES_BY_NAME)
            ),
            rule_set_fields=list(RULE_MODEL_CLASSES_BY_TYPE_BY_NAME),
            no_reference=NO_REFERENCE_SENTINEL,
            mex_editor_primary_source=str(MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID),
        )
        self.get_ingest_query_for_entity_type = cache(
            self._get_ingest_query_for_entity_type
        )

    def __getattr__(self, name: str) -> Callable[..., Query]:
        """Load the template with the given `name` and return a query factory."""
        template = self._env.get_template(f"{name}.cql")
        return lambda **kwargs: Query(name, template, kwargs)

    def _get_ingest_query_for_entity_type(self, entity_type: str) -> str:
        """Create an ingest query for the given entity type.

        Generates a complex Cypher query template for ingesting extracted or rule
        models into the graph database. The query handles creation of nodes, nested
        objects (Text, Link), and reference relationships. Results are cached
        for performance.

        Args:
            entity_type: The entity type name (e.g. "ExtractedPerson", "AdditivePerson")

        Raises:
            KeyError: If the entity type is not found in the model classes

        Returns:
            Cypher query string template for ingesting this entity type
        """
        stem_type = EXTRACTED_AND_RULE_MODEL_CLASSES_BY_NAME[entity_type].stemType
        merged_label = ensure_prefix(stem_type, "Merged")
        nested_fields = sorted(
            field
            for field, types in NESTED_ENTITY_TYPES_BY_FIELD_BY_CLASS_NAME[
                entity_type
            ].items()
            if types
        )
        nested_types_for_class = NESTED_ENTITY_TYPES_BY_CLASS_NAME[entity_type]
        ref_fields_for_class = REFERENCE_FIELDS_BY_CLASS_NAME[entity_type]
        ref_fields = sorted(set(ref_fields_for_class) - {"stableTargetId"})
        ref_types_for_class = REFERENCED_ENTITY_TYPES_BY_CLASS_NAME[entity_type]
        params = IngestParams(
            merged_label=merged_label,
            node_label=entity_type,
            used_referenced_labels=ref_types_for_class,
            used_nested_labels=nested_types_for_class,
            detach_node_edges=ref_fields,
            delete_node_edges=nested_fields,
            has_link_rels=bool(ref_types_for_class),
            has_create_rels=bool(nested_types_for_class),
        )
        query_builder = QueryBuilder.get()
        query = query_builder.merge_item(params=params)
        return query.render()

    def close(self) -> None:
        """Clean up the connector."""
        self.get_ingest_query_for_entity_type.cache_clear()
