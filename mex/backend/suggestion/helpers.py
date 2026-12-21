import math
import time
from threading import Lock
from typing import TYPE_CHECKING, Any

from neo4j.exceptions import Neo4jError
from pydantic import BaseModel

from mex.backend.cache import get_cache_connector
from mex.backend.graph.connector import GraphConnector
from mex.backend.models import ReferenceFilter
from mex.backend.settings import BackendSettings
from mex.backend.suggestion.constants import (
    AGGREGATION_TOP_K,
    CORPUS_PRIOR_CACHE_PREFIX,
    CORPUS_PRIOR_FAILURE_BACKOFF,
    CORPUS_PRIOR_QUERY_TIMEOUT,
    NEIGHBOURHOOD_HIT_LIMIT,
    NEIGHBOURHOOD_SIZE,
    SUGGESTION_QUERY_TIMEOUT,
)
from mex.backend.suggestion.models import SuggestionResponse
from mex.backend.suggestion.scoring import score_field
from mex.backend.suggestion.transform import (
    FieldAggregation,
    Neighbour,
    escape_query_string,
    transform_aggregations,
    transform_neighbours,
)
from mex.backend.types import (
    SUGGESTIBLE_FIELDS_BY_CLASS_NAME,
    MergedType,
    ReferenceFieldName,
    SuggestibleFieldName,
)
from mex.common.fields import (
    REFERENCE_FIELDS_BY_CLASS_NAME,
    SEARCHABLE_FIELDS,
    STRING_FIELDS_BY_CLASS_NAME,
    TEXT_FIELDS_BY_CLASS_NAME,
    VOCABULARIES_BY_FIELDS_BY_CLASS_NAMES,
)
from mex.common.logging import logger
from mex.common.transform import ensure_prefix

if TYPE_CHECKING:
    from collections.abc import Sequence

    from mex.common.models import AnyAdditiveModel

#: guards the corpus prior refresh, so a cold or expired cache sends one corpus
#: wide aggregation per process to the graph, not one per in-flight request
_CORPUS_PRIOR_REFRESH = Lock()
#: monotonic time of the last failed refresh per entity type, so a prior that
#: keeps failing is retried once per backoff rather than on every request
_CORPUS_PRIOR_FAILED_AT: dict[str, float] = {}


class CachedAggregations(BaseModel):
    """A corpus wide field value distribution, with the time it was computed.

    The cache connectors have no expiry of their own, so freshness is carried in
    the payload and checked on read. The timestamp is unix epoch seconds rather
    than a datetime, because the cache serializes with `MExEncoder`, which has
    no datetime support.
    """

    createdAt: float
    cohortSize: int
    aggregations: list[dict[str, Any]]


def _iter_field_values(additive: AnyAdditiveModel, field_names: list[str]) -> list[Any]:
    """Flatten the populated values of the given fields into a single list."""
    values: list[Any] = []
    for field_name in field_names:
        value = getattr(additive, field_name, None)
        if value is None:
            continue
        if isinstance(value, list):
            values.extend(value)
        else:
            values.append(value)
    return values


def derive_query_string(additive: AnyAdditiveModel) -> str:
    """Assemble an escaped lucene query string from a draft item's free text.

    Both text and plain string fields are used, so the caller does not have to
    know which shape a given field has. The result is escaped, because a draft
    is by definition half typed and lucene would otherwise refuse to parse it.

    Fields the full text index itself holds, such as `title`, come first: the
    query is capped at a few dozen terms, and a long description must not crowd
    out the terms most likely to match a stored item.
    """
    class_name = additive.entityType
    field_names = [
        *TEXT_FIELDS_BY_CLASS_NAME[class_name],
        *STRING_FIELDS_BY_CLASS_NAME[class_name],
    ]
    raw_values = _iter_field_values(
        additive,
        sorted(field_names, key=lambda name: name not in SEARCHABLE_FIELDS),
    )
    return escape_query_string(
        " ".join(str(getattr(value, "value", value)) for value in raw_values if value)
    )


def derive_reference_filters(
    additive: AnyAdditiveModel,
    exclude_fields: Sequence[str],
) -> list[ReferenceFilter]:
    """Build reference filters from the references populated on a draft item.

    Only fields that are both populated and known to be reference fields are
    used, so a draft that has not yet picked a unit simply contributes no
    filter rather than an empty one. Fields that are being suggested are left
    out, because filtering the cohort on a field would make every member agree
    with the draft on it, and the suggestion would merely echo the input.
    """
    populated = {
        field_name: identifiers
        for field_name in REFERENCE_FIELDS_BY_CLASS_NAME[additive.entityType]
        if field_name not in exclude_fields
        and (identifiers := _iter_field_values(additive, [field_name]))
    }
    return [
        ReferenceFilter(
            field=ReferenceFieldName(field_name),
            identifiers=[str(identifier) for identifier in identifiers],
        )
        for field_name, identifiers in populated.items()
    ]


def derive_field_names(
    additive: AnyAdditiveModel,
    requested: Sequence[SuggestibleFieldName],
) -> list[str]:
    """Pick the vocabulary and reference fields to suggest for a draft item.

    Defaults to the fields the draft has not filled in yet: there is no point
    ranking a field the user has already answered, and leaving them out keeps
    the response small. An explicit request wins, but is still restricted to
    fields that exist on this entity type.
    """
    available = SUGGESTIBLE_FIELDS_BY_CLASS_NAME[additive.entityType]
    if requested:
        wanted = {str(field.value) for field in requested}
        return [name for name in available if name in wanted]
    return [name for name in available if not _iter_field_values(additive, [name])]


def get_corpus_prior(
    entity_type: str,
    fields: Sequence[str],
) -> tuple[int, dict[str, FieldAggregation]]:
    """Fetch the unconditioned distribution for an entity type, via the cache.

    This is the one query that scales with the size of the graph, and it only
    changes on ingest, so it is cached. It is always computed over the full
    field list for the entity type regardless of what this request asked for,
    so that every request shares one cache entry.

    Only one request per process refreshes the prior at a time. Concurrent
    requests and failed refreshes get the stale entry, or an empty prior when
    there is none, because the transaction memory pool is shared by every
    query on the graph and the endpoint is called while a user types. After a
    failed refresh, the next attempt waits `CORPUS_PRIOR_FAILURE_BACKOFF`.
    """
    settings = BackendSettings.get()
    cache = get_cache_connector()
    key = f"{CORPUS_PRIOR_CACHE_PREFIX}:{entity_type}"

    def read_cache() -> CachedAggregations | None:
        if cached := cache.get_value(key):
            return CachedAggregations.model_validate(cached)
        return None

    def is_fresh(corpus: CachedAggregations | None) -> bool:
        return bool(
            corpus
            and time.time() - corpus.createdAt < settings.suggestion_corpus_prior_ttl
        )

    def unpack(
        corpus: CachedAggregations | None,
    ) -> tuple[int, dict[str, FieldAggregation]]:
        if corpus is None:
            return 0, {}
        return corpus.cohortSize, transform_aggregations(corpus.aggregations)

    corpus = read_cache()
    if is_fresh(corpus):
        return unpack(corpus)
    failed_at = _CORPUS_PRIOR_FAILED_AT.get(entity_type, -math.inf)
    if time.monotonic() - failed_at < CORPUS_PRIOR_FAILURE_BACKOFF:
        return unpack(corpus)
    if not _CORPUS_PRIOR_REFRESH.acquire(blocking=False):
        return unpack(corpus)
    try:
        corpus = read_cache()  # another request may have refreshed it meanwhile
        if not is_fresh(corpus) and (
            refreshed := _query_corpus_prior(entity_type, fields)
        ):
            corpus = refreshed
            cache.set_value(key, corpus)
        return unpack(corpus)
    finally:
        _CORPUS_PRIOR_REFRESH.release()


def _query_corpus_prior(
    entity_type: str, fields: Sequence[str]
) -> CachedAggregations | None:
    """Aggregate the corpus prior, or note the failure and return None."""
    try:
        record = (
            GraphConnector.get()
            .aggregate_field_values(
                entity_type=[entity_type],
                fields=fields,
                reference_filters=None,
                exclude_identifier=None,
                top_k=AGGREGATION_TOP_K,
                timeout=CORPUS_PRIOR_QUERY_TIMEOUT,
            )
            .one()
        )
    except Neo4jError:
        _CORPUS_PRIOR_FAILED_AT[entity_type] = time.monotonic()
        logger.warning(
            "suggestion corpus prior query failed, retrying in %ss",
            CORPUS_PRIOR_FAILURE_BACKOFF,
            exc_info=True,
        )
        return None
    _CORPUS_PRIOR_FAILED_AT.pop(entity_type, None)
    return CachedAggregations(
        createdAt=time.time(),
        cohortSize=int(record["cohortSize"]),
        aggregations=record["aggregations"],
    )


def suggest_field_values_from_graph(
    additive: AnyAdditiveModel,
    requested_fields: Sequence[SuggestibleFieldName],
    exclude_identifier: str | None,
    limit: int,
    min_confidence: float,
) -> SuggestionResponse:
    """Suggest likely field values for a partially filled draft item.

    Vocabulary fields are ranked by concept URI, reference fields by the merged
    identifier they point to. Provenance references are never suggested.

    Args:
        additive: The draft item, with whatever the user has entered so far
        requested_fields: Fields to rank, or empty for the unfilled ones
        exclude_identifier: Merged item to leave out of every conditioned signal
        limit: How many candidates to return per field
        min_confidence: Drop candidates scoring below this

    Returns:
        Per field ranked candidates with confidences and their evidence
    """
    entity_type = ensure_prefix(additive.stemType, "Merged")
    field_names = derive_field_names(additive, requested_fields)
    if not field_names:
        return SuggestionResponse(
            entityType=MergedType(entity_type),
            cohortSize=0,
            neighbourhoodSize=0,
            suggestions=[],
        )

    all_fields = SUGGESTIBLE_FIELDS_BY_CLASS_NAME[additive.entityType]
    corpus_size, corpus = get_corpus_prior(entity_type, all_fields)

    connector = GraphConnector.get()
    cohort_size = 0
    cohort: dict[str, FieldAggregation] = {}
    if reference_filters := derive_reference_filters(additive, field_names):
        try:
            record = connector.aggregate_field_values(
                entity_type=[entity_type],
                fields=field_names,
                reference_filters=reference_filters,
                exclude_identifier=exclude_identifier,
                top_k=AGGREGATION_TOP_K,
                timeout=SUGGESTION_QUERY_TIMEOUT,
            ).one()
        except Neo4jError:
            # a degraded answer from the remaining signals beats a 500 in a
            # form the user is actively typing into
            logger.warning("suggestion cohort query failed", exc_info=True)
        else:
            cohort_size = int(record["cohortSize"])
            cohort = transform_aggregations(record["aggregations"])

    neighbours: list[Neighbour] = []
    if query_string := derive_query_string(additive):
        try:
            record = connector.fetch_field_neighbourhood(
                query_string=query_string,
                entity_type=[entity_type],
                fields=field_names,
                exclude_identifier=exclude_identifier,
                hit_limit=NEIGHBOURHOOD_HIT_LIMIT,
                neighbour_limit=NEIGHBOURHOOD_SIZE,
                timeout=SUGGESTION_QUERY_TIMEOUT,
            ).one()
        except Neo4jError:
            logger.warning("suggestion neighbourhood query failed", exc_info=True)
        else:
            neighbours = transform_neighbours(record["neighbours"])

    vocabularies = VOCABULARIES_BY_FIELDS_BY_CLASS_NAMES[entity_type]
    suggestions = [
        score_field(
            field_name=SuggestibleFieldName(field_name),
            allowed_values=(
                frozenset(str(concept.value) for concept in vocabularies[field_name])
                if field_name in vocabularies
                else None
            ),
            cohort=cohort.get(field_name),
            corpus=corpus.get(field_name),
            neighbours=neighbours,
            limit=limit,
            min_confidence=min_confidence,
        )
        for field_name in field_names
    ]
    return SuggestionResponse(
        entityType=MergedType(entity_type),
        cohortSize=cohort_size or corpus_size,
        neighbourhoodSize=len(neighbours),
        suggestions=suggestions,
    )
