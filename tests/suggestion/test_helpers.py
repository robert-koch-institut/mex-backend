import time
from typing import TYPE_CHECKING

import pytest
from neo4j.exceptions import Neo4jError
from pytest import MonkeyPatch

from mex.backend.cache import get_cache_connector
from mex.backend.graph.connector import GraphConnector
from mex.backend.settings import BackendSettings
from mex.backend.suggestion import helpers
from mex.backend.suggestion.constants import (
    CORPUS_PRIOR_CACHE_PREFIX,
    CORPUS_PRIOR_FAILURE_BACKOFF,
    CORPUS_PRIOR_QUERY_TIMEOUT,
    MAX_QUERY_TERMS,
)
from mex.backend.suggestion.helpers import (
    _CORPUS_PRIOR_REFRESH,
    CachedAggregations,
    derive_field_names,
    derive_query_string,
    derive_reference_filters,
    get_corpus_prior,
    suggest_field_values_from_graph,
)
from mex.backend.suggestion.models import SuggestionSource
from mex.backend.types import SuggestibleFieldName
from mex.common.models import AdditiveContactPoint, AdditiveResource
from mex.common.types import Text, TextLanguage, Theme

if TYPE_CHECKING:
    from tests.conftest import MockedGraph

EMPTY_AGGREGATION: list[dict[str, object]] = [{"cohortSize": 0, "aggregations": []}]
EMPTY_NEIGHBOURHOOD: list[dict[str, object]] = [{"neighbours": []}]


def test_derive_query_string_joins_text_and_string_fields() -> None:
    additive = AdditiveResource(
        title=[Text(value="Kohortenstudie", language=TextLanguage.DE)],
        description=[Text(value="Eine Studie", language=TextLanguage.DE)],
        doi="https://doi.org/10.1000/xyz",
    )

    query_string = derive_query_string(additive)

    assert "Kohortenstudie" in query_string
    assert "Eine Studie" in query_string
    assert r"\/" in query_string  # the doi's slashes are escaped


def test_derive_query_string_puts_indexed_fields_first() -> None:
    """A long description must not crowd the title out of the capped query."""
    additive = AdditiveResource(
        description=[
            Text(
                value=" ".join(f"wort{index}" for index in range(500)),
                language=TextLanguage.DE,
            )
        ],
        title=[Text(value="Kohortenstudie", language=TextLanguage.DE)],
    )

    query_string = derive_query_string(additive)

    assert query_string.split()[0] == "Kohortenstudie"
    assert len(query_string.split()) == MAX_QUERY_TERMS


def test_derive_query_string_is_empty_without_text() -> None:
    assert derive_query_string(AdditiveResource()) == ""


def test_derive_query_string_escapes_half_typed_input() -> None:
    additive = AdditiveResource(
        title=[Text(value="Laborbefund AND (", language=TextLanguage.DE)]
    )

    assert derive_query_string(additive) == r"Laborbefund \("


def test_derive_reference_filters() -> None:
    additive = AdditiveResource(unitInCharge=["bFQoRhcVH5DHUq"])

    filters = derive_reference_filters(additive, [])

    assert len(filters) == 1
    assert str(filters[0].field.value) == "unitInCharge"
    assert filters[0].identifiers == ["bFQoRhcVH5DHUq"]


def test_derive_reference_filters_without_references() -> None:
    assert derive_reference_filters(AdditiveResource(), []) == []


def test_derive_reference_filters_skips_fields_being_suggested() -> None:
    additive = AdditiveResource(
        unitInCharge=["bFQoRhcVH5DHUq"], contact=["bFQoRhcVH5DHUr"]
    )

    filters = derive_reference_filters(additive, ["contact"])

    assert [str(f.field.value) for f in filters] == ["unitInCharge"]


def test_derive_field_names_defaults_to_unfilled_fields() -> None:
    additive = AdditiveResource(theme=[Theme["PUBLIC_HEALTH"]])

    field_names = derive_field_names(additive, [])

    assert "theme" not in field_names
    assert "accessRestriction" in field_names


def test_derive_field_names_includes_references_but_not_provenance() -> None:
    additive = AdditiveResource(unitInCharge=["bFQoRhcVH5DHUq"])

    field_names = derive_field_names(additive, [])

    assert "unitInCharge" not in field_names
    assert "contact" in field_names
    assert "hadPrimarySource" not in field_names
    assert "supersededBy" not in field_names


def test_derive_field_names_honours_an_explicit_request() -> None:
    additive = AdditiveResource(theme=[Theme["PUBLIC_HEALTH"]])

    assert derive_field_names(additive, [SuggestibleFieldName("theme")]) == ["theme"]


def test_derive_field_names_drops_fields_foreign_to_the_entity_type() -> None:
    assert (
        derive_field_names(AdditiveResource(), [SuggestibleFieldName("activityType")])
        == []
    )


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_caches_the_result(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = EMPTY_AGGREGATION

    get_corpus_prior("MergedResource", ["theme"])

    assert len(mocked_graph.call_args_list) == 1
    assert get_cache_connector().get_value(
        f"{CORPUS_PRIOR_CACHE_PREFIX}:MergedResource"
    )

    get_corpus_prior("MergedResource", ["theme"])

    assert len(mocked_graph.call_args_list) == 1  # served from the cache


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_refetches_a_stale_entry(mocked_graph: MockedGraph) -> None:
    get_cache_connector().set_value(
        f"{CORPUS_PRIOR_CACHE_PREFIX}:MergedResource",
        CachedAggregations(
            createdAt=time.time() - 10_000, cohortSize=1, aggregations=[]
        ),
    )
    mocked_graph.return_value = EMPTY_AGGREGATION

    get_corpus_prior("MergedResource", ["theme"])

    assert len(mocked_graph.call_args_list) == 1


def _explode(*_args: object, **_kwargs: object) -> None:
    message = "MemoryPoolOutOfMemoryError"
    raise Neo4jError(message)


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_degrades_on_neo4j_error(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(GraphConnector, "aggregate_field_values", _explode)

    assert get_corpus_prior("MergedResource", ["theme"]) == (0, {})
    assert not get_cache_connector().get_value(
        f"{CORPUS_PRIOR_CACHE_PREFIX}:MergedResource"
    )


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_backs_off_after_a_failure(monkeypatch: MonkeyPatch) -> None:
    """A failing prior must not spend its timeout again on every request."""
    calls = {"n": 0}

    def count_and_explode(*args: object, **kwargs: object) -> None:
        calls["n"] += 1
        _explode(*args, **kwargs)

    monkeypatch.setattr(GraphConnector, "aggregate_field_values", count_and_explode)
    now = {"t": 1000.0}
    monkeypatch.setattr(time, "monotonic", lambda: now["t"])

    get_corpus_prior("MergedResource", ["theme"])
    get_corpus_prior("MergedResource", ["theme"])
    assert calls["n"] == 1  # backing off

    now["t"] += CORPUS_PRIOR_FAILURE_BACKOFF
    get_corpus_prior("MergedResource", ["theme"])
    assert calls["n"] == 2  # retried once the backoff ran out


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_backoff_is_per_entity_type(
    mocked_graph: MockedGraph, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setitem(
        helpers._CORPUS_PRIOR_FAILED_AT, "MergedActivity", time.monotonic()
    )
    mocked_graph.return_value = EMPTY_AGGREGATION

    get_corpus_prior("MergedResource", ["theme"])

    assert len(mocked_graph.call_args_list) == 1


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_clears_the_backoff_on_success(
    mocked_graph: MockedGraph, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setitem(
        helpers._CORPUS_PRIOR_FAILED_AT,
        "MergedResource",
        time.monotonic() - CORPUS_PRIOR_FAILURE_BACKOFF,
    )
    mocked_graph.return_value = EMPTY_AGGREGATION

    get_corpus_prior("MergedResource", ["theme"])

    assert "MergedResource" not in helpers._CORPUS_PRIOR_FAILED_AT


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_uses_its_own_timeout(mocked_graph: MockedGraph) -> None:
    mocked_graph.return_value = EMPTY_AGGREGATION

    get_corpus_prior("MergedResource", ["theme"])

    assert (
        mocked_graph.call_args_list[0].kwargs["timeout"] == CORPUS_PRIOR_QUERY_TIMEOUT
    )


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_serves_stale_on_error(monkeypatch: MonkeyPatch) -> None:
    get_cache_connector().set_value(
        f"{CORPUS_PRIOR_CACHE_PREFIX}:MergedResource",
        CachedAggregations(
            createdAt=time.time() - 10_000, cohortSize=7, aggregations=[]
        ),
    )
    monkeypatch.setattr(GraphConnector, "aggregate_field_values", _explode)

    cohort_size, _ = get_corpus_prior("MergedResource", ["theme"])

    assert cohort_size == 7
    assert not _CORPUS_PRIOR_REFRESH.locked()


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_serves_stale_while_refreshing(
    mocked_graph: MockedGraph,
) -> None:
    """Concurrent misses must not each run the corpus wide aggregation."""
    get_cache_connector().set_value(
        f"{CORPUS_PRIOR_CACHE_PREFIX}:MergedResource",
        CachedAggregations(
            createdAt=time.time() - 10_000, cohortSize=7, aggregations=[]
        ),
    )

    with _CORPUS_PRIOR_REFRESH:  # another request is refreshing
        cohort_size, _ = get_corpus_prior("MergedResource", ["theme"])

    assert cohort_size == 7
    assert mocked_graph.call_args_list == []


@pytest.mark.usefixtures("settings")
def test_get_corpus_prior_is_empty_while_refreshing_a_cold_cache(
    mocked_graph: MockedGraph,
) -> None:
    with _CORPUS_PRIOR_REFRESH:
        assert get_corpus_prior("MergedResource", ["theme"]) == (0, {})

    assert mocked_graph.call_args_list == []


@pytest.mark.usefixtures("settings")
def test_suggest_degrades_when_the_prior_fails(
    mocked_graph: MockedGraph, monkeypatch: MonkeyPatch
) -> None:
    mocked_graph.return_value = EMPTY_AGGREGATION
    original = GraphConnector.aggregate_field_values
    calls = {"n": 0}

    def explode_on_prior(self: GraphConnector, **kwargs: object) -> object:
        calls["n"] += 1
        if calls["n"] == 1:  # the first call is the corpus prior
            _explode()
        return original(self, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(GraphConnector, "aggregate_field_values", explode_on_prior)

    response = suggest_field_values_from_graph(
        AdditiveResource(unitInCharge=["bFQoRhcVH5DHUq"]), [], None, 3, 0.0
    )

    assert calls["n"] == 2  # the cohort still ran
    assert response.cohortSize == 0


@pytest.mark.usefixtures("settings")
def test_suggest_returns_early_without_suggestible_fields(
    mocked_graph: MockedGraph,
) -> None:
    """Contact points and locations have no vocabulary or reference fields."""
    response = suggest_field_values_from_graph(AdditiveContactPoint(), [], None, 3, 0.0)

    assert response.suggestions == []
    assert mocked_graph.call_args_list == []


@pytest.mark.usefixtures("settings")
def test_suggest_skips_the_neighbourhood_without_text(
    mocked_graph: MockedGraph,
) -> None:
    mocked_graph.return_value = EMPTY_AGGREGATION

    suggest_field_values_from_graph(
        AdditiveResource(unitInCharge=["bFQoRhcVH5DHUq"]), [], None, 3, 0.0
    )

    # the corpus prior and the cohort, but no neighbourhood query
    assert len(mocked_graph.call_args_list) == 2


@pytest.mark.usefixtures("settings")
def test_suggest_skips_the_cohort_without_references(
    mocked_graph: MockedGraph,
) -> None:
    mocked_graph.side_effect = [EMPTY_AGGREGATION, EMPTY_NEIGHBOURHOOD]

    suggest_field_values_from_graph(
        AdditiveResource(title=[Text(value="Studie", language=TextLanguage.DE)]),
        [],
        None,
        3,
        0.0,
    )

    # the corpus prior and the neighbourhood, but no cohort query
    assert len(mocked_graph.call_args_list) == 2


@pytest.mark.usefixtures("settings")
def test_suggest_skips_the_neighbourhood_when_text_escapes_to_nothing(
    mocked_graph: MockedGraph,
) -> None:
    mocked_graph.return_value = EMPTY_AGGREGATION

    suggest_field_values_from_graph(
        AdditiveResource(title=[Text(value="NOT", language=TextLanguage.DE)]),
        [],
        None,
        3,
        0.0,
    )

    assert len(mocked_graph.call_args_list) == 1


@pytest.mark.usefixtures("settings")
def test_suggest_degrades_when_a_signal_fails(
    mocked_graph: MockedGraph, monkeypatch: MonkeyPatch
) -> None:
    """A failing signal must not take the whole response down.

    The endpoint is called while a user types, so a slightly worse answer is
    strictly better than a 500 landing in a live form.
    """
    mocked_graph.return_value = EMPTY_AGGREGATION
    message = "neighbourhood is having a bad day"

    def explode(*_args: object, **_kwargs: object) -> None:
        raise Neo4jError(message)

    monkeypatch.setattr(GraphConnector, "fetch_field_neighbourhood", explode)

    response = suggest_field_values_from_graph(
        AdditiveResource(title=[Text(value="Studie", language=TextLanguage.DE)]),
        [],
        None,
        3,
        0.0,
    )

    assert response.neighbourhoodSize == 0
    assert response.suggestions  # the corpus prior still answered


@pytest.mark.usefixtures("settings")
def test_suggest_degrades_when_the_cohort_fails(
    mocked_graph: MockedGraph, monkeypatch: MonkeyPatch
) -> None:
    mocked_graph.return_value = EMPTY_AGGREGATION
    original = GraphConnector.aggregate_field_values
    calls = {"n": 0}
    message = "cohort is having a bad day"

    def explode_on_cohort(self: GraphConnector, **kwargs: object) -> object:
        calls["n"] += 1
        if calls["n"] > 1:  # the first call is the corpus prior
            raise Neo4jError(message)
        return original(self, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(GraphConnector, "aggregate_field_values", explode_on_cohort)

    response = suggest_field_values_from_graph(
        AdditiveResource(unitInCharge=["bFQoRhcVH5DHUq"]), [], None, 3, 0.0
    )

    assert all(s.source == SuggestionSource.CORPUS for s in response.suggestions)


@pytest.mark.usefixtures("settings")
def test_suggest_respects_the_configured_ttl(
    mocked_graph: MockedGraph, monkeypatch: MonkeyPatch
) -> None:
    settings = BackendSettings.get()
    monkeypatch.setattr(settings, "suggestion_corpus_prior_ttl", 1)
    get_cache_connector().set_value(
        f"{CORPUS_PRIOR_CACHE_PREFIX}:MergedResource",
        CachedAggregations(createdAt=time.time(), cohortSize=7, aggregations=[]),
    )
    mocked_graph.return_value = EMPTY_AGGREGATION

    cohort_size, _ = get_corpus_prior("MergedResource", ["theme"])

    assert cohort_size == 7
    assert mocked_graph.call_args_list == []


@pytest.mark.integration
@pytest.mark.usefixtures("loaded_suggestion_corpus")
def test_aggregate_field_values_counts_the_corpus_exactly() -> None:
    """Pin the streamed aggregation against the planted distribution.

    33 resources form the cohort, but the two whose only theme is subtracted
    carry no effective value, so the field support is 31, not 33.
    """
    record = (
        GraphConnector.get()
        .aggregate_field_values(
            entity_type=["MergedResource"],
            fields=["theme"],
            reference_filters=None,
            exclude_identifier=None,
            top_k=2,
            timeout=None,
        )
        .one()
    )

    assert record["cohortSize"] == 33
    assert record["aggregations"] == [
        {
            "field": "theme",
            "fieldSupport": 31,
            "candidates": [
                {"value": str(Theme["PUBLIC_HEALTH"].value), "support": 14},
                {
                    "value": str(Theme["BIOINFORMATICS_AND_SYSTEMS_BIOLOGY"].value),
                    "support": 13,
                },
            ],
        }
    ]
