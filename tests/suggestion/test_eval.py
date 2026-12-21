from types import SimpleNamespace
from typing import Any

import pytest
from pytest import CaptureFixture, MonkeyPatch

from mex.backend.suggestion import eval as suggestion_eval
from mex.backend.suggestion.eval import (
    EvalScores,
    _as_list,
    _build_report,
    _concept_uris,
    _echo_report,
    _evaluate_item,
    _fetch_items,
    allocate_sample,
    compute_brier_score,
    compute_hit_at_k,
    compute_majority,
    compute_reciprocal_rank,
    compute_reliability_bins,
)
from mex.backend.suggestion.models import (
    FieldSuggestion,
    SuggestionCandidate,
    SuggestionResponse,
    SuggestionSource,
)
from mex.backend.types import MergedType, SuggestibleFieldName
from mex.common.models import AdditiveResource
from mex.common.types import Theme

PUBLIC_HEALTH = "https://mex.rki.de/item/theme-1"
UNIT = "bFQoRhcVH5DHUq"
OTHER_UNIT = "cFQoRhcVH5DHUq"
BULK_SOURCE = "bulkSourceIdAa"
SMALL_SOURCE = "smallSourceIdA"
EDITOR_SOURCE = "editorSourceId"


@pytest.mark.parametrize(
    ("ranked", "actual", "k", "expected"),
    [
        pytest.param(["a", "b"], ["a"], 1, 1.0, id="top hit"),
        pytest.param(["b", "a"], ["a"], 1, 0.0, id="miss at 1"),
        pytest.param(["b", "a"], ["a"], 3, 1.0, id="hit at 3"),
        pytest.param(["b", "c"], ["a"], 3, 0.0, id="miss entirely"),
        pytest.param([], ["a"], 3, 0.0, id="no candidates"),
        pytest.param(["a"], [], 3, 0.0, id="no actual values"),
        pytest.param(["a", "b"], ["b", "z"], 2, 1.0, id="multi valued field"),
    ],
)
def test_compute_hit_at_k(
    ranked: list[str], actual: list[str], k: int, expected: float
) -> None:
    assert compute_hit_at_k(ranked, actual, k) == expected


@pytest.mark.parametrize(
    ("ranked", "actual", "expected"),
    [
        pytest.param(["a", "b"], ["a"], 1.0, id="first"),
        pytest.param(["b", "a"], ["a"], 0.5, id="second"),
        pytest.param(["b", "c", "a"], ["a"], pytest.approx(1 / 3), id="third"),
        pytest.param(["b"], ["a"], 0.0, id="absent"),
    ],
)
def test_compute_reciprocal_rank(
    ranked: list[str], actual: list[str], expected: float
) -> None:
    assert compute_reciprocal_rank(ranked, actual) == expected


def test_compute_reliability_bins() -> None:
    assert compute_reliability_bins(
        [(0.05, False), (0.15, True), (0.15, False), (1.0, True)]
    ) == [
        {"upperEdge": 0.0, "predictions": 1, "observedRate": 0.0},
        {"upperEdge": 0.1, "predictions": 2, "observedRate": 0.5},
        {"upperEdge": 0.9, "predictions": 1, "observedRate": 1.0},
    ]


def test_compute_reliability_bins_empty() -> None:
    assert compute_reliability_bins([]) == []


def test_compute_brier_score() -> None:
    assert compute_brier_score([(1.0, True), (0.0, False)]) == 0.0
    assert compute_brier_score([(1.0, False)]) == 1.0
    assert compute_brier_score([(0.5, True), (0.5, False)]) == 0.25


def test_compute_brier_score_empty() -> None:
    assert compute_brier_score([]) == 0.0


def test_as_list() -> None:
    assert _as_list(None) == []
    assert _as_list("a") == ["a"]
    assert _as_list(["a", "b"]) == ["a", "b"]


def test_concept_uris_unwraps_vocabulary_enums() -> None:
    """`str()` on a vocabulary enum is its member name, not its concept URI.

    Comparing the member name against the URIs the suggestions are keyed by
    would silently score every prediction as a miss.
    """
    assert _concept_uris(Theme["PUBLIC_HEALTH"]) == ["https://mex.rki.de/item/theme-1"]
    assert _concept_uris([Theme["PUBLIC_HEALTH"], Theme["PUBLIC_HEALTH"]]) == [
        "https://mex.rki.de/item/theme-1",
        "https://mex.rki.de/item/theme-1",
    ]
    assert _concept_uris(None) == []


def _suggestion(
    field: str, values: list[str], source: SuggestionSource = SuggestionSource.COHORT
) -> FieldSuggestion:
    return FieldSuggestion(
        field=SuggestibleFieldName(field),
        candidates=[
            SuggestionCandidate.model_validate(
                {"value": value, "confidence": 0.9 - index / 10, "support": 1}
            )
            for index, value in enumerate(values)
        ],
        sampleSize=10,
        source=source,
    )


def test_compute_majority() -> None:
    assert compute_majority([["a"], ["a", "b"], ["b"], ["a"]]) == "a"
    assert compute_majority([]) is None


def test_eval_scores_add() -> None:
    scores = EvalScores()

    scores.add("theme", "vocabulary", _suggestion("theme", ["a", "b"]), ["b"])
    scores.add("theme", "vocabulary", None, ["b"])

    assert scores.kinds == {"theme": "vocabulary"}
    assert scores.hits["theme"] == [(0.0, 1.0, 0.5), (0.0, 0.0, 0.0)]
    assert scores.actuals["theme"] == [["b"], ["b"]]
    assert scores.observations["theme"] == [(0.9, False)]  # only with candidates
    assert scores.hits_by_source["theme"] == {"cohort": [0.0]}


def test_build_report() -> None:
    scores = EvalScores()
    scores.add("unitInCharge", "reference", _suggestion("unitInCharge", ["u"]), ["u"])
    scores.add(
        "theme",
        "vocabulary",
        _suggestion("theme", ["a"], SuggestionSource.CORPUS),
        ["a"],
    )
    scores.add("theme", "vocabulary", _suggestion("theme", ["b", "a"]), ["a"])

    report = _build_report(scores, sampled=4)

    assert report["sampled"] == 4
    assert [f["field"] for f in report["fields"]] == ["theme", "unitInCharge"]
    theme, unit = report["fields"]
    assert theme["kind"] == "vocabulary"
    assert theme["coverage"] == 0.5
    assert theme["hitAt1"] == 0.5
    assert theme["hitAt3"] == 1.0
    assert theme["mrr"] == 0.75
    assert theme["majorityBaseline"] == 1.0  # "a" on both scored items
    assert theme["lift"] == -0.5
    assert theme["bySource"] == {
        "cohort": {"predictions": 1, "hitAt1": 0.0},
        "corpus": {"predictions": 1, "hitAt1": 1.0},
    }
    assert unit["kind"] == "reference"
    assert unit["lift"] == 0.0


def test_build_report_takes_the_baseline_over_its_own_items() -> None:
    """A per source table must not be scored against the global majority."""
    overall, source_a, source_b = EvalScores(), EvalScores(), EvalScores()
    for sink in (overall, source_a):
        sink.add("theme", "vocabulary", _suggestion("theme", ["a"]), ["a"])
    for _ in range(2):
        for sink in (overall, source_b):
            sink.add("theme", "vocabulary", _suggestion("theme", ["a"]), ["b"])

    assert _build_report(overall, 3)["fields"][0]["majorityBaseline"] == round(2 / 3, 4)
    assert _build_report(source_a, 1)["fields"][0]["majorityBaseline"] == 1.0
    assert _build_report(source_b, 2)["fields"][0]["majorityBaseline"] == 1.0


@pytest.mark.parametrize(
    ("sizes", "sample", "expected"),
    [
        pytest.param({"a": 10, "b": 10}, 4, {"a": 2, "b": 2}, id="even split"),
        pytest.param({"a": 10, "b": 10}, 3, {"a": 2, "b": 1}, id="remainder"),
        pytest.param({"a": 1, "b": 10}, 6, {"a": 1, "b": 5}, id="small gives way"),
        pytest.param({"a": 2, "b": 1}, 10, {"a": 2, "b": 1}, id="capped at total"),
        pytest.param({"a": 0, "b": 5}, 2, {"b": 2}, id="empty dropped"),
        pytest.param({}, 5, {}, id="no strata"),
    ],
)
def test_allocate_sample(
    sizes: dict[str, int], sample: int, expected: dict[str, int]
) -> None:
    assert allocate_sample(sizes, sample) == expected


def _fake_graph(
    monkeypatch: MonkeyPatch, corpus: dict[str, list[SimpleNamespace]]
) -> list[dict[str, Any]]:
    """Serve merged primary sources, and items filtered by `hadPrimarySource`."""
    calls: list[dict[str, Any]] = []

    def fake_search(**kwargs: Any) -> SimpleNamespace:  # noqa: ANN401
        calls.append(kwargs)
        if kwargs["entity_type"] == ["MergedPrimarySource"]:
            sources = [
                SimpleNamespace(
                    identifier=identifier,
                    title=[SimpleNamespace(value=identifier.upper())],
                )
                for identifier in corpus
            ]
            return SimpleNamespace(items=sources, total=len(sources))
        (reference_filter,) = kwargs["reference_filters"]
        assert str(reference_filter.field.value) == "hadPrimarySource"
        items = corpus[str(reference_filter.identifiers[0])]
        skip, limit = kwargs["skip"], kwargs["limit"]
        return SimpleNamespace(items=items[skip : skip + limit], total=len(items))

    monkeypatch.setattr(suggestion_eval, "search_merged_items_in_graph", fake_search)
    return calls


def test_fetch_items_splits_the_sample_by_primary_source(
    monkeypatch: MonkeyPatch,
) -> None:
    """A bulk import must not crowd every other primary source out of the sample."""
    corpus = {
        BULK_SOURCE: [
            SimpleNamespace(identifier=f"bulk-{index}") for index in range(1000)
        ],
        SMALL_SOURCE: [
            SimpleNamespace(identifier=f"small-{index}") for index in range(3)
        ],
    }
    calls = _fake_graph(monkeypatch, corpus)

    sampled = _fetch_items("MergedResource", sample=10, seed=1)

    labels = [label for label, _ in sampled]
    assert labels.count(f"{SMALL_SOURCE.upper()} ({SMALL_SOURCE})") == 3
    assert labels.count(f"{BULK_SOURCE.upper()} ({BULK_SOURCE})") == 7
    assert len({item.identifier for _, item in sampled}) == 10
    item_calls = [c for c in calls if c["entity_type"] == ["MergedResource"]]
    assert len(item_calls) == 2 + 10  # one size per source, one per sampled item
    assert all(c["limit"] == 1 for c in item_calls)
    assert _fetch_items("MergedResource", sample=10, seed=1) == sampled  # reproducible


def test_fetch_items_evaluates_a_shared_item_once(monkeypatch: MonkeyPatch) -> None:
    """An item edited in the editor belongs to two primary sources."""
    shared = SimpleNamespace(identifier="shared")
    _fake_graph(monkeypatch, {BULK_SOURCE: [shared], EDITOR_SOURCE: [shared]})

    assert [item for _, item in _fetch_items("MergedResource", 10, 1)] == [shared]


def test_evaluate_item_leaves_out_one_reference_at_a_time(
    monkeypatch: MonkeyPatch,
) -> None:
    """Each reference is ranked from a draft lacking only that reference."""
    calls: list[dict[str, Any]] = []

    def fake_suggest(**kwargs: Any) -> SuggestionResponse:  # noqa: ANN401
        calls.append(kwargs)
        requested = [str(f.value) for f in kwargs["requested_fields"]]
        return SuggestionResponse(
            entityType=MergedType("MergedResource"),
            cohortSize=1,
            neighbourhoodSize=0,
            suggestions=[
                _suggestion("theme", [PUBLIC_HEALTH]),
                *(_suggestion(name, [UNIT]) for name in requested),
            ],
        )

    monkeypatch.setattr(
        suggestion_eval, "suggest_field_values_from_graph", fake_suggest
    )
    item = SimpleNamespace(
        identifier="item",
        title=None,
        theme=[Theme["PUBLIC_HEALTH"]],
        unitInCharge=[UNIT],
        contributingUnit=[OTHER_UNIT],
        contributor=None,
        hadPrimarySource="source",
    )
    scores, per_source = EvalScores(), EvalScores()

    call_count = _evaluate_item(
        item,
        additive_class=AdditiveResource,
        text_fields=["title"],
        reference_fields=["unitInCharge", "contributingUnit", "contributor"],
        vocabulary_fields=["theme"],
        scored_reference_fields=["unitInCharge", "contributingUnit", "contributor"],
        scores=[scores, per_source],
    )

    assert call_count == len(calls) == 3
    vocabulary_call, unit_call, contributing_call = calls  # no call for `contributor`
    assert vocabulary_call["requested_fields"] == []
    assert vocabulary_call["additive"].unitInCharge == [UNIT]
    assert unit_call["requested_fields"] == [SuggestibleFieldName("unitInCharge")]
    assert unit_call["additive"].unitInCharge == []
    assert unit_call["additive"].contributingUnit == [OTHER_UNIT]
    assert contributing_call["additive"].unitInCharge == [UNIT]
    assert contributing_call["additive"].contributingUnit == []
    assert all(call["exclude_identifier"] == "item" for call in calls)
    assert scores.kinds == {
        "theme": "vocabulary",
        "unitInCharge": "reference",
        "contributingUnit": "reference",
    }
    assert scores.hits["unitInCharge"] == [(1.0, 1.0, 1.0)]
    assert scores.hits["contributingUnit"] == [(0.0, 0.0, 0.0)]
    assert per_source.hits == scores.hits  # every sink sees every outcome


def test_echo_report(capsys: CaptureFixture[str]) -> None:
    row = {
        "field": "theme",
        "kind": "vocabulary",
        "coverage": 1.0,
        "hitAt1": 0.8,
        "hitAt3": 0.9,
        "mrr": 0.85,
        "majorityBaseline": 0.4,
        "lift": 0.4,
        "brier": 0.1,
        "bySource": {"cohort": {"predictions": 1, "hitAt1": 0.8}},
    }
    _echo_report(
        {
            "sampled": 2,
            "fields": [row],
            "byPrimarySource": {"Quelle (ps1)": {"sampled": 1, "fields": [row]}},
        }
    )

    captured = capsys.readouterr().out
    assert "all primary sources, 2 items" in captured
    assert "Quelle (ps1), 1 items" in captured
    assert captured.count("+0.4") == 2  # overall and per source
    assert "cohort=0.8/1" in captured
