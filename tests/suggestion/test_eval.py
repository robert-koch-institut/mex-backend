from types import SimpleNamespace
from typing import Any

import pytest
from pytest import CaptureFixture, MonkeyPatch

from mex.backend.suggestion import eval as suggestion_eval
from mex.backend.suggestion.eval import (
    EvalScores,
    _as_list,
    _build_report,
    _compute_majority_baseline,
    _concept_uris,
    _echo_report,
    _evaluate_item,
    _fetch_items,
    compute_brier_score,
    compute_hit_at_k,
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


def test_compute_majority_baseline() -> None:
    items = [
        SimpleNamespace(theme=[Theme["PUBLIC_HEALTH"]]),
        SimpleNamespace(theme=[Theme["PUBLIC_HEALTH"]]),
        SimpleNamespace(theme=[Theme["INFECTIOUS_DISEASES_AND_EPIDEMIOLOGY"]]),
    ]

    assert _compute_majority_baseline(items, ["theme"]) == {
        "theme": "https://mex.rki.de/item/theme-1"
    }


def test_compute_majority_baseline_without_values() -> None:
    assert _compute_majority_baseline([SimpleNamespace(theme=None)], ["theme"]) == {}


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


def test_eval_scores_add() -> None:
    scores = EvalScores()

    scores.add("theme", "vocabulary", _suggestion("theme", ["a", "b"]), ["b"], "b")
    scores.add("theme", "vocabulary", None, ["b"], None)

    assert scores.kinds == {"theme": "vocabulary"}
    assert scores.hits["theme"] == [(0.0, 1.0, 0.5), (0.0, 0.0, 0.0)]
    assert scores.baseline_hits["theme"] == [1.0, 0.0]
    assert scores.observations["theme"] == [(0.9, False)]  # only with candidates
    assert scores.hits_by_source["theme"] == {"cohort": [0.0]}


def test_build_report() -> None:
    scores = EvalScores()
    scores.add(
        "unitInCharge", "reference", _suggestion("unitInCharge", ["u"]), ["u"], None
    )
    scores.add(
        "theme",
        "vocabulary",
        _suggestion("theme", ["a"], SuggestionSource.CORPUS),
        ["a"],
        "a",
    )
    scores.add("theme", "vocabulary", _suggestion("theme", ["b", "a"]), ["a"], "b")

    report = _build_report(scores, sampled=4)

    assert report["sampled"] == 4
    assert [f["field"] for f in report["fields"]] == ["theme", "unitInCharge"]
    theme, unit = report["fields"]
    assert theme["kind"] == "vocabulary"
    assert theme["coverage"] == 0.5
    assert theme["hitAt1"] == 0.5
    assert theme["hitAt3"] == 1.0
    assert theme["mrr"] == 0.75
    assert theme["majorityBaseline"] == 0.5
    assert theme["lift"] == 0.0
    assert theme["bySource"] == {
        "cohort": {"predictions": 1, "hitAt1": 0.0},
        "corpus": {"predictions": 1, "hitAt1": 1.0},
    }
    assert unit["kind"] == "reference"
    assert unit["lift"] == 1.0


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
    scores = EvalScores()

    call_count = _evaluate_item(
        item,
        additive_class=AdditiveResource,
        text_fields=["title"],
        reference_fields=["unitInCharge", "contributingUnit", "contributor"],
        vocabulary_fields=["theme"],
        scored_reference_fields=["unitInCharge", "contributingUnit", "contributor"],
        majority={},
        scores=scores,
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


def test_echo_report(capsys: CaptureFixture[str]) -> None:
    _echo_report(
        {
            "sampled": 1,
            "fields": [
                {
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
            ],
        }
    )

    captured = capsys.readouterr().out
    assert "theme" in captured
    assert "+0.4" in captured
    assert "lift" in captured
    assert "cohort=0.8/1" in captured


def test_fetch_items_fetches_only_the_sampled_offsets(monkeypatch: MonkeyPatch) -> None:
    """A big graph must not be paged and merged in full to draw a small sample."""
    corpus = [SimpleNamespace(identifier=f"item-{index}") for index in range(1000)]
    calls: list[tuple[int, int]] = []

    def fake_search(**kwargs: Any) -> SimpleNamespace:  # noqa: ANN401
        skip, limit = kwargs.get("skip", 0), kwargs["limit"]
        calls.append((skip, limit))
        return SimpleNamespace(items=corpus[skip : skip + limit], total=len(corpus))

    monkeypatch.setattr(suggestion_eval, "search_merged_items_in_graph", fake_search)

    items = _fetch_items("MergedResource", sample=5, seed=1)

    assert len(items) == 5
    assert len({item.identifier for item in items}) == 5
    assert len(calls) == 6  # one for the total, one per sampled item
    assert all(limit == 1 for _, limit in calls)
    assert _fetch_items("MergedResource", sample=5, seed=1) == items  # reproducible


def test_fetch_items_caps_the_sample_at_the_corpus_size(
    monkeypatch: MonkeyPatch,
) -> None:
    corpus = [SimpleNamespace(identifier="only")]

    def fake_search(**kwargs: Any) -> SimpleNamespace:  # noqa: ANN401
        skip = kwargs.get("skip", 0)
        return SimpleNamespace(items=corpus[skip : skip + 1], total=len(corpus))

    monkeypatch.setattr(suggestion_eval, "search_merged_items_in_graph", fake_search)

    assert _fetch_items("MergedResource", sample=200, seed=1) == corpus
