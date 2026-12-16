"""Offline evaluation of vocabulary and reference suggestions against a graph.

Runs leave-one-out over the items already in whatever graph `MEX_GRAPH_URL`
points at: for each sampled item, rebuild the draft a user would have typed
from the item's own text and references, ask for suggestions with that item
excluded, and check whether its actual values come back.

Vocabulary fields are scored from one request per item, with every reference
in the draft. Reference fields cannot be: a field already in the draft is not
ranked, and dropping all references would also drop the cohort they condition.
So each populated reference field is scored from its own request, whose draft
lacks only that field. That mirrors a user filling in the form field by field.

The sample is split evenly across primary sources, because a graph is usually
dominated by a few bulk imports of near identical items. A uniform sample would
then measure little more than how well the cohort copies a sibling's values.
Each primary source also gets its own table, whose majority baseline is taken
over that source alone, so lift never just rewards knowing the source.

What this can establish, and what it cannot, depends entirely on the graph it
is pointed at. On artificial data, where vocabulary values are drawn at random,
hit rates are uninformative by construction, but calibration and lift are not:
well calibrated confidences on noise validate the shrinkage maths, and lift
over the majority baseline must come out near zero. Anything else means the
scorer is fitting graph structure rather than content. Real accuracy numbers
require a graph with real data.
"""

import json
import logging
import random
import time
from collections import defaultdict
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from typing import TYPE_CHECKING, Any, Literal

import click

from mex.backend.merged.helpers import search_merged_items_in_graph
from mex.backend.models import ReferenceFilter
from mex.backend.settings import BackendSettings
from mex.backend.suggestion.helpers import suggest_field_values_from_graph
from mex.backend.types import (
    SUGGESTIBLE_FIELDS_BY_CLASS_NAME,
    ReferenceFieldName,
    SuggestibleFieldName,
)
from mex.common.fields import (
    REFERENCE_FIELDS_BY_CLASS_NAME,
    TEXT_FIELDS_BY_CLASS_NAME,
    VOCABULARY_FIELDS_BY_CLASS_NAME,
)
from mex.common.models import ADDITIVE_MODEL_CLASSES_BY_NAME
from mex.common.transform import ensure_prefix
from mex.common.types import Validation

if TYPE_CHECKING:
    from collections.abc import Sequence

    from mex.backend.suggestion.models import FieldSuggestion, SuggestionResponse
    from mex.common.models import AnyAdditiveModel

#: the search endpoint caps `limit` at 100 per call
PAGE_SIZE = 100

#: upper edge of each reliability bin
RELIABILITY_BINS = [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.01]


def compute_hit_at_k(ranked: Sequence[str], actual: Sequence[str], k: int) -> float:
    """Return 1.0 when any actual value appears in the top `k` candidates."""
    if not actual:
        return 0.0
    return float(bool(set(ranked[:k]) & set(actual)))


def compute_reciprocal_rank(ranked: Sequence[str], actual: Sequence[str]) -> float:
    """Return the reciprocal of the best rank holding an actual value."""
    for position, value in enumerate(ranked, start=1):
        if value in actual:
            return 1.0 / position
    return 0.0


def compute_reliability_bins(
    observations: Sequence[tuple[float, bool]],
) -> list[dict[str, float]]:
    """Bucket predictions by confidence and report the observed hit rate.

    This is the number that decides whether a client can threshold on
    confidence at all: if the endpoint says 0.8, it had better be right about
    80% of the time.
    """
    buckets: defaultdict[float, list[bool]] = defaultdict(list)
    for confidence, was_correct in observations:
        edge = next(b for b in RELIABILITY_BINS if confidence < b)
        buckets[edge].append(was_correct)
    return [
        {
            "upperEdge": round(edge - 0.1, 1),
            "predictions": len(hits),
            "observedRate": round(sum(hits) / len(hits), 4),
        }
        for edge, hits in sorted(buckets.items())
        if hits
    ]


def compute_brier_score(observations: Sequence[tuple[float, bool]]) -> float:
    """Return the mean squared error between confidence and outcome."""
    if not observations:
        return 0.0
    return round(
        sum((confidence - was_correct) ** 2 for confidence, was_correct in observations)
        / len(observations),
        4,
    )


FieldKind = Literal["vocabulary", "reference"]


@dataclass
class EvalScores:
    """Per field leave-one-out outcomes, accumulated across sampled items."""

    kinds: dict[str, FieldKind] = dataclass_field(default_factory=dict)
    hits: defaultdict[str, list[tuple[float, float, float]]] = dataclass_field(
        default_factory=lambda: defaultdict(list)
    )
    #: actual values per scored item, for a baseline over the same population
    actuals: defaultdict[str, list[list[str]]] = dataclass_field(
        default_factory=lambda: defaultdict(list)
    )
    observations: defaultdict[str, list[tuple[float, bool]]] = dataclass_field(
        default_factory=lambda: defaultdict(list)
    )
    #: hit@1 per dominating evidence set, so a strong cohort cannot hide a
    #: useless corpus prior, nor the other way round
    hits_by_source: defaultdict[str, defaultdict[str, list[float]]] = dataclass_field(
        default_factory=lambda: defaultdict(lambda: defaultdict(list))
    )

    def add(
        self,
        field_name: str,
        kind: FieldKind,
        suggestion: FieldSuggestion | None,
        actual: Sequence[str],
    ) -> None:
        """Score one field of one item against its actual values."""
        self.kinds[field_name] = kind
        ranked = [c.value for c in suggestion.candidates] if suggestion else []
        hit_1 = compute_hit_at_k(ranked, actual, 1)
        self.hits[field_name].append(
            (
                hit_1,
                compute_hit_at_k(ranked, actual, 3),
                compute_reciprocal_rank(ranked, actual),
            )
        )
        self.actuals[field_name].append(list(actual))
        if suggestion and suggestion.candidates:
            top = suggestion.candidates[0]
            self.observations[field_name].append((top.confidence, top.value in actual))
            self.hits_by_source[field_name][suggestion.source.value].append(hit_1)


@click.command()
@click.option("--entity-type", default="MergedResource", type=str)
@click.option("--sample", default=100, type=int)
@click.option("--seed", default=1, type=int)
@click.option("--blend-weight", default=None, type=float)
@click.option("--json-out", "json_out", default=None, type=str)
@click.option("--verbose", "-v", is_flag=True, help="Report every suggestion call.")
def main(  # noqa: PLR0913, PLR0917  # pragma: no cover
    entity_type: str,
    sample: int,
    seed: int,
    blend_weight: float | None,
    json_out: str | None,
    verbose: bool,  # noqa: FBT001
) -> None:
    """Evaluate suggestions by leave-one-out over an existing graph.

    Args:
        entity_type: Merged entity type to evaluate, e.g. MergedResource.
        sample: Maximum number of items to evaluate.
        seed: Random seed for sampling.
        blend_weight: Override the cohort blend weight, for parameter sweeps.
        json_out: Write the full report to this path as JSON.
        verbose: Report the duration and signal sizes of every suggestion call.

    Progress goes to stderr, so the report on stdout stays pipeable.
    """
    # the full text procedure is deprecated in favour of SEARCH, and the driver
    # warns about it on every neighbourhood query, burying the progress output
    logging.getLogger("neo4j.notifications").setLevel(logging.ERROR)
    settings = BackendSettings.get()
    if blend_weight is not None:
        settings.suggestion_cohort_blend_weight = blend_weight

    additive_name = ensure_prefix(entity_type.removeprefix("Merged"), "Additive")
    additive_class = ADDITIVE_MODEL_CLASSES_BY_NAME[additive_name]
    vocabulary_fields = VOCABULARY_FIELDS_BY_CLASS_NAME[entity_type]
    text_fields = TEXT_FIELDS_BY_CLASS_NAME[entity_type]
    reference_fields = REFERENCE_FIELDS_BY_CLASS_NAME[additive_name]
    # provenance references are never suggested, so they are not scored either
    scored_reference_fields = [
        name
        for name in SUGGESTIBLE_FIELDS_BY_CLASS_NAME[additive_name]
        if name in reference_fields
    ]
    if not vocabulary_fields and not scored_reference_fields:
        click.echo(f"{entity_type} has no suggestible fields, nothing to evaluate")
        return

    sampled = _fetch_items(entity_type, sample, seed)
    if not sampled:
        click.echo(f"no {entity_type} items in the graph, nothing to evaluate")
        return
    click.echo(f"evaluating {len(sampled)} {entity_type} items")

    overall = EvalScores()
    by_primary_source: defaultdict[str, EvalScores] = defaultdict(EvalScores)
    started = time.monotonic()
    calls = 0
    for index, (primary_source, item) in enumerate(sampled, start=1):
        item_started = time.monotonic()
        item_calls = _evaluate_item(
            item,
            additive_class=additive_class,
            text_fields=text_fields,
            reference_fields=reference_fields,
            vocabulary_fields=vocabulary_fields,
            scored_reference_fields=scored_reference_fields,
            scores=[overall, by_primary_source[primary_source]],
            verbose=verbose,
        )
        calls += item_calls
        elapsed = time.monotonic() - started
        remaining = elapsed / index * (len(sampled) - index)
        _progress(
            f"[{index}/{len(sampled)}] {item.identifier}: {item_calls} calls in "
            f"{time.monotonic() - item_started:.1f}s, {calls} calls in "
            f"{elapsed:.0f}s total, ~{remaining:.0f}s left"
        )

    sizes: defaultdict[str, int] = defaultdict(int)
    for primary_source, _ in sampled:
        sizes[primary_source] += 1
    report = _build_report(overall, len(sampled))
    report["byPrimarySource"] = {
        primary_source: _build_report(scores, sizes[primary_source])
        for primary_source, scores in sorted(by_primary_source.items())
    }
    _echo_report(report)
    if json_out:
        with open(json_out, "w") as handle:  # noqa: PTH123
            json.dump(report, handle, indent=2)
        click.echo(f"wrote {json_out}")


def _evaluate_item(  # noqa: PLR0913
    item: Any,  # noqa: ANN401
    *,
    additive_class: type[AnyAdditiveModel],
    text_fields: Sequence[str],
    reference_fields: Sequence[str],
    vocabulary_fields: Sequence[str],
    scored_reference_fields: Sequence[str],
    scores: Sequence[EvalScores],
    verbose: bool = False,
) -> int:
    """Leave one item out and score its vocabulary and reference fields.

    Every outcome is added to each of `scores`, e.g. overall and per source.

    Returns:
        How many suggestion calls the item took
    """
    draft_fields = {
        name: getattr(item, name)
        for name in (*text_fields, *reference_fields)
        if getattr(item, name, None)
    }

    calls = 0

    def suggest(fields: dict[str, Any], requested: Sequence[str]) -> SuggestionResponse:
        nonlocal calls
        calls += 1
        call_started = time.monotonic()
        response = suggest_field_values_from_graph(
            additive=additive_class.model_validate(fields),
            requested_fields=[SuggestibleFieldName(name) for name in requested],
            exclude_identifier=str(item.identifier),
            limit=10,
            min_confidence=0.0,
        )
        if verbose:
            _progress(
                f"  {', '.join(requested) or 'vocabularies'}: "
                f"{time.monotonic() - call_started:.2f}s, "
                f"cohort={response.cohortSize} "
                f"neighbourhood={response.neighbourhoodSize}"
            )
        return response

    if vocabulary_fields:
        response = suggest(draft_fields, [])
        by_field = {str(s.field.value): s for s in response.suggestions}
        for name in vocabulary_fields:
            if actual := _concept_uris(getattr(item, name, None)):
                for sink in scores:
                    sink.add(name, "vocabulary", by_field.get(name), actual)
    for name in scored_reference_fields:
        if not (actual := _concept_uris(getattr(item, name, None))):
            continue
        left_out = {key: value for key, value in draft_fields.items() if key != name}
        response = suggest(left_out, [name])
        suggestion = next(
            (s for s in response.suggestions if str(s.field.value) == name), None
        )
        for sink in scores:
            sink.add(name, "reference", suggestion, actual)
    return calls


def _fetch_items(entity_type: str, sample: int, seed: int) -> list[tuple[str, Any]]:
    """Return a seeded sample of merged items, split evenly by primary source.

    The fetch query orders by identifier and paginates before it merges any
    components, so a page of one at a random offset costs one merged item. That
    keeps the sample cheap on a large graph, where paging through and merging
    every item only to keep a few hundred of them never finishes.

    An item with components from several primary sources, e.g. one edited in
    the editor, can be drawn from either of them but is evaluated only once.

    Returns:
        Pairs of a primary source label and a merged item from it
    """
    rng = random.Random(seed)  # noqa: S311 - sampling, not crypto
    identifiers = {label: identifier for identifier, label in _fetch_primary_sources()}
    sizes = {
        label: _search(entity_type, identifier, skip=0).total
        for label, identifier in identifiers.items()
    }
    quotas = allocate_sample(sizes, sample)
    sampled: list[tuple[str, Any]] = []
    seen: set[str] = set()
    started = time.monotonic()
    for label, quota in quotas.items():
        for offset in rng.sample(range(sizes[label]), quota):
            # empty when the merged item fails validation, e.g. lacks a required
            # field, so a source may come up a few items short of its quota
            for item in _search(entity_type, identifiers[label], skip=offset).items:
                if str(item.identifier) not in seen:
                    seen.add(str(item.identifier))
                    sampled.append((label, item))
            _progress(
                f"fetched {len(sampled)}/{sum(quotas.values())} sampled "
                f"{entity_type} items in {time.monotonic() - started:.0f}s, "
                f"now from {label} ({quota} of {sizes[label]})"
            )
    return sampled


def allocate_sample(sizes: dict[str, int], sample: int) -> dict[str, int]:
    """Split a sample evenly across strata, capped at each stratum's size.

    Hands out one item at a time, round robin, so a small stratum gives its
    unused share to the others instead of shrinking the sample.
    """
    quotas = dict.fromkeys(sorted(sizes), 0)
    remaining = min(sample, sum(sizes.values()))
    while remaining:
        for label in quotas:
            if remaining and quotas[label] < sizes[label]:
                quotas[label] += 1
                remaining -= 1
    return {label: quota for label, quota in quotas.items() if quota}


def _fetch_primary_sources() -> list[tuple[str, str]]:
    """Return identifier and a readable label for every merged primary source."""
    sources: list[tuple[str, str]] = []
    skip = 0
    while True:
        container = search_merged_items_in_graph(
            entity_type=["MergedPrimarySource"],
            skip=skip,
            limit=PAGE_SIZE,
            validation=Validation.IGNORE,
        )
        for source in container.items:
            titles = getattr(source, "title", None) or []
            title = next((text.value for text in titles), "untitled")
            sources.append((str(source.identifier), f"{title} ({source.identifier})"))
        skip += PAGE_SIZE
        if skip >= container.total or not container.items:
            return sources


def _search(entity_type: str, primary_source: str, skip: int) -> Any:  # noqa: ANN401
    """Fetch one merged item of a primary source at the given offset."""
    return search_merged_items_in_graph(
        entity_type=[entity_type],
        reference_filters=[
            ReferenceFilter(
                field=ReferenceFieldName("hadPrimarySource"),
                identifiers=[primary_source],
            )
        ],
        skip=skip,
        limit=1,
        validation=Validation.IGNORE,
    )


def _progress(message: str) -> None:
    """Report progress on stderr, keeping stdout for the report."""
    click.echo(message, err=True)


def _as_list(value: Any) -> list[Any]:  # noqa: ANN401
    """Normalize a scalar, list or None field value into a list."""
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]


def _concept_uris(value: Any) -> list[str]:  # noqa: ANN401
    """Return the concept URIs of a vocabulary, or identifiers of a reference value.

    Vocabulary values are enum members whose `str()` is the member name, not
    the URI the suggestions are keyed by, so unwrapping `.value` is required
    for the comparison to mean anything.
    """
    return [str(getattr(item, "value", item)) for item in _as_list(value)]


def compute_majority(actuals: Sequence[Sequence[str]]) -> str | None:
    """Return the single most common value, the baseline to beat."""
    counts: defaultdict[str, int] = defaultdict(int)
    for values in actuals:
        for value in values:
            counts[value] += 1
    return max(counts, key=lambda value: counts[value]) if counts else None


def _build_report(scores: EvalScores, sampled: int) -> dict[str, Any]:
    """Assemble per field metrics into a serializable report.

    Vocabulary fields come before reference fields: their candidate spaces
    differ by orders of magnitude, so their hit rates are not comparable.
    """
    fields = []
    for name in sorted(scores.hits, key=lambda n: (scores.kinds[n] != "vocabulary", n)):
        field_hits = scores.hits[name]
        hit_1 = sum(h[0] for h in field_hits) / len(field_hits)
        majority = compute_majority(scores.actuals[name])
        baseline = sum(majority in actual for actual in scores.actuals[name]) / len(
            scores.actuals[name]
        )
        observations = scores.observations.get(name, [])
        fields.append(
            {
                "field": name,
                "kind": scores.kinds[name],
                "coverage": round(len(field_hits) / sampled, 4),
                "hitAt1": round(hit_1, 4),
                "hitAt3": round(sum(h[1] for h in field_hits) / len(field_hits), 4),
                "mrr": round(sum(h[2] for h in field_hits) / len(field_hits), 4),
                "majorityBaseline": round(baseline, 4),
                "lift": round(hit_1 - baseline, 4),
                "brier": compute_brier_score(observations),
                "reliability": compute_reliability_bins(observations),
                "bySource": {
                    source: {
                        "predictions": len(source_hits),
                        "hitAt1": round(sum(source_hits) / len(source_hits), 4),
                    }
                    for source, source_hits in sorted(
                        scores.hits_by_source.get(name, {}).items()
                    )
                },
            }
        )
    return {"sampled": sampled, "fields": fields}


def _echo_report(report: dict[str, Any]) -> None:
    """Print the overall table, then one per primary source, lift last."""
    click.echo(f"all primary sources, {report['sampled']} items")
    _echo_table(report)
    for label, source_report in report.get("byPrimarySource", {}).items():
        click.echo(f"\n{label}, {source_report['sampled']} items")
        _echo_table(source_report)
    click.echo(
        "\nlift is hit@1 minus the always-guess-the-most-common baseline: "
        "it is the only column that says whether this is worth shipping. "
        "per source, the baseline is that source's most common value"
    )


def _echo_table(report: dict[str, Any]) -> None:
    """Print one report's per field metrics as a table."""
    header = (
        f"{'field':32} {'kind':>10} {'cov':>6} {'hit@1':>6} {'hit@3':>6} "
        f"{'mrr':>6} {'base':>6} {'lift':>7} {'brier':>6}  hit@1 by source"
    )
    click.echo(header)
    click.echo("-" * len(header))
    for row in report["fields"]:
        by_source = " ".join(
            f"{source}={stats['hitAt1']}/{stats['predictions']}"
            for source, stats in row["bySource"].items()
        )
        click.echo(
            f"{row['field']:32} {row['kind']:>10} {row['coverage']:>6} "
            f"{row['hitAt1']:>6} {row['hitAt3']:>6} {row['mrr']:>6} "
            f"{row['majorityBaseline']:>6} {row['lift']:>+7} {row['brier']:>6}  "
            f"{by_source}"
        )
