from collections import deque
from itertools import islice

import click

from mex.artificial.helpers import generate_artificial_items_and_rule_sets
from mex.backend.graph.connector import GraphConnector
from mex.backend.settings import BackendSettings
from mex.common.models import AnyExtractedModel, AnyRuleSetResponse


def drop_superseded_by(
    item: AnyExtractedModel | AnyRuleSetResponse,
) -> AnyExtractedModel | AnyRuleSetResponse:
    """Remove `supersededBy` from artificial rule sets.

    Artificial rule sets set `supersededBy` at random, but only merging may set it,
    so ingesting them as they are would be rejected.

    Args:
        item: Artificial extracted item or rule set

    Returns:
        The extracted item as is, or a copy of the rule set without `supersededBy`
    """
    if isinstance(item, AnyRuleSetResponse) and item.additive.supersededBy:
        return item.model_copy(
            update={"additive": item.additive.model_copy(update={"supersededBy": None})}
        )
    return item


@click.command()
@click.option("--count", default=25, type=int)
@click.option("--seed", default=1, type=int)
@click.option("--chattiness", default=8, type=int)
@click.option("--locale", default="de_DE", type=str)
def main(
    count: int,
    seed: int,
    chattiness: int,
    locale: str,
) -> None:
    """Seed the backend database with artificial test data.

    Args:
        count: Number of items to generate.
        seed: Random seed.
        chattiness: Verbosity level.
        locale: Language/ Region code ("de_DE").
    """
    BackendSettings.get()
    data = (
        drop_superseded_by(item)
        for container in islice(
            generate_artificial_items_and_rule_sets(
                locale=locale,
                seed=seed,
                chattiness=chattiness,
            ),
            count,
        )
        for item in (container.extracted_item, container.rule_set)
        if item
    )

    connector = GraphConnector.get()
    deque(connector.ingest_items(data), maxlen=0)
