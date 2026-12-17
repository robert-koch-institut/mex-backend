from collections import deque
from functools import lru_cache
from graphlib import CycleError, TopologicalSorter
from typing import TYPE_CHECKING

from mex.backend.auxiliary.constants import (
    ORGANIGRAM_PRIMARY_SOURCE_NAME,
    RKI_WIKIDATA_ID,
)
from mex.backend.graph.connector import GraphConnector
from mex.backend.graph.exceptions import NoResultFoundError
from mex.common.exceptions import MExError
from mex.common.logging import logger
from mex.common.organigram.extract import extract_organigram_units
from mex.common.organigram.transform import (
    transform_organigram_units_to_organizational_units,
)
from mex.common.primary_source.helpers import get_extracted_primary_source_by_name
from mex.common.wikidata.helpers import get_wikidata_organization_with_locations

if TYPE_CHECKING:
    from mex.common.models import (
        ExtractedOrganization,
        ExtractedOrganizationalUnit,
        ExtractedPrimarySource,
    )


@lru_cache
def cached_primary_source(name: str) -> ExtractedPrimarySource:
    """Ingest and return a primary source by name."""
    extracted_item = get_extracted_primary_source_by_name(name)
    if not extracted_item:
        raise NoResultFoundError(name)
    connector = GraphConnector.get()
    deque(connector.ingest_items([extracted_item]))
    logger.info("ingested primary source %s", name)
    return extracted_item


@lru_cache
def cached_organization(name: str) -> ExtractedOrganization:
    """Get the rki organization."""
    result = get_wikidata_organization_with_locations(name)

    if result is None:
        raise NoResultFoundError(name)

    connector = GraphConnector.get()
    deque(
        connector.ingest_items(
            [result.primary_source, *result.locations, result.organization]
        )
    )

    logger.info("ingested organization %s", name)
    return result.organization


# TODO(HS): remove once mex-backend uses a mex-common release whose
# `transform_organigram_units_to_organizational_units` sorts parents first
def _sort_parents_first(
    units: list[ExtractedOrganizationalUnit],
) -> list[ExtractedOrganizationalUnit]:
    """Order units so that every parent unit comes before its children.

    The graph ingests items one by one and fails on a `parentUnit` reference to a
    unit that has not been ingested yet.

    Args:
        units: Extracted organizational units

    Raises:
        MExError: When the parent units form a cycle

    Returns:
        List of extracted organizational units, parents first
    """
    units_by_id = {unit.stableTargetId: unit for unit in units}
    parent_ids_by_id = {
        unit_id: [unit.parentUnit]
        if unit.parentUnit and unit.parentUnit in units_by_id
        else []
        for unit_id, unit in units_by_id.items()
    }
    try:
        sorted_ids = list(TopologicalSorter(parent_ids_by_id).static_order())
    except CycleError as error:
        msg = f"Found a cycle in the organigram parent units: {error.args[1]}"
        raise MExError(msg) from error
    return [units_by_id[unit_id] for unit_id in sorted_ids]


def cached_organizational_units() -> list[ExtractedOrganizationalUnit]:
    """Auxiliary function to get ldap as primary resource and ingest org units."""
    organigram_units = extract_organigram_units()
    organigram_primary_source = cached_primary_source(ORGANIGRAM_PRIMARY_SOURCE_NAME)
    extracted_units = transform_organigram_units_to_organizational_units(
        organigram_units,
        organigram_primary_source.stableTargetId,
        cached_organization(RKI_WIKIDATA_ID).stableTargetId,
    )
    if not extracted_units:
        raise NoResultFoundError
    extracted_units = _sort_parents_first(extracted_units)
    connector = GraphConnector.get()
    deque(connector.ingest_items(extracted_units))
    logger.info("ingested organizational units")
    return extracted_units
