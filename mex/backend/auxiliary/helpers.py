from collections import deque
from functools import lru_cache
from graphlib import CycleError, TopologicalSorter
from typing import TYPE_CHECKING, Protocol

from mex.backend.auxiliary.constants import (
    ORGANIGRAM_PRIMARY_SOURCE_NAME,
    RKI_WIKIDATA_ID,
)
from mex.backend.graph.connector import GraphConnector
from mex.backend.graph.exceptions import NoResultFoundError
from mex.common.exceptions import MExError
from mex.common.logging import logger
from mex.common.models import PaginatedItemsContainer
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


class LDAPLookup[ItemT](Protocol):
    """A paginated `LDAPConnector` lookup with all filter arguments already bound."""

    def __call__(self, *, limit: int, offset: int) -> PaginatedItemsContainer[ItemT]:
        """Run the lookup for one page of results."""


def fetch_ldap_page[ItemT](
    lookup: LDAPLookup[ItemT], *, limit: int, offset: int
) -> PaginatedItemsContainer[ItemT]:
    """Fetch one page of an LDAP lookup, returning an empty page past the end.

    mex-common's `LDAPConnector` raises a `ValueError` when the offset is at or past
    the total number of matches. Request validation already rejects negative offsets,
    so here that error can only mean "past the end". In that case, repeat the lookup
    for the first item to learn the total and return an empty page with it, just like
    the graph-backed search endpoints do.

    Args:
        lookup: LDAP connector lookup with its filter arguments already bound
        limit: The maximum number of results to return
        offset: The number of results to skip before return

    Returns:
        Paginated container with the requested page and the total number of matches
    """
    try:
        return lookup(limit=limit, offset=offset)
    except ValueError:
        first_page = lookup(limit=1, offset=0)
        return PaginatedItemsContainer[ItemT](items=[], total=first_page.total)
