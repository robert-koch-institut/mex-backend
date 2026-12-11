from collections import deque
from typing import Annotated, Final, cast

from fastapi import APIRouter, Depends, Query

from mex.backend.graph.connector import GraphConnector
from mex.backend.merged.helpers import search_merged_items_in_graph
from mex.backend.security import has_read_access
from mex.backend.testing.security import is_ldap_authenticated_mocked
from mex.common.models import (
    MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
    ExtractedContactPoint,
    ExtractedPerson,
    MergedPerson,
    PaginatedItemsContainer,
)
from mex.common.types import Validation

DEFAULT_LDAP_QUERY: Final = "mex@rki.de"

router = APIRouter()


@router.post("/merged-person-from-login")
def get_merged_person_from_login(
    username: Annotated[str, Depends(is_ldap_authenticated_mocked)],
) -> MergedPerson:
    """Return a mocked merged person from the login LDAP information."""
    person = ExtractedPerson(
        hadPrimarySource=MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
        identifierInPrimarySource=username,
        fullName=[username],
        email=[f"{username}@rki.com"],
        orcidId=["https://orcid.org/1234-5678-9012-345"],
    )
    connector = GraphConnector.get()
    deque(connector.ingest_items([person]))

    # look the person up by identifier, because the full text search index is
    # eventually consistent and might not contain the just ingested person yet
    result = search_merged_items_in_graph(
        query_string=None,
        identifier=person.stableTargetId,
        entity_type=["MergedPerson"],
        reference_filters=None,
        skip=0,
        limit=1,
        validation=Validation.IGNORE,
    )
    return cast("MergedPerson", result.items[0])


@router.get("/ldap", tags=["auxiliary"], dependencies=[Depends(has_read_access)])
def search_persons_or_contact_points_in_ldap(
    q: Annotated[str, Query(max_length=1000)] = DEFAULT_LDAP_QUERY,
    limit: Annotated[int, Query(ge=1, le=100)] = 10,
) -> PaginatedItemsContainer[ExtractedPerson | ExtractedContactPoint]:
    """Search for person or contact points in LDAP and return mocked data for testing.

    Args:
        q: The name of the person or contact point
        limit: The maximum number of results to return

    Returns:
        Paginated list of ExtractedPersons and ExtractedContactPoints
    """
    items = [
        ExtractedPerson(
            hadPrimarySource=MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
            identifierInPrimarySource=f"{q}1",
            fullName=[f"{q}1"],
            email=["mex1@rki.com"],
        ),
        ExtractedPerson(
            hadPrimarySource=MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
            identifierInPrimarySource=f"{q}2",
            fullName=[f"{q}2"],
            email=["mex2@rki.com"],
        ),
        ExtractedContactPoint(
            hadPrimarySource=MEX_PRIMARY_SOURCE_STABLE_TARGET_ID,
            identifierInPrimarySource=f"{q}3",
            email=["mex3@rki.com"],
        ),
    ]
    limited_items = items[:limit]

    return PaginatedItemsContainer[ExtractedPerson | ExtractedContactPoint](
        items=limited_items,
        total=len(limited_items),
    )
