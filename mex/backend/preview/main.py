from collections.abc import Sequence
from typing import Annotated

from fastapi import APIRouter, Body, Depends, HTTPException, Path, Query
from starlette import status

from mex.backend.helpers import build_reference_filters
from mex.backend.merged.helpers import search_merged_items_in_graph
from mex.backend.models import ReferenceFilter
from mex.backend.security import has_read_access
from mex.backend.types import MergedType, ReferenceFieldName
from mex.common.models import (
    AnyPreviewModel,
    PaginatedItemsContainer,
)
from mex.common.types import Identifier, Validation

router = APIRouter()


@router.get(
    "/preview-item/{identifier}",
    tags=["editor"],
    dependencies=[Depends(has_read_access)],
)
def get_preview_item(
    identifier: Annotated[Identifier, Path()],
) -> AnyPreviewModel:
    """Get the preview for an item by its identifier."""
    result = search_merged_items_in_graph(
        identifier=identifier,
        validation=Validation.LENIENT,
    )
    if result.total == 0:
        raise HTTPException(status.HTTP_404_NOT_FOUND)
    return result.items[0]


@router.get("/preview-item", tags=["editor"], dependencies=[Depends(has_read_access)])
def search_preview_items(  # noqa: PLR0913, PLR0917
    q: Annotated[str, Query(max_length=100)] = "",
    identifier: Annotated[Identifier | None, Query()] = None,
    entityType: Annotated[Sequence[MergedType], Query(max_length=len(MergedType))] = [],
    referencedIdentifier: Annotated[
        Sequence[Identifier] | None,
        Query(
            deprecated=True,
            description="Use /preview-item/_search with reference filters instead.",
        ),
    ] = None,
    referenceField: Annotated[
        ReferenceFieldName | None,
        Query(
            deprecated=True,
            description="Use /preview-item/_search with reference filters instead.",
        ),
    ] = None,
    skip: Annotated[int, Query(ge=0, le=10e10)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 10,
) -> PaginatedItemsContainer[AnyPreviewModel]:
    """Search for merged item previews using simple filters.

    For complex queries combining multiple reference filters, use POST
    /preview-item/_search

    In contrast to `/merged-item`, this endpoint does not validate the existence
    of required fields or the length restrictions of lists.
    """
    reference_filters = build_reference_filters(referenceField, referencedIdentifier)
    return search_merged_items_in_graph(
        query_string=q,
        identifier=identifier,
        entity_type=[str(t.value) for t in entityType or MergedType],
        reference_filters=reference_filters,
        skip=skip,
        limit=limit,
        validation=Validation.LENIENT,
    )


@router.post(
    "/preview-item/_search", tags=["editor"], dependencies=[Depends(has_read_access)]
)
def search_preview_items_advanced(  # noqa: PLR0913, PLR0917
    q: Annotated[str | None, Body(max_length=100)] = None,
    identifier: Annotated[Identifier | None, Body()] = None,
    entityType: Annotated[Sequence[MergedType], Body(max_length=len(MergedType))] = [],
    referenceFilters: Annotated[Sequence[ReferenceFilter], Body(max_length=100)]
    | None = None,
    skip: Annotated[int, Body(ge=0, le=10e10)] = 0,
    limit: Annotated[int, Body(ge=1, le=100)] = 10,
) -> PaginatedItemsContainer[AnyPreviewModel]:
    """Search for merged item previews with advanced filter combinations.

    Use this endpoint for:
    - Multiple reference filters combined with AND logic, e.g. hadPrimarySource AND
      unitOf

    In contrast to `/merged-item/_search`, this endpoint does not validate the existence
    of required fields or the length restrictions of lists.
    """
    return search_merged_items_in_graph(
        query_string=q,
        identifier=identifier,
        entity_type=[str(t.value) for t in entityType or MergedType],
        reference_filters=referenceFilters,
        skip=skip,
        limit=limit,
        validation=Validation.LENIENT,
    )
