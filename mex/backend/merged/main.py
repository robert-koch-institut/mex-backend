from collections.abc import Sequence
from typing import Annotated

from fastapi import APIRouter, Body, Depends, Path, Query
from fastapi.exceptions import HTTPException
from starlette import status

from mex.backend.exceptions import BackendError
from mex.backend.graph.connector import GraphConnector
from mex.backend.graph.exceptions import DeletionFailedError, NoResultFoundError
from mex.backend.helpers import build_reference_filters
from mex.backend.merged.helpers import (
    delete_merged_item_from_graph,
    get_merged_item_from_graph,
    merge_items_in_graph,
    search_merged_items_in_graph,
)
from mex.backend.models import ReferenceFilter
from mex.backend.rules.helpers import get_rule_set_from_graph
from mex.backend.security import has_read_access, has_write_access
from mex.backend.types import MergedType, ReferenceFieldName
from mex.common.exceptions import MExError
from mex.common.models import (
    MERGED_MODEL_CLASSES_BY_NAME,
    AnyMergedModel,
    PaginatedItemsContainer,
)
from mex.common.types import AnyMergedIdentifier, Identifier, Validation

router = APIRouter()


@router.get("/merged-item", tags=["editor"], dependencies=[Depends(has_read_access)])
def search_merged_items(  # noqa: PLR0913, PLR0917
    q: Annotated[str, Query(max_length=100)] = "",
    identifier: Annotated[Identifier | None, Query()] = None,
    entityType: Annotated[Sequence[MergedType], Query(max_length=len(MergedType))] = [],
    referencedIdentifier: Annotated[
        Sequence[Identifier] | None,
        Query(
            max_length=100,
            deprecated=True,
            description="Use /merged-item/_search with reference filters instead.",
        ),
    ] = None,
    referenceField: Annotated[
        ReferenceFieldName | None,
        Query(
            deprecated=True,
            description="Use /merged-item/_search with reference filters instead.",
        ),
    ] = None,
    skip: Annotated[int, Query(ge=0, le=10e10)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 10,
) -> PaginatedItemsContainer[AnyMergedModel]:
    """Search for merged items using simple filters.

    For complex queries combining multiple reference filters, use POST
    /merged-item/_search
    """
    reference_filters = build_reference_filters(referenceField, referencedIdentifier)
    return search_merged_items_in_graph(
        query_string=q,
        identifier=identifier,
        entity_type=[str(t.value) for t in entityType or MergedType],
        reference_filters=reference_filters,
        skip=skip,
        limit=limit,
        validation=Validation.IGNORE,
    )


@router.post(
    "/merged-item/_search", tags=["editor"], dependencies=[Depends(has_read_access)]
)
def search_merged_items_advanced(  # noqa: PLR0913, PLR0917
    q: Annotated[str | None, Body(max_length=100)] = None,
    identifier: Annotated[Identifier | None, Body()] = None,
    entityType: Annotated[Sequence[MergedType], Body(max_length=len(MergedType))] = [],
    referenceFilters: Annotated[Sequence[ReferenceFilter], Body(max_length=100)]
    | None = None,
    skip: Annotated[int, Body(ge=0, le=10e10)] = 0,
    limit: Annotated[int, Body(ge=1, le=100)] = 10,
) -> PaginatedItemsContainer[AnyMergedModel]:
    """Search for merged items with advanced filter combinations.

    Use this endpoint for:
    - Multiple reference filters combined with AND logic, e.g. hadPrimarySource AND
      unitOf
    """
    return search_merged_items_in_graph(
        query_string=q,
        identifier=identifier,
        entity_type=[str(t.value) for t in entityType or MergedType],
        reference_filters=referenceFilters,
        skip=skip,
        limit=limit,
        validation=Validation.IGNORE,
    )


@router.get(
    "/merged-item/{identifier}",
    tags=["editor"],
    dependencies=[Depends(has_read_access)],
)
def get_merged_item(identifier: Annotated[Identifier, Path()]) -> AnyMergedModel:
    """Return one merged item for the given `identifier`."""
    try:
        return get_merged_item_from_graph(identifier)
    except NoResultFoundError as error:
        raise HTTPException(status.HTTP_404_NOT_FOUND) from error


@router.delete(
    "/merged-item/{identifier}",
    status_code=status.HTTP_204_NO_CONTENT,
    tags=["editor"],
    dependencies=[Depends(has_write_access)],
)
def delete_merged_item(
    identifier: Annotated[Identifier, Path()],
    includeRuleSet: Annotated[  # noqa: FBT002
        bool,
        Query(
            description="Delete with rule-set or "
            "fail if rule-set is present and this parameter is False."
        ),
    ] = False,
) -> None:
    """Delete one merged item for the given `identifier`."""
    connector = GraphConnector.get()
    if not connector.exists_item(identifier, list(MERGED_MODEL_CLASSES_BY_NAME)):
        raise HTTPException(status.HTTP_404_NOT_FOUND)
    if includeRuleSet is False and get_rule_set_from_graph(identifier):
        raise HTTPException(status.HTTP_412_PRECONDITION_FAILED)
    try:
        delete_merged_item_from_graph(identifier)
    except DeletionFailedError as error:
        raise HTTPException(status.HTTP_409_CONFLICT) from error


@router.post(
    "/merge",
    status_code=status.HTTP_204_NO_CONTENT,
    dependencies=[Depends(has_write_access)],
    tags=["editor"],
)
def merge_items(
    gonerIdentifier: Annotated[AnyMergedIdentifier, Body()],
    keeperIdentifier: Annotated[AnyMergedIdentifier, Body()],
) -> None:
    """Merge a goner merged item into a keeper merged item."""
    try:
        merge_items_in_graph(gonerIdentifier, keeperIdentifier)
    except MExError as error:
        raise HTTPException(
            status_code=(
                status.HTTP_429_TOO_MANY_REQUESTS
                if isinstance(error, BackendError) and error.is_retryable()
                else status.HTTP_400_BAD_REQUEST
            ),
            detail=list(error.args),
        ) from None
