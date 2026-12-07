from typing import Annotated, cast

from fastapi import APIRouter, Depends, HTTPException
from starlette import status

from mex.backend.auxiliary.helpers import cached_primary_source
from mex.backend.merged.main import get_merged_item
from mex.backend.security import has_oidc_access
from mex.common.exceptions import EmptySearchResultError
from mex.common.identity import get_provider
from mex.common.ldap.connector import LDAPConnector
from mex.common.models import MergedPerson
from mex.common.types import MergedPrimarySourceIdentifier

router = APIRouter()


@router.get("/merged-person/self", tags=["oauth"])
def get_current_person(
    username: Annotated[str, Depends(has_oidc_access)],
) -> MergedPerson:
    """Return the merged person for the currently authenticated OIDC user."""
    ldap_connector = LDAPConnector.get()
    try:
        ldap_person = ldap_connector.get_person(sam_account_name=username)
    except EmptySearchResultError as e:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="User is not authorized for MEx.",
        ) from e
    provider = get_provider()
    primary_source_identities = cached_primary_source("ldap")
    identities = provider.fetch(
        identifier_in_primary_source=str(ldap_person.objectGUID),
        had_primary_source=MergedPrimarySourceIdentifier(
            primary_source_identities.stableTargetId
        ),
    )
    if not identities:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="User is not authorized for MEx.",
        )
    return cast("MergedPerson", get_merged_item(identities[0].stableTargetId))
