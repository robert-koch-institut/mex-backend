from typing import TYPE_CHECKING

from mex.backend.ldap.models import LDAPPerson
from mex.common.logging import logger
from mex.common.models import ExtractedContactPoint, ExtractedPerson

if TYPE_CHECKING:
    from collections.abc import Iterable

    from mex.backend.ldap.models import AnyLDAPActor, LDAPFunctionalAccount
    from mex.common.models import ExtractedOrganizationalUnit
    from mex.common.types import (
        MergedOrganizationIdentifier,
        MergedPrimarySourceIdentifier,
    )


def transform_ldap_person_to_extracted_person(
    ldap_person: LDAPPerson,
    primary_source_id: MergedPrimarySourceIdentifier,
    units_by_identifier_in_primary_source: dict[str, ExtractedOrganizationalUnit],
    rki_organization_id: MergedOrganizationIdentifier,
) -> ExtractedPerson:
    """Transform a single LDAP person to an ExtractedPerson.

    Args:
        ldap_person: LDAP person
        primary_source_id: Primary source identifier for LDAP
        units_by_identifier_in_primary_source: Mapping to get units by LDAP ID
        rki_organization_id: ID of RKI Organization

    Returns:
        Extracted person
    """
    person_unit_ids = [
        unit.stableTargetId
        for d in (ldap_person.department, ldap_person.departmentNumber)
        if d and (unit := units_by_identifier_in_primary_source.get(d.lower()))
    ]
    return ExtractedPerson(
        identifierInPrimarySource=str(ldap_person.objectGUID),
        hadPrimarySource=primary_source_id,
        affiliation=[rki_organization_id],
        email=ldap_person.mail,
        familyName=[ldap_person.sn],
        fullName=[ldap_person.displayName]
        if ldap_person.displayName
        else [f"{ldap_person.sn}, {' '.join(ldap_person.givenName)}"],
        givenName=ldap_person.givenName,
        isniId=[],
        memberOf=person_unit_ids,
        orcidId=[],
    )


def transform_ldap_functional_account_to_extracted_contact_point(
    ldap_functional_account: LDAPFunctionalAccount,
    primary_source_id: MergedPrimarySourceIdentifier,
) -> ExtractedContactPoint:
    """Transform a single LDAP functional account to an ExtractedContactPoint.

    Args:
        ldap_functional_account: LDAP functional account
        primary_source_id: Primary source identifier for LDAP

    Returns:
        Extracted contact point
    """
    return ExtractedContactPoint(
        identifierInPrimarySource=str(ldap_functional_account.objectGUID),
        hadPrimarySource=primary_source_id,
        email=ldap_functional_account.mail,
    )


def transform_any_ldap_actor_to_extracted_persons_or_contact_points(
    ldap_actors: Iterable[AnyLDAPActor],
    units: Iterable[ExtractedOrganizationalUnit],
    primary_source_id: MergedPrimarySourceIdentifier,
    rki_organization_id: MergedOrganizationIdentifier,
) -> list[ExtractedPerson | ExtractedContactPoint]:
    """Transform any LDAP actors to extracted person or contact points.

    Args:
        ldap_actors: Iterable of LDAP functional account or LDAP persons
        units: Extracted organizational units
        primary_source_id: Primary source identifier for LDAP
        rki_organization_id: ID of RKI organization to which persons belong

    Returns:
        Extracted persons or contact points
    """
    units_by_identifier_in_primary_source = {
        unit.identifierInPrimarySource: unit for unit in units
    }
    extracted_actors = [
        transform_ldap_person_to_extracted_person(
            actor,
            primary_source_id,
            units_by_identifier_in_primary_source,
            rki_organization_id,
        )
        if isinstance(actor, LDAPPerson)
        else transform_ldap_functional_account_to_extracted_contact_point(
            actor, primary_source_id
        )
        for actor in ldap_actors
    ]
    logger.info("transformed %s extracted actors from ldap", len(extracted_actors))
    return extracted_actors
