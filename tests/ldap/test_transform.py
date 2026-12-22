from uuid import UUID

import pytest

from mex.backend.ldap.models import AnyLDAPActor, LDAPFunctionalAccount, LDAPPerson
from mex.backend.ldap.transform import (
    transform_any_ldap_actor_to_extracted_persons_or_contact_points,
    transform_ldap_functional_account_to_extracted_contact_point,
    transform_ldap_person_to_extracted_person,
)
from mex.common.models import ExtractedOrganizationalUnit
from mex.common.testing import Joker
from mex.common.types import (
    MergedOrganizationIdentifier,
    MergedPrimarySourceIdentifier,
)


@pytest.fixture
def extracted_unit(
    extracted_primary_source_ids: dict[str, MergedPrimarySourceIdentifier],
) -> ExtractedOrganizationalUnit:
    return ExtractedOrganizationalUnit(
        name=["MF"],
        hadPrimarySource=extracted_primary_source_ids["ldap"],
        identifierInPrimarySource="mf",
    )


@pytest.fixture
def rki_organization_id() -> MergedOrganizationIdentifier:
    return MergedOrganizationIdentifier.generate(seed=201)


def test_transform_ldap_person_to_extracted_person(
    extracted_unit: ExtractedOrganizationalUnit,
    extracted_primary_source_ids: dict[str, MergedPrimarySourceIdentifier],
    rki_organization_id: MergedOrganizationIdentifier,
) -> None:
    ldap_person = LDAPPerson(
        company="RKI",
        department="MF",
        departmentNumber="MF4",
        displayName="Sample, Sam, Dr.",
        employeeID="SampleS",
        givenName=["Sam"],
        mail=["mail@example2.com"],
        objectGUID=UUID(int=42, version=4),
        ou=["MF"],
        sAMAccountName="samples",
        sn="Sample",
    )

    extracted_person = transform_ldap_person_to_extracted_person(
        ldap_person,
        extracted_primary_source_ids["ldap"],
        {extracted_unit.identifierInPrimarySource: extracted_unit},
        rki_organization_id,
    )

    assert extracted_person.model_dump(exclude_none=True, exclude_defaults=True) == {
        "email": ["mail@example2.com"],
        "familyName": ["Sample"],
        "fullName": ["Sample, Sam, Dr."],
        "givenName": ["Sam"],
        "hadPrimarySource": extracted_primary_source_ids["ldap"],
        "identifier": Joker(),
        "identifierInPrimarySource": "00000000-0000-4000-8000-00000000002a",
        "affiliation": [rki_organization_id],
        "memberOf": [extracted_unit.stableTargetId],
        "stableTargetId": Joker(),
    }


def test_transform_ldap_person_to_extracted_person_without_known_unit(
    extracted_primary_source_ids: dict[str, MergedPrimarySourceIdentifier],
    rki_organization_id: MergedOrganizationIdentifier,
) -> None:
    ldap_person = LDAPPerson(
        department="XY",
        employeeID="SampleS",
        givenName=["Sam"],
        objectGUID=UUID(int=42, version=4),
        sn="Sample",
    )

    extracted_person = transform_ldap_person_to_extracted_person(
        ldap_person,
        extracted_primary_source_ids["ldap"],
        {},
        rki_organization_id,
    )

    assert extracted_person.memberOf == []


@pytest.mark.parametrize(
    ("given_name", "expected"),
    [
        (["Sam"], ["Sample, Sam"]),
        (["Sam", "Alex"], ["Sample, Sam Alex"]),
    ],
    ids=["single-given-name", "multiple-given-names"],
)
def test_transform_ldap_person_to_extracted_person_without_display_name(
    extracted_primary_source_ids: dict[str, MergedPrimarySourceIdentifier],
    rki_organization_id: MergedOrganizationIdentifier,
    given_name: list[str],
    expected: list[str],
) -> None:
    ldap_person = LDAPPerson(
        employeeID="SampleS",
        givenName=given_name,
        objectGUID=UUID(int=42, version=4),
        sn="Sample",
    )

    extracted_person = transform_ldap_person_to_extracted_person(
        ldap_person,
        extracted_primary_source_ids["ldap"],
        {},
        rki_organization_id,
    )

    assert extracted_person.fullName == expected


def test_transform_ldap_functional_account_to_extracted_contact_point(
    extracted_primary_source_ids: dict[str, MergedPrimarySourceIdentifier],
) -> None:
    ldap_functional_account = LDAPFunctionalAccount(
        mail=["mail@example3.com"],
        objectGUID=UUID(int=42, version=4),
        sAMAccountName="samples",
        ou=["Funktion"],
    )

    extracted_contact_point = (
        transform_ldap_functional_account_to_extracted_contact_point(
            ldap_functional_account, extracted_primary_source_ids["ldap"]
        )
    )

    assert extracted_contact_point.model_dump(
        exclude_none=True, exclude_defaults=True
    ) == {
        "email": ["mail@example3.com"],
        "hadPrimarySource": extracted_primary_source_ids["ldap"],
        "identifier": Joker(),
        "identifierInPrimarySource": "00000000-0000-4000-8000-00000000002a",
        "stableTargetId": Joker(),
    }


def test_transform_any_ldap_actor_to_extracted_persons_or_contact_points(
    extracted_primary_source_ids: dict[str, MergedPrimarySourceIdentifier],
    extracted_unit: ExtractedOrganizationalUnit,
    rki_organization_id: MergedOrganizationIdentifier,
) -> None:
    ldap_actors: list[AnyLDAPActor] = [
        LDAPFunctionalAccount(
            mail=["postfach@example.com"],
            objectGUID=UUID(int=42, version=4),
            sAMAccountName="postfach",
            ou=["Funktion"],
        ),
        LDAPPerson(
            department="MF",
            displayName="Sample, Sam, Dr.",
            employeeID="SampleS",
            givenName=["Sam"],
            mail=["mail@example.com"],
            objectGUID=UUID(int=43, version=4),
            sAMAccountName="samples",
            sn="Sample",
        ),
    ]

    extracted_actors = transform_any_ldap_actor_to_extracted_persons_or_contact_points(
        ldap_actors,
        [extracted_unit],
        extracted_primary_source_ids["ldap"],
        rki_organization_id,
    )

    assert [
        a.model_dump(exclude_none=True, exclude_defaults=True) for a in extracted_actors
    ] == [
        {
            "hadPrimarySource": extracted_primary_source_ids["ldap"],
            "identifierInPrimarySource": "00000000-0000-4000-8000-00000000002a",
            "email": ["postfach@example.com"],
            "identifier": Joker(),
            "stableTargetId": Joker(),
        },
        {
            "hadPrimarySource": extracted_primary_source_ids["ldap"],
            "identifierInPrimarySource": "00000000-0000-4000-8000-00000000002b",
            "email": ["mail@example.com"],
            "familyName": ["Sample"],
            "fullName": ["Sample, Sam, Dr."],
            "givenName": ["Sam"],
            "memberOf": [extracted_unit.stableTargetId],
            "affiliation": [rki_organization_id],
            "identifier": Joker(),
            "stableTargetId": Joker(),
        },
    ]
