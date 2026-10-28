import re
from unittest.mock import MagicMock
from uuid import UUID

import ldap
import pytest
from pytest import MonkeyPatch

from mex.backend.ldap.connector import LDAPConnector, _decode_attributes
from mex.common.exceptions import EmptySearchResultError, FoundMoreThanOneError
from tests.ldap.conftest import test_accounts_ldap, test_persons_ldap

MAX_MUELLER = test_persons_ldap[0].model_dump(exclude_defaults=True)
HELP_ACCOUNT = test_accounts_ldap[0].model_dump(exclude_defaults=True)
ALL_PERSON_ACCOUNTS = {"MaxM", "MoritzE", "MoritzM"}


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("", ""),
        ("Tést@exämple.com", "Tést@exämple.com"),
        ("test*wildcard and spaces", "test*wildcard and spaces"),
        ("bad$chars#(here)!", "bad*chars*here*"),
    ],
)
def test_sanitize_value(value: str, expected: str) -> None:
    assert LDAPConnector._sanitize(value) == expected


def test_decode_attributes_handles_ad_binary_object_guid() -> None:
    # Active Directory returns objectGUID as a raw 16-byte binary value in
    # Windows' mixed-endian GUID byte order, not as UTF-8 text.
    guid = UUID("99fedb10-a334-4a0e-a66e-d3bf35b4e2ff")
    decoded = _decode_attributes(
        {
            "objectGUID": [guid.bytes_le],
            "sAMAccountName": [b"foo"],
        }
    )
    assert decoded == {
        "objectGUID": [str(guid)],
        "sAMAccountName": ["foo"],
    }


def test_decode_attributes_handles_text_object_guid() -> None:
    # some LDAP servers (e.g. the mock server used in tests) return
    # objectGUID as an already-formatted UUID string instead of raw bytes.
    decoded = _decode_attributes(
        {"objectGUID": [b"00000000-0000-4000-8000-000000000003"]}
    )
    assert decoded == {"objectGUID": ["00000000-0000-4000-8000-000000000003"]}


@pytest.mark.usefixtures("mocked_ldap")
def test_get_persons() -> None:
    connector = LDAPConnector.get()

    persons = connector.get_persons(surname="Mueller", given_name="Max")
    assert persons.total == len(persons.items) == 1
    assert persons.items[0].model_dump(exclude_defaults=True) == MAX_MUELLER

    all_persons = connector.get_persons()
    assert all_persons.total == 3
    assert {p.sAMAccountName for p in all_persons.items} == ALL_PERSON_ACCOUNTS

    missing = connector.get_persons(surname="does-not-exist")
    assert missing.total == 0
    assert missing.items == []

    past_the_end = connector.get_persons(offset=3)
    assert past_the_end.total == 3
    assert past_the_end.items == []


@pytest.mark.usefixtures("mocked_ldap")
def test_get_functional_accounts() -> None:
    connector = LDAPConnector.get()

    accounts = connector.get_functional_accounts(mail="help@account.test")
    assert accounts.total == len(accounts.items) == 1
    assert accounts.items[0].model_dump(exclude_defaults=True) == HELP_ACCOUNT

    missing = connector.get_functional_accounts(mail="does-not-exist@rki.de")
    assert missing.total == 0
    assert missing.items == []

    past_the_end = connector.get_functional_accounts(mail="help@account.test", offset=1)
    assert past_the_end.total == 1
    assert past_the_end.items == []


@pytest.mark.usefixtures("mocked_ldap")
def test_get_persons_or_functional_accounts() -> None:
    # `get_persons_or_functional_accounts` is a free-text fuzzy search. Only its
    # wildcard behaviour is asserted here, mirroring the `/ldap` route's own
    # `mocked_ldap`-backed tests (`test_search_persons_or_contact_points_in_ldap`),
    # since the two `mocked_ldap` parametrizations model matching differently: the
    # real mock server filters by substring, the patched connector ranks without
    # filtering.
    connector = LDAPConnector.get()

    everyone = connector.get_persons_or_functional_accounts(query="*")
    assert everyone.total == 5
    assert MAX_MUELLER in [
        item.model_dump(exclude_defaults=True) for item in everyone.items
    ]
    assert HELP_ACCOUNT in [
        item.model_dump(exclude_defaults=True) for item in everyone.items
    ]


@pytest.mark.usefixtures("mocked_ldap")
def test_get_person() -> None:
    connector = LDAPConnector.get()

    person = connector.get_person(employee_id="abc")
    assert person.model_dump(exclude_defaults=True) == MAX_MUELLER

    with pytest.raises(EmptySearchResultError, match="Cannot find AD person"):
        connector.get_person(surname="does-not-exist")

    with pytest.raises(FoundMoreThanOneError, match="Found multiple AD persons"):
        connector.get_person()


@pytest.mark.usefixtures("mocked_ldap")
def test_get_functional_account() -> None:
    connector = LDAPConnector.get()

    account = connector.get_functional_account(mail="help@account.test")
    assert account.model_dump(exclude_defaults=True) == HELP_ACCOUNT

    with pytest.raises(
        EmptySearchResultError, match="Cannot find AD functional account"
    ):
        connector.get_functional_account(mail="does-not-exist@rki.de")


def test_fetch_backoff_reconnect(monkeypatch: MonkeyPatch) -> None:
    # first connection raises ldap error
    first_connection = MagicMock(name="conn1")
    first_connection.search_ext = MagicMock(
        side_effect=ldap.SERVER_DOWN("Simulated error")
    )
    # second connection returns valid content
    second_connection: MagicMock = MagicMock(name="conn2")
    second_connection.search_ext = MagicMock(return_value="msgid")
    second_connection.result3 = MagicMock(
        return_value=(
            None,
            [
                (
                    "sAMAccountName=foo",
                    {
                        "sAMAccountName": [b"foo"],
                        "objectGUID": [b"00000000-0000-4000-8000-000000000000"],
                        "ou": [b"Funktion"],
                    },
                )
            ],
            None,
            [],
        )
    )

    monkeypatch.setattr(
        LDAPConnector,
        "_setup_connection",
        MagicMock(side_effect=[first_connection, second_connection]),
    )
    connector = LDAPConnector.get()
    assert connector._connection is first_connection
    result = connector._fetch("(objectCategory=Person)", 1)
    assert result.raw_items[0] == {
        "sAMAccountName": ["foo"],
        "objectGUID": ["00000000-0000-4000-8000-000000000000"],
        "ou": ["Funktion"],
    }
    assert connector._connection is second_connection


def test_pagination(monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr(LDAPConnector, "_setup_connection", lambda _: None)
    monkeypatch.setattr(
        LDAPConnector,
        "_fetch_all",
        lambda _, __: [{"attributes": {"employeeID": x + 1}} for x in range(1022)],
    )

    connector = LDAPConnector.get()

    with pytest.raises(ValueError, match=re.compile(r">= 0")):
        connector._fetch("(objectCategory=Person)", -1, 100)

    for offset in (1022, 1100):
        response = connector._fetch("(objectCategory=Person)", 100, offset)
        assert response.total == 1022
        assert response.raw_items == []

    response = connector._fetch("(objectCategory=Person)", 33, 100)
    assert response.total == 1022
    assert response.raw_items
    assert len(response.raw_items) == 33
    assert response.raw_items[0]["employeeID"] == 101
    assert response.raw_items[-1]["employeeID"] == 133

    response = connector._fetch("(objectCategory=Person)", 33, 1000)
    assert response.total == 1022
    assert response.raw_items
    assert len(response.raw_items) == 22
    assert response.raw_items[0]["employeeID"] == 1001
    assert response.raw_items[-1]["employeeID"] == 1022
