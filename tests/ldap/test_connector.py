import re
import socket
from typing import TYPE_CHECKING, Any
from unittest.mock import MagicMock, call
from uuid import UUID

import ldap
import pytest
from ldap.controls import SimplePagedResultsControl
from pydantic import SecretStr
from pytest import MonkeyPatch

from mex.backend.ldap.connector import (
    LDAP_FETCH_CACHE_TTL_SECONDS,
    LDAP_PAGE_SIZE,
    LDAPConnector,
    _decode_attributes,
)
from mex.backend.settings import BackendSettings
from mex.common.exceptions import (
    EmptySearchResultError,
    FoundMoreThanOneError,
    MExError,
)
from tests.ldap.conftest import test_accounts_ldap, test_persons_ldap

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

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


class FakePagedConnection:
    """Fake LDAP connection that serves canned pages of a paged search.

    The cookie sent by the client selects the page, like on a real server. A page
    that is an exception is raised instead of returned.
    """

    def __init__(self, *pages: list[str] | ldap.LDAPError) -> None:
        """Serve the given pages, each a list of account names."""
        self.pages = pages
        self.requests: list[tuple[str, int, bytes]] = []
        self.unbind_s = MagicMock()

    def search_ext(
        self,
        _base: str,
        _scope: int,
        search_filter: str,
        *,
        attrlist: list[str],  # noqa: ARG002
        serverctrls: list[SimplePagedResultsControl],
    ) -> int:
        """Record the request and return the index of the page as message id."""
        # the connector re-uses the control, so record its values, not the object
        [control] = serverctrls
        self.requests.append((search_filter, control.size, control.cookie))
        return int(control.cookie or 0)

    def result3(
        self, msgid: int
    ) -> tuple[int, list[tuple[str | None, Any]], int, list[SimplePagedResultsControl]]:
        """Return the page for the given message id."""
        page = self.pages[msgid]
        if isinstance(page, ldap.LDAPError):
            raise page
        is_last_page = msgid == len(self.pages) - 1
        control = SimplePagedResultsControl(
            size=0, cookie=b"" if is_last_page else str(msgid + 1).encode()
        )
        entries: list[tuple[str | None, Any]] = [
            (f"uid={name}", {"sAMAccountName": [name.encode()]}) for name in page
        ]
        return ldap.RES_SEARCH_RESULT, entries, msgid, [control]


def connect_to(
    monkeypatch: MonkeyPatch, *connections: FakePagedConnection
) -> LDAPConnector:
    """Get a connector that uses the given connections, one per (re-)connect."""
    monkeypatch.setattr(
        LDAPConnector, "_setup_connection", MagicMock(side_effect=connections)
    )
    return LDAPConnector.get()


def account_names(raw_items: list[dict[str, Any]]) -> list[str]:
    return [name for item in raw_items for name in item["sAMAccountName"]]


def test_fetch_follows_paging_cookies(monkeypatch: MonkeyPatch) -> None:
    connection = FakePagedConnection(["a", "b"], ["c", "d"], ["e"])
    connector = connect_to(monkeypatch, connection)

    # the requested window spans all three server-side pages
    result = connector._fetch(" (uid=*) ", limit=4, offset=1)

    assert result.total == 5
    assert account_names(result.raw_items) == ["b", "c", "d", "e"]
    assert connection.requests == [
        ("(uid=*)", LDAP_PAGE_SIZE, b""),
        ("(uid=*)", LDAP_PAGE_SIZE, b"1"),
        ("(uid=*)", LDAP_PAGE_SIZE, b"2"),
    ]


def test_fetch_continues_after_empty_page(monkeypatch: MonkeyPatch) -> None:
    # servers may return an empty page along with a cookie for the next one
    connector = connect_to(monkeypatch, FakePagedConnection(["a"], [], ["b"]))

    result = connector._fetch("(uid=*)", limit=10)

    assert result.total == 2
    assert account_names(result.raw_items) == ["a", "b"]


def test_fetch_ignores_referrals(monkeypatch: MonkeyPatch) -> None:
    # Active Directory mixes referrals (entries without a DN) into the results
    connection = MagicMock()
    connection.result3.return_value = (
        ldap.RES_SEARCH_RESULT,
        [
            ("uid=a", {"sAMAccountName": [b"a"]}),
            (None, ["ldaps://other.example.com/dc=example,dc=com"]),
        ],
        1,
        [],
    )
    connector = connect_to(monkeypatch, connection)

    result = connector._fetch("(uid=*)", limit=10)

    assert result.total == 1
    assert account_names(result.raw_items) == ["a"]


def test_fetch_restarts_paging_after_reconnect(monkeypatch: MonkeyPatch) -> None:
    # paging cookies are only valid on the connection that issued them, so losing
    # the connection between two pages has to restart at the first page
    first_connection = FakePagedConnection(["a", "b"], ldap.SERVER_DOWN("lost"))
    second_connection = FakePagedConnection(["a", "b"], ["c"])
    connector = connect_to(monkeypatch, first_connection, second_connection)

    result = connector._fetch("(uid=*)", limit=10)

    assert result.total == 3
    assert account_names(result.raw_items) == ["a", "b", "c"]
    assert [cookie for _, _, cookie in second_connection.requests] == [b"", b"1"]
    first_connection.unbind_s.assert_called_once_with()


def test_fetch_recovers_from_failed_reconnect(monkeypatch: MonkeyPatch) -> None:
    lost_connection = FakePagedConnection(ldap.SERVER_DOWN("lost"))
    monkeypatch.setattr(
        LDAPConnector,
        "_setup_connection",
        MagicMock(
            side_effect=[
                lost_connection,
                MExError("still down"),
                FakePagedConnection(["a"]),
            ]
        ),
    )
    connector = LDAPConnector.get()

    # the server is still unavailable when the connector tries to reconnect
    with pytest.raises(MExError, match="still down"):
        connector._fetch("(uid=*)", limit=10)

    # once the server is back, the next search connects again
    assert connector._fetch("(uid=*)", limit=10).total == 1
    lost_connection.unbind_s.assert_called_once_with()


def test_fetch_caches_results_per_filter(monkeypatch: MonkeyPatch) -> None:
    connection = FakePagedConnection(["a", "b", "c"])
    connector = connect_to(monkeypatch, connection)

    # different windows of the same search share one cached result
    windows = [
        connector._fetch("(uid=*)", limit=2, offset=offset) for offset in (0, 2, 4)
    ]
    assert [account_names(w.raw_items) for w in windows] == [["a", "b"], ["c"], []]
    assert {w.total for w in windows} == {3}
    assert len(connection.requests) == 1

    # another filter is another search
    connector._fetch("(uid=a)", limit=2)
    assert [search_filter for search_filter, _, _ in connection.requests] == [
        "(uid=*)",
        "(uid=a)",
    ]


def test_fetch_cache_expires(monkeypatch: MonkeyPatch) -> None:
    now = 1000.0
    monkeypatch.setattr("mex.backend.ldap.connector.monotonic", lambda: now)
    connection = FakePagedConnection(["a"])
    connector = connect_to(monkeypatch, connection)
    assert connector._fetch("(uid=*)", limit=10).total == 1

    # changes on the server stay invisible until the cached result expires
    connection.pages = (["a", "b"],)
    now += LDAP_FETCH_CACHE_TTL_SECONDS - 1
    assert connector._fetch("(uid=*)", limit=10).total == 1
    assert len(connection.requests) == 1

    now += 1
    assert connector._fetch("(uid=*)", limit=10).total == 2
    assert len(connection.requests) == 2


def test_fetch_does_not_cache_errors(monkeypatch: MonkeyPatch) -> None:
    connection = FakePagedConnection(ldap.TIMEOUT("too slow"))
    connector = connect_to(monkeypatch, connection)

    with pytest.raises(ldap.TIMEOUT):
        connector._fetch("(uid=*)", limit=10)

    connection.pages = (["a"],)
    assert connector._fetch("(uid=*)", limit=10).total == 1


@pytest.mark.parametrize(
    ("verify_session", "expected_options"),
    [
        pytest.param(
            True,
            [(ldap.OPT_X_TLS_REQUIRE_CERT, ldap.OPT_X_TLS_DEMAND)],
            id="verify",
        ),
        pytest.param(
            False,
            [(ldap.OPT_X_TLS_REQUIRE_CERT, ldap.OPT_X_TLS_NEVER)],
            id="do-not-verify",
        ),
        pytest.param(
            "ca.pem",
            [
                (ldap.OPT_X_TLS_CACERTFILE, "{tmp_path}/ca.pem"),
                (ldap.OPT_X_TLS_REQUIRE_CERT, ldap.OPT_X_TLS_DEMAND),
            ],
            id="custom-ca",
        ),
    ],
)
def test_setup_connection_tls_options(
    monkeypatch: MonkeyPatch,
    tmp_path: Path,
    verify_session: bool | str,  # noqa: FBT001
    expected_options: list[tuple[int, int | str]],
) -> None:
    connection = MagicMock()
    monkeypatch.setattr(ldap, "initialize", MagicMock(return_value=connection))
    if isinstance(verify_session, str):
        verify_session = str(tmp_path / verify_session)
    monkeypatch.setattr(BackendSettings.get(), "verify_session", verify_session)

    LDAPConnector.get()

    tls_calls = [
        option_call
        for option_call in connection.set_option.call_args_list
        if option_call != call(ldap.OPT_REFERRALS, ldap.OPT_OFF)
    ]
    assert tls_calls == [
        *(
            call(option, value.format(tmp_path=tmp_path))
            if isinstance(value, str)
            else call(option, value)
            for option, value in expected_options
        ),
        # has to come last, otherwise libldap ignores the options before it
        call(ldap.OPT_X_TLS_NEWCTX, 0),
    ]


def test_setup_connection_does_not_follow_referrals(monkeypatch: MonkeyPatch) -> None:
    connection = MagicMock()
    monkeypatch.setattr(
        BackendSettings.get(), "backend_ldap_url", SecretStr("ldap://user:pw@ldap:636")
    )
    monkeypatch.setattr(ldap, "initialize", MagicMock(return_value=connection))

    LDAPConnector.get()

    set_option = call.set_option(ldap.OPT_REFERRALS, ldap.OPT_OFF)
    bind = call.simple_bind_s("user", "pw")
    calls = [c for c in connection.mock_calls if c in (set_option, bind)]
    assert calls == [set_option, bind]


@pytest.mark.usefixtures("ldap_server")
@pytest.mark.integration
@pytest.mark.ldap
def test_connection_does_not_follow_referrals_integration() -> None:
    connection = LDAPConnector.get()._connection
    assert connection.get_option(ldap.OPT_REFERRALS) == ldap.OPT_OFF


def test_setup_connection_bind_error(monkeypatch: MonkeyPatch) -> None:
    connection = MagicMock()
    connection.simple_bind_s.side_effect = ldap.SERVER_DOWN("down")
    monkeypatch.setattr(ldap, "initialize", MagicMock(return_value=connection))

    with pytest.raises(MExError, match="LDAP service not available"):
        LDAPConnector.get()

    connection.unbind_s.assert_called_once_with()


@pytest.mark.usefixtures("mocked_ldap")
def test_get_functional_account_found_multiple() -> None:
    connector = LDAPConnector.get()

    with pytest.raises(
        FoundMoreThanOneError, match="Found multiple AD functional accounts"
    ):
        connector.get_functional_account()


def spy_on_searches(connector: LDAPConnector, monkeypatch: MonkeyPatch) -> MagicMock:
    """Count the search requests that are sent to the real LDAP server."""
    spy = MagicMock(wraps=connector._connection.search_ext)
    monkeypatch.setattr(connector._connection, "search_ext", spy)
    return spy


@pytest.mark.parametrize(
    ("page_size", "expected_requests"),
    [
        pytest.param(1, 5, id="one-item-per-page"),
        pytest.param(2, 3, id="last-page-partially-filled"),
        pytest.param(5, 1, id="page-size-equals-total"),
        pytest.param(LDAP_PAGE_SIZE, 1, id="default-page-size"),
    ],
)
@pytest.mark.usefixtures("ldap_server")
@pytest.mark.integration
@pytest.mark.ldap
def test_server_side_paging_integration(
    monkeypatch: MonkeyPatch, page_size: int, expected_requests: int
) -> None:
    monkeypatch.setattr("mex.backend.ldap.connector.LDAP_PAGE_SIZE", page_size)
    connector = LDAPConnector.get()
    search = spy_on_searches(connector, monkeypatch)

    result = connector.get_persons_or_functional_accounts(limit=100)

    assert result.total == 5
    assert sorted(str(item.objectGUID) for item in result.items) == sorted(
        str(item.objectGUID) for item in [*test_persons_ldap, *test_accounts_ldap]
    )
    assert search.call_count == expected_requests


@pytest.mark.parametrize("limit", [1, 2, 3], ids=lambda limit: f"limit-{limit}")
@pytest.mark.parametrize(
    ("get_page", "expected_total"),
    [
        pytest.param(LDAPConnector.get_persons, 3, id="persons"),
        pytest.param(LDAPConnector.get_functional_accounts, 2, id="accounts"),
        pytest.param(LDAPConnector.get_persons_or_functional_accounts, 5, id="any"),
    ],
)
@pytest.mark.usefixtures("ldap_server")
@pytest.mark.integration
@pytest.mark.ldap
def test_client_side_paging_integration(
    monkeypatch: MonkeyPatch,
    get_page: Callable[..., Any],
    expected_total: int,
    limit: int,
) -> None:
    # server-side pages of two make the windows start and end within, at and across
    # the borders of server-side pages
    monkeypatch.setattr("mex.backend.ldap.connector.LDAP_PAGE_SIZE", 2)
    connector = LDAPConnector.get()
    everything = get_page(connector, limit=100)
    assert everything.total == len(everything.items) == expected_total
    search = spy_on_searches(connector, monkeypatch)

    # the last window starts at or past the total and is empty
    pages = [
        get_page(connector, limit=limit, offset=offset)
        for offset in range(0, expected_total + limit, limit)
    ]

    assert [item for page in pages for item in page.items] == everything.items
    assert {page.total for page in pages} == {expected_total}
    assert pages[-1].items == []
    # all windows are served from the cached result
    search.assert_not_called()


@pytest.mark.usefixtures("ldap_server")
@pytest.mark.integration
@pytest.mark.ldap
def test_reconnect_integration(monkeypatch: MonkeyPatch) -> None:
    connector = LDAPConnector.get()
    lost_connection = connector._connection
    file_descriptor = lost_connection.get_option(ldap.OPT_DESC)
    with socket.fromfd(file_descriptor, socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.shutdown(socket.SHUT_RDWR)

    # the first attempt to reconnect fails, because the server is unavailable
    with monkeypatch.context() as context:
        context.setattr(
            BackendSettings.get(),
            "backend_ldap_url",
            SecretStr("ldap://user:pw@localhost:1"),
        )
        with pytest.raises(MExError, match="LDAP service not available"):
            connector.get_persons()

    assert connector.get_persons().total == 3
    assert connector._connection is not lost_connection
