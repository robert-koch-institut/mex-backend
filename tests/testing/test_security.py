from typing import TYPE_CHECKING

import pytest
from fastapi import HTTPException

from mex.backend.testing.security import (
    has_oidc_access_mocked,
    has_read_access_mocked,
    has_write_access_mocked,
)

if TYPE_CHECKING:
    from collections.abc import Callable


def test_has_oidc_access_mocked_success() -> None:
    assert has_oidc_access_mocked(token="Writer") == "Writer"  # noqa: S106
    assert has_oidc_access_mocked(token="Reader") == "Reader"  # noqa: S106


def test_has_oidc_access_mocked_missing_credentials() -> None:
    with pytest.raises(HTTPException) as error:
        has_oidc_access_mocked(token=None)
    assert error.value.status_code == 401
    assert "Missing Bearer token" in error.value.detail


def test_has_oidc_access_mocked_rejects_unknown_token() -> None:
    with pytest.raises(HTTPException) as error:
        has_oidc_access_mocked(token="anything")  # noqa: S106
    assert error.value.status_code == 403


@pytest.mark.parametrize(
    ("check", "api_key", "token", "expected_status"),
    [
        (has_read_access_mocked, None, "Reader", None),
        (has_read_access_mocked, None, "Writer", None),
        (has_read_access_mocked, None, "anything", 403),
        (has_write_access_mocked, None, "Writer", None),
        (has_write_access_mocked, None, "Reader", 403),
        (has_write_access_mocked, None, "anything", 403),
        (has_write_access_mocked, "write_key", None, None),
        (has_write_access_mocked, "read_key", None, 403),
        (has_write_access_mocked, "write_key", "Writer", 400),
        (has_write_access_mocked, None, None, 401),
    ],
)
def test_mocked_access(
    check: Callable[..., None],
    api_key: str | None,
    token: str | None,
    expected_status: int | None,
) -> None:
    if expected_status is None:
        check(api_key=api_key, token=token)
        return
    with pytest.raises(HTTPException) as error:
        check(api_key=api_key, token=token)
    assert error.value.status_code == expected_status
