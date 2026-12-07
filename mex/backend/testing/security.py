from typing import Annotated, Final

from fastapi import Depends, HTTPException
from starlette import status

from mex.backend.security import OIDC_BEARER, X_API_KEY, check_api_key

# The testing app skips JWT verification, so Bearer tokens are plain usernames.
# Only these fixed tokens are accepted, so a deployed testing app cannot be driven
# (e.g. flushed via `DELETE /_system/graph`) with an arbitrary Bearer header.
MOCKED_READ_TOKENS: Final = ["Reader", "Writer"]
MOCKED_WRITE_TOKENS: Final = ["Writer"]


def check_token_mocked(token: str, *, write: bool) -> None:
    """Accept only the fixed mocked tokens for read (or, if `write`, write) access.

    Raises:
        HTTPException 403 if the token is not one of the mocked tokens.

    Args:
        token: Bearer token string
        write: whether write access is required
    """
    allowed = MOCKED_WRITE_TOKENS if write else MOCKED_READ_TOKENS
    if token not in allowed:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN, detail="Unauthorized Bearer token."
        )


def _check_credentials_mocked(
    api_key: str | None, token: str | None, *, write: bool
) -> None:
    """Validate API keys normally, accept only the fixed mocked Bearer tokens."""
    if api_key and token:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Provide either X-API-Key or Bearer token, not both.",
        )
    if api_key:
        check_api_key(api_key, write=write)
    elif token:
        check_token_mocked(token, write=write)
    else:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing credentials.",
            headers={"WWW-Authenticate": "Bearer"},
        )


def has_read_access_mocked(
    api_key: Annotated[str | None, Depends(X_API_KEY)] = None,
    token: Annotated[str | None, Depends(OIDC_BEARER)] = None,
) -> None:
    """Mocked read access - validates API keys normally, accepts mocked tokens."""
    _check_credentials_mocked(api_key, token, write=False)


def has_write_access_mocked(
    api_key: Annotated[str | None, Depends(X_API_KEY)] = None,
    token: Annotated[str | None, Depends(OIDC_BEARER)] = None,
) -> None:
    """Mocked write access - validates API keys normally, accepts mocked tokens."""
    _check_credentials_mocked(api_key, token, write=True)


def has_oidc_access_mocked(
    token: Annotated[str | None, Depends(OIDC_BEARER)] = None,
) -> str:
    """Mocked OIDC access - returns the mocked Bearer token as username.

    Raises:
        HTTPException 401 if no Bearer header is present,
            403 if the token is not one of the mocked tokens.

    Args:
        token: Bearer token string

    Returns:
        The Bearer token string, used as the username in tests
    """
    if not token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing Bearer token.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    check_token_mocked(token, write=False)
    return token
