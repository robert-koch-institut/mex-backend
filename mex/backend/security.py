from functools import lru_cache
from typing import TYPE_CHECKING, Annotated, Any, Final, cast

import jwt
import requests
from fastapi import Depends, HTTPException
from fastapi.security import APIKeyHeader, OAuth2AuthorizationCodeBearer
from jwt import PyJWKClient, PyJWKClientConnectionError
from pydantic import ValidationError
from starlette import status

from mex.backend.settings import BackendSettings
from mex.backend.types import APIKey, OIDCClaims, OIDCProviderMetadata
from mex.common.logging import logger

if TYPE_CHECKING:
    from fastapi import FastAPI
    from fastapi.openapi.models import OAuth2 as OAuth2Model

OIDC_SCOPES: Final = {
    "openid": "OpenID Connect",
    "profile": "User profile",
    "groups": "Group membership",
    "email": "Email address",
}
# Claims every accepted token must carry; PyJWT only checks `exp`, `iss` and `aud`
# when they are present, so a token without them would otherwise pass.
REQUIRED_CLAIMS: Final = ["exp", "iat", "iss", "aud", "sub"]
BEARER_CHALLENGE: Final = {"WWW-Authenticate": "Bearer"}
HTTP_TIMEOUT_SECONDS: Final = 10

X_API_KEY = APIKeyHeader(
    name="X-API-Key",
    auto_error=False,
)
# The authorization and token URLs only feed the OpenAPI docs (Swagger "Authorize"),
# they are filled in from the settings by `configure_swagger_oauth` on app startup.
OIDC_BEARER = OAuth2AuthorizationCodeBearer(
    authorizationUrl="",
    tokenUrl="",
    scopes=OIDC_SCOPES,
    auto_error=False,
)


def _issuer_url() -> str:
    """Return the configured OIDC issuer URL without a trailing slash."""
    return str(BackendSettings.get().oidc_issuer_url).rstrip("/")


def configure_swagger_oauth(app: FastAPI) -> None:
    """Point the Swagger UI OAuth2 login at the configured OIDC provider.

    Uses dex's endpoint layout (`{issuer}/auth`, `{issuer}/token`) instead of the
    discovery document, so app startup does not depend on the provider being up.
    This only affects the interactive docs, token verification uses discovery.
    """
    settings = BackendSettings.get()
    issuer_url = _issuer_url()
    flow = cast("OAuth2Model", OIDC_BEARER.model).flows.authorizationCode
    if flow is not None:  # pragma: no branch
        flow.authorizationUrl = f"{issuer_url}/auth"
        flow.tokenUrl = f"{issuer_url}/token"
    app.swagger_ui_init_oauth = {
        "clientId": settings.oidc_client_id,
        "scopes": " ".join(OIDC_SCOPES),
        "usePkceWithAuthorizationCodeGrant": True,
    }
    app.openapi_schema = None


@lru_cache(maxsize=1)
def _get_oidc_metadata(issuer_url: str) -> OIDCProviderMetadata:
    """Fetch and memoise the provider's OpenID Connect discovery document.

    Failures raise and are therefore not cached, so the next request retries.

    Args:
        issuer_url: Issuer URL without trailing slash

    Returns:
        The parsed discovery document
    """
    url = f"{issuer_url}/.well-known/openid-configuration"
    response = requests.get(url, timeout=HTTP_TIMEOUT_SECONDS)
    response.raise_for_status()
    return OIDCProviderMetadata.model_validate_json(response.content)


@lru_cache(maxsize=1)
def _get_jwks_client(jwks_uri: str) -> PyJWKClient:
    """Return a process-wide JWKS client for the given URI.

    The client is memoised so its internal signing-key cache survives across
    requests. ``maxsize=1`` evicts a stale client if the URI changes.

    Args:
        jwks_uri: Absolute URL of the OIDC provider's JWKS endpoint.

    Returns:
        A ``PyJWKClient`` pointing at ``jwks_uri``.
    """
    return PyJWKClient(jwks_uri, lifespan=3600, timeout=HTTP_TIMEOUT_SECONDS)


def _unauthorized(*, detail: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=detail,
        headers=BEARER_CHALLENGE,
    )


def _verify_jwt(token: str) -> OIDCClaims:
    """Verify JWT signature and standard claims and return the parsed claims.

    Both dex ID tokens and access tokens are accepted: dex issues them as JWTs with
    the same claims and `aud` set to our client id, which is what we pin here.

    Raises:
        HTTPException 503 if the discovery document or JWKS cannot be fetched.
        HTTPException 401 if the token is malformed, signed by an unknown key,
            expired, lacks required claims, has an invalid signature, wrong aud/iss,
            or claims that do not match the expected schema.

    Args:
        token: raw JWT string

    Returns:
        Parsed and validated OIDC claims
    """
    settings = BackendSettings.get()
    try:
        metadata = _get_oidc_metadata(_issuer_url())
        signing_key = _get_jwks_client(metadata.jwks_uri).get_signing_key_from_jwt(
            token
        )
    except (
        requests.RequestException,
        ValidationError,
        PyJWKClientConnectionError,
    ) as e:
        logger.error("OIDC discovery/JWKS fetch failed: %s", e)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication service unavailable.",
        ) from e
    except jwt.PyJWTError as e:
        # malformed token header or no key matching the token's `kid`
        raise _unauthorized(detail="Invalid token.") from e
    try:
        decoded: dict[str, Any] = jwt.decode(
            token,
            signing_key,
            algorithms=settings.oidc_algorithms,
            audience=settings.oidc_client_id,
            issuer=metadata.issuer,
            options={"require": REQUIRED_CLAIMS},
        )
    except jwt.ExpiredSignatureError as e:
        raise _unauthorized(detail="Token expired.") from e
    except jwt.PyJWTError as e:
        raise _unauthorized(detail="Invalid token.") from e
    try:
        return OIDCClaims.model_validate(decoded)
    except ValidationError as e:
        raise _unauthorized(detail="Invalid token claims.") from e


def check_api_key(api_key: str, *, write: bool) -> None:
    """Verify that the API key grants read (or, if `write`, write) access.

    Write keys implicitly grant read access.

    Raises:
        HTTPException 403 if the key is not allowed.

    Args:
        api_key: the API key
        write: whether write access is required
    """
    db = BackendSettings.get().backend_api_key_database
    allowed = db.write if write else [*db.read, *db.write]
    if APIKey(api_key) not in allowed:
        raise HTTPException(status_code=403, detail="Unauthorized API Key.")


def check_token(token: str, *, write: bool) -> OIDCClaims:
    """Verify the JWT and that its groups grant read (or, if `write`, write) access.

    Write group members implicitly have read access.

    Raises:
        HTTPException 401/503 if the token cannot be verified,
            403 if group membership is insufficient.

    Args:
        token: Bearer JWT string
        write: whether write access is required

    Returns:
        Parsed and validated OIDC claims
    """
    claims = _verify_jwt(token)
    db = BackendSettings.get().oidc_groups_database
    allowed = db.write if write else [*db.read, *db.write]
    if not set(claims.groups) & set(allowed):
        level = "write" if write else "read"
        raise HTTPException(
            status_code=403, detail=f"No {level}-level group membership."
        )
    return claims


def _check_credentials(api_key: str | None, token: str | None, *, write: bool) -> None:
    """Accept exactly one of X-API-Key or Bearer JWT with sufficient access."""
    if api_key and token:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Provide either X-API-Key or Bearer token, not both.",
        )
    if api_key:
        check_api_key(api_key, write=write)
    elif token:
        check_token(token, write=write)
    else:
        raise _unauthorized(detail="Missing credentials.")


def has_read_access(
    api_key: Annotated[str | None, Depends(X_API_KEY)] = None,
    token: Annotated[str | None, Depends(OIDC_BEARER)] = None,
) -> None:
    """Accept X-API-Key OR Bearer JWT with read or write access.

    Raises:
        HTTPException if credentials are missing or insufficient.

    Args:
        api_key: the API key
        token: Bearer JWT string
    """
    _check_credentials(api_key, token, write=False)


def has_write_access(
    api_key: Annotated[str | None, Depends(X_API_KEY)] = None,
    token: Annotated[str | None, Depends(OIDC_BEARER)] = None,
) -> None:
    """Accept X-API-Key OR Bearer JWT with write access.

    Raises:
        HTTPException if credentials are missing or insufficient.

    Args:
        api_key: the API key
        token: Bearer JWT string
    """
    _check_credentials(api_key, token, write=True)


def has_oidc_access(
    api_key: Annotated[str | None, Depends(X_API_KEY)] = None,
    token: Annotated[str | None, Depends(OIDC_BEARER)] = None,
) -> str:
    """Accept Bearer JWT with read or write group membership; return preferred_username.

    Used by the user endpoint to identify the authenticated user. The returned
    username is trusted as the LDAP `sAMAccountName`: this relies on the configured
    issuer being the only one whose tokens we accept (pinned via `iss` and `aud`)
    and on dex deriving `preferred_username` from that LDAP attribute. Do not add
    further dex connectors that could mint colliding usernames.

    Raises:
        HTTPException if an API key is provided, Bearer token is missing,
            invalid, or lacks group membership.

    Args:
        api_key: the API key (rejected - OIDC-only endpoint)
        token: Bearer JWT string

    Returns:
        The preferred_username claim from the JWT
    """
    if api_key:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="This endpoint requires a Bearer token, not an API key.",
        )
    if not token:
        raise _unauthorized(detail="Missing Bearer token.")
    claims = check_token(token, write=False)
    if not claims.preferred_username:
        raise _unauthorized(detail="Token missing 'preferred_username' claim.")
    return claims.preferred_username
