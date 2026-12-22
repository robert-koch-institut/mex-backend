from typing import Annotated, Final
from urllib.parse import urlsplit

import ldap
from fastapi import Depends, HTTPException
from fastapi.security import APIKeyHeader, HTTPBasic, HTTPBasicCredentials
from starlette import status

from mex.backend.settings import BackendSettings
from mex.backend.types import APIKey
from mex.common.logging import logger

X_API_KEY: Final = APIKeyHeader(name="X-API-Key")
HTTP_BASIC_AUTH: Final = HTTPBasic()


def has_admin_access(
    api_key: Annotated[str, Depends(X_API_KEY)],
) -> None:
    """Verify if provided api key has admin access.

    Raises:
        HTTPException if APIKey has no admin access.

    Args:
        api_key: the API key
    """
    db = BackendSettings.get().backend_api_key_database
    if APIKey(api_key) not in db.admin:
        raise HTTPException(status_code=403, detail="Unauthorized API Key.")


def has_write_access(
    api_key: Annotated[str, Depends(X_API_KEY)],
) -> None:
    """Verify if provided api key has write access or admin access.

    Raises:
        HTTPException if APIKey has no write access.

    Args:
        api_key: the API key
    """
    db = BackendSettings.get().backend_api_key_database
    if APIKey(api_key) not in [*db.write, *db.admin]:
        raise HTTPException(status_code=403, detail="Unauthorized API Key.")


def has_read_access(
    api_key: Annotated[str, Depends(X_API_KEY)],
) -> None:
    """Verify if api key has read access, write access or admin access.

    Raises:
        HTTPException if APIKey has no read access.

    Args:
        api_key: the API key
    """
    db = BackendSettings.get().backend_api_key_database
    if APIKey(api_key) not in [*db.read, *db.write, *db.admin]:
        raise HTTPException(status_code=403, detail="Unauthorized API Key.")


def is_ldap_authenticated(
    credentials: Annotated[HTTPBasicCredentials, Depends(HTTP_BASIC_AUTH)],
) -> str:
    """Authenticate against LDAP.

    Raises:
        HTTPException if credentials have no LDAP write access.

    Args:
        credentials: username and password

    Returns:
        username
    """
    if not credentials.password:
        # an LDAP bind without a password is an "unauthenticated bind", which servers
        # may answer with success without checking anything (RFC 4513, section 5.1.2)
        logger.error("LDAP bind error: empty password")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="LDAP bind failed.",
            headers=({"WWW-Authenticate": "Basic"}),
        )
    settings = BackendSettings.get()
    url = urlsplit(settings.backend_ldap_url.get_secret_value())
    host = str(url.hostname)
    port = int(url.port) if url.port else 636
    username = ldap.dn.escape_dn_chars(credentials.username.split("@")[0])
    connection = ldap.initialize(f"ldaps://{host}:{port}")
    try:
        connection.simple_bind_s(f"{username}@rki.local", credentials.password)
    except ldap.INVALID_CREDENTIALS as e:
        logger.error(f"LDAP bind error: {e}")
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="LDAP bind failed.",
            headers=({"WWW-Authenticate": "Basic"}),
        ) from e
    except ldap.LDAPError as e:
        logger.error(f"LDAP server not available: {e}")
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="LDAP server not available.",
            headers=({"WWW-Authenticate": "Basic"}),
        ) from e
    else:
        return credentials.username
    finally:
        connection.unbind_s()
