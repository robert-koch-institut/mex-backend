from typing import Annotated, Final

from fastapi import APIRouter, Depends, HTTPException, Response
from starlette import status

from mex.backend.security import X_API_KEY, has_write_access
from mex.backend.settings import BackendSettings
from mex.backend.system.main import flush_graph_database as flush_graph_as_admin
from mex.backend.types import APIKey
from mex.common.logging import logger
from mex.common.models import Status

router = APIRouter()

# RFC 9745 headers announcing that flushing with a write key is deprecated
WRITE_KEY_FLUSH_DEPRECATION_HEADERS: Final = {
    "Deprecation": "@1795996800",  # 2026-11-30T00:00:00Z
    "Link": (
        "<https://github.com/robert-koch-institut/mex-backend/blob/main/CHANGELOG.md>"
        '; rel="deprecation"; type="text/html"'
    ),
}


@router.delete(
    "/_system/graph",
    dependencies=[Depends(has_write_access)],
    tags=["system"],
)
def flush_graph_database(
    api_key: Annotated[str, Depends(X_API_KEY)],
    response: Response,
) -> Status:
    """Flush the database.

    Accepts an API key with admin access, when flushing is enabled explicitly with
    `MEX_BACKEND_ENABLE_GRAPH_FLUSH`, just like in the main backend. Flushing with a
    write key in debug mode is still supported, but deprecated: those responses carry
    a `Deprecation` header.
    """
    settings = BackendSettings.get()
    is_admin = APIKey(api_key) in settings.backend_api_key_database.admin
    if not (is_admin and settings.backend_enable_graph_flush):
        if settings.debug is not True:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=(
                    "flushing the graph database is disabled"
                    if is_admin
                    else "refusing to flush the database"
                ),
            )
        logger.warning(
            "DEPRECATED: flushing the graph with a write key in debug mode will be "
            "removed, use an API key with admin access instead"
        )
        response.headers.update(WRITE_KEY_FLUSH_DEPRECATION_HEADERS)
    return flush_graph_as_admin()
