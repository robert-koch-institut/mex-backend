from importlib.metadata import version

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import PlainTextResponse
from starlette import status

from mex.backend.auxiliary.helpers import cached_organization, cached_primary_source
from mex.backend.cache import get_cache_connector
from mex.backend.graph.connector import GraphConnector, get_graph_status
from mex.backend.security import has_admin_access
from mex.backend.settings import BackendSettings
from mex.common.connector import CONNECTOR_STORE
from mex.common.models import Status, VersionStatus

router = APIRouter()


@router.get(
    "/_system/check",
    tags=["system"],
)
def check_system_status() -> VersionStatus:
    """Check that the backend server is healthy and responsive."""
    return VersionStatus(status="ok", version=version("mex-backend"))


@router.get(
    "/_system/neo4j",
    tags=["system"],
)
def check_neo4j_status() -> VersionStatus:
    """Check the status and version of the neo4j graph database."""
    return get_graph_status()


@router.get(
    "/_system/valkey",
    tags=["system"],
)
def check_valkey_status() -> VersionStatus:
    """Check the status and version of the configured cache connector."""
    return get_cache_connector().get_status()


@router.get(
    "/_system/metrics",
    response_class=PlainTextResponse,
    tags=["system"],
)
def get_prometheus_metrics() -> str:
    """Get connector metrics for prometheus.

    Monotonically increasing metrics are named with a `_total` suffix, as per
    prometheus convention, and are announced as counters. All others are gauges.
    """
    return "\n\n".join(
        f"# TYPE {key} {metric_type}\n{key} {value}"
        for key, value, metric_type in (
            (key, value, "counter" if key.endswith("_total") else "gauge")
            for key, value in CONNECTOR_STORE.metrics().items()
        )
    )


def graph_flush_is_enabled() -> None:
    """Verify that flushing the graph database is enabled in the settings.

    Raises:
        HTTPException if `backend_enable_graph_flush` is not set.
    """
    if BackendSettings.get().backend_enable_graph_flush is not True:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="flushing the graph database is disabled",
        )


@router.delete(
    "/_system/graph",
    dependencies=[Depends(has_admin_access), Depends(graph_flush_is_enabled)],
    tags=["system"],
)
def flush_graph_database() -> Status:
    """Flush all data, constraints and indexes from the graph database.

    This is irreversible and therefore requires an API key with admin access, and
    must be enabled explicitly with `MEX_BACKEND_ENABLE_GRAPH_FLUSH`.
    Caches derived from the graph are flushed as well, so they cannot serve
    identities or skip ingesting items that no longer exist in the graph.
    """
    connector = GraphConnector.get()
    connector.flush()
    connector.close()
    CONNECTOR_STORE.pop(GraphConnector)
    get_cache_connector().flush()
    cached_primary_source.cache_clear()
    cached_organization.cache_clear()
    return Status(status="ok")
