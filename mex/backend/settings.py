import warnings
from typing import Self

from pydantic import Field, SecretStr, model_validator

from mex.backend.models import APIKeyDatabase
from mex.backend.types import CacheConnectorType, MergedType
from mex.common.exceptions import MExError
from mex.common.settings import BaseSettings
from mex.common.types import IdentityProvider


class BackendSettings(BaseSettings):
    """Settings definition for the backend server."""

    backend_host: str = Field(
        "localhost",
        min_length=1,
        max_length=250,
        description="Host that the backend server will run on.",
        validation_alias="MEX_BACKEND_HOST",
    )
    backend_port: int = Field(
        8080,
        gt=0,
        lt=65536,
        description="Port that the backend server should listen on.",
        validation_alias="MEX_BACKEND_PORT",
    )
    backend_root_path: str = Field(
        "",
        description="Root path that the backend server should run under.",
        validation_alias="MEX_BACKEND_ROOT_PATH",
    )
    backend_cors_allowed_origins: list[str] = Field(
        [],
        description=(
            "Origins that browsers may call the backend from, e.g. "
            '`["https://editor.example.org"]`. Empty means same-origin only.'
        ),
        validation_alias="MEX_BACKEND_CORS_ALLOWED_ORIGINS",
    )
    backend_graceful_shutdown_timeout: int = Field(
        30,
        gt=0,
        description=(
            "Seconds to wait during shutdown before terminating in-flight requests."
        ),
        validation_alias="MEX_BACKEND_GRACEFUL_SHUTDOWN_TIMEOUT",
    )
    graph_url: str = Field(
        "neo4j://localhost:7687",
        description="URL for connecting to the graph database.",
        validation_alias="MEX_GRAPH_URL",
    )
    graph_db: str = Field(
        "neo4j",
        description="Name of the default graph database.",
        validation_alias="MEX_GRAPH_NAME",
    )
    graph_user: SecretStr = Field(
        SecretStr("neo4j"),
        description="Username for authenticating with the graph database.",
        validation_alias="MEX_GRAPH_USER",
    )
    graph_password: SecretStr = Field(
        SecretStr("password"),
        description="Password for authenticating with the graph database.",
        validation_alias="MEX_GRAPH_PASSWORD",
    )
    graph_max_connection_pool_size: int = Field(
        100,
        gt=0,
        description="Maximum number of connections the graph driver keeps pooled.",
        validation_alias="MEX_GRAPH_MAX_CONNECTION_POOL_SIZE",
    )
    graph_tx_timeout: int | float = Field(
        15.0,
        description=(
            "The graph transaction timeout in seconds. "
            "A 0 duration will make the transaction execute indefinitely. "
            "None will use the default timeout configured on the server."
        ),
        validation_alias="MEX_GRAPH_TX_TIMEOUT",
    )
    graph_session_timeout: int | float = Field(
        45.0,
        description=(
            "Maximum time transactions are allowed to retry via tx functions."
        ),
        validation_alias="MEX_GRAPH_SESSION_TIMEOUT",
    )
    non_mergeable_types: list[MergedType] = Field(
        [
            MergedType("MergedConsent"),
            MergedType("MergedPerson"),
            MergedType("MergedPrimarySource"),
        ],
        description="Block merging of merged items with these entity types.",
        validation_alias="MEX_BACKEND_NON_MERGEABLE_TYPES",
    )
    backend_api_key_database: APIKeyDatabase = Field(
        APIKeyDatabase(),
        description="Database of API keys.",
        validation_alias="MEX_BACKEND_API_KEY_DATABASE",
    )
    backend_enable_graph_flush: bool = Field(
        default=False,
        description=(
            "Enable `DELETE /_system/graph`, which irreversibly wipes the graph "
            "database. Even with this enabled, an API key with admin access is needed."
        ),
        validation_alias="MEX_BACKEND_ENABLE_GRAPH_FLUSH",
    )
    identity_provider: IdentityProvider = Field(
        IdentityProvider.GRAPH,
        description="Provider to assign identifiers to new model instances.",
        validation_alias="MEX_IDENTITY_PROVIDER",
    )
    cache_connector: CacheConnectorType = Field(
        CacheConnectorType.MEMORY,
        description="Connector to cache identities and other key-value data.",
        validation_alias="MEX_BACKEND_CACHE_CONNECTOR",
    )
    valkey_url: SecretStr = Field(
        SecretStr("valkey://localhost:6379"),
        description="Fully qualified URL of a valkey cache server.",
        validation_alias="MEX_BACKEND_VALKEY_URL",
    )
    backend_ldap_url: SecretStr = Field(
        SecretStr("ldap://user:pw@ldap:636"),
        description="LDAP server for person queries with authentication credentials. "
        "Must follow format `ldap://user:pw@host:port`, where "
        "`user` is the username, and "
        "`pw` is the password for authenticating against ldap, "
        "`host` is the url of the ldap server, and "
        "`port` is the port of the ldap server. "
        "Replaces the deprecated `MEX_LDAP_URL`, which is still read as a fallback.",
        validation_alias="MEX_BACKEND_LDAP_URL",
    )
    backend_ldap_search_base: str = Field(
        "dc=ldapmock,dc=local",
        description="Search base for the ldap connector. Replaces the deprecated "
        "`MEX_LDAP_SEARCH_BASE`, which is still read as a fallback.",
        validation_alias="MEX_BACKEND_LDAP_SEARCH_BASE",
    )

    @model_validator(mode="after")
    def fall_back_to_deprecated_ldap_settings(self) -> Self:
        """Fall back to the LDAP settings inherited from mex-common, with a warning.

        Rationale: The LDAP settings moved from mex-common's `MEX_LDAP_*` to
        mex-backend's own `MEX_BACKEND_LDAP_*`, so that mex-backend owns its LDAP
        configuration. Deployments configured with the old names keep working: when
        only an old name is set, its value is used. The warning is a `FutureWarning`,
        because it is meant for operators and Python shows it by default.
        """
        for new_name, old_name in (
            ("backend_ldap_url", "ldap_url"),
            ("backend_ldap_search_base", "ldap_search_base"),
        ):
            if old_name not in self.model_fields_set:
                continue
            new_env = self.get_env_name(new_name)
            old_env = self.get_env_name(old_name)
            if new_name in self.model_fields_set:
                msg = (
                    f"{old_env} is deprecated for mex-backend and ignored, "
                    f"because {new_env} is set"
                )
            else:
                msg = f"{old_env} is deprecated for mex-backend, use {new_env} instead"
                # bypass `validate_assignment`, which would re-run this validator
                object.__setattr__(self, new_name, getattr(self, old_name))
            warnings.warn(msg, FutureWarning, stacklevel=2)
        return self

    @model_validator(mode="after")
    def assert_cache_connector_is_shared_when_parallelized(self) -> Self:
        """Validate that a shared cache is configured if parallelization is > 1.

        Rationale: We cache identities to make sure that multiple calls for getting an
        identifier receive the same identifier, even if the item with this identifier
        is not yet ingested in our database. If we use multiple backend instances, they
        must use a shared cache for storing these identities. The only shared cache is
        valkey, hence we make sure that valkey is configured if parallelization > 1.
        """
        if (
            self.backend_api_parallelization > 1
            and self.cache_connector != CacheConnectorType.VALKEY
        ):
            msg = "If parallelization is > 1, cache connector must be set to valkey."
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def assert_graph_flush_is_not_parallelized(self) -> Self:
        """Validate that the graph flush endpoint is only enabled for a single worker.

        Rationale: Flushing the graph also resets in-process state, like the cached
        auxiliary items and the flag that the graph schema was already seeded. A flush
        request only reaches one worker, so with parallelization > 1 the other workers
        would keep stale state. We only flush the graph in testing setups, which run a
        single worker, so supporting parallelized flushes is not implemented.
        """
        if self.backend_enable_graph_flush and self.backend_api_parallelization > 1:
            msg = "Flushing the graph is not implemented for parallelization > 1."
            raise NotImplementedError(msg)
        return self

    @model_validator(mode="after")
    def assert_identity_provider_is_graph(self) -> Self:
        """Validate that the graph identity provider is configured.

        Rationale: The backend is the service that owns the graph database and is
        therefore the only component that can assign and resolve identities in it.
        Any other provider would either delegate back to the backend itself
        (`BACKEND`) or hand out identifiers that are lost on restart (`MEMORY`),
        so we make sure the backend always uses the graph identity provider.
        """
        if self.identity_provider != IdentityProvider.GRAPH:
            msg = "Identity provider must be set to graph."
            raise ValueError(msg)
        return self


def assert_flush_is_allowed() -> None:
    """Assert that flushing the graph database or the cache is allowed at all.

    This is a safety net for every flush, independent of the caller: endpoints decide
    who may flush, but no caller may flush unless the deployment allows it, either
    with `MEX_BACKEND_ENABLE_GRAPH_FLUSH` or `MEX_DEBUG`.

    Raises:
        MExError: When neither flushing nor debug mode is enabled
    """
    settings = BackendSettings.get()
    if not (settings.backend_enable_graph_flush or settings.debug):
        msg = (
            "flush was attempted without `MEX_BACKEND_ENABLE_GRAPH_FLUSH` "
            "or `MEX_DEBUG` enabled"
        )
        raise MExError(msg)
