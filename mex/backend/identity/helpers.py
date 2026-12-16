from typing import TYPE_CHECKING

from mex.backend.cache import get_cache_connector

if TYPE_CHECKING:
    from mex.common.identity import Identity


def get_identity_cache_key(
    had_primary_source: str,
    identifier_in_primary_source: str,
) -> str:
    """Build the cache key an identity is stored under.

    Args:
        had_primary_source: Identifier of the primary source the item belongs to
        identifier_in_primary_source: The identifier within the primary source

    Returns:
        Cache key for the given provenance
    """
    # newline is a safe delimiter because it is explicitly forbidden in both fields
    return f"{had_primary_source}\n{identifier_in_primary_source}"


def forget_cached_identity(
    had_primary_source: str,
    identifier_in_primary_source: str,
) -> None:
    """Forget the cached identity of a single extracted item.

    Args:
        had_primary_source: Identifier of the primary source the item belongs to
        identifier_in_primary_source: The identifier within the primary source
    """
    cache = get_cache_connector()
    cache.delete_value(
        get_identity_cache_key(had_primary_source, identifier_in_primary_source)
    )


def reset_identity_cache(moved_identities: list[Identity]) -> None:
    """Forget the cached identities of extracted items that changed merged item.

    The identity provider caches which stable target id a given provenance resolves to.
    After a merge that mapping is stale for every extracted item that was moved to the
    keeper, so the entries are deleted and the next lookup falls back to the graph.

    Note that this only reaches other backend instances when a shared valkey cache is
    configured, which settings require whenever more than one instance runs.

    A stale entry can still survive: when this reset fails after the merge committed,
    or when a lookup reads the graph before the merge commits but writes the cache only
    after this reset. Such an entry does not stick, because ingestion rejects items
    whose stable target id was merged away and forgets their cached identity on the
    way, see `GraphConnector._check_not_superseded_tx`. Assigning the identity again
    resolves to the keeper.

    Args:
        moved_identities: Identities of the extracted items that were moved
    """
    for identity in moved_identities:
        forget_cached_identity(
            identity.hadPrimarySource,
            identity.identifierInPrimarySource,
        )
