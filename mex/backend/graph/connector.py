from collections import deque
from typing import TYPE_CHECKING, Any, ClassVar

from neo4j import (
    READ_ACCESS,
    WRITE_ACCESS,
    Driver,
    GraphDatabase,
    NotificationDisabledClassification,
    Transaction,
)
from neo4j.exceptions import (
    ConstraintError,
    DriverError,
    Neo4jError,
    ServiceUnavailable,
    SessionExpired,
)
from packaging.version import Version
from pydantic import ValidationError
from valkey.exceptions import ValkeyError

from mex.backend.exceptions import BackendError
from mex.backend.graph.constants import NO_REFERENCE_SENTINEL
from mex.backend.graph.exceptions import (
    DeletionFailedError,
    IncompatibleVersionError,
    IngestionError,
    MergingError,
    SupersededItemError,
)
from mex.backend.graph.models import (
    MEX_EDITOR_PRIMARY_SOURCE,
    MEX_PRIMARY_SOURCE,
    ExtractedPrimarySourceWithHardcodedIdentifiers,
    IngestData,
    Result,
)
from mex.backend.graph.query import Query, QueryBuilder
from mex.backend.graph.transform import (
    expand_references_in_search_result,
    get_error_details_from_neo4j_error,
    get_referenced_identifiers,
    redirect_references,
    transform_model_into_ingest_data,
    transform_reference_filters_to_raw_fields,
    transform_reference_filters_to_raw_filters,
    validate_ingested_data,
)
from mex.backend.identity.helpers import forget_cached_identity, reset_identity_cache
from mex.backend.merged.transform import merge_search_result_item
from mex.backend.models import ReferenceFilter
from mex.backend.rules.transform import (
    build_tombstone_rule_set,
    redirect_rule_set,
    transform_raw_rule_set_to_rule_set_response,
    transform_raw_rules_to_rule_set_response,
)
from mex.backend.settings import BackendSettings, assert_flush_is_allowed
from mex.backend.types import ReferenceFieldName
from mex.common.connector import BaseConnector
from mex.common.exceptions import MExError
from mex.common.fields import (
    ALL_MODEL_CLASSES_BY_NAME,
    INBOUND_REFERENCE_FIELDS_BY_CLASS_NAME,
    SEARCHABLE_CLASSES,
    SEARCHABLE_FIELDS,
)
from mex.common.identity import Identity
from mex.common.logging import logger
from mex.common.merged.main import merge_rule_set_responses
from mex.common.models import (
    EXTRACTED_MODEL_CLASSES_BY_NAME,
    MERGED_MODEL_CLASSES_BY_NAME,
    MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID,
    PREVIEW_MODEL_CLASSES_BY_NAME,
    RULE_MODEL_CLASSES_BY_NAME,
    RULE_MODEL_CLASSES_BY_TYPE_BY_NAME,
    RULE_SET_RESPONSE_CLASSES_BY_NAME,
    AnyExtractedModel,
    AnyMergedModel,
    AnyRuleModel,
    AnyRuleSetResponse,
    ExtractedModelTypeAdapter,
    VersionStatus,
)
from mex.common.transform import ensure_postfix
from mex.common.types import MergedPrimarySourceIdentifier, Validation

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Sequence

    from mex.backend.graph.models import RawReferenceFilter
    from mex.common.types import Identifier


# The locking that merging relies on is only verified against 2026.11.0, earlier
# versions differ in whether changing a relationship locks its end nodes on commit.
MIN_NEO4J_VERSION = Version("2026.11.0")


class GraphConnector(BaseConnector):
    """Connector to handle authentication and transactions with the graph database."""

    # Constraints and indexes are schema, not data: seeding them is expensive
    # (one round trip per entity type) but only needs to happen once per process,
    # not once per connector instance. `flush` resets this when it really does
    # drop the schema; `flush_data` (data-only reset) leaves it untouched.
    _schema_seeded: ClassVar[bool] = False

    def __init__(self) -> None:
        """Create a new graph database connection."""
        self.driver = self._init_driver()
        self._check_connectivity_and_authentication()
        if not GraphConnector._schema_seeded:
            self._seed_constraints()
            self._seed_indices()
            GraphConnector._schema_seeded = True
        self._seed_data()

    def _init_driver(self) -> Driver:
        """Initialize and return a database driver."""
        settings = BackendSettings.get()
        return GraphDatabase.driver(
            settings.graph_url,
            auth=(
                settings.graph_user.get_secret_value(),
                settings.graph_password.get_secret_value(),
            ),
            database=settings.graph_db,
            notifications_disabled_classifications=[
                # mute warnings about labels used in queries but missing in graph
                NotificationDisabledClassification.UNRECOGNIZED,
            ],
            telemetry_disabled=True,
            max_connection_pool_size=settings.graph_max_connection_pool_size,
            max_transaction_retry_time=settings.graph_session_timeout,
        )

    def _check_connectivity_and_authentication(self) -> Result:
        """Check the connectivity and authentication to the graph.

        Raises:
            IncompatibleVersionError: If the connected neo4j is older than
                `MIN_NEO4J_VERSION`.
        """
        query_builder = QueryBuilder.get()
        result = self.commit(query_builder.get_database_status())
        version = Version(result["version"])
        if version < MIN_NEO4J_VERSION:
            msg = (
                f"Incompatible neo4j version: requires {MIN_NEO4J_VERSION} or newer, "
                f"but connected to {version}."
            )
            raise IncompatibleVersionError(msg)
        logger.info("connected to neo4j %s", result["version"])
        return result

    def _seed_constraints(self) -> None:
        """Ensure property constraints are created for all entity types."""
        query_builder = QueryBuilder.get()
        for label in EXTRACTED_MODEL_CLASSES_BY_NAME | MERGED_MODEL_CLASSES_BY_NAME:
            self.commit(
                query_builder.create_identifier_constraint(node_label=label),
                access_mode=WRITE_ACCESS,
            )
        logger.info("seeded identifier constraints")
        for label in EXTRACTED_MODEL_CLASSES_BY_NAME:
            self.commit(
                query_builder.create_provenance_constraint(node_label=label),
                access_mode=WRITE_ACCESS,
            )
        logger.info("seeded provenance constraints")

    def _seed_indices(self) -> Result:
        """Ensure there is a full text search index for all searchable fields."""
        query_builder = QueryBuilder.get()
        searchable_classes = [
            label
            for label in SEARCHABLE_CLASSES
            if label not in PREVIEW_MODEL_CLASSES_BY_NAME
        ]
        result = self.commit(
            query_builder.get_full_text_search_index(),
            access_mode=WRITE_ACCESS,
        )
        if (index := result.one_or_none()) and (
            set(index["node_labels"]) != set(searchable_classes)
            or set(index["search_fields"]) != set(SEARCHABLE_FIELDS)
        ):
            # only drop the index if the classes or fields have changed
            self.commit(
                query_builder.drop_full_text_search_index(),
                access_mode=WRITE_ACCESS,
            )
            logger.info("searchable fields changed: dropped indices")
        result = self.commit(
            query_builder.create_full_text_search_index(
                node_labels=searchable_classes,
                search_fields=SEARCHABLE_FIELDS,
            ),
            access_mode=WRITE_ACCESS,
            index_config={
                "fulltext.eventually_consistent": True,
                "fulltext.analyzer": "german",
            },
        )
        logger.info("created full text search index")
        return result

    def _seed_data(self) -> None:
        """Ensure the primary source `mex` is seeded and linked to itself."""
        deque(self.ingest_items([MEX_PRIMARY_SOURCE, MEX_EDITOR_PRIMARY_SOURCE]))
        logger.info("seeded primary sources 'mex' and 'mex-editor'")

    def close(self) -> None:
        """Close the connector's underlying requests session."""
        self.driver.close()

    def commit(
        self,
        query: Query,
        /,
        access_mode: str = READ_ACCESS,
        timeout: float | None = None,
        **parameters: Any,  # noqa: ANN401
    ) -> Result:
        """Send and commit a single graph transaction with retry configuration.

        Args:
            query: The query string or Query object to execute
            access_mode: Whether to run the query with read or write access
            timeout: Seconds after which the server aborts the transaction,
                or None to let it run until the session timeout. Queries served
                on a request path should always set this, so a pathological
                query cannot hold a pooled connection for `graph_session_timeout`
            **parameters: Query parameters to substitute in the Cypher query

        Returns:
            Result object containing query execution results and metadata
        """
        with self.driver.session(default_access_mode=access_mode) as session:
            return Result(session.run(query.render(), parameters, timeout=timeout))

    def _run(
        self,
        query: Query,
        /,
        tx: Transaction | None = None,
        access_mode: str = READ_ACCESS,
        **parameters: Any,  # noqa: ANN401
    ) -> Result:
        """Run a query in the given transaction, or in a fresh session when none given.

        Reads that are part of a bigger write operation need to see that operation's
        uncommitted state, so they have to run in its transaction instead of opening
        a session of their own.

        Args:
            query: Query instance to render and run
            tx: Optional open transaction to run the query in
            access_mode: Access mode to use when no transaction is given
            parameters: Keyword parameters for the query

        Returns:
            Graph result instance
        """
        if tx is None:
            return self.commit(query, access_mode=access_mode, **parameters)
        return Result(tx.run(query.render(), parameters))

    @staticmethod
    def pick_anchor_filter(
        raw_reference_filters: list[RawReferenceFilter],
    ) -> RawReferenceFilter | None:
        """Pick the reference filter that can drive the match from an index seek.

        Matching every extracted and rule node and then checking each one's references
        is O(graph). Starting from one referenced merged item instead is an index seek
        plus two expands, and any one of the ANDed filters will do, because an item that
        satisfies all of them satisfies this one too. A filter looking for the absence
        of a reference has nothing to seek, so it cannot serve as the anchor.

        A `hadPrimarySource` filter is picked last: primary sources tend to be
        referenced by many items, and when the filter names the mex-editor primary
        source, its anchor also has to take in every item with a rule.

        Args:
            raw_reference_filters: The reference filters the query was asked for

        Returns:
            The filter to anchor on, or None to fall back to scanning
        """
        anchorable = [
            reference_filter
            for reference_filter in raw_reference_filters
            if NO_REFERENCE_SENTINEL not in reference_filter["identifiers"]
        ]
        anchorable.sort(key=lambda f: f["field"] == "hadPrimarySource")
        return anchorable[0] if anchorable else None

    @staticmethod
    def must_check_reference_filters(
        raw_reference_filters: list[RawReferenceFilter],
        anchor_filter: RawReferenceFilter | None,
        query_string: str | None,
    ) -> bool:
        """Whether the query has to check the reference filters item by item.

        The anchored match only reaches items that satisfy the anchor filter, so when
        it is the only reference filter, checking it again is redundant. A full text
        search takes precedence over the anchor, so it always needs the check.

        Args:
            raw_reference_filters: The reference filters the query was asked for
            anchor_filter: The filter picked to anchor the match on, if any
            query_string: Optional full text search query term

        Returns:
            Whether to render the per-item reference filter check
        """
        if not raw_reference_filters:
            return False
        return bool(
            query_string or anchor_filter is None or len(raw_reference_filters) > 1
        )

    def _fetch_extracted_or_rule_items(  # noqa: PLR0913, PLR0917
        self,
        query_string: str | None,
        identifier: str | None,
        entity_type: Sequence[str],
        reference_filters: Sequence[ReferenceFilter] | None,
        skip: int,
        limit: int,
    ) -> Result:
        """Query the graph for extracted or rule items.

        Args:
            query_string: Optional full text search query term
            identifier: Optional identifier filter
            entity_type: List of allowed entity types
            reference_filters: Optional reference field filters
            skip: How many items to skip for pagination
            limit: How many items to return at most

        Returns:
            Graph result instance
        """
        raw_reference_filters = transform_reference_filters_to_raw_filters(
            reference_filters
        )
        raw_reference_fields = transform_reference_filters_to_raw_fields(
            reference_filters
        )
        anchor_filter = self.pick_anchor_filter(raw_reference_filters)
        query_builder = QueryBuilder.get()
        query = query_builder.fetch_extracted_or_rule_items(
            filter_by_query_string=bool(query_string),
            filter_by_identifier=bool(identifier),
            filter_by_references=self.must_check_reference_filters(
                raw_reference_filters, anchor_filter, query_string
            ),
            reference_fields=raw_reference_fields,
            anchor_field=anchor_filter["field"] if anchor_filter else None,
            # `entity_type` constrains the extracted or rule nodes, not the merged ones
            merged_labels=None,
        )
        result = self.commit(
            query,
            query_string=query_string,
            identifier=identifier,
            labels=entity_type,
            reference_filters=raw_reference_filters,
            reference_fields=raw_reference_fields,
            anchor_identifiers=anchor_filter["identifiers"] if anchor_filter else [],
            skip=skip,
            limit=limit,
        )
        for query_result in result.all():
            for item in query_result["items"]:
                item.update(expand_references_in_search_result(item.pop("_refs")))
        return result

    def fetch_extracted_items(  # noqa: PLR0913, PLR0917
        self,
        query_string: str | None,
        identifier: str | None,
        entity_type: Sequence[str] | None,
        reference_filters: Sequence[ReferenceFilter] | None,
        skip: int,
        limit: int,
    ) -> Result:
        """Query the graph for extracted items.

        Args:
            query_string: Optional full text search query term
            identifier: Optional identifier filter
            entity_type: Optional entity type filter
            reference_filters: Optional reference field filters
            skip: How many items to skip for pagination
            limit: How many items to return at most

        Returns:
            Graph result instance
        """
        return self._fetch_extracted_or_rule_items(
            query_string=query_string,
            identifier=identifier,
            entity_type=entity_type or list(EXTRACTED_MODEL_CLASSES_BY_NAME),
            reference_filters=reference_filters,
            skip=skip,
            limit=limit,
        )

    def fetch_rule_items(  # noqa: PLR0913, PLR0917
        self,
        query_string: str | None,
        identifier: str | None,
        entity_type: Sequence[str] | None,
        reference_filters: Sequence[ReferenceFilter] | None,
        skip: int,
        limit: int,
    ) -> Result:
        """Query the graph for rule items.

        Args:
            query_string: Optional full text search query term
            identifier: Optional identifier filter
            entity_type: Optional entity type filter
            reference_filters: Optional reference field filters
            skip: How many items to skip for pagination
            limit: How many items to return at most

        Returns:
            Graph result instance
        """
        return self._fetch_extracted_or_rule_items(
            query_string=query_string,
            identifier=identifier,
            entity_type=entity_type or list(RULE_MODEL_CLASSES_BY_NAME),
            reference_filters=reference_filters,
            skip=skip,
            limit=limit,
        )

    def fetch_rule_set_response(
        self,
        stable_target_id: str,
        tx: Transaction | None = None,
    ) -> Result:
        """Query the graph for the rule set belonging to one merged item.

        Args:
            stable_target_id: Identifier of the merged item whose rule set to fetch
            tx: Optional open transaction to run the query in

        Returns:
            Graph result instance with a single rule-set-response shaped record
            (one column per rule_set_field plus stableTargetId), or no records
            when the merged item has no rule nodes
        """
        query_builder = QueryBuilder.get()
        query = query_builder.get_rule_set_response()
        result = self._run(query, tx=tx, identifier=stable_target_id)
        if record := result.one_or_none():
            for field in RULE_MODEL_CLASSES_BY_TYPE_BY_NAME:
                if (component := record.get(field)) is not None:
                    component.update(
                        expand_references_in_search_result(component.pop("_refs"))
                    )
                    # stableTargetId is present both as a node property and as the
                    # expanded stableTargetId relationship, but is not a field on
                    # rule models yet, so drop it before the component is validated
                    component.pop("stableTargetId", None)
        return result

    def fetch_merged_items(  # noqa: PLR0913, PLR0917
        self,
        query_string: str | None,
        identifier: str | None,
        entity_type: Sequence[str] | None,
        reference_filters: Sequence[ReferenceFilter] | None,
        skip: int,
        limit: int,
        tx: Transaction | None = None,
    ) -> Result:
        """Query the graph for merged items.

        Args:
            query_string: Optional full text search query term
            identifier: Optional merged item identifier filter
            entity_type: Optional merged entity type filter
            reference_filters: Optional reference field filters
            skip: How many items to skip for pagination
            limit: How many items to return at most
            tx: Optional open transaction to run the query in

        Returns:
            Graph result instance
        """
        raw_reference_filters = transform_reference_filters_to_raw_filters(
            reference_filters
        )
        raw_reference_fields = transform_reference_filters_to_raw_fields(
            reference_filters
        )
        anchor_filter = self.pick_anchor_filter(raw_reference_filters)
        query_builder = QueryBuilder.get()
        query = query_builder.fetch_merged_items(
            filter_by_query_string=bool(query_string),
            filter_by_identifier=bool(identifier),
            filter_by_references=self.must_check_reference_filters(
                raw_reference_filters, anchor_filter, query_string
            ),
            reference_fields=raw_reference_fields,
            anchor_field=anchor_filter["field"] if anchor_filter else None,
            merged_labels=list(entity_type) if entity_type else None,
        )
        result = self._run(
            query,
            tx=tx,
            query_string=query_string,
            identifier=identifier,
            labels=entity_type or list(MERGED_MODEL_CLASSES_BY_NAME),
            reference_filters=raw_reference_filters,
            reference_fields=raw_reference_fields,
            anchor_identifiers=anchor_filter["identifiers"] if anchor_filter else [],
            skip=skip,
            limit=limit,
        )
        for query_result in result.all():
            for item in query_result["items"]:
                for component in item["_components"]:
                    component.update(
                        expand_references_in_search_result(component.pop("_refs"))
                    )
        return result

    def fetch_identities(
        self,
        had_primary_source: Identifier | None = None,
        identifier_in_primary_source: str | None = None,
        stable_target_id: Identifier | None = None,
        limit: int = 1000,
    ) -> Result:
        """Search the graph for nodes matching the given ID combination.

        Identity queries can be filtered by `stable_target_id`,
        `had_primary_source` or `identifier_in_primary_source`.

        Args:
            had_primary_source: The stableTargetId of a connected PrimarySource
            identifier_in_primary_source: The id the item had in its primary source
            stable_target_id: The stableTargetId of an item
            limit: How many results to return, defaults to 1000

        Returns:
            A graph result set containing identities
        """
        query_builder = QueryBuilder.get()
        query = query_builder.fetch_identities(
            filter_by_had_primary_source=bool(had_primary_source),
            filter_by_identifier_in_primary_source=bool(identifier_in_primary_source),
            filter_by_stable_target_id=bool(stable_target_id),
        )
        return self.commit(
            query,
            had_primary_source=had_primary_source,
            identifier_in_primary_source=identifier_in_primary_source,
            stable_target_id=stable_target_id,
            limit=limit,
        )

    def exists_item(
        self,
        identifier: Identifier,
        entity_types: Sequence[str],
    ) -> bool:
        """Validate whether an item with the given identifier and entity type exists.

        Args:
            identifier: Identifier of the to-be-checked item
            entity_types: Allowed entity types of the to-be-checked item

        Returns:
            Boolean representing the existence of the requested item
        """
        if not all(e in ALL_MODEL_CLASSES_BY_NAME for e in entity_types):
            return False
        query_builder = QueryBuilder.get()
        query = query_builder.exists_item(
            node_labels=entity_types,
        )
        result = self.commit(
            query,
            identifier=identifier,
        )
        return bool(result["exists"])

    @staticmethod
    def _split_into_components(
        model: AnyExtractedModel
        | AnyRuleSetResponse
        | ExtractedPrimarySourceWithHardcodedIdentifiers,
    ) -> list[
        AnyExtractedModel
        | ExtractedPrimarySourceWithHardcodedIdentifiers
        | AnyRuleModel
    ]:
        """Split a model into the extracted or rule items that are ingested."""
        if isinstance(model, AnyRuleSetResponse):
            return [
                model.additive,
                model.subtractive,
                model.preventive,
                model.workflow,
            ]
        return [model]

    def _check_not_superseded_tx(
        self,
        tx: Transaction,
        model: AnyExtractedModel
        | AnyRuleSetResponse
        | ExtractedPrimarySourceWithHardcodedIdentifiers,
    ) -> None:
        """Raise an error when ingesting the model would bypass the merging operation.

        Only the merging operation may set `supersededBy`, edit a merged item that was
        merged away or point references at one, so every other ingestion is checked.

        An extracted item whose own stable target id was merged away got it from a
        stale identity cache entry, because merging moved all of the goner's extracted
        items to the keeper in the graph. Its cache entry is deleted before raising,
        so that assigning its identity again resolves to the keeper instead of
        failing for good.

        Args:
            tx: Open transaction to run the query in
            model: Extracted model or rule set response about to be ingested

        Raises:
            SupersededItemError: When the model sets `supersededBy`, belongs to a
                superseded merged item or references one. Retryable, when the
                only problem was a stale identity that has been reset
        """
        if (
            isinstance(model, AnyRuleSetResponse)
            and model.additive.supersededBy is not None
        ):
            msg = "supersededBy can only be set by merging items"
            raise SupersededItemError(msg)
        target_id = str(model.stableTargetId)
        identifiers = [
            target_id,
            *(
                identifier
                for item in self._split_into_components(model)
                for identifier in get_referenced_identifiers(item)
            ),
        ]
        query_builder = QueryBuilder.get()
        result = self._run(
            query_builder.fetch_superseded_items(),
            tx=tx,
            identifiers=identifiers,
        )
        superseded = {
            str(item["identifier"]): str(item["supersededBy"])
            for item in result.one()["superseded"]
        }
        if not superseded:
            return
        errors = []
        has_stale_identity = False
        if keeper := superseded.pop(target_id, None):
            if isinstance(model, AnyRuleSetResponse):
                errors.append(
                    f"{model.entityType}(stableTargetId='{target_id}', ...) cannot be "
                    f"edited, because it was merged into {keeper}, "
                    "edit that item instead"
                )
            else:
                forget_cached_identity(
                    model.hadPrimarySource, model.identifierInPrimarySource
                )
                has_stale_identity = True
                errors.append(
                    f"{model.entityType}(stableTargetId='{target_id}', ...) has a "
                    f"stale identity, because it was merged into {keeper}, the "
                    "identity was reset, so assigning it again resolves to that item"
                )
        errors.extend(
            f"{identifier} cannot be referenced, because it was merged into "
            f"{keeper}, reference that item instead"
            for identifier, keeper in sorted(superseded.items())
        )
        # sending the model again resolves its reset identity to the keeper, but
        # references to superseded items would still be rejected
        raise SupersededItemError(
            ". ".join(errors), retryable=has_stale_identity and not superseded
        )

    def _run_ingest_in_transaction(
        self,
        tx: Transaction,
        model: AnyExtractedModel
        | AnyRuleSetResponse
        | ExtractedPrimarySourceWithHardcodedIdentifiers,
        stable_target_id: str | None = None,
    ) -> None:
        """Ingest a single item in a database transaction.

        This does not guard superseded merged items, see `_check_not_superseded_tx`,
        because the merging operation is the one writer allowed to touch them.

        Args:
            tx: Open transaction to run the queries in
            model: Extracted model or rule set response to ingest
            stable_target_id: Merged item to attach the ingested item to, defaults to
                the model's own stable target id. Merging needs this override, because
                an extracted item that was moved to another merged item still computes
                its own stable target id from the identity provider, which does not
                know about the move until the merge is committed.
        """
        query_builder = QueryBuilder.get()
        target_id = stable_target_id or str(model.stableTargetId)
        for item in self._split_into_components(model):
            query = query_builder.get_ingest_query_for_entity_type(item.entityType)
            data_in = transform_model_into_ingest_data(item, stable_target_id=target_id)
            tx_result = tx.run(query, data=data_in.model_dump())
            result = Result(tx_result)
            result.log_notifications()
            data_out = IngestData.model_validate(result.one())
            error_details = validate_ingested_data(data_in, data_out)
            if error_details:
                msg = (
                    f"Could not merge {model.entityType}"
                    f"(stableTargetId='{target_id}', ...)"
                )
                raise IngestionError(msg, errors=error_details, retryable=False)

    def ingest_items(
        self,
        models: Iterable[
            AnyExtractedModel
            | AnyRuleSetResponse
            | ExtractedPrimarySourceWithHardcodedIdentifiers
        ],
    ) -> Generator[None]:
        """Ingest a list of extracted models or rule set responses into the graph."""
        settings = BackendSettings.get()
        with self.driver.session(default_access_mode=WRITE_ACCESS) as session:
            for model in models:
                # neo4j manages write locks on touched nodes and edges:
                # parallel transactions writing to the same graph location are
                # serialized instead of overwriting each other.
                # see: https://neo4j.com/docs/operations-manual/current/database-internals/concurrent-data-access/
                with session.begin_transaction(
                    timeout=settings.graph_tx_timeout,
                    metadata={
                        "stableTargetId": model.stableTargetId,
                        "entityType": model.entityType,
                    },
                ) as tx:
                    try:
                        self._check_not_superseded_tx(tx, model)
                        self._run_ingest_in_transaction(tx, model)
                        # some locks are only taken on commit, so deadlocks with
                        # concurrent writers can surface here as well
                        tx.commit()
                    except Neo4jError as error:
                        if not tx.closed():
                            tx.rollback()
                        msg = (
                            f"{type(error).__name__} caused by {model.entityType}"
                            f"(stableTargetId='{model.stableTargetId}', ...)"
                        )
                        raise IngestionError(
                            msg,
                            errors=get_error_details_from_neo4j_error(model, error),
                            retryable=error.is_retryable(),
                        ) from None
                    except:
                        if not tx.closed():
                            tx.rollback()
                        raise
                yield

    def _lock_merged_items_tx(self, tx: Transaction, identifiers: list[str]) -> None:
        """Take exclusive write locks on the given merged items.

        Reads in neo4j's read-committed isolation take no locks, so reads that a
        write depends on have to run behind these locks to not act on a stale result.

        Args:
            tx: Open transaction to run the query in
            identifiers: Identifiers of the merged items to lock
        """
        query_builder = QueryBuilder.get()
        self._run(
            query_builder.lock_merged_items(), tx=tx, identifiers=identifiers
        ).log_notifications()

    def _lock_merge_participants_tx(
        self,
        tx: Transaction,
        goner: AnyMergedModel,
        keeper: AnyMergedModel,
    ) -> None:
        """Take exclusive write locks on the merged items taking part in a merge.

        The precondition check has to run behind these locks to not act on a stale
        result, see `_lock_merged_items_tx`.
        """
        self._lock_merged_items_tx(tx, [str(goner.identifier), str(keeper.identifier)])

    def _lock_items_referencing_tx(self, tx: Transaction, item: AnyMergedModel) -> None:
        """Take exclusive write locks on all merged items referencing the given item.

        Ingestion locks the merged item it writes, so once these locks are held, the
        referencing items cannot change until the merge commits. Without them, an
        ingestion that drops its reference to the goner takes no lock the merge holds,
        at least on some neo4j versions, so it could commit between reading and
        rewriting the item and have its changes overwritten. New references to the
        goner cannot appear in the meantime either, because ingestion also locks every
        item it references.

        Merging and ingestion lock in a different order, so they can still deadlock.
        Neo4j detects that and aborts one of them, which surfaces as a retryable
        `MergingError` or `IngestionError` instead of a silently lost update.

        Args:
            tx: Open transaction to run the queries in
            item: Merged item whose referencing items to lock
        """
        query_builder = QueryBuilder.get()
        result = self._run(
            query_builder.fetch_referencing_identifiers(),
            tx=tx,
            identifier=str(item.identifier),
        )
        if identifiers := result.one()["identifiers"]:
            self._lock_merged_items_tx(tx, identifiers)

    @staticmethod
    def _raise_on_unmet_conditions(kind: str, results: dict[str, Any]) -> None:
        """Raise an error when any of the given merge conditions is not met.

        Args:
            kind: Kind of the checked conditions, `precondition` or `postcondition`
            results: Mapping of condition names to `true` when met, `false` when
                violated and `null` when unverifiable
        """
        violated = sorted(
            condition for condition, is_met in results.items() if is_met is False
        )
        unverifiable = sorted(
            condition for condition, is_met in results.items() if is_met is None
        )
        if violated or unverifiable:
            parts = []
            if violated:
                parts.append(f"Violated: {', '.join(violated)}")
            if unverifiable:
                parts.append(f"Unverifiable: {', '.join(unverifiable)}")
            msg = f"Merging {kind} check failed. {'. '.join(parts)}"
            raise MergingError(msg)

    def _check_merge_preconditions_tx(
        self,
        tx: Transaction,
        goner: AnyMergedModel,
        keeper: AnyMergedModel,
    ) -> None:
        """Raise an error when the preconditions for performing a merge aren't met."""
        settings = BackendSettings.get()
        query_builder = QueryBuilder.get()
        check_merge_preconditions_query = query_builder.check_merge_preconditions()

        preconditions = Result(
            tx.run(
                check_merge_preconditions_query.render(),
                goner_identifier=str(goner.identifier),
                keeper_identifier=str(keeper.identifier),
                non_mergeable_types=[t.value for t in settings.non_mergeable_types],
                max_referencing_items=settings.merge_max_referencing_items,
            )
        )
        self._raise_on_unmet_conditions("precondition", preconditions.one())

    def _move_extracted_items_tx(
        self,
        tx: Transaction,
        goner: AnyMergedModel,
        keeper: AnyMergedModel,
    ) -> list[Identity]:
        """Move all extracted items of the goner over to the keeper.

        Args:
            tx: Open transaction to run the query in
            goner: Merged item that is merged away
            keeper: Merged item that survives the merge

        Returns:
            Identities of the moved items, pointing at the keeper
        """
        query_builder = QueryBuilder.get()
        query = query_builder.move_extracted_items()
        result = self._run(
            query,
            tx=tx,
            goner_identifier=str(goner.identifier),
            keeper_identifier=str(keeper.identifier),
        )
        return [
            Identity.model_validate(identity)
            for identity in result.one()["moved_identities"]
        ]

    def _fetch_rule_set_tx(
        self,
        tx: Transaction,
        item: AnyMergedModel,
    ) -> AnyRuleSetResponse:
        """Fetch the rule set of a merged item, or an empty one when it has none.

        Args:
            tx: Open transaction to run the query in
            item: Merged item whose rule set to fetch

        Returns:
            Rule set response of the given merged item
        """
        result = self.fetch_rule_set_response(str(item.identifier), tx=tx)
        if record := result.one_or_none():
            return transform_raw_rule_set_to_rule_set_response(record)
        response_class = RULE_SET_RESPONSE_CLASSES_BY_NAME[
            ensure_postfix(item.stemType, "RuleSetResponse")
        ]
        return response_class(stableTargetId=item.identifier)

    def _fetch_items_referencing_tx(
        self,
        tx: Transaction,
        item: AnyMergedModel,
        page_size: int = 100,
    ) -> list[dict[str, Any]]:
        """Fetch all merged items that have a component referencing the given item.

        Reference filters are conjunctive, so one query per candidate field is needed.
        Only fields that can point at the given entity type are queried.

        Args:
            tx: Open transaction to run the queries in
            item: Merged item whose referencing items to find
            page_size: How many items to fetch per request

        Returns:
            List of merged search result items, de-duplicated by identifier
        """
        fields = sorted(
            set(INBOUND_REFERENCE_FIELDS_BY_CLASS_NAME[item.entityType])
            - {"identifier", "stableTargetId"}
        )
        items_by_identifier: dict[str, dict[str, Any]] = {}
        for field in fields:
            skip = 0
            while True:
                record = self.fetch_merged_items(
                    query_string=None,
                    identifier=None,
                    entity_type=None,
                    reference_filters=[
                        ReferenceFilter(
                            field=ReferenceFieldName(field),
                            identifiers=[item.identifier],
                        )
                    ],
                    skip=skip,
                    limit=page_size,
                    tx=tx,
                ).one()
                for referencing_item in record["items"]:
                    items_by_identifier[str(referencing_item["identifier"])] = (
                        referencing_item
                    )
                skip += page_size
                if skip >= int(record["total"]):
                    break
        return list(items_by_identifier.values())

    def _fetch_valid_primary_sources_tx(
        self,
        tx: Transaction,
        item: AnyMergedModel,
    ) -> list[MergedPrimarySourceIdentifier]:
        """Collect the primary sources contributing to the given merged item.

        These decide which preventive rule values may survive a merge: a preventive
        value is only meaningful while the primary source it blocks still contributes
        an extracted item. The mex-editor primary source is always valid, because it
        stands for the values contributed by rules.

        Args:
            tx: Open transaction to run the query in
            item: Merged item whose primary sources to collect

        Returns:
            List of primary source identifiers
        """
        record = self.fetch_merged_items(
            query_string=None,
            identifier=str(item.identifier),
            entity_type=None,
            reference_filters=None,
            skip=0,
            limit=1,
            tx=tx,
        ).one()
        primary_sources = {
            str(identifier)
            for search_result_item in record["items"]
            for component in search_result_item["_components"]
            for identifier in component.get("hadPrimarySource", [])
        }
        return [
            MergedPrimarySourceIdentifier(identifier)
            for identifier in sorted(primary_sources)
            if identifier != str(MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID)
        ] + [MEX_EDITOR_PRIMARY_SOURCE_STABLE_TARGET_ID]

    def _relink_referencing_items_tx(
        self,
        tx: Transaction,
        referencing_items: list[dict[str, Any]],
        goner: AnyMergedModel,
        keeper: AnyMergedModel,
    ) -> None:
        """Point every item referencing the goner at the keeper instead.

        Rewritten items are simply ingested again: the ingest query replaces all of an
        item's reference relations, which also de-duplicates them and keeps their
        positions contiguous.

        The given items must have been read before the goner's extracted items were
        moved, so that their components still agree with the identity provider about
        which merged item they belong to.

        Args:
            tx: Open transaction to run the queries in
            referencing_items: Merged search result items referencing the goner,
                and the goner itself
            goner: Merged item that is merged away
            keeper: Merged item that survives the merge
        """
        goner_identifier = str(goner.identifier)
        keeper_identifier = str(keeper.identifier)
        for item in referencing_items:
            item_identifier = str(item["identifier"])
            # the goner's own items belong to the keeper once they have been moved,
            # which turns their references to the goner or the keeper into
            # self-references, that are dropped by redirecting them
            owner = (
                keeper_identifier
                if item_identifier == goner_identifier
                else item_identifier
            )
            rule_components = []
            for component in item["_components"]:
                if component["entityType"] in EXTRACTED_MODEL_CLASSES_BY_NAME:
                    extracted = ExtractedModelTypeAdapter.validate_python(component)
                    redirected = redirect_references(
                        extracted, goner_identifier, keeper_identifier, owner
                    )
                    if redirected != extracted:
                        self._run_ingest_in_transaction(
                            tx, redirected, stable_target_id=owner
                        )
                elif component["entityType"] in RULE_MODEL_CLASSES_BY_NAME:
                    rule_components.append(component)
            # the rule sets of the goner and the keeper are rewritten in full later on
            if rule_components and item_identifier not in (
                goner_identifier,
                keeper_identifier,
            ):
                rule_set = transform_raw_rules_to_rule_set_response(rule_components)
                redirected_rule_set = redirect_rule_set(
                    rule_set, goner_identifier, keeper_identifier, owner
                )
                if redirected_rule_set != rule_set:
                    self._run_ingest_in_transaction(tx, redirected_rule_set)

    def _check_merge_postconditions_tx(
        self,
        tx: Transaction,
        goner: AnyMergedModel,
    ) -> None:
        """Raise an error when the goner was not left behind as a clean tombstone.

        A tombstone must validate as a merged item, which leaves `supersededBy` as its
        only value, and nothing but its own rules may still point at it. Anything else
        means part of the goner was not moved to the keeper, so the merge is rolled
        back instead of hiding leftover data or dangling references behind it.

        Only the goner is checked here: the keeper's moved extracted items compute
        their stable target id from the identity provider, which does not know about
        the move until the merge is committed.

        Args:
            tx: Open transaction to run the queries in
            goner: Merged item that is merged away
        """
        query_builder = QueryBuilder.get()
        postconditions = self._run(
            query_builder.check_merge_postconditions(),
            tx=tx,
            goner_identifier=str(goner.identifier),
        )
        self._raise_on_unmet_conditions("postcondition", postconditions.one())
        result = self.fetch_merged_items(
            query_string=None,
            identifier=str(goner.identifier),
            entity_type=None,
            reference_filters=None,
            skip=0,
            limit=1,
            tx=tx,
        ).one()
        try:
            merge_search_result_item(result["items"][0], Validation.STRICT)
        except (MExError, ValidationError) as error:
            msg = (
                "Merging postcondition check failed. Invalid tombstone for "
                f"MergedItem(identifier='{goner.identifier}', ...): {error}"
            )
            raise MergingError(msg) from error

    def _merge_items_tx(
        self,
        tx: Transaction,
        goner: AnyMergedModel,
        keeper: AnyMergedModel,
    ) -> list[Identity]:
        """Run all required merging steps in a single transaction.

        Args:
            tx: Open transaction to run the queries in
            goner: Merged item that is merged away
            keeper: Merged item that survives the merge

        Returns:
            Identities of the extracted items that were moved to the keeper
        """
        self._lock_merge_participants_tx(tx, goner, keeper)
        self._check_merge_preconditions_tx(tx, goner, keeper)
        goner_identifier = str(goner.identifier)
        keeper_identifier = str(keeper.identifier)

        # read everything that the rewrites below invalidate, behind locks
        self._lock_items_referencing_tx(tx, goner)
        goner_rule_set = self._fetch_rule_set_tx(tx, goner)
        keeper_rule_set = self._fetch_rule_set_tx(tx, keeper)
        # the goner's own extracted items may reference the keeper, which would turn
        # into self-references once they are moved, so they are relinked as well
        goner_item = self.fetch_merged_items(
            query_string=None,
            identifier=goner_identifier,
            entity_type=None,
            reference_filters=None,
            skip=0,
            limit=1,
            tx=tx,
        ).one()["items"][0]
        referencing_items = [goner_item, *self._fetch_items_referencing_tx(tx, goner)]

        # move the goner's extracted items over, the keeper owns them from now on
        moved_identities = self._move_extracted_items_tx(tx, goner, keeper)

        # point everything that still references the goner at the keeper
        self._relink_referencing_items_tx(tx, referencing_items, goner, keeper)

        # migrate the goner's rule values into the keeper's rule set
        merged_rule_set = merge_rule_set_responses(
            redirect_rule_set(
                keeper_rule_set, goner_identifier, keeper_identifier, keeper_identifier
            ),
            redirect_rule_set(
                goner_rule_set, goner_identifier, keeper_identifier, keeper_identifier
            ),
            self._fetch_valid_primary_sources_tx(tx, keeper),
        )
        self._run_ingest_in_transaction(tx, merged_rule_set)

        # leave the goner behind as a tombstone pointing at the keeper
        self._run_ingest_in_transaction(tx, build_tombstone_rule_set(goner, keeper))
        self._check_merge_postconditions_tx(tx, goner)
        return moved_identities

    def merge_items(
        self,
        goner: AnyMergedModel,
        keeper: AnyMergedModel,
    ) -> None:
        """Merge a goner merged item into a keeper merged item."""
        settings = BackendSettings.get()
        with (
            self.driver.session(default_access_mode=WRITE_ACCESS) as session,
            session.begin_transaction(
                timeout=settings.graph_tx_timeout,
                metadata={
                    "goner_identifier": goner.identifier,
                    "keeper_identifier": keeper.identifier,
                },
            ) as tx,
        ):
            try:
                moved_identities = self._merge_items_tx(tx, goner, keeper)
                tx.commit()
            except Neo4jError as error:
                # e.g. timeouts or deadlocks with concurrent ingestion
                msg = (
                    f"{type(error).__name__} caused by merging "
                    f"{goner.identifier} into {keeper.identifier}: {error.message}"
                )
                raise MergingError(msg, retryable=error.is_retryable()) from None
            except:
                if not tx.closed():
                    tx.rollback()
                raise
        try:
            reset_identity_cache(moved_identities)
        except ValkeyError:
            # the merge is committed, so it must not be reported as failed:
            # stale entries are deleted by ingestion, see `_check_not_superseded_tx`
            logger.exception(
                "could not reset identity cache after merging %s into %s",
                goner.identifier,
                keeper.identifier,
            )

    def _delete_unless_superseded(
        self,
        query: Query,
        kind: str,
        identifier: str,
        /,
        **parameters: Any,  # noqa: ANN401
    ) -> Result:
        """Run a delete query, unless the item was merged into another item.

        The check runs in the same transaction as the deletion and behind the lock
        that merging takes on its goner, see `fetch_superseded_items`. Otherwise a
        merge committing between a separate check and the deletion would have its
        tombstone deleted.

        Args:
            query: Delete query to run
            kind: Kind of the deleted thing for error messages, e.g. `RuleSet`
            identifier: Identifier of the merged item whose data to delete
            parameters: Keyword parameters for the delete query

        Raises:
            SupersededItemError: When the item was merged into another item
            DeletionFailedError: When the item could not be deleted

        Returns:
            Graph result of the delete query
        """
        settings = BackendSettings.get()
        query_builder = QueryBuilder.get()
        with (
            self.driver.session(default_access_mode=WRITE_ACCESS) as session,
            session.begin_transaction(
                timeout=settings.graph_tx_timeout,
                metadata={"identifier": identifier},
            ) as tx,
        ):
            try:
                superseded = self._run(
                    query_builder.fetch_superseded_items(),
                    tx=tx,
                    identifiers=[identifier],
                ).one()["superseded"]
                if superseded:
                    keeper = superseded[0]["supersededBy"]
                    msg = (
                        f"{identifier} was merged into {keeper}, edit that item instead"
                    )
                    raise SupersededItemError(msg)
                result = self._run(query, tx=tx, **parameters)
                # deleting a node that still has relations fails on commit
                tx.commit()
            except ConstraintError as error:
                msg = f"Deletion of {kind}(stableTargetId='{identifier}', ...) failed."
                raise DeletionFailedError(
                    msg,
                    errors=get_error_details_from_neo4j_error(identifier, error),
                    retryable=error.is_retryable(),
                ) from None
            except:
                if not tx.closed():
                    tx.rollback()
                raise
        return result

    def delete_item(self, identifier: str) -> Result:
        """Delete a merged item including all extracted items and rule-sets.

        Raises:
            SupersededItemError: When the item was merged into another item
            DeletionFailedError: When the item is still referenced by other items
        """
        query_builder = QueryBuilder.get()
        return self._delete_unless_superseded(
            query_builder.delete_merged_item(),
            "MergedItem",
            str(identifier),
            identifier=str(identifier),
        )

    def delete_rule_set(self, stable_target_id: str) -> Result:
        """Delete a rule-set by stableTargetId.

        Deletes all additive, subtractive, preventive, and workflow rules connected to
        the given stableTargetId, along with their nested items and outbound
        connections.

        Raises:
            SupersededItemError: When the item was merged into another item, because
                its rule set is the tombstone pointing at the keeper
        """
        query_builder = QueryBuilder.get()
        return self._delete_unless_superseded(
            query_builder.delete_rule_set(),
            "RuleSet",
            str(stable_target_id),
            stable_target_id=str(stable_target_id),
        )

    def flush(self) -> None:
        """Flush the database by deleting all nodes, constraints and indexes.

        Completely wipes the Neo4j database including all data, constraints,
        and indexes. Callers are responsible for authorizing this, e.g. the
        `DELETE /_system/graph` endpoints require an admin key or debug mode.
        As a safety net, this refuses to run unless flushing or debug is enabled.
        """
        assert_flush_is_allowed()
        # the schema will be wiped along with the data, so the next connector
        # that gets constructed needs to seed constraints and indexes again
        GraphConnector._schema_seeded = False
        with self.driver.session(default_access_mode=WRITE_ACCESS) as session:
            session.run("MATCH (n) DETACH DELETE n;")
            constraints = session.run("SHOW ALL CONSTRAINTS;")
            for row in constraints.to_eager_result().records:
                session.run(f"DROP CONSTRAINT {row['name']};")
            indexes = session.run("SHOW ALL INDEXES;")
            for row in indexes.to_eager_result().records:
                session.run(f"DROP INDEX {row['name']};")

    def flush_data(self) -> None:
        """Flush the database by deleting all nodes, keeping the schema intact.

        This operation only executes when flushing or debug mode is enabled.
        Unlike `flush`, constraints and indexes are left in place, so callers
        that only need a clean dataset (e.g. tests) can avoid the cost of
        dropping and recreating the schema on every reset.
        """
        assert_flush_is_allowed()
        with self.driver.session(default_access_mode=WRITE_ACCESS) as session:
            session.run("MATCH (n) DETACH DELETE n;")


def get_graph_status() -> VersionStatus:
    """Get the status and version of the graph database.

    Returns:
        VersionStatus with status "ok" and the neo4j version, status "offline"
        when the graph cannot be reached, or status "error" when the graph is
        misconfigured or answers with an error
    """
    query_builder = QueryBuilder.get()
    try:
        connector = GraphConnector.get()
        version = connector.commit(query_builder.get_database_status())["version"]
    except ServiceUnavailable, SessionExpired:
        logger.exception("graph database is unreachable")
        return VersionStatus(status="offline", version="unknown")
    except DriverError, Neo4jError, MExError, BackendError:
        logger.exception("error checking the graph database status")
        return VersionStatus(status="error", version="unknown")
    return VersionStatus(status="ok", version=str(version))
