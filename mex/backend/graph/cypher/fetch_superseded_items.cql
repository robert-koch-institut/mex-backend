<# Lock the given merged items and return those that were merged into another item.

Ingestion must neither edit a merged item that was merged away, nor point any new
reference at one. Neo4j transactions run in read-committed isolation and reads
acquire no locks, so a merge committing between this check and the ingestion would
slip through. Writing to a node takes an exclusive lock on it that is held until the
end of the transaction, the merging operation takes the same lock on its goner, so
this no-op write serializes the check against any concurrent merge.
See: https://neo4j.com/docs/operations-manual/current/database-internals/concurrent-data-access/

Locks are taken in identifier order to keep deadlocks with concurrent merges rare.
Missing merged items are skipped, because they cannot be superseded.

Globals:
    any_merged_label: pipe delimited sequence of all merged class labels
    any_rule_label: pipe delimited sequence of all rule class labels

Args:
    identifiers: Identifiers of the merged items to lock and check

Returns:
    superseded: List of the superseded merged items, each with its `identifier` and
        the `supersededBy` identifier of the merged item it was merged into
-#>
UNWIND $identifiers AS lock_identifier
WITH DISTINCT lock_identifier ORDER BY lock_identifier
OPTIONAL MATCH (merged:<<any_merged_label>> {identifier: lock_identifier})
FOREACH (_ IN CASE WHEN merged IS NULL THEN [] ELSE [1] END |
   SET merged._lock = true
   REMOVE merged._lock
)
WITH merged WHERE merged IS NOT NULL
MATCH (merged)<-[:stableTargetId]-(:<<any_rule_label>>)-[:supersededBy]->(keeper:<<any_merged_label>>)
RETURN collect({identifier: merged.identifier, supersededBy: keeper.identifier}) AS superseded;
