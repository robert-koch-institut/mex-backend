<# Acquire exclusive write locks on the given merged items.

Neo4j transactions run in read-committed isolation and reads acquire no locks.
Writing to a node takes an exclusive lock on it that is held until the end of the
transaction, so this no-op write makes any later read in the same transaction see
the committed state of a competing writer that took the same lock, instead of a
stale one. Ingestion takes this lock on the item it writes and on every item it
references, see `fetch_superseded_items`.
See: https://neo4j.com/docs/operations-manual/current/database-internals/concurrent-data-access/

Merging locks its goner and keeper first, so that two concurrent merges of the same
goner cannot both pass the `goner_not_superseded` precondition and both commit,
leaving the goner superseded by two different keepers.
It then locks every merged item referencing the goner, so that a concurrent ingestion
of one of them cannot commit between reading and rewriting it, and be overwritten.

Locks are taken in identifier order, so that two merges with swapped goner and
keeper cannot grab the same two nodes in opposite order and deadlock.
Missing merged items are skipped, to leave reporting them to the precondition check.

Globals:
    any_merged_label: pipe delimited sequence of all merged class labels

Args:
    identifiers: Identifiers of the merged items to lock
-#>
UNWIND $identifiers AS lock_identifier
WITH DISTINCT lock_identifier ORDER BY lock_identifier
OPTIONAL MATCH (lock_node:<<any_merged_label>> {identifier: lock_identifier})
FOREACH (_ IN CASE WHEN lock_node IS NULL THEN [] ELSE [1] END |
   SET lock_node._lock = true
   REMOVE lock_node._lock
);
