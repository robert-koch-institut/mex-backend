<# Fetch the identifiers of all merged items that reference the given merged item.

A merged item references another one, when any of its extracted or rule components
has an edge to it, other than the `stableTargetId` edges of its own components.
This is a cheap lookup of identifiers only, so the referencing items can be locked
before they are read in full, see `lock_merged_items`.

Globals:
    any_merged_label: pipe delimited sequence of all merged class labels
    any_extracted_or_rule_label: pipe delimited sequence of all extracted and rule labels

Args:
    identifier: Identifier of the referenced merged item

Returns:
    identifiers: Sorted identifiers of the referencing merged items
-#>
MATCH (referenced:<<any_merged_label>> {identifier: $identifier})
OPTIONAL MATCH (component:<<any_extracted_or_rule_label>>)-[edge]->(referenced)
WHERE type(edge) <> "stableTargetId"
OPTIONAL MATCH (component)-[:stableTargetId]->(referencing:<<any_merged_label>>)
WITH DISTINCT referencing.identifier AS identifier ORDER BY identifier
RETURN collect(identifier) AS identifiers;
