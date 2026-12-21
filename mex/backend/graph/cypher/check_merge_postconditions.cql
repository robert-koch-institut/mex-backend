<# Check postconditions after merging a goner merged item into a keeper merged item.

This query validates that the merging operation left the goner behind as a clean
tombstone, before the merge is committed.
Passed postconditions return `true`, failed postconditions `false` and unverifiable
postconditions return `null`.

After a merge, only the goner's own rules may point at it: its extracted items moved
to the keeper and every other reference to it was redirected to the keeper.
This includes the `stableTargetId` edges of leftover extracted items.

Globals:
    any_merged_label: pipe delimited sequence of all merged class labels
    any_extracted_label: pipe delimited sequence of all extracted class labels
    any_rule_label: pipe delimited sequence of all rule class labels

Args:
    goner_identifier: Identifier of the merged item that was merged away

Returns:
    no_dangling_references: Boolean indicating whether nothing but the goner's own
        rules points at the goner anymore
-#>
OPTIONAL MATCH (goner:<<any_merged_label>> {identifier: $goner_identifier})
RETURN
   CASE WHEN goner IS NOT NULL THEN
      NOT EXISTS {
         MATCH (source:<<any_extracted_label>>|<<any_rule_label>>)-[]->(goner)
         WHERE NOT (
            source:<<any_rule_label>> AND EXISTS { (source)-[:stableTargetId]->(goner) }
         )
      }
   END AS no_dangling_references;
