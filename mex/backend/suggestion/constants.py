from typing import Final

#: how many raw lucene hits to pull before resolving them to merged items
NEIGHBOURHOOD_HIT_LIMIT: Final = 200
#: how many top scoring merged items are allowed to vote
NEIGHBOURHOOD_SIZE: Final = 25
#: how many values per field the aggregation keeps. among vocabularies only
#: `country` (281 members) exceeds this, but reference fields such as `contact`
#: or `contributor` are open ended, so their corpus prior is truncated to the
#: most common identifiers. that is fine: a rarer but relevant identifier is
#: still carried by the conditioned signals, which aggregate a much smaller set
AGGREGATION_TOP_K: Final = 25
#: default and maximum number of candidates returned per field
DEFAULT_CANDIDATE_LIMIT: Final = 3
MAX_CANDIDATE_LIMIT: Final = 10
#: seconds after which the server aborts a suggestion query, so a pathological
#: cohort cannot hold a pooled connection for the whole session timeout
SUGGESTION_QUERY_TIMEOUT: Final = 2.0
#: cache key prefix for the corpus wide prior
CORPUS_PRIOR_CACHE_PREFIX: Final = "suggestion-corpus-prior-v2"
