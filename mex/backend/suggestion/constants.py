from typing import Final

from mex.common.fields import SEARCHABLE_FIELDS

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
#: seconds after which the server aborts the corpus prior. it aggregates the
#: whole entity type, so the interactive budget above is far too tight for a
#: large graph. it runs at most once per process at a time and is then cached,
#: so the longer wait only ever falls on the one request that refreshes it
CORPUS_PRIOR_QUERY_TIMEOUT: Final = 30.0
#: seconds to serve the stale or empty prior after a failed refresh, instead of
#: retrying on every request and spending the timeout each time
CORPUS_PRIOR_FAILURE_BACKOFF: Final = 60.0
#: cache key prefix for the corpus wide prior
CORPUS_PRIOR_CACHE_PREFIX: Final = "suggestion-corpus-prior-v2"
#: lucene's default `IndexSearcher.maxClauseCount`, which neo4j does not raise
LUCENE_MAX_CLAUSE_COUNT: Final = 1024
#: how many terms a full text query may hold. the index spans every searchable
#: field, so each term expands into one clause per field, and a draft with a
#: long description would otherwise fail with `TooManyClauses`
MAX_QUERY_TERMS: Final = LUCENE_MAX_CLAUSE_COUNT // len(SEARCHABLE_FIELDS)
