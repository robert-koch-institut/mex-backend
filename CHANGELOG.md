# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- settings `MEX_BACKEND_LDAP_URL` and `MEX_BACKEND_LDAP_SEARCH_BASE` configure the
  LDAP connection of mex-backend's own `LDAPConnector` and of the LDAP login

### Changes

- pin mex-model at 5.2
- copy `LDAPConnector` from `mex-common` (`mex.common.ldap.connector`) into this repo
  (`mex.backend.ldap.connector`), along with the `ldap3` dependency, so the later
  `ldap3` -> `python-ldap` swap only ever touches `mex-backend`. All routes using the
  connector (`GET /ldap`, `POST /ldap/_search`, `/merged-person-from-login`) now
  import it from its new location. `mex-common`'s original is deprecated, not
  removed, until `mex-extractors` migrates off it.
- copy the LDAP models (`mex.backend.ldap.models`) and the LDAP -> Extracted
  transforms the routes use (`mex.backend.ldap.transform`) from `mex-common` into this
  repo. Nothing in `mex-backend` imports `mex.common.ldap` any more.
- `mex.backend.ldap.connector.LDAPConnector` returns an empty page with the correct
  `total` when the offset is at or past the last result, instead of raising a
  `ValueError`. This replaces the route-level workaround behind `GET /ldap` and
  `POST /ldap/_search`; their responses are unchanged.
- migrate `mex.backend.ldap.connector.LDAPConnector` and the LDAP auth bind
  (`mex.backend.security.is_ldap_authenticated`) from `ldap3` to `python-ldap` —
  `mex-backend` is now the only `mex-*` package depending on `ldap3`'s eventual
  successor, with no public method signature changes on either. Dockerfile gained
  `libldap-dev`/`libsasl2-dev` (build) and `libldap2`/`libsasl2-2` (runtime) system
  packages; `python-ldap` pulls an unofficial prebuilt wheel on Windows (see
  `pyproject.toml`'s `[tool.uv.sources]`, pending an upstream `cp315` build)
- `mex.backend.ldap.connector.LDAPConnector` caches search results for 15 minutes
  instead of until the backend restarts, so changes in LDAP become visible

### Deprecated

- `MEX_LDAP_URL` and `MEX_LDAP_SEARCH_BASE` (inherited from mex-common) are
  deprecated for mex-backend, use `MEX_BACKEND_LDAP_URL` and
  `MEX_BACKEND_LDAP_SEARCH_BASE` instead. Until they are removed, they are still read
  from the environment and `.env` files as a fallback, with a `FutureWarning`. When
  both the old and the new name are set, the new one wins

### Removed

### Fixed

- `ExtractedPerson.fullName` for LDAP persons without a `displayName` no longer
  contains the list repr of their given names (`"Sample, ['Sam']"`), but the given
  names joined by spaces (`"Sample, Sam"`)
- `mex.backend.ldap.connector.LDAPConnector` recovers from an outage of the LDAP server
  by itself, even if its first attempt to reconnect fails

### Security

## [4.13.1] - 2026-12-17

### Fixed

- ingesting the organigram units no longer fails with an `IngestionError` when the
  organigram lists a unit before its parent unit, the backend now ingests its own
  organigram units parents first (items sent to `POST /ingest` still have to be in
  order)

## [4.13.0] - 2026-12-15

### Added

- `admin` access level in `MEX_BACKEND_API_KEY_DATABASE`, admin keys may also write
  and read
- `DELETE /_system/graph` in the main backend, requires an API key with `admin` access
  and must be enabled with `MEX_BACKEND_ENABLE_GRAPH_FLUSH` (default: `false`)
- testing backend's `DELETE /_system/graph` also accepts an API key with `admin`
  access when enabled with `MEX_BACKEND_ENABLE_GRAPH_FLUSH`, without requiring
  `MEX_DEBUG`

### Changes

- `GraphConnector.flush`, `GraphConnector.flush_data` and `BaseCacheConnector.flush`
  run when `MEX_BACKEND_ENABLE_GRAPH_FLUSH` or `MEX_DEBUG` is enabled and raise an
  error otherwise, callers still have to authorize flushes (the cache flush used to
  be silently skipped outside of `MEX_DEBUG`)
- `DELETE /_system/graph` also flushes the identity cache and the cached auxiliary
  primary sources and organizations, so they cannot serve stale data
- enabling `MEX_BACKEND_ENABLE_GRAPH_FLUSH` with `MEX_BACKEND_API_PARALLELIZATION` > 1
  raises a `NotImplementedError`, because other workers would keep stale state
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.2.0

### Deprecated

- flushing the graph in the testing backend with a `write` key and `MEX_DEBUG`, use an
  API key with `admin` access instead (such responses carry a `Deprecation` header)

### Fixed

- testing backend's `POST /merged-person-from-login` no longer fails intermittently,
  it looks up the ingested person by identifier instead of the eventually consistent
  full text search index
- flaky full text search tests, test fixtures wait for the search index to refresh

## [4.12.0] - 2026-12-08

### Added

- add dex OIDC provider to compose and CI, federating to slapd via LDAP
- brand the local dex login page as "MEx Login" with a DE/EN language toggle
- publish `ghcr.io/robert-koch-institut/mex-backend/dex`, dex with the MEx login theme,
  alongside the backend image on release

## [4.11.1] - 2026-12-04

### Fixed

- accept `q: null` in the body of advanced `_search` endpoints instead of raising 422

## [4.11.0] - 2026-12-03

### Changes

- narrow full text search hits to the components of the requested entity types
  before resolving their merged items, so typed searches skip hits of other types
- anchor `hadPrimarySource` reference filters on the referenced primary source instead
  of scanning all items, taking in items with rules when filtering for mex-editor
- skip the per-item reference check when the anchoring filter is the only one

### Fixed

- stop re-running language detection on every read of texts stored without a language:
  nested nodes now always return `language` (null if unset), saving ~6ms per text

## [4.10.0] - 2026-12-02

### Added

- `MergedPrimarySource` added to the default `MEX_BACKEND_NON_MERGEABLE_TYPES`

### Changes

- move `merge_search_result_item` from `.merged.helpers` to `.merged.transform`
- use new get_wikidata_organization_with_locations to fetch organizations,
  return organization and load locations and wikidata primary source

## [4.9.0] - 2026-11-30

### Added

- setting `MEX_BACKEND_CORS_ALLOWED_ORIGINS` for browser origins allowed via CORS
- `POST /ldap/_search` to look up LDAP persons by attribute values or LDAP functional
  accounts by mail, with the lookup criteria in the request body in order to avoid
  logging them

### Changes

- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.1.0

### Removed

- disable unused redoc api documentation, swagger ui at `/docs` stays

### Fixed

- `GET /ldap` returned a 500 when `offset` was at or past the last result, now it
  returns an empty page with the correct `total`

### Security

- set security headers (CSP, HSTS, nosniff, referrer policy, frame options,
  cache control) on all responses
- restrict CORS origins to explicit setting instead of `*`, defaults to same-origin only
- restrict CORS headers and methods to actually needed entries
- apply security headers and restricted CORS to the testing backend as well

## [4.8.0] - 2026-10-29

### Changes

- upgrade mex-common to 3.6 to adopt mex-model 5.2 changes
- add titles to the hardcoded mex and mex-editor primary sources
- support nested fields that mix `Text` and `Link` values, like `hasLegalBasis`

## [4.7.0] - 2026-10-22

### Changes

- upgrade python version to 3.15
- upgrade mex-model to 5.2

### Fixed

- wrong environment for mex-backend in compose
- healthcheck for mex-backend in compose

## [4.6.2] - 2026-10-12

### Added

- added `goner_not_superseded` and `keeper_not_superseded` merging preconditions
- added `lock_merge_participants` query that write-locks both merged items before the
  merging preconditions are checked, so that concurrent merges cannot both pass them
- added `get_identity_cache_key` helper to build identity cache keys in one place
- hard-fail application boot upon incompatible neo4j

### Changes

- update dependency to mex-common 3.4.2 and update other dependencies
- graph reads can now join an open write transaction via the new `GraphConnector._run`

### Fixed

- flaky valkey cache test asserting a hardcoded URL instead of the configured setting
- flaky artificial-data ingest test snapshotting one item at a fixed pagination offset
- raise required test coverage from 95% to 98%

## [4.6.1] - 2026-09-28

### Fixed

- fix migration reset preventive rule by using MergingError fom common, not backend

## [4.6.0] - 2026-09-25

### Added

- migration logic to reset preventive rules for "switched-off" merged items with
  workflow rule

## [4.5.0] - 2026-09-16

### Added

- new endpoints `_system/neo4j` and `_system/valkey` reporting status and version
- new setting `MEX_BACKEND_CACHE_CONNECTOR` to choose between `memory` and `valkey`
- validator asserting the backend is configured with the graph identity provider

### Changes

- `get_database_status` cypher query now returns the neo4j version
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/2.0.1
- `GraphConnector` now tracks whether constraints/indices have been seeded via a
  `_schema_seeded` class flag, seeding them only once per process instead of once per
  connector instance
- `isolate_graph_database` in `tests/conftest.py` now calls `flush_data()` + re-seeds
  the two primary source nodes between tests, instead of dropping and recreating the
  whole schema every time
- reference-filtered searches for merged, extracted and rule items now anchor their
  match on one of the filtered references and seek it through the identifier index,
  instead of scanning every extracted and rule node; filters asking for the absence of a
  reference and `hadPrimarySource` filters cannot anchor and keep the previous scan

### Fixed

- integration test run time locally: 352.6s -> 46.1s (~7.6x)
- reference-filtered search no longer costs a full graph scan per request

## [4.4.0] - 2026-08-28

### Added

- added MEX_BACKEND_GRACEFUL_SHUTDOWN_TIMEOUT setting, defaults to 30s, was indefinitely
- added MEX_GRAPH_MAX_CONNECTION_POOL_SIZE setting, defaults to 100,
  used to be tied to MEX_BACKEND_API_PARALLELIZATION

### Changes

- update mex-common to 3.4.0 and mex-model to 5.1.2
- set exact version for neo4j:2026.07.1
- align cache connectors with the registry architecture of identity providers
- cache metrics are now prefixed with the connector name, e.g. `valkey_cache_connector_*`
- the existence of `MEX_BACKEND_VALKEY_URL` no longer chooses the cache connector

### Removed

- removed `# pragma: no cover` from TYPE_CHECKING gates because coverage is smarter now

### Fixed

- fixed seed script to ingest items progressively to not restrict item count by RAM

## [4.3.0] - 2026-08-13

### Changes

- updated the item-matching flow to merged-to-merged, not extracted-to-merged
- renamed the "match" nomenclature to reduce confusion, run with "merge" now
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/1.5.0
- GraphConnector does not create index of PreviewModels anymore

### Removed

- removed http-test-server code (moved to mex-testing)

### Fixed

- fixed naming of `includeRuleSet` for deletion endpoint (connector already uses camel)
- expected test-data due to mex-artificial update
- ruff linting errors

## [4.2.2] - 2026-07-28

### Fixed

- fix workflow migration check

## [4.2.1] - 2026-07-28

### Added

- workflow migration check: only process items which can't be validated as merged item

## [4.2.0] - 2026-07-28

### Changes

- speed up workflow migration scripts to only look at items with rules

## [4.1.0] - 2026-07-27

### Added

- script to set forbidden publishing targets for "toggled off" merged items
- added dedicated get-rule-set query and connector method
- added `search_rule_items` (GET /rule-item) and `search_rule_items_advanced`
  (POST /rule-item/_search) endpoints to search for rule items

## [4.0.3] - 2026-07-08

### Changes

- simplify aux endpoints and ensure proper caching

## [4.0.2] - 2026-07-06

### Fixed

- move migration into script folder to unblock app start
- added missing http-test-server executable to final stage of docker image

## [4.0.1] - 2026-07-01

### Fixed

- added missing testing-backend executable to final stage of docker image

## [4.0.0] - 2026-07-01

### Changes

- update fastapi to 0.137.2
- update mex-model to 5.0.1
- applied belated template changes to docker and project files
- new template https://github.com/robert-koch-institut/mex-template/releases/tag/1.3.0
- updated template to https://github.com/robert-koch-institut/mex-template/commit/0d8c47
- updated mex-common to 3.0.0
- updated template to https://github.com/robert-koch-institut/mex-template/commit/11612b

### Fixed

- advanced search now matches items when AND-combined reference filters span across
  multiple components, e.g. an extracted reference plus a rule-added reference

## [3.1.1] - 2026-06-19

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/52887e

### Fixed

- fix docker build action issue

## [3.1.0] - 2026-06-19

### Added

- seed script to fill the backend / database with artificial data. entrypoint can be
  invoked with "uv run backend-seed"

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/1d816d
- updated template to https://github.com/robert-koch-institut/mex-template/commit/57105a

## [3.0.0] - 2026-05-27

### Added

- new endpoints for retrieving publishable merged items
  - GET /publishable-merged-item/
  - POST /publishable-merged-item/_search
  - endpoints require a publishing target and check for each item if it is publishable
    to the respective target
- migration logic to add workflow rule to rule sets in database
- BREAKING: rule sets endpoints return workflow rule (4 rules in total)
  - they also accept it, but silently set the default if none is submitted
  - this rule defines forbidden targets for publishing of merged items
  - This change affects what kind of data is stored in database and might therefore
    have unexpected side effects
  - If your repo depends on mex-common AND on mex-backend, make sure to update both to
    versions that include the workflow rule

## [2.1.0] - 2026-05-26

### Added

- new POST endpoints for advanced search of extracted, preview and merged items
- new reference filters syntax that allows chaining multiple filters with AND condition

### Changes

- simplified search queries using jinja macros that are individually testable

### Deprecated

- deprecate `stableTargetId`, `referenceField` and `referencedIdentifier` filter params

### Removed

- remove unused POST /preview/identifier endpoint

## [2.0.0] - 2026-05-12

### Added

- http-test-server set up for mex-etl-srv

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/dd987e

### Removed

- BREAKING: removed basic-auth, only API keys and ldap auth remain

## [1.8.1] - 2026-04-23

### Changes

- move authentication to endpoints to make auth level more explicit and obvious to
  developers

## [1.8.0] - 2026-04-01

### Added

- add preview item by stableTargetId endpoint
- add slapd LDAP mock server to compose and CI
- add `mocked_ldap` fixture variant running against slapd when a search base is set
- add LDAP mock data in `assets/raw-data/ldap/` with persons and functional accounts
- add delete methods to caches and CacheConnector

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/43f715
- `/ldap` has offset param (allow pagination)
- updated mex-common to 1.18.1
- update dependency requests to v2.33.0
- updated template to https://github.com/robert-koch-institut/mex-template/commit/172aac
- updated template to https://github.com/robert-koch-institut/mex-template/commit/491e2d
- clean up query builder global and ingest-param names
- use neo4j and valkey from docker compose instead of re-configuring in testing.yml
- settings validation: validate that valkey url is set if parallelized

### Deprecated

- deprecate `stableTargetId`, `referenceField` and `referencedIdentifier` filter params

### Fixed

- sort ldap endpoint results by `identifierInPrimarySource` for deterministic ordering

### Security

- require write access for DELETE `/v0/merged-item/{identifier}` endpoint reported by
  Simon Weber, Volker Schönefeld, Chiara Fliegner of Machine Spirits
  see https://www.machinespirits.com/advisory/93212f

## [1.7.2] - 2026-03-13

**🚨 SECURITY: DO NOT USE** - faulty delete permissions (MX-2252), use 1.8+ instead

### Removed

- drop orjson response rendering because fastapi 0.130+ uses rust anyway

### Fixed

- disable strict content-type header check, as introduced by fastapi 0.132+

## [1.7.1] - 2026-03-10

**🚨 SECURITY: DO NOT USE** - faulty delete permissions (MX-2252), use 1.8+ instead

### Changes

- upgraded neo4j to 2026.01
- upgraded valkey to 9.0.3
- updated template to https://github.com/robert-koch-institut/mex-template/commit/0c16a6

## [1.7.0] - 2026-03-02

**🚨 SECURITY: DO NOT USE** - faulty delete permissions (MX-2252), use 1.8+ instead

### Added

- prepare matching functionality with endpoint, helper and precondition check
- added supersededBy to allowed reference filter fields

### Changes

- updated delete-rule-set internal return payload, to match that of delete-item

## [1.6.0] - 2026-02-24

**🚨 SECURITY: DO NOT USE** - faulty delete permissions (MX-2252), use 1.8+ instead

### Added

- automatically ingest primary source for mex-editor into database
- querying for items that reference the mex-editor primary source in their
  hadPrimarySource field returns rule items

## [1.5.0] - 2026-02-19

**🚨 SECURITY: DO NOT USE** - faulty delete permissions (MX-2252), use 1.8+ instead

### Changes

- upgrade mex-common to 1.16.0
- upgrade python to 3.14
- change response rendering from stdlib json to orjson with sorted keys and indent
- use pytest.param to keep test ids and test parameter sets close together
- clean up dummy and artificial test data in conftest
- updated template to https://github.com/robert-koch-institut/mex-template/commit/81bc5b

### Removed

- dropped support for hadPrimarySource search filter, use referenceField instead
- remove unused skip_integration_test_in_ci fixture override

### Fixed

- collect distinct rule items inside the merged item query

## [1.4.0] - 2026-02-02

**🚨 SECURITY: DO NOT USE** - faulty delete permissions (MX-2252), use 1.8+ instead

### Changes

- update neo4j in compose to 2025.12
- updated template to https://github.com/robert-koch-institut/mex-template/commit/33ca3a
- update python to 3.13
- update fastapi to 0.128
- update mex-model, mex-common, mex-artificial
- updated template to https://github.com/robert-koch-institut/mex-template/commit/ad26e4
- updated template to https://github.com/robert-koch-institut/mex-template/commit/7c3e75
- updated template to https://github.com/robert-koch-institut/mex-template/commit/a67c71
- updated mex-common and mex-artificial to latest versions
- change the docker build to multi-stage build
- updated template to https://github.com/robert-koch-institut/mex-template/commit/b87502
- switch package manager from pdm to uv
- update lock file

### Fixed

- make renovate minimumReleaseAge optional

## [1.3.0] - 2025-11-20

**🚨 SECURITY: DO NOT USE** - faulty delete permissions (MX-2252), use 1.8+ instead

### Added

- delete_rule_set endpoint

### Changes

- updated template to https://github.com/robert-koch-institut/mex-template/commit/6009e2
- updated template to https://github.com/robert-koch-institut/mex-template/commit/3c389d
- **BREAKING** replace redis cache with valkey

### Fixed

- mex.bat test command

## [1.2.0] - 2025-10-23

**🚨 SECURITY: DO NOT USE** - faulty delete permissions (MX-2252), use 1.8+ instead

### Added

- added backend-testing entry point
- persons have rki org as affiliation
- add merged item deletion endpoint

### Changes

- temporarily lock fastapi to 0.118 because 0.119 breaks our swagger
- upgrade neo4j dependency to 2025.09
- upgrade mex-common dependency to 1.5

### Fixed

- fixed allowed values for the `referenceField` filter parameter

## [1.1.1] - 2025-10-06

### Changes

- temporarily switch to redis to bitnamilegacy

## [1.1.0] - 2025-09-11

### Added

- ingest endpoint now supports rule-sets
- new endpoint returns merged person from ldap login information

### Changes

- ldap search endpoint now also returns contact points
- change rule set ingestion to use v2-style queries
- update mex-common to 1.4

### Removed

- removed black dependency in favor of unittest.mock

## [1.0.0] - 2025-08-25

### Changes

- improve parameter documentation for cypher queries
- change preview-merging logic to favor blocked values over empty fields

## [0.41.3] - 2025-07-24

### Changes

- update mex-common to 0.64

## [0.41.2] - 2025-07-24

### Added

- enable mypy type checking for tests

### Changes

- make clear that the v2 ingest is only compatible with extracted items, not rules, yet
- clean up v1 ingest and make it only compatible with rule-sets, until its deletion
- use a single transaction for v1 ingestion of a rule-set
- reorganize a few functions in the rules and graph modules for clarity and consistency
- update mex-common to 0.63

## [0.41.1] - 2025-07-08

### Fixed

- fix ldap connection resetting

## [0.41.0] - 2025-07-07

### Added

- add tests for local and redis cache connectors
- add endpoints to get a single merged or single extracted item by id
- add generic id filter to extracted, merge and preview endpoints

### Changes

- rename `GraphConnector.exists_merged_item` to `exists_item`
- improve a batch of doc-strings with args, raises and return sections

### Deprecated

- deprecate hadPrimarySource for extracted, merge and preview endpoints

### Fixed

- fix: ldap endpoint returns 500 if first search is more than an hour ago

## [0.40.0] - 2025-06-24

### Added

- BREAKING: add uniqueness constraint on provenance fields for extracted items

### Changes

- explicitly specify the location (Body, Path, Query) for all endpoint parameters
- make redis_url a secret string

## [0.39.1] - 2025-06-19

### Changes

- update neo4j docker tag to v2025.05

## [0.39.0] - 2025-06-17

### Changes

- use mex-common and mex-artificial from pypi

## [0.38.0] - 2025-05-22

### Changes

- BREAKING: merge item search skips invalid items

## [0.37.4] - 2025-05-20

### Added

- add settings for `graph_tx_timeout` and `graph_session_timeout`

### Changes

- explicitly configure read/write access level per query type
- narrow-down labels of link and create nodes to speed up ingest query
- improve `validate_ingested_data` with clearer error details

## [0.37.3] - 2025-05-19

### Added

- better logging for detailed and uncaught exception handling

## [0.37.2] - 2025-05-19

### Changes

- BREAKING: return status code 429 for retryable ingestion errors

## [0.37.1] - 2025-05-15

### Added

- log neo4j notification summary

### Changes

- use neo4j driver retry instead of backoff

## [0.37.0] - 2025-05-14

### Changes

- abort ingestion of further items after client disconnects
- wrap neo4j errors during ingestion in ingestion errors
- bumped cookiecutter template ed5deb

## [0.36.0] - 2025-05-12

### Changes

- cache assigned identities in redis to enable multiprocessing
- update mex-model and mex-common

## [0.35.0] - 2025-05-06

### Changes

- try out new ingestion logic with combined merging of nodes and edges

## [0.34.0] - 2025-04-29

### Added

- added `hadPrimarySource` parameter to extracted items search
- added `/v0/_system/metrics` endpoint for prometheus metrics
- add artificial data creator helper and use in test

### Changes

- change unit and primary source helpers from caching to graph lookup

### Removed

- BREAKING: remove response body from ingest endpoint

## [0.33.2] - 2025-04-16

### Removed

- remove startup tasks to seed primary sources and units

## [0.33.1] - 2025-04-15

### Changes

- optimize full text search query performance

## [0.33.0] - 2025-04-14

### Added

- seed primary sources and organigram on fastAPI startup

### Changes

- simplify and harmonize aux endpoints

## [0.32.0] - 2025-04-03

### Added

- ingest extracted organizational units on ldap search
- implement ORCID search endpoint returning persons

### Changes

- bumped common dependency to 0.56.0
- run ingest transactions in one single neo4j session to improve performance
- changed query to stop deduplication of merged edges
- reduced max time out of neo4j commits to 10 secs

## [0.31.5] - 2025-03-20

### Added

- ldap search ingests PrimarySource into backend

## [0.31.4] - 2025-03-18

### Changes

- further improve exceptions for edge merging failures with start and end node props

## [0.31.3] - 2025-03-12

### Changes

- bump cookiecutter template to 716a58

## [0.31.2] - 2025-03-11

### Fixed

- use the latest git tag for containerize job

## [0.31.1] - 2025-03-11

### Added

- show package version in system check endpoint

### Changes

- improve exception messages for edge merging failures

## [0.31.0] - 2025-03-05

### Added

- wikidata search ingests PrimarySource into backend

### Changes

- simplify `expand_references_in_search_result` (not operating inline anymore)
- update mex-common to 0.54.1

## [0.30.2] - 2025-02-27

### Changes

- preview and merged endpoint filter by multiple primary sources (was: one)

## [0.30.1] - 2025-02-17

### Added

- add option to filter by primary source to merged and preview endpoint

### Changes

- update mex-common to 0.51.1

## [0.30.0] - 2025-02-10

### Changes

- bumped cookiecutter template to robert-koch-institut/mex-template@5446da
- update mex-common to 0.50.0
- GraphConnector.ingest now accepts rule-set requests as well
- BREAKING: GraphConnector.ingest returns a list of ingested models, instead of ids
- POST /ingest now accepts rule-set requests as well as extracted items
- BREAKING: POST /ingest returns a container of ingested models, instead of ids

### Removed

- remove backend settings that were just duplicating common settings
- removed BackendIdentityProvider enum, because it is now included in common
- remove GraphConnector.create_rule_set, in favor of combined ingest method
- remove unused ingest_extracted_items_into_graph helper
- remove unused BulkIngestRequest and BulkIngestResponse

## [0.29.1] - 2025-01-24

### Changes

- use `create_merged_item` function from mex-common

## [0.29.0] - 2025-01-22

### Changes

- add support for full text queries on nested models to find extracted/rule/merged items
- optimize extracted/rule/merged search queries by applying sorting and pagination
  before pulling in nested models as well as identifiers from referenced merged items
  and by replacing subqueries with cypher "pattern comprehension" syntax
- prefix `components` in merged queries with `_`, to be more harmonious with `_refs`
- add email fields to `SEARCHABLE_FIELDS` and `SEARCHABLE_CLASSES` (stop-gap MX-1766)

## [0.28.0] - 2025-01-15

### Added

- add `extracted_or_rule_labels` to query builder globals
- add two matched organizations to the test dummy data

### Changes

- rename short and obscure cypher query variables to more expressive and verbose ones
- rename `stable_target_id` to more appropriate `identifier` argument for merged queries

### Fixed

- avoid recursive retries in `GraphConnector._check_connectivity_and_authentication`
- fix integration tests not properly marked as integration tests

## [0.27.0] - 2024-12-19

### Added

- configure backoff rules for graph commits
- validate that the number of merged edges is as intended
- implement graph flushing connector method
- add endpoint for flushing the neo4j database (when running in debug)

### Removed

- remove open-api schema customization, not needed anymore by the current editor
- remove purge-script, this is an HTTP endpoint now

## [0.26.0] - 2024-12-18

### Added

- added an endpoint for getting a person by name from LDAP

### Changes

- updated to mex-common 0.45.0 and mex-model 3.4.0

## [0.25.0] - 2024-12-10

### Added

- allow item merging functions to ignore cardinality and output preview items

### Changes

- harmonize error handling for transforming raw rule-sets to responses
- return 404 on GET rule-set endpoint, when no rules are found
- create new endpoint for fetching previews of merged items
- replaced `mex.backend.fields` with `mex.common` counterpart

### Removed

- removed not needed `mex.backend.constants` module
- removed over-engineered `reraising` function

## [0.24.0] - 2024-11-25

### Changes

- clean up non-functional cypher query style issues

### Fixed

- do not raise server error when search query is not found

## [0.23.0] - 2024-11-19

### Changes

- improve error handling by returning validation issues for InconsistentGraphErrors
- pin mex-release to 0.3.0

## [0.22.0] - 2024-11-08

### Changes

- upgrade mex-common and mex-model dependencies to metadata model v3
- apply additional linters in prep for `all` ruff linters
- mute warnings about labels used in queries but missing in graph
- split up search_merged_items_in_graph for better readability
- update cypher queries to use `CALL` clauses with correct variable scope
- BREAKING: drop support for neo4j server version 5.6 and lower

## [0.21.0] - 2024-10-31

### Changes

- upgrade mex-common and mex-model dependencies to metadata model v3
- apply additional linters in prep for `all` ruff linters

## [0.20.0] - 2024-10-18

### Changes

- silence neo4j missing label warnings, because we will likely never need all labels
- sort search results by `identifier` and `entityType` to ensure a more stable order
- improve handling of pydantic validation errors and uncaught errors

### Removed

- remove already obsolete module `mex.backend.serialization`
  this is not needed any more with the new mex-common version

### Fixed

- fix how merged edges are counted (currently only used for debugging)

## [0.19.1] - 2024-09-18

### Fixed

- pin jinja as explicit dependency

## [0.19.0] - 2024-09-18

### Added

- add `GraphConnector.fetch_rule_items` to get rule items
- add `GET /rule-set/{stableTargetId}` endpoint to get rule-sets
- add a rule-set response to the `create_rule_set` endpoint
- implement merging logic as a triple of functions corresponding to our rule types
- add a preview endpoint to perform merge with a submitted rule-set and all found items
- add GraphConnector.exists_merged_item to verify stableTargetIds exist
- add PUT endpoint to update rule-sets for existing merged items

### Changes

- BREAKING: move `to_primitive` to a more fittingly named `mex.backend.serialization`
- BREAKING: swap `INDEXABLE_MODEL_CLASSES_BY_NAME` for `ALL_MODEL_CLASSES_BY_NAME`
  to also include non-indexable models (namely: merged models)
- BREAKING: rename `fetch_extracted_data` to a more consistent `fetch_extracted_items`
- harmonize PagedAuxiliaryResponse with Merged- and ExtractedItemSearchResponse
- move searching and fetching of extracted and merged items to `helpers` module so they
  can be reused more easily outside of the endpoint code
- use starlette status code constants instead of plain integers for readability
- BREAKING: rework `create_rule` connector method and endpoint to use RuleSets
- merged endpoint returns actual merged items. was: extracted items presented as merged
  items
- improved test coverage for graph connector and wikidata endpoint

### Removed

- remove redundant `status_code=200` config on endpoints
- drop unused `UnprefixedType` support for `entityType` parameters

### Fixed

- fix empty graph search results not returning empty lists but raising errors
- move `purge-db` from entrypoints to pdm scripts, because it's not part of the module

## [0.18.1] - 2024-08-07

### Fixed

- make merged-items facade endpoint more lenient towards validation errors

## [0.18.0] - 2024-08-05

### Changes

- BulkIngestRequest contains now one single list "items"
- tests for ingestion adapted to BulkIngestRequest-Model
- remove stop-gaps for MX-1596

### Removed

- removed class _BaseBulkIngestRequest for ingestion model

## [0.17.0] - 2024-07-29

### Changes

- BREAKING: use `items` instead of `results` in paged wiki response
- downgrade query logging to log level `debug`

### Fixed

- fix endpoint serializing not working with `mex.common.types`

## [0.16.0] - 2024-07-26

### Added

- `/wikidata` endpoint to fetch all matching organizations from wikidata
- add support for computed fields in graph queries

### Changes

- BREAKING: make `MEX_EXTRACTED_PRIMARY_SOURCE` an instance of its own class instead of
  ExtractedPrimarySource in order to set static provenance identifiers

## [0.15.0] - 2024-06-14

### Added

- add `INDEXABLE_MODEL_CLASSES_BY_NAME` lookup to fields module
- add `render_constraints` jinja filter
- implement new `POST /rule-item` endpoint
- db purge script

### Changes

- update connector and queries to support creating rules (analogous to extracted items)

## [0.14.0] - 2024-06-03

### Changes

- re-implemented queries as templated cql files
- updated graph connector for new queries
- improved isolation of neo4j dependency
- improved documentation and code-readability
- move exception handling middleware to new module
- change `identity_provider` default to `MEMORY`
- add stop-gap code waiting to be resolved by mx-1596
- migrate to latest `mex-common`

### Removed

- trashed hydration module

## [0.12.0] - 2024.04.02

### Added

- pull request template
- sphinx documentation
- publish cve results
- CHANGELOG file
- cruft template link
- open-code workflow
- graph identity provider that assigns ids to extracted data
- generalize type enums into DynamicStrEnum superclass
- seed primary source for mex on connector init
- test fixture that makes Identifiers deterministic

### Changes

- harmonized boilerplate
- assign name to uniqueness constraint
- use graph identity provider in identity endpoints
- add module name to dynamic models for better debugging
- allow 'MergedThing' as well as 'Thing' as entityType query parameter

### Removed

- remove dynamic extracted model classes and use those from mex-common

### Fixed

- don't allow identifierInPrimarySource changes on node updates
