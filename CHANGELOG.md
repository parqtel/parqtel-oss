# Changelog

All notable changes to Parqtel are recorded here.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

Releases are cut by pushing a `v*` tag. `.github/workflows/release.yml` re-runs
the full test suite on the tagged commit before publishing, so an untested
build cannot reach a registry or the release page.

## [Unreleased]

<!-- changelog:auto-start -->
#### Bug Fixes

- filter logs by an unbraced key="value" query
- promote a lone metric L0 block once its two-hour window closes
- skip sum and avg groups that mix floats and native histograms

#### Performance

- evaluate both channels of nested sums once
<!-- changelog:auto-end -->

## [0.7.0] - 2027-01-01

Upgrading from 0.6.3 changes some results, defaults and API behaviour; read
[upgrading from 0.6.3](docs/operations/upgrading-to-1.0.md) first.

- SQL is enabled by default. Metrics, Logs and Traces share a query bar with
  a language switch; label-key suggestions use the last hour of data.
- Native Azure Blob and Google Cloud Storage join S3-compatible object storage.
- Readers flag incomplete results when data may be missing; alert rules now
  compute aggregations, rates and increases instead of using raw values.
- Releases publish a separate MCP image for Linux amd64 and arm64.

#### Upgrade notes

- In log and trace search, `severity<X` and `severity<=X` behaved as
  `severity>=X`, and `severity>X` included `X`. They now mean what they say, and
  a comparison with `FATAL` means 21 and above, so saved queries and alerts
  that use them return different rows.
- A `stats` table may hold at most 4,000,000 values (groups times time buckets
  times aggregations); a larger one fails.
- With object storage, a retired block is deleted from the bucket only after it
  has been out of the catalog for five minutes.
- A `writer` keeps flushed rows for three `catalog_interval_secs` so readers can
  still get them, and they count toward the buffer limits.
- A writer killed before uploading a block now rebuilds it from the write-ahead
  log instead of refusing to start.
- The server builds now use one jemalloc arena per CPU instead of four, which
  roughly halved peak memory under concurrent metric queries in our test.
  `_RJEM_MALLOC_CONF` still overrides it at run time.
- In log pipelines, `body`, `severity`, `severity_number`, `timestamp_ns` and
  `trace_id` are always the record's own fields. An attribute of the same name
  no longer replaces them; `attr.<name>` still reads it.
- `GET /api/v1/logs/tail` now matches `body_contains` ignoring case, as
  `/api/v1/logs` does.
- Each slice of `GET /api/v1/logs/stream` is now bounded by
  `query.timeout_secs`; a slice over it ends the stream with an error line.
- In metric pipelines `__name__` is always the metric's name; a label or
  attribute called `__name__` no longer replaces it.
- Log and metric pipelines over more blocks than `query.max_scan_blocks` now fail instead
  of answering from part of the range.
- `logs.term_index = true` (off by default) writes a word index beside each log
  block, which speeds up ranked, phrase and proximity search.
- `"a b"~N` searches for those words in order with at most `N` between them.
- Log and metric blocks gain a small `.parquet.filter` file, used to skip
  blocks without opening them. Blocks without one still read as before, and
  a missing or damaged file is written again in the background at startup.
- `query.max_series` now limits only the series a query returns, and a cut
  result warns. Before, it also dropped input series, so `sum`, `count` and
  joins over more than 1,000 series returned wrong values without a warning,
  in dashboards and in alert rules. Queries now read every matching series and
  fail with HTTP 400 past `query.max_raw_samples` (5 million). Grouped or `topk`
  queries that build more than `query.max_series` times
  `query.max_samples_per_series` points (10 million) fail the same way.
- Queries over freshly ingested metrics no longer copy every unflushed sample
  first, so they are much closer in speed to queries after a restart.
- Metric queries scan each block once instead of twice and hold samples per
  series, so long ranges over many series use less CPU.
- A query made only of instant selectors, such as `sum by (env) (x)` over a
  day, reads one sample a series a step instead of all of them, and only those
  count against `query.max_raw_samples`.
- A query that times out, or whose client goes away, now stops reading
  blocks. Before, its reads ran to the end and kept their scan slots.
- A query that could not find an indexed block now says so in the
  `x-parqtel-missing-blocks` header instead of returning less without a sign.
- `/api/v1/query` and `query_range` accept `explain=true`.
- Delta sums and histograms are now added into cumulative
  values at ingest; before, each delta was read as a cumulative value. Data
  already stored is unchanged.
- Ingest failures that are not the payload's fault now answer gRPC
  `UNAVAILABLE` and HTTP 503 instead of `INVALID_ARGUMENT` and 500, so
  collectors retry them instead of dropping the batch.
- Summary metrics are stored as `name{quantile}`, `name_sum` and `name_count`,
  as in Prometheus. Querying `name` returned the sum before; data already
  stored keeps that form.
- Metric queries no longer count blocks with no matching series against
  `query.max_scan_blocks`, so selective queries over long ranges truncate less.
- `/api/v1/logs` accepts `order=score` for BM25-ranked search.
- With object storage, a second process using a writer's `server.node_id`, or a
  second compactor, now refuses to start. After an unclean shutdown, startup
  waits three `catalog_interval_secs` (15 s by default).
- Fixed: with a relative data directory (the default, `data`), blocks could not
  be read back after a restart, so flushed data was missing from queries. The
  files were not deleted and are readable again after upgrading.
- Log and trace search now ignore case for non-ASCII letters, so such terms can
  match more records than before.
- `/v1/correlate` changed: it matches OTLP trace ids and dotted resource names,
  accepts `traces` as a target, constrains inferred matches by namespace and
  environment, keeps the records nearest the anchor, adds `inferred` and
  `truncated` to the response, and rejects an unknown `target_signal` with 400.
- Readers now return late and out-of-order rows still buffered on a writer, and
  up to 1 000 000 rows per writer instead of 10 000. Readers and writers of this
  and the previous version can be mixed during a rolling upgrade.
- A query over more than `query.max_scan_blocks` blocks now drops the oldest
  blocks instead of the newest.
- Counts by severity and service come from the block index for new log blocks
  that fall inside one histogram bucket, without opening them.
- Log blocks whose skip index rules out a trace id, attribute or body term no
  longer count against `query.max_scan_blocks`.
- `/api/v1/logs?count=false` returns the latest matches without counting and
  stops reading once they are settled.
- `/api/v1/logs?explain=true` reports the rows, blocks and time a search used.
- Metric exemplars are kept (`ingest.max_exemplars`, newest 100 000 per ingest
  node) and served by `/api/v1/query_exemplars`.
- `object_store.provider` selects `s3` (default), `azure` or `gcs`.

#### Features

- enable SQL by default and move MSRV to 1.95
- enable SQL by default and raise MSRV from 1.88 to 1.95 (#142)
- add native Azure Blob and Google Cloud Storage backends
- keep metric exemplars and serve query_exemplars
- report the work a log search did with explain=true
- add count=false for latest-K log search that stops early
- count by severity and service from the block index
- do not count blocks ruled out by their footer against the scan limit
- lease each publisher name on a shared prefix
- rank log search results with BM25
- do not count blocks without a wanted series against the scan limit
- accumulate delta sums and histograms
- explain metric queries on request
- mark responses that could not read an indexed block
- skip log blocks by a small filter file beside each
- share log block filters through the bucket
- accumulate delta exponential histograms
- skip metric blocks by their filter files
- checksum block filters and write missing ones
- skip blocks without a query word in ranked search
- add an optional word index for ranked search
- add positions to the word index, and proximity search
- log search, cross-signal correlation and query correctness fixes (#145) **BREAKING**
- report the work of a query on every route
- explain log counts and fix the pipeline explain schema
- report the work of a query on every route (#150)
- limit the scan slots one principal may hold
- limit the scan slots one principal may hold (#156)
- report read and evaluate time in explain
- limit the queries one principal runs at once
- report the scanned blocks' row estimate in explain
- say in explain why blocks were read the slower way
- per-principal budget for decoded records
- correlate tool, API token and object store status
- one query bar with a language switch and recent label suggestions

#### Bug Fixes

- run the SQL-off build instead of repeating the default SQL build
- ignore case for non-ASCII letters in log and trace search
- correlate OTLP data by trace id and resource names
- allow object_store.provider in the values schema
- do not store a metric point with no value as zero
- return late buffered rows from writers to readers **BREAKING**
- keep the newest blocks when a scan is truncated
- address review findings in search folding, scan memory and rolling upgrade
- read blocks under a relative data directory after restart
- match selectors the same way with count=false
- store summaries as quantile, sum and count series
- answer retryable codes for server-side ingest failures
- commit catalog deltas through the publisher's lease
- keep delta totals and acknowledgements right on failures
- do not fail a metrics request whose points are stored
- delete block objects only once the catalog drops them
- do not read a filter file as a compacted block
- keep pending object deletes across a restart
- rank over one window when the block limit truncates
- bound the word index's memory and survive block removal
- stop block reads when a query is dropped
- honor proximity slop in pipeline filters
- rebuild damaged index files
- apply query.max_series to results, never to inputs
- bound result points and cut groups in a stable order
- log rules whose query fails
- break ranked ties by content
- never cut input series
- stop evaluating a dropped query
- bound what a wide query builds, not what it reads
- one group memo per aggregation node
- size series buffers from their runs and warn on lost blocks
- thin only plain numbers on the step grid
- bound pipeline loading and stop streamed and ranked reads
- read the buffer before scanning pipeline blocks
- keep a metric's name over a __name__ attribute
- bound pipeline loading and stop streamed and ranked reads (#149)
- count unindexed blocks on every read path
- stop block pruning and footer prefetch with their query
- leave SQL ILIKE to DataFusion
- do not panic on an oversized per-principal scan limit
- tie a block's index files to the block they describe
- bind index files to the block's checksum
- bind a block's index files to its checksum (#159)
- check a word index's rows and positions before trusting it
- retire a merge's sources when it is listed after a restart
- delete a merge's sources once, not on every pass
- skip only the unreadable merge, and forget removed outputs
- publish nothing while a merged block cannot be read
- close three gaps in the storage contract (#160)
- rebuild a block that never reached the bucket
- rebuild only what cannot have been retired and the WAL holds
- rebuild a block flushed as the WAL rolled over
- rebuild a block that never reached the bucket (#161)
- finish an interrupted merge upload and delay replaced deletes
- rebuild index files cut with another analyzer
- read an unfinished merge from disk and drop the delete grace
- upload an unfinished second-level merge too
- close the remaining segment contract gaps (#162)
- do not relist a merged-away block after a writer restart
- read merge footers by range
- defer blocks a merge footer could not rule out
- skip the sync tick on an unreadable merge footer
- do not relist a merged-away block after a writer restart (#164)
- keep a retired object readable for the grace period
- start the delete grace period when a block is seen unlisted
- keep a retired object readable for the grace period (#165)
- bound the size of a pipeline stats table
- score the rows a ranked log search measured
- apply grouped filters and severity comparisons in log search
- treat FATAL as above ERROR in strict severity comparisons
- make every FATAL severity comparison mean 21 and above
- apply grouped filters and severity comparisons in log search (#167)
- count rows once while a block is being flushed
- keep rows buffered until the index lists their block
- drop only the buffered runs a listed block holds
- count rows once while a block is being flushed (#168)
- do not take from a writer the rows a reader already scans
- name no blocks to writers when a query is truncated
- name the blocks every scan order keeps to writers
- name every candidate block to writers
- do not take from a writer the rows a reader already scans (#169)
- keep a writer's flushed rows until readers have the block
- name a reader's blocks under the query's guard, spans too
- keep a writer's flushed rows until readers have the block (#170)
- read rows for a block at the very start of the time range
- keep datasets from sharing an object store prefix
- keep the query permit until the response is sent
- read through the alert scan slot, not the query pool
- no burst after a slow cycle; keep alert waits out of query admission metrics
- bound remote calls and probe compare-and-swap before publishing
- keep environment client settings; require a retry budget of one request
- do not queue chunk fetches behind a failed one
- cap correlate results at 10,000
- charge rollup reads; keep the step cache through a budget failure
- a failed prefetch does not fail the scan
- Azure managed identity and per-provider Helm credentials
- refuse foreign origins and publish the Compose port on localhost
- point the MCP server at its own release and require an image tag
- report or prevent partial results on readers
- close the remaining reader partial-result gaps
- never keep flushed rows longer than block names are remembered
- make the systemd unit start
- report buffer overflow, refuse broken patterns and unbuilt forwarding
- bound what the buffer remembers about dropped metrics
- aggregate across series in alert rules
- refuse rules that could never resolve and stay on the rollup grid
- compute lone rate and increase in alert rules
- keep shipped presets from false alarms once functions are computed
- make SQL mode return rows on busy servers
- show SQL times locally, plot rows as points, hide alert hints
- show label suggestions on the first keystroke after a page load
- keep the dropdown waiting while a typed label prefix has no match yet
- keep SQL chart axes inside the data and the canvas
- stop the release commit message from running verify-release

#### Performance

- copy only returnable rows out of the log and span buffers
- hash buffered span ids with ahash
- decide service equality from the service_name column
- scan a large log block in parallel row windows
- decode only the columns a log prefilter tests
- compare trace and span ids without encoding every row
- prepare each search needle once per query
- read one sample a step for instant selectors
- build the remote dedup set only when there are remote points
- do less per sample and per step on instant selectors
- remember each series' position between steps
- keep a group memo per aggregation input
- read each metric block once, grouped by series
- thin buffered points on the step grid as they are read
- join buffered series without an extra copy
- read each metric block once, grouped by series (#146)
- push conditions into pipeline and SQL log and trace scans
- filter logs on their label columns before decoding the rest
- push conditions into pipeline and SQL log and trace scans (#151)
- filter logs on their label columns before decoding the rest (#152)
- judge spans on a few columns and pass scans one request
- read only the span columns SQL projects
- judge spans on a few columns and pass scans one request (#154)
- bound allocator memory and cheapen step volume counting
- halve allocator memory on the full-day dashboard query (#157)
- count log records in the scan for stats count()
- count log records in the scan for stats count() (#166)
- answer long ranges from per-block 5-minute samples on request
- bound what filling a block's cached samples can allocate
- stop a cache fill before decoding histograms or summaries
- answer long ranges from per-block 5-minute samples on request (#176)
- skip blocks whose best BM25 score cannot reach the top results
- skip blocks whose best BM25 score cannot reach the top results (#178)
- count logs by service and severity from the block index
- prepare the summary filter once
- keep row lists of log attribute values beside each block
- bound the memory an attribute list build takes
- bound the attribute list builder's dictionary
- read alert blocks through up to four background slots
- share one range request between readers missing the same chunk
- leave half the scan slots free of streamed exports
- keep reused chunks in memory through a wide scan
- do not refetch the chunks a scan is working on
- fetch a remote block's chunks ahead when a log scan will use them
- choose how metric and trace scans read a remote block too

#### Refactoring

- derive every scan condition from one pushdown tree
- derive every scan condition from one pushdown tree (#153)
- run every counted log query through one path
- run every counted log query through one path (#155)

#### Reverts

- drop the PR template trailer comments

#### Build

- publish the parqtel-mcp-parqtel image
- scan the MCP image with Trivy

## [0.6.3] - 2026-12-25

#### Features

- add opt-in SQL over metrics, logs and traces

#### Bug Fixes

- put histogram suffixes on the metric name in /metrics
- serve long ranges from raw when no rollup holds expired history
- point the MCP image workspace at crates/
- valid histogram output in /metrics and long-range queries over rollups (#138)
- move UIConfig above the test module in query.rs
- clippy range check, audit ignore for chrono-tz, changelog block

## [0.6.2] - 2026-12-24

#### Features

- durable forward ledger for enterprise block forwarding
- register committed metric blocks in the forward ledger
- hold forward-pending L0 blocks against retention and compaction
- public read_metric_block for whole L0 block files
- durable L0 ledger and retention hold for enterprise forwarding (#135)
- scale object-store reads, catalog and compaction
- add a production example values file

#### Bug Fixes

- reject corrupt mid-file record length instead of truncating
- register every released block after its WAL commit, in order
- commit and register under the WAL lock; clear only confirmed keys
- batch ledger registration off the WAL lock; refuse forwarding on split roles
- refuse forward.enabled with the WAL off
- bump golang.org/x/net to 0.64.0 for CVE-2026-97044
- fix compose dev image build for the current workspace

## [0.6.1] - 2026-12-13

#### Features

- use brand-guide logo, icon and outlined header wordmark

#### Bug Fixes

- favicon, header mark stroke, and overview scroll; annotate multi-arch manifest
- brand logo, favicon, overview scroll; manifest description (#131)

## [0.6.0] - 2026-12-13

### Breaking: query results now follow Prometheus v3.16.0

Numbers returned by metric queries change in the places below. Dashboards, recording rules and alerts that read
these values will see different results after upgrading, and alert thresholds tuned on the old values may need
retuning. There is no `query.legacy_semantics` switch: it was proposed (ADR-0006) and not built, so no setting
restores the old numbers. Pin the previous release if you depend on them.

Measured by running the same data and queries on the v0.5.1 server, on this build, and on Prometheus v3.16.0
(default query language of each server). The series are a counter `10, 20, 30, 5, 15, 25, 35, 45` (one reset) and a
gauge `1, 2, 3, NaN, 5, 6, 7, 8`, 10 s apart, queried over `[1m]` 8 s after the last sample:

| Query | v0.5.1 | now | Prometheus v3.16.0 |
|---|---|---|---|
| `rate(ctr[1m])` | `45` | `0.9` | `0.9` |
| `increase(ctr[1m])` | `45` | `54` | `54` |
| `delta(gg[1m])` | `8` | `6` | `6` |
| `deriv(ctr[1m])` | `0.3` | `0.5` | `0.5` |
| `sum_over_time(gg[1m])` | no result | `NaN` | `NaN` |
| `avg_over_time(gg[1m])` | no result | `NaN` | `NaN` |
| `timestamp(ctr)` | the evaluation time | the newest sample's time | the newest sample's time |

`idelta`, `max_over_time` and `min_over_time` returned the same value as Prometheus on this data in both versions
(`10`, `8`, `3`), so they are not listed as changes.

- `rate`, `increase` and `delta` extrapolate to the window edges like Prometheus, and `rate` is per second. In
  v0.5.1 `rate` returned the raw increase, the same number as `increase`.
- A NaN sample now flows through `sum_over_time` and `avg_over_time`, as in Prometheus. v0.5.1 dropped it, and
  returned no result for this window.
- `timestamp()` returns the time of the series' newest sample, not the evaluation time.
- `mad_over_time` is NaN when the window holds a NaN, and `label_join` with an empty result deletes the label
  (commits `e7f5a42`, `c8d77fa`). Not measured here.
- `histogram_quantile` skips a series whose `le` label is missing or malformed instead of failing (`7944602`).
  Not measured here.
- Set operators, and `count`/`group` over them, count native-histogram series.
- OTLP explicit-bucket histograms are also stored as `<name>_bucket{le}`, `<name>_sum` and `<name>_count`, so
  `rate(x_bucket[5m])` and a regex `__name__` selector on those names return data. This adds about one stored
  series per bucket per histogram point, from this release on and with no backfill. Turn it off with
  `ingest.classic_histogram_series = false`.
- New: `query.language` (`parql` by default, which keeps the v0.5.1 dialect, or `promql`), a per-request override, and
  `allow_language_override`. v0.5.1 had no such setting.

New in this release, not a change: `limitk` and `limit_ratio` (experimental functions, off by default).
`limit_ratio` selects the series Prometheus selects, by hashing labels with xxh64 like its default build.

Evaluator speed: range queries run 1.2x to 1.6x the v0.5.1 time on the in-process benchmark, with the extrapolation
above as the largest part. See `compat/FINAL_REPORT.md`, section S5. The parity status, measured gaps and accepted
deviations are in `compat/FINAL_REPORT.md` and `compat/KNOWN_DEVIATIONS.md`.

#### Features

- integrate W1 function registry and PromQL/ParQL parse modes
- accept bare-number range in strict PromQL mode
- route rollups through generated registry
- select PromQL or ParQL on metric query routes
- configure server language default and overrides
- reject range args and non-scalar aggregation params in promql mode
- support the @ modifier and scalar-call arithmetic
- add query.experimental_functions flag, default false
- parse anchored and smoothed range modifiers in promql
- evaluate anchored range windows as Prometheus does
- evaluate smoothed range windows as Prometheus does
- accept Prometheus duration expressions in range and step
- anchored and smoothed modifiers on bare selectors
- evaluate first_over_time
- add fill value pair to BinaryExpr
- parse fill, fill_left and fill_right binary modifiers
- evaluate fill, fill_left and fill_right on vector matches
- start(), end(), range() and step() query-context scalars
- info() enriches series from target_info-style metrics
- step() and range() inside durations resolve against the query window
- parse min_of() and max_of() duration atoms
- min_of/max_of and unary plus in offset durations
- @ start() and @ end() resolve against the query window
- atan2 infix operator and backtick raw strings
- gate experimental functions and range modifiers in PromQL mode
- start_timestamp evaluates to empty, matching Prometheus default
- ts_of_{first,last,max,min}_over_time return the sample timestamp
- integral with the left, right and trapezoidal rules
- max_of and min_of over two scalars, NaN-propagating
- histogram_quantiles, one series per phi with the formatted label
- /api/v1/series over execute_ast, with every repeated match[]
- label/:name/values takes match[] and returns values from matched series
- shared match parser, sorted __name__ listing, 501 for scrape-model endpoints
- Unary AST node, canonical PromQL printer, parser fixes
- resolve window-dependent durations at execution; source trees for duration expressions
- translate parql expressions to promql where a lossless form exists
- add the parql-to-promql translator module
- lint promql reports constructs parql accepts but promql rejects
- format_query, a port of prometheus prettier for aggregate and binary nodes
- serve /api/v1/format_query with the prometheus envelope
- serve /api/v1/parse_query and /api/v1/metadata
- histogram-valued rate, increase, delta, sum and resets for native histograms
- exponential native histogram value with lossless non-finite floats
- OTLP ExponentialHistogram and remote-write native histograms
- exponential native histograms and the PromQL parity fixes they exposed
- add limitk and limit_ratio aggregations
- expose explicit-bucket histograms as classic _bucket, _sum and _count series
- make the classic histogram series a setting
- generate the UI catalog, function reference and OpenAPI enum from the registry

#### Bug Fixes

- reject malformed function arity on both engines
- drop metric name from legacy value transforms
- preserve nonfinite samples and selected metric names
- apply offset as a time shift on selectors and ranges
- finish offset commit (formatter-split hunks, tests)
- rate extrapolation and left-open range windows
- group topk/bottomk/quantile by label and return +Inf for phi > 1
- apply abs/ceil/floor on instant plans and histogram_quantile at phi=0
- route PromQL bare selectors through the AST evaluator
- return resultType scalar for scalar() and time() under lang=promql
- accept case-insensitive aggregation keywords in promql
- accept parenthesised string arguments
- absent drops labels matched with contradictory equalities
- accept @ durations and evaluate quantile phi as a scalar
- sample stepped subqueries over selectors at aligned steps
- keep __name__ through first_over_time and last_over_time
- keep __name__ through filtering comparisons and set operators
- round ties up as Prometheus does
- evaluate range end step inclusively
- read anchored lookback from the scan and anchor changes/resets
- skip anchored changes/resets series with no sample after the window start
- smoothed right-edge scan, smoothed empty-series rules, fill labels
- smoothed omits series with no sample on one side of the window
- project labels only for one-to-one; fill unmatched many-side series
- fill unmatched one and many sides for group_left and group_right
- unmatched group_left one-side fill keeps only the match-group labels
- instant lookback is left-open, a sample exactly one lookback old is stale
- histogram instant lookback is left-open, matching floats
- label_replace and label_join match Prometheus anchoring and duplicate rules
- compare labelsets exactly for the label_replace/label_join duplicate check
- timestamp() returns the series' own sample time
- timestamp() unwraps parentheses and its comments match the code
- nameless PromQL selectors parse in primary position; info() keeps the base name
- nameless selectors read every matching metric; per-step labelset collisions error
- duration expressions in range, subquery step and offset
- duration expressions truncate to whole milliseconds
- fill-only series of a filtering comparison carry no metric name
- without() grouping ignores the fill-origin marker
- step()/range() in offset; step() reports the requested step
- runtime step() reports the requested step, not the capped one
- instant range() and step() are 0 (single-point window)
- a parenthesised offset binds only the group
- unary minus in durations binds looser than ^
- reject an unquoted dotted metric name in PromQL mode
- reject a dotted metric name with braces in PromQL mode
- decode Go string escapes in string literals
- legacy path rejects expressions that end mid-way
- a bare smoothed or anchored selector widens its scan
- a scalar parameter is evaluated at the step, not the pinned @
- predict_linear and smoothing read computed scalar parameters
- evaluate scalar parameters once per call; holt_winters reads its factors
- accept Prometheus snappy remote-write; keep 415 for other routes
- render sample values as Prometheus's HTTP API does
- a stale marker ends an instant series
- stale markers never enter range windows or smoothing
- ts_of_first/last keep __name__; pin max/min ties and NaN seeds
- max_of and min_of report resultType scalar in promql mode
- histogram_quantiles reads native histograms; Go 'g' label formatting
- Go shortest 'g' uses exponent form from exp 6, not 21
- series keeps __name__, takes POST forms, validates match[]; add buildinfo and features
- series reports each metric's own __name__ for nameless selectors
- series caps unbounded selectors and includes a sample at start
- label values read every param from the raw query; __name__ honours match[]
- unsupported endpoints answer 500 as Prometheus does; label values uses the shared parser
- validate resolved window durations; offset slots stay pending on the window
- keep the fraction in a bare offset number
- print offset source trees and drop unary plus in durations
- parenthesise atan2 rewrites so precedence survives re-parse
- parql accepts the offset forms promql accepts
- lint reports anchored and smoothed as experimental, not syntax errors
- lint's experimental middle step keeps the promql error when the walk names nothing
- x[5m:] is a subquery with the default step, not a plain range
- format_query follows the server language and experimental settings
- Prometheus name, label and range semantics from upstream promqltest
- integral keeps a NaN result from an Inf window
- carry a drop-name marker so or and label funcs keep per-series names
- merge drop-name markers across by-groups and keep or operands' names
- unless keeps the lhs metric name like and
- native and classic histogram_quantile parity fixes
- resets() keeps float series beside native series of the same metric
- resets() walks float and histogram samples of a series in time order
- match Prometheus on idelta, deriv, NaN windows and empty label_join
- finish idelta, deriv, NaN and label_join parity and format
- ParQL accepts @ start()/end() and duration expressions in ranges
- histogram_quantile skips series with a missing or malformed le
- mad_over_time NaN window; ts_of_first/last_over_time drop the metric name
- bound the drop-name label cache by content, not by input Arc
- skip classic series for histograms with no bounds; harness flag per run
- set operators count native-histogram series
- count and group over a set operator count its native-histogram series
- limitk and limit_ratio over a set operator keep its histogram series
- limit_ratio keeps the series Prometheus keeps; limitk/limit_ratio keep __name__
- limit_ratio hashes name-dropping inputs and nameless selectors like Prometheus
- make Lint, Docs and Release pass on the compat branch
- include xtask in the workspace lock versions

#### Performance

- cache __name__-stamped series labels per query; add evaluator micro-benchmark
- cache drop-name-marked label sets per input set
- look up stamped labels by metric name then address, one lock per metric
- build each binary operand's match keys once
- reuse one window buffer across a step's series
- reserve each range window's samples up front
- index vector-binary match keys with hash maps
- reserve the instant selector's output; refresh S5 docs
- use ahash for evaluator maps; resolve the range argument once per step
- ahash for the aggregation group maps and the series-window map

#### Refactoring

- one ms-truncation helper for all duration seconds-to-ns paths
- duration slots as Dur, DurExpr tree evaluator

## [0.5.1] - 2026-12-10

#### Features

- read retained metric rollups (#108)
- name blocks with no WAL range instead of guessing coverage

#### Bug Fixes

- route signals per writer, scope compaction and isolate alerts
- leave bucket deletions to the compactor and withdraw expired merges
- pass builder test query to CDP as data (CodeQL alert 4) (#103)
- stop sizing label and panel buffers from request input (CodeQL alerts 5, 6, 7) (#104)
- bound correlate labels and parse saved-search bodies as typed input (CodeQL alerts 12, 13) (#105)
- refuse oversized JSON bodies before parsing (CodeQL alerts 8-11) (#106)
- reject generic JSON timestamp overflow (#107)
- reject ambiguous rollup overlap and document window edges
- build rollup tiers from the first day 1h retention keeps
- count the sample at a rollup window end once
- serve rollup history correctly past raw retention (#109)
- recover logs, metrics and traces from original WAL frames
- fail closed on an unreachable object store (8a)
- atomic store install and prefix-correct read probe (8a)
- a block that never reached the bucket is not adopted
- one signal's corrupt WAL no longer costs the others
- resolve the storage backend before anything reads an index
- bound sealed, encoding and receipt-pending flushes together
- trust only blocks the catalog proves this node published
- bound the span-metrics queue and reserve before accepting traces
- redeliver Kafka trace batches rejected as overloaded
- hold RED memory until the metrics path has ingested it
- find every block that overlaps a window, not just those ending late
- retire the log and span rows a block owns, not the oldest n
- keep rows of an inline-closed block queryable until it is indexed
- list a block in the catalog before its WAL may move past it
- retire nothing until the first manifest snapshot
- refuse one-shot compaction against a bucket; document writer receipts
- prove a publishing role can write the catalog before serving
- probe publish rights on a scratch key, never the manifest
- apply transitions atomically and persist one generation at a time
- read every source through the backend, not by local path
- retire the metric rows a closed block owns, once the index holds it
- refuse a route stage instead of accepting it and dropping the logs
- advance a rule group only when ingest accepted all of its output
- reserve a receiver's queue slot before marking its batch notified
- fill a cold cache entry once, from a stream, through its own temp file
- a selector named twice no longer counts its series twice
- retire only answered blocks' exact epochs; abort a stuck ruler
- trace search tests every span before it limits the result
- a trace search says so when it left spans unread
- run ParqtelQL stages in the order written, within a row budget
- trace search stops early again; filters reach the span scan; ms=9 matches
- identify a planned block by length alone; tests leave other scans alone
- count a dataset's blocks from per-block service membership
- recover a block's services from its series table on adoption
- halt replay when a WAL segment is missing between two that exist
- check for a missing WAL segment only from the checkpoint's segment up
- halt replay on a missing WAL segment (#116)

#### Performance

- admit metric points in place (#97)
- cut transient series index allocations (#98)
- stop scheduling trace scans at the result cap (#99)
- bound range steps and fail over-budget scans instead of truncating (#100)
- build durable 5m and 1h numeric rollup tiers (#101)
- answer range queries older than raw retention from rollups (#102)
- a limited metric scan no longer holds a descriptor per planned block
- publish no longer rewrites a manifest it would leave unchanged
- one overview refresh in flight; share alert and label reads
- evict log and span rows from the head without moving the rest
- read all selectors of one metric in a single scan

#### Refactoring

- let rollup retention share the builder clock

## [0.5.0] - 2026-11-28

### Added

- **Sharded topology.** `server.role` (`all`, `writer`, `reader`, `compactor`)
  splits one process into the workloads a large deployment needs; a role that
  does not run a subsystem does not mount its routes, so a writer answers
  `404` on `/api/v1/query` instead of serving a partial view. `--role` /
  `PARQTEL_ROLE` and `--node-id` / `PARQTEL_NODE_ID` override the file. The
  chart renders the whole topology with `mode: sharded`: a writer StatefulSet
  (one PVC per pod), a reader Deployment with an HPA, and one compactor, all on
  a shared S3-compatible bucket.
- **Reader buffer fan-out.** A reader has no ingest path, so the newest seconds
  live in the writers' memory. It now fetches rows newer than its own newest
  block from every writer (`POST /internal/v1/buffer`, bearer token from
  `query.internal_auth_token`) and merges them into metric, log, trace and
  pipeline results. With no reachable writer it still answers, from the bucket
  alone.
- **L2 compaction.** After L0 → L1, a pass merges level-one blocks into
  two-hour `m_l2_` windows (at most two per pass, sharing the 16M-row budget).
  Long ranges stop scanning hundreds of one-flush blocks.
- **Scan budgets and truncation.** `query.max_scan_blocks` (default 1024) caps
  the blocks one query scans; a truncated scan returns
  `warnings: ["scan truncated to N of M blocks"]` and sets
  `X-Parqtel-Truncated: true`, and the response reports `scanned_blocks` /
  `truncated_blocks`. `query.max_concurrent_scans` replaces the fixed
  four-slot budget with `min(cpus, 8)`, and `query.compaction_scan_slots`
  (default 2) gives compaction its own slots so a merge never queues behind a
  query. Cold block footers are prefetched ahead of slot acquisition (bounded
  at 16).
- **Per-signal Kafka ingestion.** `[ingest.kafka]` now takes `logs_topic`,
  `metrics_topic` and `traces_topic` (each falling back to the legacy `topic`)
  with `format = "json"` or `"otlp_proto"`, consumed independently. An offset
  is committed only after its payload was ingested — a decode failure now
  leaves the batch for a retry instead of dropping it.
- **Scoped block ownership.** With an object store, compaction and retention
  only retire blocks this node produced, so a sharded node cannot delete a
  peer's data. Catalog publishes retry CAS races with jittered backoff and
  uploads use create-only semantics, making a duplicated publish idempotent.
- **Alerting on a reader.** `server.alert_evaluator = true` runs the alert
  evaluator on a reader, which keeps alerting off the ingest path in a sharded
  deployment.

### Changed

- `[query]` and `[server]` gained the keys above; all of them are optional and
  default to the previous behaviour, so an existing configuration file keeps
  working unchanged.

### Upgrade notes

- `mode: sharded` requires `sharding.objectStore.enabled` with a bucket, and
  `sharding.internalToken` (value or existing Secret); the chart fails the
  render otherwise. Standalone installs are untouched.
- A `reader` needs `query.writer_endpoints` to see unflushed rows; without it
  it logs a warning at startup and answers from the shared bucket only.

#### Features

- assert the release body matches the changelog section
- add L2 compaction, scan budgets and scoped block ownership
- run sharded writers, readers and compactor from one chart

## [0.4.0] - 2026-11-27

### Added

- **History-derived alert noise score.** `noise_score` is now computed from
  each instance's transitions: unacknowledged firings that resolved score high,
  acknowledged or still-firing alerts score low. It is no longer a reserved 0.
- **Dataset isolation.** `server.dataset` prefixes the metrics/logs storage
  trees, token `datasets` accept exact names or `*` globs, and a conflicting
  `X-Parqtel-Dataset` header is rejected. One process serves one dataset;
  independent datasets run as separate processes with distinct data roots.
- **Kafka JSON log consumer.** `[ingest.kafka]` polls a topic, decodes each
  message with the generic-JSON parser, writes through the normal WAL/buffer
  path, and commits the offset only after the batch is durable.
- **OIDC login and role mapping.** Optional `[auth.oidc]` adds an
  authorization-code flow at `/auth/login` and `/auth/callback`, an HttpOnly
  session cookie, JWKS/RS256 bearer validation, and role-to-scope mapping
  (`admin_role` / `write_role`; every authenticated user reads).
- **Object-store compaction and retention.** Compaction opens sources and
  deletes merged sources through `BlockStore`; retention deletes through it too.
  Catalog entries are writer-owned, so a node retires only blocks it wrote and
  deliberately dropped (retention/compaction), never another node's live data.
- **Shared object-storage catalog.** Writers publish a versioned manifest with
  a CAS update; every node polls it, adopts blocks it has not seen, and marks
  its sidecar dirty. Concurrent writers merge by block key instead of
  overwriting each other's catalog.
- **S3-compatible block upload with a bounded read cache.** `[object_store]`
  enables upload on block close and materialises cache files for Parquet seeks;
  the cache is LRU-evicted under `cache_bytes`. Local disk remains the WAL
  staging area and the default backend.
- **`BlockStore` seam with a local backend.** Scanner reads, trace reads, and
  retention deletes now go through a process-wide store; absolute block paths
  keep the previous local behavior. The server installs `LocalBlockStore` at
  startup, giving object storage a place to cache and publish blocks later.
- **Compressed block-index sidecar.** `index.json` is now a `PQZ1` zstd frame
  instead of plain JSON; plain JSON sidecars still load. On the local 130-block
  corpus the sidecar fell from 42 KB to 2.8 KB, 0.4% of Parquet bytes.
- **Two-phase trace scans.** Trace searches now read only `start_time_ns`
  and `trace_id` first, then decode attributes, events, and links for selected
  rows. This is the trace half of P1-05; log scans already used the same
  late-materialisation pattern.
- **Persisted dashboards.** `GET/POST /api/v1/dashboards`,
  `PUT/DELETE /api/v1/dashboards/{id}`, and
  `GET /api/v1/dashboards/{id}/render?start=&end=` store named panels over
  metric or log queries in `dashboards.json` and execute every panel against
  the live engine. Panels carry query text, never HTML.
- **Page-index pruning for log, metric, and trace scans.** Blocks written with
  page statistics now skip data pages wholly outside the query window before
  decoding them; blocks without a page index fall back to row-group statistics.
- **Median+MAD baseline anomaly rules.** `LearnedAnomaly` rules now query their
  configured baseline window and fire when the latest sample deviates from the
  median by more than `sensitivity` MADs, instead of silently reusing the static
  threshold. Noise scoring remains reserved.
- **Three more MCP tools.** `query_traces`, `get_storage_stats`, and
  `get_pipelines` join the seven existing tools, so an agent can inspect spans,
  cost drivers, and rule/pipeline health without falling back to raw REST.
- **Chunked NDJSON log streaming.** `GET /api/v1/logs/stream` runs the normal
  log search in 5-minute slices and streams each record as a JSON line, so a
  large range is bounded by one slice instead of the full result set.
- **Per-service stats.** `GET /api/v1/stats?dataset=<service.name>` reports
  matching block count, rows, bytes, metric count, global sidecar bytes, and
  compaction lag; the global snapshot is unchanged.
- **Per-metric series cap.** `ingest.series_limit_per_metric` (default 1M)
  refuses new label sets past the cap while existing series keep ingesting,
  and exports `parqtel_series_rejected_total{metric}`. One label explosion no
  longer degrades every metric on the node.
- **Live tail over SSE.** `GET /api/v1/logs/tail` streams buffered log rows as
  server-sent events with optional `service_name` and `body_contains` filters.
  It polls the existing memory buffer (250 ms) and requires the read scope.
- **Prometheus `remote_write`.** `POST /api/v1/write` accepts the standard
  snappy-compressed protobuf WriteRequest, converts samples to gauge points
  (ms timestamps), and writes them through the metrics ingestion path. This
  unlocks Prometheus agents/collectors that speak remote_write.
- **Generic JSON log ingest.** `POST /api/v1/ingest` accepts an object or array,
  maps timestamp/body/severity via `ingest.json_*_field`, turns the remaining
  keys into attributes, and takes the service name from
  `X-Parqtel-Service`. This is the on-ramp for applications without an OTel
  shim. Rows go through live log pipelines and the normal WAL/buffer path.
- **Append-only audit trail.** Config mutations (alert rules/routes/silences,
  recording rules, pipelines) append a JSONL record with timestamp, token
  actor, action, target, and before/after values. Webhook URLs are redacted.
  `[audit]` controls the path (default `data/audit.jsonl`) and can disable it.
- **In-process TLS.** `[server.tls]` takes a PEM certificate/key pair and serves
  the HTTP API/console over HTTPS (no plaintext listener) and OTLP gRPC over
  TLS with the same identity. Verified with a self-signed certificate; plaintext
  requests to the TLS port are rejected during the handshake.
- **Scoped bearer tokens.** Optional `[auth]` config with hashed `read`,
  `write`, and `admin` tokens. Health/readiness and the static console shell
  stay public; data routes require a matching token, ingest requires `write`,
  and mutations require `admin`. Disabled by default. The OTLP gRPC listener
  still needs a proxy/mesh boundary.
- **Rule definitions are validated and observable.** API-created recording
  rules and pipelines are validated/compiled before storage (`400` on failure),
  watcher deletes now remove the definition, and `GET /api/v1/rules/status`
  reports the registry generation, definitions, load errors, and persisted
  ruler state.
- **Recording rules execute.** `RulerScheduler` now runs in `serve`, evaluates
  `rules/recording/` groups on their intervals against the live query executor,
  and writes results through the metrics ingestion service so they share its
  WAL, buffer, and index. State is persisted under `data/ruler/state.json`;
  `alerts.recording_rules_enabled = false` disables the loop.
- **Pipelines execute on live log ingest.** YAML pipeline definitions are now
  compiled into stages with validation at load time (unknown processors,
  invalid regex, missing fields, unsupported signals) and applied to live logs
  with first-match-wins. Extracted metrics are forwarded to the metrics
  ingestion service through a bounded channel; surviving logs continue through
  the normal WAL/buffer/writer. WAL replay skips pipeline derivation so a crash
  does not duplicate derived metrics.
- **PII masker stage.** The new `masker` stage rewrites the stored log body and
  matching attributes, not just the pipeline field map. The
  `nginx-access-logs.yaml` example compiles and produces its counter and
  latency metrics; the `/health` router drops the matching rows.
- **Dedicated scan slot for alert evaluation.** Alert evaluation no longer
  competes with queries for the four-slot scan budget; it reserves its own slot
  and reports `parqtel_alert_eval_skipped_total` when a previous cycle still
  holds it.
- **Query timeout scoped to scans, ingest load shedding.** `query.timeout_secs`
  now applies only to query/log/trace/Grafana scan endpoints; a slow ingest is
  no longer reported as a query timeout. OTLP/HTTP ingest is bounded by
  `ingest.max_concurrent_requests` (default 64) and returns `429` with
  `Retry-After` when saturated. `parqtel_ingest_rejected_total` counts it.
- **Bounded in-memory query buffer.** `ingest.buffer_max_points` (default 5M
  rows) and `ingest.buffer_max_bytes` (default 2 GiB estimated) cap the
  metrics/logs/traces buffer, with `drop_oldest` or `reject_new` overflow
  policy. The writer and WAL keep acknowledged rows, so eviction shortens the
  pre-flush query window rather than losing data. New counters:
  `parqtel_buffer_points{signal}`, `parqtel_buffer_bytes`,
  `parqtel_buffer_limit_points`, `parqtel_buffer_limit_bytes`, and
  `parqtel_buffer_dropped_total{signal,reason}`.
- **Runtime configuration is persisted and gated.** Alert routes written over
  the API are saved atomically to `data/alert_routes.json`, and recording-rule
  and pipeline definitions to `rules/recording/` and `rules/pipelines/`; all
  three are reloaded at startup. Because the OSS build has no authentication,
  the mutation endpoints now return `403` unless
  `alerts.allow_runtime_updates = true`.
- **Outbound egress policy for alert delivery.** Every webhook destination —
  legacy `[alerts.notifications.routes]` and Alertmanager receivers — is
  checked immediately before the POST. The default rejects loopback, private,
  link-local, CGNAT, ULA, multicast and reserved addresses, and disables HTTP
  redirects, closing the unauthenticated SSRF path through
  `POST /api/v1/alerts/routes`. Operators with a receiver on a private network
  opt in with `[alerts.notifications.egress]` / `[alerting.routing.egress]`
  (`allow_private`, `allow_hosts`). See
  [configuration](docs/operations/configuration.md).
- **Skip index in each log block.** The Parquet footer (`parqtel.log_index`)
  holds, per granule of 4 096 rows, the time bounds, the highest severity and a
  bloom filter over the body's three-byte windows and the records' `name=value`
  attribute and resource-attribute pairs. A search reads only the granules that
  can hold a row meeting all its conditions, so a needle that occurs in one
  record touches one or two granules. A granule is skipped only when it provably
  holds no match; counts and volume buckets are unchanged. Costs about a byte per
  row.
- Log blocks also index trace and span ids; `trace_id`, `span_id`, `service`, `attr.K`
  and `res.K` equalities of a LogQL query (and bare field names, when no
  pipeline-enriched fields are in play) narrow the granules read.
- Searches that are only severity and body conditions count, bucket and rank
  matches from three columns and decode the other sixteen only for the rows they
  return.
- **Series table in each metric block.** Metric blocks are now laid out series by
  series (each in time order) and carry, in the Parquet footer
  (`parqtel.series_index`), a table of their series: labels, the rows each one
  occupies and its time bounds. At load the table becomes an inverted index
  (label name → value → series) that narrows a selector to its candidate series
  without touching a row; the candidates' row ranges become a Parquet row
  selection over the timestamp and value columns only. Labels come from the
  table, so the label, metric-name and service columns are not read. The
  matcher still judges every candidate, so a block read through its table
  returns exactly what a scan of the same block without one returns. Flushed,
  compacted and engine-written blocks all carry it; a block without a valid
  table (or one that disagrees with its row count) is scanned as before.
  `points_scanned` now counts the rows actually read.
- The memory buffer judges a metric selector once per distinct series before
  reading any buffered point, so a selector that matches nothing in the buffer
  costs nothing.
- Footer cache is bounded by bytes (192 MiB) rather than entry count, and holds
  each block's parsed series table.
- **gzip-compressed OTLP**, which the OpenTelemetry Collector's exporters send by
  default: request bodies on HTTP (limits apply to the decompressed size) and
  gRPC.
- **Alertmanager-compatible alert routing** in a new `[alerting.routing]`
  section: a hierarchical `route` tree with `=`, `!=`, `=~`, `!~` matchers,
  `continue` fan-out, `group_by` (including `"..."`) and inherited
  `group_wait` / `group_interval` / `repeat_interval`, plus `inhibit_rules`
  (`source_matchers`, `target_matchers`, `equal`). Alerts are grouped by
  route and label set, held for `group_wait`, and re-notified on new members
  (`group_interval`) or on `repeat_interval`; resolved alerts are delivered to
  receivers with `send_resolved = true`. Active groups are bounded by
  `max_active_groups`.
- **Native receivers**: Slack incoming webhooks, PagerDuty Events API v2
  (`dedup_key` per group, `trigger`/`resolve`), Microsoft Teams Adaptive Cards,
  and a generic webhook. Transient failures (`429` honoring `Retry-After`,
  `5xx`, timeouts) retry with exponential backoff and jitter; `400`/`401`/
  `403`/`404` fail immediately.
- Secrets and webhook URLs may be written as `${ENV_VAR}` or `{env:ENV_VAR}`
  so tokens stay out of the config file.
- `POST /api/v1/alerts/test_route` dry-runs a label set through the routing
  tree and reports matched routes, receivers, grouping keys, and
  silence/inhibition status; `GET /api/v1/alerts/routes` now also returns the
  configured tree with `***REDACTED***` secrets.
- `/metrics` gains `parqtel_alert_notifications_total{receiver,channel,status}`,
  `parqtel_alert_notification_duration_seconds{receiver,channel}` and
  `parqtel_alert_active_groups`.

### Changed

- **Faster builds.** The default `release` profile now uses thin LTO with 16
  codegen units — cold build 5m34s → 2m30s and a one-file relink 3m48s → 1m01s
  on 16 cores, for a +24% binary. Published release artifacts use the new
  `release-dist` profile (fat LTO, one codegen unit); `make release-dist`
  builds it locally. The `dev` profile now emits `line-tables-only` debug info.

### Fixed

- **S3 block upload used temporary names.** Uploads now happen only after the
  atomic rename, so object keys are final Parquet names and compaction can read
  them.
- **Object deletion left local staging files.** Retention/compaction now remove
  both the object and the local copy, preventing restart reconciliation from
  resurrecting retired sources.
- **Catalog manifest key was percent-encoded** (`_catalog%2Fmanifest.json`); it
  is now the normal `_catalog` directory plus `manifest.json`.
- **Ordered trace blocks lived outside the trace index directory**, so restart
  reconciliation dropped every trace entry. Trace blocks now live under
  `<data_dir>/traces`.
- **Adopted remote blocks were republished as local**, which could resurrect
  blocks another node had retired. Only blocks present on local disk are
  published.
- **Missing S3 objects now map to not-found**, so a scan skips the block instead
  of failing the query.
- **The read cache no longer evicts the block it is opening**, so a quota
  smaller than one block still serves that query.
- **Runtime image now ships `ca-certificates.crt` at the standard path**, fixing
  the S3 HTTP client startup failure in the scratch image.

### Performance

Ingest and query performance, and a set of durability and visibility fixes found
while measuring. Measurements and method are in
[docs/performance/README.md](docs/performance/README.md).

### Security

- **Two dependency advisories cleared.** `url` 2.5.4 → 2.5.9 closes
  RUSTSEC-2026-0592 (stack overflow in `Url::origin()` on nested `blob:` URLs,
  reached via `object_store`), and the `arrow`/`parquet` stack moves to 60.2.0
  for RUSTSEC-2026-0595 (bloom filters written as plaintext when writing
  encrypted Parquet). Both bump the resolver floor in `Cargo.toml`; MSRV stays
  1.88. `Security Audit` is green again.

### Documentation

- **README hero and current positioning.** Added an animated SVG hero, corrected
  the status/version, feature matrix, API surface, storage design and security
  caveats, and replaced the Mermaid architecture block with an animated SVG.
- **Configuration reference rebuilt against `parqtel-core/src/config/`.** Every
  section, key, default, validation rule and environment-variable example now
  covers server/TLS, storage, logs, ingest, Kafka, tail sampling, query, UI,
  object storage, auth/OIDC, audit, alerts/presets, legacy notifications,
  Alertmanager routing/egress, telemetry and the two explicitly inert sections.
- **New operations guides.** Object storage (S3 bucket policy, shared catalog,
  cache, failure modes), security (tokens, OIDC, TLS, datasets, audit, egress)
  and alerting (evaluation, routing, grouping, inhibition, receivers).
- **New ingestion guide.** OTLP gRPC/HTTP, generic JSON, remote_write, Kafka,
  live pipelines, RED/tail sampling, limits and verification.
- **SVG-only diagrams.** Architecture, ingestion, object storage, security,
  configuration, edge topology and alert delivery are self-contained animated
  SVG; `make docs-check` now rejects Mermaid fences.
- **Corrected stale claims** about S3 support, TLS, notification delivery,
  authentication, object-store multi-writer behaviour, log/trace projection,
  the compressed sidecar shape and profiling endpoints.

- **Comparative benchmark harness.** `scripts/bench/compare_queries.py` runs a
  per-engine query set with warmup/runs and emits p50/min/max JSON plus host
  shape; `docs/performance/comparison.md` records the method and forbids
  comparing unlike runs.
- **Edge/single-node mode documented as a product shape.** Topology,
  recommended buffer/series settings, operating checks, and explicit non-goals
  (no replication, object storage, tenants, SQL, or dashboard builder).
- **Architecture decisions recorded.** ADR 0001 defines the `BlockStore` seam
  and versioned manifest needed for object storage (explicitly not
  `StorageEngine`); ADR 0002 makes the SQL choice a measured DataFusion-vs-
  hand-rolled spike with go/no-go criteria.
- **Agent on-ramps.** `examples/agents/` has tested-shape configurations for OTel
  Collector (gRPC/HTTP), Vector, Fluent Bit, and a Filebeat→Vector path, with
  the exact endpoint and encoding each one uses.
- **Anomaly and noise claims match the binary.** The README, MCP guide,
  configuration reference, OpenAPI schema, and preset tuning notes now state
  that anomaly detection/noise scoring are not implemented in 0.3.x;
  `LearnedAnomaly` is documented as source metadata over the threshold
  condition, and `noise_score` as reserved/always `0.0`. The alerting feature
  row now also lists the routing, inhibition, grouping, silence and receiver
  capabilities that do exist.
- **Architecture diagrams** (`docs/development/diagrams.md`): ten Mermaid
  diagrams covering the system context, the crate graph, the ingest and query
  paths, the block lifecycle, the on-disk layout, admission control, the alert
  path and the three query surfaces.
- The architecture, configuration, deployment, troubleshooting, sizing,
  glossary, FAQ and best-practices documents were brought up to date with the
  L0/L1 block levels, the process-wide scan budget, the shared label-value
  dictionary, the jemalloc allocator and the current MSRV (1.88).
- The OpenAPI description now covers every registered route, including the
  pipeline search endpoint, saved searches, alert routes and silences.
- `make docs-check` validates relative links and anchors, the repository paths
  quoted in the docs, the images the docs embed, and that the OpenAPI spec and
  the Axum router describe the same endpoints. It runs as a CI job.
- **Animated architecture diagrams.** The diagram page and the README now embed
  self-contained SVG with the motion system in `docs/assets/diagrams/`: dashes
  travel along every edge, nodes breathe in a wave, subgraph frames lift, and
  sequence lifelines pulse. Declarative only (no JavaScript, no external
  assets), it animates inside an `<img>` on GitHub and stops under
  `prefers-reduced-motion: reduce`. Mermaid sources stay in
  `docs/assets/diagrams/src/` and `scripts/diagrams/build.sh` regenerates the
  SVGs.

#### Features

- add Alertmanager routing config schema, matchers, inhibition, and notifiers
- add bounded grouping dispatcher, retry worker, and routing metrics
- wire Alertmanager routing dispatcher, test_route API, and metrics
- Alertmanager-compatible routing, grouping, inhibition, and native Slack/PagerDuty/Teams receivers (#79)
- enforce outbound egress policy for receivers
- persist rule definitions and gate runtime mutations
- bound the in-memory query buffer
- compile definitions into executable stages
- execute pipelines on live log ingest
- execute recording rules against the live engine
- validate definitions and expose registry status
- add scoped HTTP bearer tokens
- add in-process TLS for HTTP and OTLP gRPC
- record configuration mutations as JSONL
- add generic JSON and Prometheus remote_write
- add SSE live tail
- cap distinct series per metric
- add per-service storage snapshot
- add chunked NDJSON result streaming
- add traces, storage stats, and pipeline tools
- add median+MAD baseline anomaly rules
- persist multi-panel dashboards and render them
- add S3 block upload and a bounded read cache
- add a CAS shared catalog for object storage
- compact and expire blocks through BlockStore
- add OIDC login and role-to-scope mapping
- add an optional Kafka JSON log consumer
- add dataset-prefixed storage and token scopes
- derive noise score from transition history
- independent two-replica mode (#81)
- make alerts explain themselves and stop noisy repeats
- suppress duplicate deliveries across restarts
- adopt the Parqtel brand palette in the console

#### Bug Fixes

- scope query timeout and shed ingest load
- give evaluation its own scan slot
- deliver each event through one routing path
- reject multi-replica deployments
- time-adjacent compaction and lookback override
- install libcurl dev headers for the librdkafka OAuthbearer build
- install libcurl4-openssl-dev in the Rust builder images
- repair upload, catalog, cache, and trace paths
- apply backpressure before dropping a page
- finish the queue backpressure change
- protect active groups and acknowledged inhibitors
- keep health responsive under load (#85)
- surface the Parqtel logo in README and console
- give the console a default time range

#### Performance

- series table and log skip index, faster ingest, exact crash recovery (#75)
- bound scans and stream metrics into 5-minute L1 blocks (#77)
- move label values to a sibling sidecar
- prune data pages with the timestamp page index
- decode attributes and links only for selected rows
- zstd-compress the block-index sidecar
- add phase 2 execution plan and benchmark
- intersect postings without intermediate vectors
- lazily materialize series labels
- read series tables without query postings
- lazy series index for cold queries (#80)
- bound memory before returning query results (#82)
- measure query phase cost (#84)
- intern replayed log and span labels (#86)
- expose per-level scan counters (#90)

#### Refactoring

- add a BlockStore seam and local backend
- add series table accessors

#### Build

- bump object_store 0.11 -> 0.14 to pick up quick-xml 0.41
- default to a thin-LTO release profile
- clear the url and parquet security advisories

## [0.3.1] - 2026-10-05

Chart and release-pipeline release. No binary behaviour changes.

### Fixed

- **Releases no longer fail on the Trivy step.** Every tag since `v0.1.0` produced
  a red release run. The failure was in Trivy's own installer, not the scan:
  `trivy-action` was unpinned, resolved v0.65.0, and its install step aborted
  before examining a single image layer. Because `github-release` needs
  `trivy-scan`, Docker Publish, Helm Publish and Sign Image all succeeded and
  published — and the GitHub Release and homebrew tap were skipped anyway.
  Trivy is now pinned to `v0.58.1`, the version the CI filesystem scan already
  runs green on every push. The SARIF upload is guarded, because
  `upload-sarif` hard-fails on an empty file and would turn "no vulnerabilities
  found" into a failed release. Scan semantics are unchanged: still report-only,
  since image findings are distroless base CVEs with no source-level remediation.
  The CI filesystem scan remains the hard gate.
- **Chart values that were silently ignored.** `wal_max_segment_bytes` and
  `wal_sync_interval_ms` were never rendered by the ConfigMap template, so
  there was no way to tune WAL segment size or fsync interval without
  hand-patching a ConfigMap that the next `helm upgrade` discards. Both are now
  rendered and settable.

### Changed

- **Probes are configurable.** `livenessProbe`, `readinessProbe` and
  `startupProbe` were hardcoded in the deployment template. On start, parqtel
  replays whatever the WAL did not flush, and that replay is proportional to
  unflushed WAL — so it is slow exactly when the pod is least healthy. The
  hardcoded startup budget was 150s; an install restarting with a large WAL
  replay exceeds it, is killed by the liveness probe mid-replay, and restarts
  with an even larger WAL. Defaults reproduce the previous values exactly, so
  upgrading changes nothing until edited, and each probe can be set to `{}` to
  disable.
- **The metrics write-ahead log is now on by default**, matching logs. It
  defaulted to off, which is the wrong default for a product that acknowledges
  writes over HTTP: without it, a crash loses up to a whole block window and the
  ingest path degrades to synchronous flushing, so an acknowledged write is not
  recoverable. Still overridable via `parqtel.ingest.walEnabled`.

## [0.3.0] - 2026-10-04

Second public beta.

### Features

- **Built-in alert preset packs.** Five ready-made packs — kubernetes-cluster,
  coredns, external-secrets, service-red and parqtel-self — are embedded in the
  binary at compile time and activated by `[alerts.presets]`
  (`mode = auto|all|off`, default `auto`; `include` wins over `exclude` with a
  warning). Activation is insert-if-absent, so user rules from `rules_dir` and
  API disables/deletes always win.
- **MCP live tools.** The `parqtel-mcp-parqtel` server now serves live data
  through real tools — PromQL (instant, absolute range, or trailing window),
  label discovery, logs, ingest rates, alerts, noise statistics and topology —
  instead of echoing parameters back. The MCP framework gains a spec-compliant
  Streamable HTTP transport (`POST/GET/DELETE /mcp`), with the legacy
  `/tools/*` routes kept as deprecated aliases.
- **Overview console.** The Overview pane is rebuilt around live signal
  rollups.
- **OpenTelemetry self-telemetry.** `parqtel-server` exports its own traces
  and SLI metrics (HTTP golden signals, ingest throughput, flush
  duration/rows, buffer saturation, RSS high-water mark) over OTLP, with
  CPU profiling endpoints under `/debug/pprof`. Configured by `telemetry.*`;
  the parqtel-self preset pack alerts on it.

### Fixes

- **The AST evaluator miscounted series and ignored result limits.**
  `execute_ast` counted one series per *point* and applied no limits, so
  `query.max_series` and `query.max_samples_per_series` were silently ignored
  for nested range selectors and most composed PromQL. It now groups points by
  fingerprint first and evaluates matchers once per distinct label set, so
  both query engines report the same `total_series_count` under the same
  configured memory bound.
- **`min()` folded the same value twice** — the fold was re-evaluated to
  produce the value it had just computed.
- **`/api/v1/label/:name/values` missed buffered series.** The in-memory
  buffer is now included.
- **gRPC and HTTP disagreed on batch size.** tonic's 4 MiB default beat
  `ingest.max_body_size` (10 MiB), so a batch that succeeded over HTTP failed
  over gRPC with an opaque `ResourceExhausted`. gRPC message limits are now
  derived from `ingest.max_body_size`.
- **Alerts evaluated over a hardcoded 300 s window.** They now use
  `query.lookback_delta_ns`, the same window an operator sees in the UI.
- **The documented `PARQTEL__SECTION__KEY` env spelling was silently
  ignored.** `Env::prefixed("PARQTEL_")` left an empty first key segment, so
  every env example in the docs had no effect; the double-underscore form now
  works (single-underscore still does).
- **MCP label matchers rejected dotted label names** via the percent-encoded
  path segment.
- **The metrics UI timeline** was corrected.
- **`compose/parqtel/Dockerfile.dev` never copied `rules/`**, so the dev image
  could not build once the preset packs were embedded.

### Configuration

New options: `storage.compression_level` and `logs.compression_level` (zstd
1–22, one shared resolver for the block writers and the compactor),
`[alerts.presets]` (`mode`, `include`, `exclude`), and `telemetry.*`
(OTLP export and profiling). Config validation now rejects a `row_group_size`
of 0 or above `max_rows_per_block` — a combination that silently disabled
row-group pruning. See
[docs/operations/configuration.md](docs/operations/configuration.md).

### Security

- Dropped vulnerable `protobuf` 2.x and `quick-xml` from the pprof feature
  set.

### Documentation

- [Argo Rollouts integration guide](docs/guides/argo-rollouts.md) with runnable
  AnalysisTemplate and canary Rollout examples.
- [PQL guide](docs/guides/pql-guide.md).
- Internal working documents pruned; user documentation refreshed against the
  current build.

### Community

- CODEOWNERS, dependabot, issue and PR templates, SECURITY.md, SUPPORT.md and
  an OSSF Scorecard workflow.

## [0.2.0] - 2026-09-15

Initial public beta.

### Performance

Query and storage work landed over 30-odd pull requests, each measured against
a running build. Full method and caveats in
[docs/performance/README.md](docs/performance/README.md).

- **Query evaluation.** Label sets are shared behind an `Arc` throughout the
  evaluator instead of being cloned per series per *step* — ~20 M string
  allocations per panel eliminated. Aggregation groups are keyed by fingerprint
  with the group's label set built once per distinct group. Step results are
  folded into the response as they are produced rather than all being retained:
  peak memory for a wide panel dropped from 168 MB to 110 MB.
- **Log and trace search.** Queries are *prepared* once per request — regexes
  and wildcards compiled, needles lowercased — rather than per row, with an
  allocation-free ASCII-case-folded substring scan. Measured 205× on a
  representative query.
- **Query parallelism.** Evaluation runs on the blocking pool, so a wide range
  query cannot starve an async worker. Four concurrent queries run ~3.5× faster
  than sequentially.
- **Block pruning.** Rows are written grouped by metric name, so a row group's
  `metric_name` and `service_name` statistics are exact. The reader uses them to
  skip row groups, plus bloom filters on the same columns. A single-metric query
  is ~12.9× faster; a service-scoped one ~4.8×.
- **Column projection.** The metrics scan reads 7 of 15 columns; a full-block
  scan is ~28 % cheaper.
- **Storage lifecycle.** Compaction covers trace blocks (previously skipped
  entirely, so they accumulated until retention deleted them), merge limits are
  configurable rather than literal, and a cycle performs a bounded number of
  merges instead of one per signal.

### Durability

- **Write-ahead log** (`parqtel-core/src/wal`), on by default. Bounds crash
  loss to `ingest.wal_sync_interval_ms` (1 s) rather than the whole block
  window (2 h by default). A torn tail from a crash mid-append is detected by
  per-record CRC and truncated on replay. Replays across metrics, logs and
  traces are verified against killed containers.
- **Durable index before WAL commit.** A flush now waits for the block index
  sidecar to be durable before committing the WAL, and fails *safe* on timeout
  by leaving the WAL uncommitted. Without this, a crash left acknowledged data
  on disk, absent from the index, and already marked recovered.
- **Self-healing block index.** At startup the index is reconciled against the
  data directory in both directions: unknown blocks are adopted from their
  Parquet footer, and entries whose file has gone are dropped.
- **Background flush.** A request that crosses the block cap is acknowledged
  once the WAL has its rows rather than after the encode. Requires a WAL; with
  `ingest.wal_enabled = false` the worker refuses to start and flushing stays
  synchronous.
- **Sharded metrics ingest.** Unrelated metrics ingest concurrently while a
  flush encodes, with the per-shard WAL order matching the writer order.

### Fixes

- **Credentials nested in an array reached the MCP audit log in the clear.**
  The parameter sanitiser recursed into arrays, but the function it called
  returns non-objects unchanged — so `[{ "token": … }]` was logged verbatim.
  Recursion now handles arrays and objects uniformly, and the sensitive-key
  list covers `authorization`, `auth`, `session`, `cookie` and `private`, which
  it previously did not.
- **The Kubernetes readiness probe did not check anything.** `/health` is a
  static `200` and was wired to liveness, readiness *and* startup, so a pod was
  marked ready while its storage was failing. Added `/ready`, which reads
  block-index metadata, and pointed readiness at it.

- **Oversized ingest batches lost half their data.** A batch larger than the
  block cap was rejected with `400 Block writer buffer is full` *after* part of
  it had been accepted. It is now split across blocks and ingested in full.
- **`max_body_size` was not honoured.** axum's 2 MB default silently beat the
  configured 10 MiB, so raising it changed nothing and large batches failed
  with an unexplained `413`.
- **Compaction discarded the label-value index.** Merged blocks were written
  with an empty dictionary, degrading `/api/v1/label/:name/values` on every
  compaction pass.
- **A query series selector could be routed incorrectly** when the selector
  matched more than one metric name.

### Configuration

New options: `ingest.rotator_shards`, `ingest.max_inflight_flushes`,
`ingest.wal_sync_mode`, `ingest.wal_sync_interval_ms`,
`ingest.wal_max_segment_bytes`, `storage.compaction_max_merge_blocks`,
`storage.compaction_max_merges_per_pass`, `server.flush_interval_secs`,
`server.alert_interval_secs`, `server.retention_interval_secs`,
`server.index_persist_interval_secs`, `server.grpc_concurrency_limit`. All
default to the previous hardcoded behaviour. See
[docs/operations/configuration.md](docs/operations/configuration.md).

### Observability

Added `parqtel_ingest_lock_wait_seconds`, `parqtel_flush_duration_seconds`,
`parqtel_flush_inflight`, `parqtel_flush_rows_total`,
`parqtel_index_lock_wait_seconds`, `parqtel_index_sidecar_bytes`,
`parqtel_index_pending_writes` and `parqtel_ingest_rotator_shards`. `/metrics`
no longer reads `/proc`.

### Known limitations

Collected in [docs/operations/known-issues.md](docs/operations/known-issues.md), with a workaround for
each. They are recorded deliberately rather than left to be discovered.

- The in-memory buffer is unbounded — there is no max size, no byte accounting
  and no eviction. Resident memory is a function of ingest rate ×
  `storage.block_duration_secs` with no ceiling. Size the container from the
  formula in `docs/operations/performance-sizing.md` until this is bounded.
- A range query evaluates steps from `start` while `ts < end`, so samples newer
  than one `step` before `end` are not visible to `/api/v1/query_range` (an
  instant query at the same `end` still sees them through the 5-minute
  lookback). Use `step <= 15` for a window ending at "now".
- Log and trace scans still decode every column; only the metrics scan is
  projected.
- No authentication or authorization. Do not expose the HTTP or OTLP ports
  publicly without a reverse proxy that provides it.

## [0.1.0] - 2026-09-04

- Initial internal release.

[Unreleased]: https://github.com/parqtel/parqtel-oss/compare/v0.7.0...HEAD
[0.7.0]: https://github.com/parqtel/parqtel-oss/compare/v0.6.3...v0.7.0
[0.6.3]: https://github.com/parqtel/parqtel-oss/compare/v0.6.2...v0.6.3
[0.6.2]: https://github.com/parqtel/parqtel-oss/compare/v0.6.1...v0.6.2
[0.6.1]: https://github.com/parqtel/parqtel-oss/compare/v0.6.0...v0.6.1
[0.6.0]: https://github.com/parqtel/parqtel-oss/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/parqtel/parqtel-oss/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/parqtel/parqtel-oss/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/parqtel/parqtel-oss/compare/v0.3.1...v0.4.0
[0.3.1]: https://github.com/parqtel/parqtel-oss/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/parqtel/parqtel-oss/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/parqtel/parqtel-oss/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/parqtel/parqtel-oss/releases/tag/v0.1.0
