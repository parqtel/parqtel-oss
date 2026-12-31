# Shared query planning and bounded execution

Status: proposed, for review. No code has changed.

## Goal

Every query route should push the same kinds of predicate into storage, report
the work it did, and stop at the same bounds. Each query language keeps its own
semantics.

## Today

| Route | Scan pushdown beyond time | Explain | Rows bounded |
|---|---|---|---|
| PromQL, ParqtelQL metrics | series matchers | yes | yes |
| `/api/v1/logs` | severity, body, attribute equality | yes | by limit |
| `/v1/traces/search` | trace ids | no | by limit |
| `/v1/correlate` | trace id, resource labels | no | by limit |
| `/v1/search` pipelines, logs | none | no | only after loading |
| `/v1/search` pipelines, metrics | none | no | only after loading each name |
| `/api/v1/sql` | metric name and service, metrics view only | no | yes |

### Defects to fix whatever the design

1. A log pipeline reads every record in range and the buffer
   (`Scanner::scan_logs` with no limit) and only then applies
   `query.max_pipeline_rows`. Memory grows with the range.
2. A metric pipeline reads every metric name, even after `filter __name__`, and
   checks `query.max_raw_samples` after each name is already loaded.
3. `/api/v1/logs/stream` has no `query.timeout_secs`. Streamed bodies (stream and
   tail) run after the timeout's cancel scope has ended.
4. Rollup reads take no scan slot and cannot be cancelled.
5. Ranked search holds a slot but its scoring loops never check for
   cancellation (from a code survey; not reproduced).
6. `/api/v1/logs/tail` matches `body_contains` case-sensitively;
   `/api/v1/logs` does not.

## Design

### One query context

Extend the existing per-query cancel flag into a context that travels the same
way (task-local, then on the scan permit): cancel flag, deadline, row and byte
budget, priority, and cost counters. A blocking task without it is a bug.

### Shared pushdown, separate row semantics

Each language lowers its filter to one typed tree (field, operator, value, and,
or, not) used **only to skip data**. The scanner derives the series filter, log
column prefilter and trace-id set from that tree in one place, replacing the
three prefilter builders and SQL's own equality matcher.

The rule already used by the log skip index applies: pushed conditions must be
necessary for the row predicate, and the language's own evaluator still decides
each row. `exact` is set only when lowering loses nothing.

The row evaluators are not merged. Missing labels, case folding, regex anchoring
and SQL null logic differ between the languages, so one evaluator would change
results.

### One scan contract

A scan request names the signal, the time range, the pushdown tree, two column
sets and an order with an optional limit:

- **requested**: the columns the caller returns or aggregates;
- **residual**: the columns its row evaluator reads.

Each block then runs in three steps:

1. Indexes and statistics give block-local candidate row ranges. They may only
   over-select.
2. Only residual columns are read for those ranges, and the language's
   evaluator produces a selection vector.
3. Only requested columns are read for the selected rows.

Row numbers and selection vectors belong to one open block and never outlive it.
Buffered and remote rows go through the same evaluator without step 1.

The log scan already does a form of this for severity and body conditions, the
metric scan selects rows by series, and the trace scan prunes by trace id. The
work is to move them behind one request type, not to write three new readers.

### Shared physical operators

Over the selected rows: newest-K by time, count and time bucketing, and grouped
aggregation. Logs, traces, pipelines and correlate use these. PromQL functions
keep their own evaluator, and SQL keeps DataFusion's operators and takes only
the scan contract.

### DataFusion stays for SQL only

[ADR 0002](adr-0002-sql-surface.md) measured SQL at 1.97 times the PromQL median
on a flushed block. Routing the other languages through it would give that up.
SQL gains the shared pushdown, including for its logs and traces views.

### Explain on every route

`explain=true` returns, from the context counters: blocks considered, pruned and
scanned; rows candidate, decoded and returned; slot wait, read and evaluate time;
and a fallback reason when an index was not used. Counts and enum values only,
never field values. The block index row count is the estimate shown beside the
actual work.

### Bounds

Rows and bytes are charged while decoding, not after. Nothing spills to disk: a
query over budget fails with HTTP 400, as SQL does now. Bulk log streams run at
low priority so they cannot take every slot from interactive queries.

## Phases

One pull request each, in this order.

| Phase | Change | Accepted when |
|---|---|---|
| 1 | The six defects above | A test per defect fails before and passes after |
| 2 | Query context and explain everywhere | Every blocking scan task is cancellable; each route reports its counters |
| 3 | Shared pushdown and the scan contract | Every route's results equal a full read of all columns and rows, including negation, missing fields, short and non-ASCII needles and buffered rows; selective queries decode fewer rows and bytes |
| 4 | Shared operators | Same parity against the current operators, with no p95 regression above 5% |
| 5 | Per-principal query limits, off by default | One saturating client does not push another's p95 past a stated bound during ingest |
| 6 | Choosing between indexes and a plain scan by measured cost | Only if phase 2 counters show a route missing its latency target |

A cost-based choice comes last because no measurement shows that the fixed
order (footer statistics, filters, indexes, scan) is wrong by enough to matter.

One has been taken for log body searches: three blocks of 60,000 records (18.9 MB
with the skip index, 18.4 MB without), read by range from an in-memory object
store. Rare matches one record, universal matches all, absent matches none. Both
columns of each pair push the predicate into the scan.

| Predicate | Cold GETs, index | Cold GETs, no index | Cold bytes, index | Cold bytes, no index |
|---|---:|---:|---:|---:|
| Rare | 7 | 18 | 4,231,157 | 18,418,353 |
| Universal | 21 | 18 | 18,911,221 | 18,418,353 |
| Absent | 6 | 18 | 3,182,581 | 18,418,353 |

A second run of the same query made no request in any case. Reading the index
loses only on the universal predicate, by one request per block and the index's
own 0.5 MB, and the scan cannot know a predicate is universal without reading it.
So phase 6 stays unbuilt. Not covered: request latency (the store is in memory),
metric and trace queries, and attribute predicates. Rerun with
`cargo test --release -p parqtel-core --test plan_cost -- --ignored --nocapture`.

The second comparison runs two plans on the same blocks. Two-pass counts and
picks rows from the filtered columns, then reads the rows it returns; single-pass
filters while decoding. The store adds 20 ms to each request and the chunk cache
holds 4 MiB, so it cannot keep what one scan reads. `tenth` is in one record in
ten; every search is for the newest `keep` matches. One run each.

| Word, keep | Cold GETs, two-pass | Cold GETs, single-pass | Cold ms, two-pass | Cold ms, single-pass |
|---|---:|---:|---:|---:|
| every record, 10 | 24 | 42 | 245 | 450 |
| every record, 10,000 | 28 | 42 | 294 | 480 |
| every record, all | 42 | 42 | 491 | 470 |
| tenth, 10 | 24 | 324 | 232 | 2,588 |
| tenth, 10,000 | 324 | 324 | 2,592 | 2,558 |

Two-pass never made more requests, so choosing between these two has nothing to
gain here. When every match is returned the two were within 5% of each other,
in either direction across two runs.

With a 4 MiB cache some searches fetched 337 MB from 19 MB of blocks: chunks were
evicted before the same scan came back to them. With the 256 MiB the default
`cache_bytes` gives, every case fetched about 19 MB, once. A small `object_store.cache_bytes`
(the chunk cache is a quarter of it) therefore costs far more than the space it
saves. Rerun with
`cargo test --release -p parqtel-core --test plan_passes -- --ignored --nocapture`.

A third trial made one decision per block: do not read a remote block's log skip
index when it cannot rule out any row (no body condition, the window holds the
block, and its recorded counts show every row passes). On three 6 MB blocks and a
severity condition every record meets, it saved nothing with the 1 MiB chunks
production uses (21 requests either way, because the index arrives with the
footer), and 3 of 111 requests with 64 KiB chunks. It was not kept.

A fourth trial is in the code. Before a scan reads a remote block it picks
one of two plans: read chunks as they are needed, or fetch the missing ones
first, one request for each contiguous run. It takes the second when the bytes
the candidate rows would leave unused are less than 256 KiB for each request
saved. The inputs are the candidate fraction from the skip index and row groups,
which chunks are already cached, and the requests each plan needs. It fetches at
most the 8 chunks one open keeps.

| Cold requests, 20 ms each | Demand reads | With the choice |
|---|---:|---:|
| newest 10, word in every record | 24 | 12 |
| newest 10, word in one record in ten | 24 | 12 |
| rare word, skip index | 7 | 7 |
| universal word, skip index | 21 | 9 |
| universal word, no skip index | 18 | 6 |

Bytes were the same in each pair. The newest-10 searches took 131 ms against
227 ms, one run each. The exchange rate is a constant, not measured from the
store, and the store in these tests had no bandwidth limit.

Metric and trace scans make the same choice over their own columns and candidate
rows (series ranges, row groups and pages). A trace scan that stops at a limit
plans only that far. `plan_signals`, one block each:

| Cold read, 20 ms a request | Demand reads | With the choice |
|---|---:|---:|
| metrics, every series | 16 | 9 |
| metrics, one series of 200 | 3 | 3 |
| traces, whole block | 7 | 3 |
| traces, 100 of 100,000 spans | 3 | 3 |
| traces, first 10 spans | 3 | 3 |

Bytes were the same in each pair.

The scans also choose between access paths elsewhere: counts from the block index
instead of rows, a cached whole block instead of range reads, range reads only
for large blocks, rollup tiers, and word indexes for ranked search. Those
are fixed rules. Only the choice of how to read a remote block weighs
cardinality, cache residency and remote cost against each other. Which index or
aggregate to use is not chosen that way, which the project brief asks for.

## Decisions needed

- Make tail matching case-insensitive? It changes results for existing clients.
- Is a "tenant" the auth token's principal? Parqtel has no tenant model, and
  phase 5 depends on this.
- Stop after phase 5 unless measurements call for phase 6?
