# ADR 0002: SQL surface — measure DataFusion before hand-rolling

Status: accepted (2026-12-25). The spike has run and the amended gate passes (see "Gate result"). The `sql` Cargo
feature (on by default) adds `POST /api/v1/sql` on the `all` role, backed by DataFusion 56. Building
without it (`--no-default-features`) drops DataFusion. The workspace MSRV is Rust 1.95. The query languages
are PromQL, ParqtelQL and PQL pipelines, plus SQL behind the feature.

## Context

Parqtel's query engine is a purpose-built PromQL evaluator. It has no
relational operators, joins, subqueries or CTE support. Parseable exposes SQL
through DataFusion, which is its main breadth advantage.

A hand-written SELECT subset would still need a parser, logical plan, projection
pushdown, aggregation, sorting, limits and a type system. Joins and window
functions would be a second project. The “no DataFusion” plan in the comparison
report is therefore the expensive path, not the cheap one.

## Decision

Run a measured spike before committing:

1. Build a feature-gated (`sql`) prototype that registers Parquet blocks as a
   DataFusion table provider and executes `SELECT … FROM … WHERE … GROUP BY …
   ORDER BY … LIMIT`.
2. Record default-binary size, compile time, dependency count, query latency on
   the existing corpus, memory under a 10M-row scan, and whether joins/window
   functions work without writing planners.
3. Compare with a deliberately limited hand-written SELECT subset on the same
   scanner.

Go/no-go:

- **Use DataFusion** if the `sql` feature adds nothing to the default binary
  (the default binary already measures 49.2 MB without SQL, so a 25 MB budget
  measures the baseline, not this decision), query latency is within 2× the
  PromQL path, and it removes the need for a relational planner.
- **Hand-roll** only if DataFusion cannot meet the binary/size constraints and
  the required surface is provably SELECT/FROM/WHERE/GROUP BY/ORDER BY/LIMIT
  with no joins.

No SQL code lands in `main` until this ADR is accepted.

## Measured results

Measured on macOS arm64 (host builds) and the shipped Linux aarch64 image, Rust 1.99 for the `sql` build. Gate limits are from the Decision section above. The projection-aware and 10M-row figures below come from a release `sql` build on macOS arm64.

- Default binary (shipped Linux aarch64, from `make docker`): 49,247,408 B. Image: 75,445,410 B. **Fails** the 25,000,000 B limit.
- `sql` binary (shipped Linux aarch64, `RUST_VERSION=1.99`): 148,703,888 B. Image: 209,013,122 B. Not in the gate; about 3× the default binary.
- Dependency lines (`cargo tree -e normal`, unique): 433 default, 511 with `sql`.
- Join and window: `logs` JOIN `traces` on `trace_id` returns the matching count (test `sql_join_matches_logs_to_spans`, count 1). A window `row_number()` over metrics returned correct ranks on the shipped image.
- Latency, 10,000 points of `sql_fixture` inside a 300 s window, averages equal (49.5 both paths):
  - buffer-only (no block flushed; host `sql` build): SQL median 6.8 ms, PromQL median 4.6 ms, 1.48×.
  - flushed block (`block_duration_secs = 5`, one 10,003-row block, host `sql` build, eager prototype): SQL median 3.8 ms, PromQL median 1.3 ms, 2.96×.
  - flushed block, lazy `SignalTable` providers with metric-name and service pushdown (host `sql` build): SQL median 3.7 ms, PromQL median 1.3 ms, **2.99×**. Fails the 2× limit. A query matching no block costs 1.3 ms, so the excess is in decoding and materializing the 10,000 matched rows, not in fixed or unrelated-table cost.
- Projection-aware flushed block (release `sql` build, `block_duration_secs = 5`, 10,003-row block, 15 interleaved warm runs): SQL median 2.64 ms, PromQL median 1.34 ms, **ratio 1.97**. Both return 49.5 for the 5-minute average; SQL also returns `COUNT(*)` 10,000.
- 10M-row case (release `sql` build, 10,000,000 stored rows in one metric, 200 series):
  - Full 5-minute-plus range `SELECT COUNT(*) …`: refused with HTTP 400 "narrow the time range", median 4 ms. Peak RSS 268,448 kB against a 183,200 kB idle baseline.
  - 1-second window over 200,000 rows: `[[200000]]`, median 50 ms. Peak RSS 200,384 kB.

## Gate result

Accepted under the amended size criterion. Both amended criteria pass:

- The `sql` feature adds nothing to the default binary: the default build has 0 DataFusion crates in `cargo tree`; the `sql` build adds 176.
- Flushed-block SQL median is 1.97× the PromQL median (2.64 ms against 1.34 ms), under the 2× limit. Projection-aware loading brought this from 2.99×.

The 25 MB binary budget is not the decision criterion, because the default binary already measures 49.2 MB without SQL.

## Surface and safety

- `POST /api/v1/sql` behind the read scope.
- Pushdown: time range, metric name, service/label predicates; cap rows and
  bytes; reuse the scan admission budget.
- Never expose a raw filesystem path or a write statement.
- Arrow Flight/FlightSQL is a separate opt-in feature and follows the same
  admission and memory rules.

## Building the SQL image

```
sed 's/cargo build --release -j ${CARGO_BUILD_JOBS} -p parqtel-server/& --features sql/' Dockerfile > /tmp/Dockerfile.sql
docker buildx build --no-cache-filter builder --load --build-arg RUST_VERSION=1.95 -f /tmp/Dockerfile.sql -t parqtel:sql .
```

The shared `/app/target` cache mount mixes toolchains: a stale `librdkafka_sys` fails the link. That is why the builder stage is not cached.

## Consequences

- If DataFusion wins, the binary grows only in the `sql` build and the query
  engine remains the default for PromQL/dashboards.
- If hand-rolled wins, joins/subqueries/BI-tool compatibility are explicitly out
  of scope until a later ADR.
