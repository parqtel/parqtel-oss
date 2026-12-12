# Query stack repo map (Phase 0, G0)

Entry points for the PromQL compatibility work. Paths relative to repo root.

| Layer | Crate / module | Responsibility |
|---|---|---|
| Parser | `crates/parqtel-query/src/parser.rs` (+ `parser/tests.rs`) | PromQL-flavoured parse to AST |
| AST | `crates/parqtel-query/src/ast.rs` | Expr nodes, `SeriesData` fixture type |
| Plan (legacy path) | `crates/parqtel-query/src/plan.rs` | Legacy plan path, run alongside AST evaluator |
| Evaluator | `crates/parqtel-query/src/eval/` | `mod.rs` dispatch; `calls.rs`, `functions.rs` (function table), `range_fn.rs` (range functions), `binary.rs`, `aggregation.rs`, `selectors.rs` |
| Aggregation helpers | `crates/parqtel-query/src/aggregation.rs` | Shared aggregation code |
| Matchers | `crates/parqtel-query/src/matcher.rs` | Label matcher semantics |
| Executor | `crates/parqtel-query/src/executor/` | `metrics.rs` query execution, `rollup_plan.rs` rollup path, `series.rs`, `labels.rs`, `pipeline.rs`, `logs.rs`, `traces.rs`, `correlate.rs` |
| Rollup path | `crates/parqtel-query/src/executor/rollup_plan.rs`, `crates/parqtel-core/src/storage/rollup.rs` | 5m/1h buckets; must mirror any range-function semantic change |
| Conformance corpus | `crates/parqtel-query/src/conformance.rs` | 846-line hand-derived PromQL corpus, runs AST and legacy paths |
| Remote | `crates/parqtel-query/src/remote.rs` | Remote/writer buffer fetch |
| LogQL | `crates/parqtel-query/src/logql/` | ParqtelQL (logs), out of scope for the metrics mode split |
| Pipelines | `crates/parqtel-query/src/pipeline*.rs`, `crates/parqtel-pipeline/` | PQL pipelines, recording rules |
| HTTP handlers | `crates/parqtel-server/src/handlers/query/`, `src/router.rs` | `/api/v1/query`, `/query_range`, labels, etc. |
| Alert rules | `crates/parqtel-alert/` | Alert evaluation; shares query engine |
| Config | `crates/parqtel-server/src/main.rs`, `parqtel-core` config | Figment layers; `[query]` section |
| MCP | `crates/parqtel-mcp-parqtel/` | `query_metrics` tool |
| Embedded UI | `crates/parqtel-server/src/ui.html` | Single-file console (soft budget 1000 KB gzip) |
| Benchmarks | `crates/parqtel-query/examples/bench_*.rs` | `bench_query_scan`, `bench_query_memory`, `bench_query_concurrency`, `bench_rollup_range`, `bench_label_values`, `bench_logql` |
| Docs | `docs/guides/pql-guide.md`, `docs/guides/query-functions.md`, `docs/operations/known-issues.md` | Read first per objective; not yet audited |

Oracle: the pinned version is in `compat/PROMETHEUS_VERSION`. `deploy/compose/docker-compose.yml` runs the user's demo Prometheus at `prom/prometheus:v2.54.0` on port 9091 and is not the oracle. The W7 differential runner will start its own `prom/prometheus:$(cat compat/PROMETHEUS_VERSION)` container on throwaway storage.
