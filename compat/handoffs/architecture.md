# Architecture handoff (Phase 3, ADR set)

Owner: ArchitectureReview. Scope: docs/adr/adr-0001..0006 and this file. No source edits, no commits.

## ADRs

| ADR | Decision (recommended) | Status |
|---|---|---|
| [0001](../../docs/adr/adr-0001-function-registry-codegen.md) | Registry codegen by xtask, committed output with `--check`; not `build.rs` | proposed, G2 |
| [0002](../../docs/adr/adr-0002-parser-strategy.md) | Extend the in-repo parser (one grammar, mode flag); external crate not measured | proposed, G2 |
| [0003](../../docs/adr/adr-0003-language-modes.md) | `QueryLanguage` as a parse argument; translate refuses lossy rewrites | proposed, G2 |
| [0004](../../docs/adr/adr-0004-evaluator-semantics.md) | Typed `Value` enum, plan-time offset/@ shifts, keep NaN, typed annotations | proposed, G2 |
| [0005](../../docs/adr/adr-0005-api-collisions.md) | Keep Parqtel shapes on `/api/v1/{rules,alerts}`; Prometheus shapes under `/prometheus/api/v1/` | proposed, G2 |
| [0006](../../docs/adr/adr-0006-legacy-semantics.md) | `query.legacy_semantics` default off; removed one release later; rollup fails loudly | proposed, G2 |

No ADR is accepted. The switch and the registry do not exist in the code yet; each ADR describes planned behavior.

## Parser spike (ADR-2)

- Corpus: 50 queries (`corpus50.txt` in the parser-spike scratch directory, reproduced in Appendix A).
- Oracle: Prometheus v3.16.0 `parser.NewParser(parser.Options{})`, built with GOTOOLCHAIN=go1.26.7 because the pinned `go.mod` requires Go 1.26.7.
- Parqtel AST (`parse_expr`) agrees with Prometheus on 30 of 50 (9 accept-only-parqtel, 11 reject-only-parqtel).
- Parqtel legacy (`parse_query`) agrees on 34 of 50 (12 accept-only-legacy, 4 reject-only-legacy).
- `promql-parser` 0.11.1 was not measured: the compile was stopped at Main's direction.
- Spike code is in `/tmp/parqtel-parser-spike` (outside the repo). Nothing was added to the repo.

Reproduce:
```
cd /tmp/parqtel-parser-spike/rs && CARGO_TARGET_DIR=/tmp/parqtel-parser-spike/target cargo build --release
/tmp/parqtel-parser-spike/target/release/parser_spike < /tmp/parqtel-parser-spike/corpus50.txt
cd /tmp/parqtel-parser-spike/go && GOTOOLCHAIN=go1.26.7 GOPROXY=off GOFLAGS=-mod=mod go build -o promql_oracle . && ./promql_oracle < /tmp/parqtel-parser-spike/corpus50.txt
```

## Decisions needing human review (G2)

1. Codegen mechanism: xtask over `build.rs` (ADR-1).
2. Parser: in-repo extension over an external crate. The external crate was not measured (ADR-2).
3. `parql` as the default language for the selector release (ADR-3, brief §6.2).
4. Whether `translate` refuses `label_del` and `holt_winters` instead of approximating (ADR-3).
5. Whether to replace the typed `Value` evaluator in one change (ADR-4).
6. Prefix name `/prometheus/api/v1/` and operator-side Grafana configuration (ADR-5).
7. Release number for the breaking numeric change: `0.6.0` if minor (ADR-6).
8. One-release window for `legacy_semantics`, and whether a rollup-path failure is an error (ADR-6).

## Facts not verified

- Evaluator numeric results are cited from `compat/harness/HANDOFF.md` and code reading, not re-run here.
- Grafana's datasource does not send extra query parameters: not verified (ADR-5 says so).
- Binary size and compile-time cost for each parser option were not measured.
- The `offset_ns` link: the AST evaluator sets `offset_ns: 0` at `crates/parqtel-query/src/eval/mod.rs:146`. I read the code but did not run a query.

## Appendix A: spike corpus verdicts

Columns: parqtel AST (`parse_expr`), parqtel legacy (`parse_query`), Prometheus v3.16.0 `ParseExpr` with default options.

| # | Query | parqtel AST | parqtel legacy | Prometheus v3.16.0 |
|---|---|---|---|---|
| 1 | `up` | ACCEPT | ACCEPT | ACCEPT |
| 2 | `http_requests_total{job="api",code=~"5.."}` | ACCEPT | ACCEPT | ACCEPT |
| 3 | `rate(http_requests_total[5m])` | ACCEPT | ACCEPT | ACCEPT |
| 4 | `sum by (job) (rate(http_requests_total[5m]))` | ACCEPT | ACCEPT | ACCEPT |
| 5 | `sum(rate(http_requests_total[5m])) without (instance)` | ACCEPT | ACCEPT | ACCEPT |
| 6 | `topk(3, sum by (job) (rate(x[1m])))` | ACCEPT | ACCEPT | ACCEPT |
| 7 | `histogram_quantile(0.9, sum by (le) (rate(http_request_duration_seconds_bucket[5m])))` | ACCEPT | ACCEPT | ACCEPT |
| 8 | `rate(x[5m] offset 1h)` | ACCEPT | REJECT | ACCEPT |
| 9 | `x offset 5m` | ACCEPT | ACCEPT | ACCEPT |
| 10 | `rate(x[5m] offset -1h)` | REJECT | REJECT | ACCEPT |
| 11 | `x @ 1700000000` | REJECT | ACCEPT | ACCEPT |
| 12 | `x @ start()` | REJECT | ACCEPT | ACCEPT |
| 13 | `rate(x[5m] @ end())` | REJECT | REJECT | ACCEPT |
| 14 | `rate(x[5m:1m])` | ACCEPT | REJECT | ACCEPT |
| 15 | `max_over_time(rate(x[5m])[30m:1m])` | ACCEPT | ACCEPT | ACCEPT |
| 16 | `rate(x[5m])[30m:]` | ACCEPT | ACCEPT | ACCEPT |
| 17 | `x[5m:1m] offset 10m` | ACCEPT | ACCEPT | ACCEPT |
| 18 | `a / on(job) group_left b` | ACCEPT | ACCEPT | ACCEPT |
| 19 | `a and on() b` | ACCEPT | ACCEPT | ACCEPT |
| 20 | `a or ignoring(le) b` | ACCEPT | ACCEPT | ACCEPT |
| 21 | `a > bool 2` | ACCEPT | ACCEPT | ACCEPT |
| 22 | `2 ^ 3 ^ 2` | ACCEPT | ACCEPT | ACCEPT |
| 23 | `-x` | ACCEPT | ACCEPT | ACCEPT |
| 24 | `x * (2 + 3)` | ACCEPT | ACCEPT | ACCEPT |
| 25 | `x * scalar(sum(x))` | ACCEPT | ACCEPT | ACCEPT |
| 26 | `predict_linear(x[1h], 4*3600)` | ACCEPT | ACCEPT | ACCEPT |
| 27 | `quantile_over_time(0.9, x[5m])` | ACCEPT | ACCEPT | ACCEPT |
| 28 | `label_replace(up, "dst", "$1", "src", "(.*)")` | ACCEPT | ACCEPT | ACCEPT |
| 29 | `count_values("v", x)` | ACCEPT | ACCEPT | ACCEPT |
| 30 | `time() - x` | ACCEPT | ACCEPT | ACCEPT |
| 31 | `{__name__=~"a\|b"}` | REJECT | ACCEPT | ACCEPT |
| 32 | `{"service.name"="api"}` | REJECT | ACCEPT | ACCEPT |
| 33 | `{__name__="x", "dotted.label"="y"}` | REJECT | ACCEPT | ACCEPT |
| 34 | `http_requests_total{service.name="api"}` | ACCEPT | ACCEPT | REJECT |
| 35 | `sum(x by (job))` | REJECT | ACCEPT | REJECT |
| 36 | `label_del(x, "instance")` | ACCEPT | ACCEPT | REJECT |
| 37 | `atan2(y, x)` | ACCEPT | ACCEPT | REJECT |
| 38 | `y atan2 x` | REJECT | ACCEPT | ACCEPT |
| 39 | `rate(x[300])` | REJECT | ACCEPT | ACCEPT |
| 40 | `1e3 + 0x1F` | REJECT | ACCEPT | ACCEPT |
| 41 | `up # trailing comment` | REJECT | ACCEPT | ACCEPT |
| 42 | `holt_winters(x[1h], 0.5, 0.5)` | ACCEPT | ACCEPT | REJECT |
| 43 | `double_exponential_smoothing(x[1h], 0.5, 0.5)` | ACCEPT | ACCEPT | REJECT |
| 44 | `mad_over_time(x[5m])` | ACCEPT | ACCEPT | REJECT |
| 45 | `info(up)` | ACCEPT | ACCEPT | REJECT |
| 46 | `x[5m]` | ACCEPT | ACCEPT | ACCEPT |
| 47 | `sum(` | REJECT | ACCEPT | REJECT |
| 48 | `rate(x)` | ACCEPT | ACCEPT | REJECT |
| 49 | `up{job=}` | ACCEPT | ACCEPT | REJECT |
| 50 | `foo bar` | REJECT | ACCEPT | REJECT |
