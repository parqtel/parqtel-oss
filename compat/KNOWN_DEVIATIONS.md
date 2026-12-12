# Known deviations from Prometheus

Every upstream statement that still fails under `lang=promql` on the pinned
Prometheus v3.16.0 corpus is listed here with its rationale. The strict upstream run
(`tests/compat`, `upstream --all`) reports 0 unexpected failures: each of its FAIL rows
is a `KNOWN` entry in `tests/compat/src/upstream/mod.rs`, and an entry that starts passing
fails the run.

## Set operators and native histograms (partly fixed)

- Fixed: a set operator's membership set includes the native-histogram series of each operand, and `count` /
  `group` over `and`, `or` and `unless` count the histogram series they keep, so `count(limitk(..) and http_requests)`
  and `count(m and m)` match Prometheus (the four `limit.test` cases pass).
- Still wrong: `eval` returns a float vector, so a top-level `m and m` and `sum(m and m)` carry only the float
  series. Measured: `sum(m and m)` over one float and one histogram series is 1. Prometheus skips a group that mixes
  floats and histograms and adds a warning annotation, so it returns nothing there; Parqtel returns the float.
  `eval_hist_expr` does produce the histogram side of `and`, `or`, `unless` and `sum(m or m)` (1 series each in the
  unit test), but nothing at the top level merges it into the result. `count`, `group`, `limitk` and `limit_ratio`
  over a set operator do count the histogram series.
- `limitk` and `limit_ratio` over a selector, or over `and`, `or` or `unless`, add each native-histogram series as a
  presence-only `1.0` entry, so `sum(limitk(10, m))` adds 1 for every histogram series. `count` and `group` are
  unaffected.

## S4: the function registry generates four of its six outputs

- `crates/parqtel-query/src/lang/functions.yaml` generates, through `xtask gen-functions`:
  - the parser's function table (`lang/generated.rs`);
  - the query-builder catalog in `ui.html` (79 entries; a `ui` field on every row says whether the builder offers it,
    and 16 functions say `ui: false`);
  - the function reference table in `docs/guides/query-functions.md` (all 95 functions);
  - the `PromQLFunction` enum in `docs/api/openapi.yaml`, referenced from the `query` parameter.
  `--check` covers all four and CI runs it, so editing a generated block by hand, or adding a function without
  regenerating, fails the test job.
- Not generated from the registry: evaluator dispatch and the parity matrix.
  - The evaluator dispatches by `match name`. Tests tie each entry's `owner` and name to an evaluator that answers
    it (`every_registry_owner_dispatches_to_its_evaluator`) and each `rollup` flag to a bucket implementation.
    ADR-0001 records the decision to keep name-based dispatch.
  - The matrix comes from `compat/scripts/build_parity_matrix.py` and a separate pinned Prometheus inventory. CI runs
    its `--check` against committed evidence (it fails when the matrix is stale), with `--results compat/evidence/differential-promql-0fab581.json --upstream
    compat/evidence/upstream-promqltest-0fab581.json`; both files are committed.
- The prose sections of `query-functions.md` are still hand-written; only the reference table is generated.
- The "implemented or named in a deviation" half of S4 is covered (`compat_guards`, and the report's S4 line).

## `limit_ratio` selection (matches the oracle)

- `limit_ratio` keeps a series when `xxh64` of its labels, over `u64::MAX`, falls in the ratio, using the bytes of
  Prometheus's default (`stringlabels`) `Labels.Hash`: each label in name order as `[len][name][len][value]`.
  `limit_ratio_offset_matches_prometheus_label_hash` pins four label sets, one with a 300-byte value that uses the
  `0xFF` length form, to offsets taken from Prometheus v3.16.0's own `labels.FromStrings(..).Hash()`. The
  differential cases `exp_limit_ratio_half`, `_neg_half`, `_third`, `_rate`, `_neg_rate`, `_sum_by` and `_ops`
  compare the kept series themselves, including inputs whose metric name a function or aggregation drops (the hash
  leaves out `__name__` and Parqtel's internal drop marker there, as Prometheus has already removed the name).
- Hash choice: the oracle is built with `netgo` and `builtinassets` only (`.promu.yml`), so it runs the
  `stringlabels` encoding. A `slicelabels` or `dedupelabels` build hashes other bytes and would keep other series.

## Harness: upstream time base (`T0` shift)

Upstream data starts at Unix 0, which Parqtel rejects, so the runner maps upstream time `t` to
`T0 + t` (`T0` = 2026-01-01, about 1.77e9 s). `@` times are rebased with it. Statements whose
result depends on the absolute clock value still differ by the shift; they are harness artefacts,
not product deviations.

- `time()` inside an `@`-modified subquery sums the shifted clock: `at_modifier.test:199`, `:203`.
- `timestamp()` of an `@`-modified selector inside an `@`-modified subquery returns `T0 + t`:
  `at_modifier.test:207`, `:213`.
- `quantile_over_time(time() / 1000, ...)` gets φ ≈ 1.77e6 instead of ≈ 0.25:
  `subquery.test:170`, `:173`, `:176`, `:179`, `:182`, `:185`, `:189`.
- `ts_of_min_over_time`/`ts_of_max_over_time` return the absolute sample time (`T0 + 30.159`, want
  `30.159`): `functions.test:1591`, `:1594`.
- `year()` with no argument at upstream time 0 returns 2026, not 1970: `functions.test:1749`.
- `3*time()^2` reaches about 9.4e18, beyond the `round()` tolerance: `functions.test:1458`.
- `sin`/`cos` of `time()/60*2*pi()` take arguments near 1.85e8 rad, where float resolution (about
  3e-8) exceeds `round(..., 1e-14)`: `functions.test:1463`, `:1467`, `:1471`, `:1476`, `:1480`,
  `:1484`, `:1489`, `:1493`, `:1497`.

## Default-mode (ParQL) cases that fail by design

Under the default ParQL endpoint these cases fail; `lang=promql` passes them. The runner
(`tests/compat`, `run`) reads the IDs below and fails when the default-mode FAIL set differs.
This is an enforced list, not an exemption: a case moving in or out of it is a change to review.

- Basis: `compat/ORCHESTRATION_LOG.md:34` says the default ParQL endpoint "deliberately accepts input
  that Prometheus rejects". Line 35 records the `errors`, `stale` and `scalar` fixes as scoped to
  `promql` on purpose ("range-vector and non-scalar aggregation-parameter errors under `promql`",
  "`resultType: scalar` ... under `promql`").
- Error acceptance (ParQL accepts; PromQL returns an error): `abs_error_range_arg`,
  `ceil_error_range_arg`, `floor_error_range_arg`, `topk_error_param_order`,
  `bottomk_error_param_order`, `quantile_error_vector_phi`, `verify_mad_over_time`.
- Result type (ParQL returns `vector`; PromQL returns `scalar`): `scalar_time`,
  `scalar_happy_single_series`, `scalar_edge_multi_series_nan`.
- Bare-selector range lookback: `range_stale_gap` (ParQL returns 35 points where PromQL returns 40).

<!-- default-mode-fail-set: abs_error_range_arg bottomk_error_param_order ceil_error_range_arg floor_error_range_arg quantile_error_vector_phi range_stale_gap scalar_edge_multi_series_nan scalar_happy_single_series scalar_time topk_error_param_order verify_mad_over_time -->

## Open differential findings (harness catalog, VERIFY rows)

Measured by `compat/harness` against Prometheus v3.16.0; each is a row left at VERIFY in the matrix.

- Legacy range plan (`aggregation::downsample_plan`), default ParQL mode only: a plain selector range
  query is served by the legacy plan, which averages samples inside each `[t, t+step)` window where
  Prometheus takes the last sample within lookback (cases SAL1-SAL3). In promql mode a bare selector
  takes the AST path, and `rate`, `irate`, `increase` and `delta` take it in both modes
  (`matcher.rs` needs_ast); on that path the range-tail cases LG1-LG7 agree with Prometheus.
- `double_exponential_smoothing`, `mad_over_time` (FN2, VF_mad_over_time): the oracle runs with
  experimental functions disabled and rejects them, so no numeric comparison exists. `holt_winters`
  (FN1) is not a Prometheus v3 function; it is a ParQL-only alias.
- Rollup-served `min_over_time` / `max_over_time` on windows containing NaN: rollup buckets fold
  min/max with `f64::min`/`max`, which discards NaN, so a NaN-only window gives +/-Inf from rollups and NaN
  from raw samples. Real deviation, fix needs a NaN flag in the stored bucket.
- OTLP explicit-bucket histograms are stored as one series under the base name, and ingest also writes the
  classic `X_bucket{le}` (cumulative, `+Inf` last), `X_sum` and `X_count` series, as Prometheus's OTLP
  receiver exposes them, so `histogram_quantile(q, sum by (le) (rate(X_bucket[5m])))` and
  `{__name__=~".*_bucket"}` return data. The cost is about one extra stored series per bucket per histogram
  data point (`ingest.classic_histogram_series`, default on). Data ingested before this change has no classic
  series and is not backfilled. Exponential (native) histograms are unchanged. The upstream promqltest harness
  turns the setting off, because promqltest loads custom-bucket histograms without classic series.
  Checked end to end on a running server: four points about 5 s apart give
  `histogram_quantile(0.5, sum by (le) (rate(lat_bucket[1m])))` = 1.1667, `rate(lat_count[1m])` and
  `rate(lat_sum[1m])` non-empty, in both `promql` and the default ParQL mode. Remaining differences from
  Prometheus's translator: `le` is formatted with Rust `f64::to_string`, not Go `formatFloat`; `_sum` is always
  written, also when the OTLP point has no sum (it reads 0); the `+Inf` bucket comes from the summed bucket
  counts, not from `count`; a histogram with no explicit bounds gets no classic series, because the log
  pipeline builds those as one observation per record.
- Default ParQL mode rejects a regex `__name__` selector (`{__name__=~".*_bucket"}`) with "Metric name cannot be
  empty"; this is the legacy plan (`plan.rs`) and is the same at v0.5.1. `PARQTEL_COMPAT_LANG=promql` and
  `--query-language promql` accept it.

## `start_timestamp` is unmeasured

- Prometheus's `start_timestamp()` reads start timestamps (created times) that the OpenMetrics fixture and
  the harness do not carry. The oracle and Parqtel both return an empty result, so no case shows the
  function works. The row stays VERIFY until a case loads start timestamps.

## No `query.legacy_semantics` kill-switch (ground rule 6)

- The brief's ground rule 6 asks for a global `query.legacy_semantics = true` that restores the pre-program numbers
  for one release. It was not built: ADR-0006 stays "proposed", and the user chose to leave it to the maintainers.
- Consequence: the changes in `CHANGELOG.md` (Unreleased, "Breaking") ship with no setting to undo them. Dashboards and
  alerts that depend on the v0.5.1 `rate`, `increase`, `delta`, `timestamp()` or `limit_ratio` values must pin the
  previous release.

## S5 performance budget breached (accepted by the user)

- Evaluator queries run 1.0x to 1.7x slower than the pre-program release `9d3d076` on the same micro-benchmark
  (`crates/parqtel-query/examples/bench_eval_paths.rs`; range queries 1.2x to 1.6x, binary 1.3x, bare selector
  1.3x), against a budget of 5% p50 and 10% p99. The table and reproduction commands are in
  `compat/FINAL_REPORT.md`, section S5.
- Cause of what remains: about 11 us per `rate` step is Prometheus-correct extrapolation that the baseline did
  not compute, and the rest is allocation and label work in the range path that profiling has not yet split
  further. Window `Vec` regrowth, string-keyed match-key maps and SipHash on the evaluator's maps, found by
  profiling, are fixed.
- Trade-off: parity of name handling and of `rate` extrapolation was chosen over latency. The user accepted the
  remaining 1.2x to 1.6x as a recorded breach; it is not an exception to the budget.

## Scrape- and alert-model API endpoints (unsupported)

Parqtel does not scrape targets or run Prometheus's alert manager, so these pinned Prometheus endpoints
are not implemented. Each answers HTTP 500 with the Prometheus error envelope
`{"status":"error","errorType":"unavailable","error":"<reason>"}`, the status Prometheus uses for
`unavailable` (web/api/v1/api.go getDefaultErrorCode). The reason names the missing model.

- `/api/v1/targets`, `/api/v1/targets/metadata`, `/api/v1/scrape_pools`: no scrape targets.
- `/api/v1/alertmanagers`: alerts route through Parqtel's own alert engine, not Alertmanager.
- `/api/v1/status/walreplay`, `/api/v1/status/tsdb`: Parqtel's WAL and Parquet blocks are not the
  Prometheus TSDB these report on.

Clients that treat `unavailable` as a transient error will retry these; they should not poll them.
