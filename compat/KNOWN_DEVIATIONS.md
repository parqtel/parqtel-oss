# Known deviations from Prometheus

Every upstream statement that still fails under `lang=promql` on the pinned
Prometheus v3.16.0 corpus is listed here with its rationale. The strict upstream run
(`tests/compat`, `upstream --all`) reports 0 unexpected failures: each of its 25 FAIL rows
is a `KNOWN` entry in `tests/compat/src/upstream/mod.rs`, and an entry that starts passing
fails the run.

## Open gap (not an exception): `limitk` and `limit_ratio`

- Statements: `native_histograms.test:1240` (`count(limitk(1, metric))`).
- Parqtel does not implement the experimental `limitk`/`limit_ratio` aggregations
  (neither the parser nor the evaluator knows them), so the query errors.
- This is a real parity gap to implement, not a documented exception.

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
- `3*time()^2` reaches about 9.4e18, beyond the `round()` tolerance: `functions.test:1458`.
- `sin`/`cos` of `time()/60*2*pi()` take arguments near 1.85e8 rad, where float resolution (about
  3e-8) exceeds `round(..., 1e-14)`: `functions.test:1463`, `:1467`, `:1471`, `:1476`, `:1480`,
  `:1484`, `:1489`, `:1493`, `:1497`.

## Upstream expectation error: `sinh(10)`

- Statement: `trig_functions.test:38`.
- Upstream expects `11013.232920103324`; the exact value is `11013.2328747033934` (40-digit decimal
  check), which Parqtel returns. The expectation differs by about 4e-8 relative.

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
