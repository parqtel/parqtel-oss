# Known deviations from Prometheus

Every upstream statement that still fails under `lang=promql` on the pinned
Prometheus v3.16.0 corpus must be listed here with its rationale. This file is
incomplete: as of this commit the strict upstream run reports 373 unexpected
failures, and only the entries below have been investigated and classified.

## Open gap (not an exception): bare-selector `smoothed` and `anchored`

- Statements: `extended_vectors.test` `metric smoothed`, `metric offset -100 smoothed`,
  `metric @ 100 smoothed` and siblings (about 10 `status: want success got error`).
- Pinned Prometheus v3.16.0 parses `metric smoothed` and `metric[1m] smoothed`
  without error (checked with `parser.NewParser` and experimental functions on).
- Parqtel accepts the modifier only after a `[range]`, so these fail. This is a
  real parity gap to implement (modifier on `SelectorExpr`, evaluator path), not a
  documented exception. It is listed here so it is not mistaken for one.

## Open gap (not an exception): histogram-valued vectors

- Statements: `extended_vectors.test:607`, `:610`; `histograms.test:1087`, `:1149`,
  `:1176`, `:1179`, `:1182`; `native_histograms.test:1240`.
- The evaluator's instant vector holds float values only. Functions whose result
  is a native histogram (`rate`, `increase` including `smoothed`, `sum` over
  histograms, `resets`, `limitk`) have nothing to hand to `histogram_count`,
  `histogram_sum` or `histogram_quantile`, so these return an error or no series.
- This is a real parity gap being implemented (histogram-valued vectors with
  add, subtract and counter-reset handling), not a documented exception. Each
  KNOWN entry is removed as its row starts passing; the gate fails a KNOWN row that
  passes, so stale entries cannot stay.

## Harness: upstream `@` time base

- Statements: `at_modifier.test:224`, `:227`, `:230`, `:233`
  (`quantile_over_time(scalar(arg), metric[2m1s] @ 2m)` and siblings).
- Cause: the upstream file assumes data starts at Unix 0. The runner places the
  data at `T0` (2026-01-01) and leaves `@ <seconds>` as an absolute time.
- Evidence: the pinned Prometheus v3.16.0 engine returns no value for `@ 2m`
  (120 s after the epoch) on data placed at `T0`, and returns a value for the
  absolute time `T0+120`. Parqtel's `@` parsing and evaluation match Prometheus.
- Status: harness gap, not a product deviation. Fixing it requires rebasing `@`
  times in the upstream runner or running these statements at Unix 0, which
  Parqtel rejects.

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
