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
