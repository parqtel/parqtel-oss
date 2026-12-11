# ADR-0004: Evaluator semantics: typed values, temporal selectors, NaN, annotations and matching

Status: proposed, for G2 review.

## Context

The evaluator cannot represent several Prometheus results. The pinned-tag harness (`compat/harness/HANDOFF.md`) and the brief's appendix A.4-A.5 list the divergences:

- Scalars are not first-class values. Binary ops special-case only a literal `Expr::Number` on either side (`crates/parqtel-query/src/eval/binary.rs:117-134`). `x * (2+3)` and `x * scalar(sum(x))` return nothing. The harness also records `pi() * v` returning empty while `2 * v` works.
- `offset` and `@` are not applied. `Expr::Range` carries `offset_ns` but the AST evaluator only sets `offset_ns: 0` (`crates/parqtel-query/src/eval/mod.rs:146`). The selector and range paths read `ctx.offset_ns` (`eval/selectors.rs:46,77`, `eval/range_fn.rs:365`), so the field exists but the parsed value never reaches it. The parser rejects `@` outright (`crates/parqtel-query/src/parser.rs:551`).
- NaN results are dropped. `range_fn.rs:198` and `:330` return `None` on NaN, so `asin(2)`, `ln(-1)` and `floor(NaN)` produce no series. Prometheus keeps `NaN` samples. The harness lists 12 functions that differ this way.
- `timestamp()` returns evaluation time (`eval/calls.rs:162`), not the sample timestamp.
- Warnings are a `Vec<String>` on the result (`crates/parqtel-query/src/models.rs:58`). There is no info/warn annotation type, so Prometheus annotations (`infos`, `warnings`) cannot be carried.

I did not run the evaluator for this ADR. The divergences are from the harness run recorded in `compat/harness/HANDOFF.md` and from reading the cited code.

## Options

### Typed values

| Option | Description | Cost |
|---|---|---|
| A. Typed `Value` enum: `Scalar(f64)`, `Vector(...)`, `Matrix(...)`, `String` (recommended) | Every node evaluates to a typed value; binary ops dispatch on operand types | Evaluator rewrite of binary and call dispatch |
| B. Keep untyped `f64` and add more literal cases | Fixes the literal case only | Still breaks `scalar(sum(x))` and any future scalar-returning call |

### Temporal selectors

| Option | Description |
|---|---|
| A. Resolve `offset` and `@` at plan time into a per-selector time shift (recommended) | Each selector gets an effective evaluation timestamp `t' = @ or ts`, then `- offset`. `start()`/`end()` resolve from the query bounds. Done before evaluation so the scanner sees the final window. |
| B. Shift at evaluation time through `ctx.offset_ns` | Already half-present, but the parse-to-context link is missing, and nested `@` would need a context per node |

### NaN

Keep NaN as a sample value and emit it. Remove the `is_nan` drops at `range_fn.rs:198,330`. A NaN result is a valid value in Prometheus. Output JSON encodes it as `"NaN"`.

### Annotations

Replace `warnings: Vec<String>` with a typed annotation list: `Info` and `Warn`, each with a message and the Prometheus category. Serialize into `warnings` and `infos` in the response envelope (`docs/querying/api.md`). Prometheus emits these for, among other cases, non-monotonic `histogram_quantile` buckets and native-histogram mixing.

### Vector-matching scope

Rewrite only the set-operator and matching paths the brief lists as P0/P1: `on()`/`ignoring()` on `and`/`or`/`unless`, `group_left`/`group_right` cardinality errors, and `by`/`without` on `topk`/`bottomk`/`quantile`/`count_values`. Leave arithmetic matching alone unless a differential test fails.

## Decision

- Typed values (option A), introduced in `eval/` as W2's first change because every P0 row depends on it.
- Temporal shifts resolved at plan time (option A), with `@` accepted by the parser and `start()`/`end()` mapped to the query bounds.
- Keep NaN samples. Delete the two `is_nan` drops once the NaN differential rows pass.
- Typed annotations replace `warnings` as one change, so the envelope is rewritten once.
- Scope the matching rewrite to the rows above.

Brief Ground Rule 6 applies: changes to numeric results go behind the Prometheus-exact default, with `query.legacy_semantics` as the kill-switch (ADR-6).

## Consequences

- `pi() * v` and `min_over_time` NaN windows change output. These must be listed as breaking in the changelog.
- Rollup paths (`storage/rollup.rs`, the `rollup_plan` executor) read the same `range_fn` code. Ground Rule 8 applies: a NaN change must be mirrored there or the rollup path must fail for the changed function.
- The `Evaluator` public surface changes (`eval/mod.rs:27`). Callers are `executor/metrics.rs` and the server handler.

## Migration and risk

- Risk: emitting NaN increases series counts in dashboards that relied on drops. Bounded by `query.max_series`.
- Risk: plan-time shift changes the scan window. The scanner must not truncate it; the `RowBudget` (`query.max_raw_samples`) still applies to decoded blocks.

## Human review

- Confirm the typed-value rewrite is one change, not incremental. This is a scope decision for G2.
- Confirm that NaN output is emitted as the string `"NaN"` in the JSON envelope, matching Prometheus.
