# PromQL semantics catalog (R3)

Oracle: Prometheus v3.16.0 (`compat/PROMETHEUS_VERSION`), checkout of the pinned tag (commit e2e28adeee2c5883d000fc82aca6008cfbf7e96d). Go citations are `path:line` inside that tree. Parqtel citations are `path:line` inside this repository.

## How the expected values were produced

Every expected output below is labelled **[SOURCE-DERIVED]**. Each is the result of the pinned v3.16.0 `promql.Engine`, executed in-process by a scratch Go test copied from `compat/harness/prom/` into the Prometheus checkout at run time. Where the arithmetic is short, the derivation from the cited function is written next to the item and matches the engine output. The producing Go function is named in each item's `source.go` field.

- Engine options: production defaults (`EnableDelayedNameRemoval=false`, experimental functions off, `EnableAtModifier`/`EnableNegativeOffset` on, `LookbackDelta=5m`, no `use-start-timestamps`), mirroring `cmd/prometheus/main.go:1030-1056`. The `promqltest.NewTestEngine` helper enables delayed name removal, `use-start-timestamps` and experimental functions; outputs differ from production only in the annotation text for `histogram_quantile` and the series order of `VM5`. The test engine was **not** used for the values here.
- Fixtures use the promqltest `load` syntax: sample `i` of a series is at `t = i * step` seconds from the Unix epoch. `_` is a missing sample, `stale` a stale marker. Evaluation times are seconds from the epoch.
- Parqtel side: the AST evaluator was executed as a library (`parqtel_query::eval::Evaluator::eval` / `eval_steps_into`, and `aggregation::downsample_plan` for the legacy path) from the crate `compat/harness/parqtel`. No parqtel server was started. Series are supplied with the metric name as the `SeriesData` key and **without** a `__name__` label; this is why name handling is judged from source (`executor/series.rs:381`) instead of from the output.
- Verdicts: `agrees` = the observed parqtel output equals the oracle on labels (ignoring `__name__`), timestamps and values (rel 1e-9, NaN==NaN); `disagrees`; `untested` = could not be executed here.
- HTTP-level facts (JSON encoding, status codes, annotations fields) are marked **[SOURCE-READ]**: derived by reading both code bases, not executed against a server.

- Experimental functions: the production engine rejects them. For gated functions (`mad_over_time`) the same case is also run with `EnableExperimentalFunctions` (`PROM_MODE=experimental`); that output is recorded as `expected_with_experimental_functions`. The verdict compares the production-default output.
- Provenance of every item in topic `verify-fn`: case id in `compat/harness/cases/cases.py`; outputs written by `compat/harness/cases/run.py` to the directory named by `HARNESS_OUT` (default: the system temp directory; never committed).

## Reproducing

```
export HARNESS_OUT="$(mktemp -d)"                          # scratch output, not under version control
export PROM_DIR="$HARNESS_OUT/prometheus"                  # or an existing v3.16.0 checkout; cloned if missing
python3 compat/harness/cases/run.py                         # runs Prometheus and parqtel on every case
python3 compat/harness/cases/gen.py --write-catalog         # rewrites this file; original sections must come out byte-identical
python3 compat/scripts/build_parity_matrix.py               # then refresh the generated parity matrix
```

## Summary

| Topic | items | agrees | disagrees | untested |
|---|---|---|---|---|
| rate / increase / delta extrapolation (`rate-extrapolation`) | 8 | 8 | 0 | 0 |
| 110% threshold boundary (`rate-extrapolation-110pct`) | 4 | 4 | 0 | 0 |
| counter resets (`counter-resets`) | 4 | 4 | 0 | 0 |
| irate / idelta with fewer than 2 samples, and reset handling (`irate-idelta`) | 5 | 5 | 0 | 0 |
| deriv and predict_linear regression (`deriv-predict`) | 11 | 11 | 0 | 0 |
| lookback delta, staleness markers and range-selector bounds (`lookback-staleness`) | 8 | 6 | 0 | 2 |
| step alignment and the range-query final step; subquery alignment (`step-alignment`) | 5 | 5 | 0 | 0 |
| NaN and Inf propagation (`nan-inf`) | 17 | 17 | 0 | 0 |
| empty-vector rules (`empty-vector`) | 14 | 14 | 0 | 0 |
| __name__ dropping per function (`name-dropping`) | 26 | 26 | 0 | 0 |
| duplicate-series errors (`duplicate-series`) | 2 | 2 | 0 | 0 |
| empty label values are missing labels (`empty-label-value`) | 1 | 1 | 0 | 0 |
| vector-matching cardinality errors (`vector-matching`) | 13 | 13 | 0 | 0 |
| regex anchoring in label_replace, label_join and selector matchers (`regex-anchoring`) | 11 | 11 | 0 | 0 |
| selector regex matchers (`regex-anchoring-selector`) | 4 | 4 | 0 | 0 |
| native-histogram mixed float/histogram handling (`native-histogram`) | 13 | 0 | 0 | 13 |
| annotations (warnings and infos) (`annotations`) | 5 | 5 | 0 | 0 |
| timestamp() (`timestamp-fn`) | 2 | 2 | 0 | 0 |
| range queries over the last window steps (`range-tail`) | 7 | 7 | 0 | 0 |
| server routing: legacy plan path vs AST engine (`legacy-plan-path`) | 3 | 0 | 3 | 0 |
| experimental functions against the oracle with experimental functions enabled (`experimental-fn`) | 7 | 7 | 0 | 0 |
| function availability (`function-gating`) | 2 | 1 | 1 | 0 |
| VERIFY functions from compat/promql-parity.yaml (`verify-fn`) | 26 | 26 | 0 | 0 |
| **total** | 198 | 179 | 4 | 15 |

Cross-cutting facts, with the evidence that carries them:

- Range-query final step. Prometheus evaluates `ts <= end` (`promql/engine.go:2060`); parqtel `while ts < end_ns` (`eval/mod.rs:142`). Items `SA1`-`SA3`.
- Instant `rate(x[5m])` in the server. A bare `rate(sel[range])` is not 'complex' (`matcher.rs:497-537`), so it takes the legacy plan path with `step_ns = None` (`handlers/query/metrics.rs:190,213-229`), and `executor/metrics.rs:468-490` returns the scanned samples unprocessed; the handler reports the last one as the value (`metrics.rs:252`). **[SOURCE-READ]**, listed as open item O1 because it was not executed.
- `__name__`. Every AST-path result loses `__name__` (`executor/series.rs:381,544-553`); Prometheus keeps it for selectors, offset/@, filter comparisons, set ops, topk/bottomk, sort, label_replace/label_join and `last_over_time`/`first_over_time`.
- Regex. Selector matchers and `label_replace` use an unanchored search (`matcher.rs:40,61`; `calls.rs:330,335`); Prometheus anchors with `^(?s:...)$`. Items `RM1`-`RM4`, `LR1`-`LR7`.
- Errors that Prometheus raises (duplicate labelset, many-to-many, multiple matches) have no parqtel counterpart; the evaluator returns series or drops them (`VM1`-`VM4`, `DS1`).
- JSON encoding of floats and timestamps (item `JF`, **[SOURCE-READ]** plus a differential run of the two formatters).


## rate / increase / delta extrapolation  (`rate-extrapolation`)

Prometheus extrapolates the sampled interval to the window edges. A boundary is extended fully only when the gap between the edge and the nearest sample is below 110% of the average sample spacing; otherwise it is extended by half the average spacing. For counters the start extension is further clamped to the time at which the counter would reach zero. `rate` divides by the range in seconds, not by the sampled interval.

Prometheus source:

- `promql/functions.go:628 extrapolatedRate (entry)`
- `promql/functions.go:717-718 durationToStart/End`
- `promql/functions.go:723-725 extrapolationThreshold = avg*1.1`
- `promql/functions.go:764-766 `durationToStart >= extrapolationThreshold` (>=, so exactly 110% truncates)`
- `promql/functions.go:770-787 durationToZero clamp (counters, first sample >= 0, resultFloat > 0)`
- `promql/functions.go:791-793 end truncation`
- `promql/functions.go:795-803 factor, `factor /= ms.Range.Seconds()` for rate`
- `promql/functions.go:1005-1018 funcDelta/funcRate/funcIncrease (isCounter,isRate flags)`

Parqtel code:

- `crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)`
- `crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs`
- `crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span`
- `crates/parqtel-query/src/eval/range_fn.rs:54-59 `delta` = last - first, no extrapolation`
- `crates/parqtel-query/src/aggregation.rs:403-427 windowed_rate (legacy plan path): slack = min((window-span)/2, span*0.1), a fixed 10% cap, no zero-point clamp, no 110% rule`

### RX1  `rate(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30 40 50 60 70 80 90`

Evaluation: instant query at t=90s.

Why it matters: window (30,90]; first sample 40 is 10s after rangeStart (<110% of 10s avg gap) so extrapolates fully to start: (50+10)/50*50/60

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate`: `{} => 1@90`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:6)']

**Parqtel observed:** `{__name__="c"} => 1@90.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: RX1
  topic: rate-extrapolation
  mode: instant
  query: rate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
      - '40'
      - '50'
      - '60'
      - '70'
      - '80'
      - '90'
  eval:
    at_s: 90
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 90
      - '1'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:6)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate
    cites:
    - promql/functions.go:628 extrapolatedRate (entry)
    - promql/functions.go:717-718 durationToStart/End
    - promql/functions.go:723-725 extrapolationThreshold = avg*1.1
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 90.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)
    - 'crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs'
    - crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span
```

### RX2  `increase(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30 40 50 60 70 80 90`

Evaluation: instant query at t=90s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate`: `{} => 60@90`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 60@90.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: RX2
  topic: rate-extrapolation
  mode: instant
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
      - '40'
      - '50'
      - '60'
      - '70'
      - '80'
      - '90'
  eval:
    at_s: 90
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 90
      - '60'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate
    cites:
    - promql/functions.go:628 extrapolatedRate (entry)
    - promql/functions.go:717-718 durationToStart/End
    - promql/functions.go:723-725 extrapolationThreshold = avg*1.1
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 90.0
        - '60'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)
    - 'crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs'
    - crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span
```

### RX3  `increase(c[60s])`

Fixture:

- `c @ 10s step: 1 11 21 31`

Evaluation: instant query at t=30s.

Why it matters: zero-point clamp: durationToZero=30*(1/30)=1s < durationToStart(5s) so start extrapolation is clamped to 1s: 30*(30+1)/30=31

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate`: `{} => 31.000000000000004@30`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 31.000000000000004@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: RX3
  topic: rate-extrapolation
  mode: instant
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '1'
      - '11'
      - '21'
      - '31'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '31.000000000000004'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate
    cites:
    - promql/functions.go:628 extrapolatedRate (entry)
    - promql/functions.go:717-718 durationToStart/End
    - promql/functions.go:723-725 extrapolationThreshold = avg*1.1
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 30.0
        - '31.000000000000004'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)
    - 'crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs'
    - crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span
```

### RX4  `increase(c[60s])`

Fixture:

- `c @ 10s step: 5 10 15 20`

Evaluation: instant query at t=30s.

Why it matters: zero point is 10s away, > half-gap start extrapolation 5s: no clamp. 15*(30+5)/30=17.5

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate`: `{} => 17.5@30`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 17.5@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: RX4
  topic: rate-extrapolation
  mode: instant
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
      - '10'
      - '15'
      - '20'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '17.5'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate
    cites:
    - promql/functions.go:628 extrapolatedRate (entry)
    - promql/functions.go:717-718 durationToStart/End
    - promql/functions.go:723-725 extrapolationThreshold = avg*1.1
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 30.0
        - '17.5'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)
    - 'crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs'
    - crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span
```

### RX5  `increase(c[60s])`

Fixture:

- `c @ 10s step: -5 0 5 10`

Evaluation: instant query at t=30s.

Why it matters: first sample negative: clamp branch skipped (Floats[0].F>=0 false)

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate`: `{} => 17.5@30`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 17.5@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: RX5
  topic: rate-extrapolation
  mode: instant
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '-5'
      - '0'
      - '5'
      - '10'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '17.5'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate
    cites:
    - promql/functions.go:628 extrapolatedRate (entry)
    - promql/functions.go:717-718 durationToStart/End
    - promql/functions.go:723-725 extrapolationThreshold = avg*1.1
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 30.0
        - '17.5'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)
    - 'crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs'
    - crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span
```


## 110% threshold boundary  (`rate-extrapolation-110pct`)

Fixture g=100,110,120,130 at t=0,10,20,30; `delta(g[60s])` evaluated just either side of the point where the gap from rangeStart to the first sample equals 110% of the 10 s average spacing (11 s). At exactly 11 s the comparison `>=` already truncates to half a gap.

Prometheus source:

- `promql/functions.go:725 extrapolationThreshold`
- `promql/functions.go:764 `>=``

Parqtel code:

- `crates/parqtel-query/src/eval/range_fn.rs:54-59 delta has no extrapolation`

### TH1  `delta(g[60s])`

Fixture:

- `g @ 10s step: 100 110 120 130`

Evaluation: instant query at t=48.9s.

Why it matters: avg sample spacing 10s, threshold 11s. rangeStart = -11.1s, first sample t=0, so the start gap is 11.1s. Gap >= 11s is truncated to half a spacing (5s); a smaller gap extends fully.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate (funcDelta)`: `{} => 40@48.9`

**Parqtel observed:** `{__name__="g"} => 40@48.9` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: TH1
  topic: rate-extrapolation-110pct
  mode: instant
  query: delta(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '100'
      - '110'
      - '120'
      - '130'
  eval:
    at_s: 48.9
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 48.9
      - '40'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate (funcDelta)
    cites:
    - promql/functions.go:725 extrapolationThreshold
    - promql/functions.go:764 `>=`
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 48.9
        - '40'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:54-59 delta has no extrapolation
```

### TH2  `delta(g[60s])`

Fixture:

- `g @ 10s step: 100 110 120 130`

Evaluation: instant query at t=49s.

Why it matters: avg sample spacing 10s, threshold 11s. rangeStart = -11s, first sample t=0, so the start gap is 11.0s. Gap >= 11s is truncated to half a spacing (5s); a smaller gap extends fully.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate (funcDelta)`: `{} => 40@49`

**Parqtel observed:** `{__name__="g"} => 40@49.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: TH2
  topic: rate-extrapolation-110pct
  mode: instant
  query: delta(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '100'
      - '110'
      - '120'
      - '130'
  eval:
    at_s: 49
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 49
      - '40'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate (funcDelta)
    cites:
    - promql/functions.go:725 extrapolationThreshold
    - promql/functions.go:764 `>=`
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 49.0
        - '40'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:54-59 delta has no extrapolation
```

### TH3  `delta(g[60s])`

Fixture:

- `g @ 10s step: 100 110 120 130`

Evaluation: instant query at t=49.1s.

Why it matters: avg sample spacing 10s, threshold 11s. rangeStart = -10.9s, first sample t=0, so the start gap is 10.9s. Gap >= 11s is truncated to half a spacing (5s); a smaller gap extends fully.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate (funcDelta)`: `{} => 45.9@49.1`

**Parqtel observed:** `{__name__="g"} => 45.9@49.1` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: TH3
  topic: rate-extrapolation-110pct
  mode: instant
  query: delta(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '100'
      - '110'
      - '120'
      - '130'
  eval:
    at_s: 49.1
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 49.1
      - '45.9'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate (funcDelta)
    cites:
    - promql/functions.go:725 extrapolationThreshold
    - promql/functions.go:764 `>=`
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 49.1
        - '45.9'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:54-59 delta has no extrapolation
```

### TH4  `delta(g[60s])`

Fixture:

- `g @ 10s step: 100 110 120 130`

Evaluation: instant query at t=50s.

Why it matters: avg sample spacing 10s, threshold 11s. rangeStart = -10s, first sample t=0, so the start gap is 10.0s. Gap >= 11s is truncated to half a spacing (5s); a smaller gap extends fully.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate (funcDelta)`: `{} => 45@50`

**Parqtel observed:** `{__name__="g"} => 45@50.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: TH4
  topic: rate-extrapolation-110pct
  mode: instant
  query: delta(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '100'
      - '110'
      - '120'
      - '130'
  eval:
    at_s: 50
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 50
      - '45'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate (funcDelta)
    cites:
    - promql/functions.go:725 extrapolationThreshold
    - promql/functions.go:764 `>=`
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 50.0
        - '45'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:54-59 delta has no extrapolation
```


## rate / increase / delta extrapolation  (`rate-extrapolation`)

Prometheus extrapolates the sampled interval to the window edges. A boundary is extended fully only when the gap between the edge and the nearest sample is below 110% of the average sample spacing; otherwise it is extended by half the average spacing. For counters the start extension is further clamped to the time at which the counter would reach zero. `rate` divides by the range in seconds, not by the sampled interval.

Prometheus source:

- `promql/functions.go:628 extrapolatedRate (entry)`
- `promql/functions.go:717-718 durationToStart/End`
- `promql/functions.go:723-725 extrapolationThreshold = avg*1.1`
- `promql/functions.go:764-766 `durationToStart >= extrapolationThreshold` (>=, so exactly 110% truncates)`
- `promql/functions.go:770-787 durationToZero clamp (counters, first sample >= 0, resultFloat > 0)`
- `promql/functions.go:791-793 end truncation`
- `promql/functions.go:795-803 factor, `factor /= ms.Range.Seconds()` for rate`
- `promql/functions.go:1005-1018 funcDelta/funcRate/funcIncrease (isCounter,isRate flags)`

Parqtel code:

- `crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)`
- `crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs`
- `crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span`
- `crates/parqtel-query/src/eval/range_fn.rs:54-59 `delta` = last - first, no extrapolation`
- `crates/parqtel-query/src/aggregation.rs:403-427 windowed_rate (legacy plan path): slack = min((window-span)/2, span*0.1), a fixed 10% cap, no zero-point clamp, no 110% rule`

### RX6  `increase(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30`

Evaluation: instant query at t=41s.

Why it matters: right edge: last sample 11s before end, >=11 so half-gap (5s) used

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate`: `{} => 35@41`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 35@41.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: RX6
  topic: rate-extrapolation
  mode: instant
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
  eval:
    at_s: 41
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 41
      - '35'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate
    cites:
    - promql/functions.go:628 extrapolatedRate (entry)
    - promql/functions.go:717-718 durationToStart/End
    - promql/functions.go:723-725 extrapolationThreshold = avg*1.1
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 41.0
        - '35'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)
    - 'crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs'
    - crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span
```

### RX7  `rate(c[60s])`

Fixture:

- `c @ 10s step: 5`

Evaluation: instant query at t=0s.

Why it matters: single sample: no result

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: RX7
  topic: rate-extrapolation
  mode: instant
  query: rate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate
    cites:
    - promql/functions.go:628 extrapolatedRate (entry)
    - promql/functions.go:717-718 durationToStart/End
    - promql/functions.go:723-725 extrapolationThreshold = avg*1.1
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)
    - 'crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs'
    - crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span
```

### RX8  `rate(c[60s])`

Fixture:

- `c @ 10s step: 5 5`

Evaluation: instant query at t=10s.

Why it matters: two equal samples: 0

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate`: `{} => 0@10`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:6)']

**Parqtel observed:** `{__name__="c"} => 0@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: RX8
  topic: rate-extrapolation
  mode: instant
  query: rate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
      - '5'
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - '0'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:6)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate
    cites:
    - promql/functions.go:628 extrapolatedRate (entry)
    - promql/functions.go:717-718 durationToStart/End
    - promql/functions.go:723-725 extrapolationThreshold = avg*1.1
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 10.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)
    - 'crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs'
    - crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span
```


## counter resets  (`counter-resets`)

`rate`/`increase` add the pre-reset value of every sample that is lower than its predecessor. `resets()` counts strict decreases (NaN compares false). `changes()` treats NaN->NaN as no change.

Prometheus source:

- `promql/functions.go:700-709 reset accumulation in extrapolatedRate`
- `promql/functions.go:2717 funcResets, :2771 `curSample.F < prevSample.F``
- `promql/functions.go:2789 funcChanges, :2824 NaN-aware inequality`

Parqtel code:

- `crates/parqtel-query/src/eval/range_fn.rs:128-135 resets: `w[1].1 < w[0].1``
- `crates/parqtel-query/src/eval/range_fn.rs:119-127 changes: plain `!=`, so NaN != NaN counts as a change`
- `crates/parqtel-query/src/eval/range_fn.rs:214-226 segment_increase handles resets`

### CR1  `increase(c[60s])`

Fixture:

- `c @ 10s step: 100 110 120 0 10 20`

Evaluation: instant query at t=50s.

Why it matters: resultFloat=20-100=-80; reset at 120->0 adds 120 => 40; sampled 50s, start gap 10s<11 so full: 40*(50+10)/50=48

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / funcResets / funcChanges`: `{} => 48@50`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 48@50.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: CR1
  topic: counter-resets
  mode: instant
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '100'
      - '110'
      - '120'
      - '0'
      - '10'
      - '20'
  eval:
    at_s: 50
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 50
      - '48'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / funcResets / funcChanges
    cites:
    - promql/functions.go:700-709 reset accumulation in extrapolatedRate
    - promql/functions.go:2717 funcResets, :2771 `curSample.F < prevSample.F`
    - promql/functions.go:2789 funcChanges, :2824 NaN-aware inequality
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 50.0
        - '48'
    cites:
    - 'crates/parqtel-query/src/eval/range_fn.rs:128-135 resets: `w[1].1 < w[0].1`'
    - 'crates/parqtel-query/src/eval/range_fn.rs:119-127 changes: plain `!=`, so NaN != NaN counts as a change'
    - crates/parqtel-query/src/eval/range_fn.rs:214-226 segment_increase handles resets
```

### CR2  `resets(x[60s])`

Fixture:

- `x @ 10s step: 1 0 2 1 0`

Evaluation: instant query at t=40s.

Why it matters: strict decrease counted: 1>0,2>1,1>0 => 3

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / funcResets / funcChanges`: `{} => 3@40`

**Parqtel observed:** `{__name__="x"} => 3@40.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: CR2
  topic: counter-resets
  mode: instant
  query: resets(x[60s])
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '0'
      - '2'
      - '1'
      - '0'
  eval:
    at_s: 40
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 40
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / funcResets / funcChanges
    cites:
    - promql/functions.go:700-709 reset accumulation in extrapolatedRate
    - promql/functions.go:2717 funcResets, :2771 `curSample.F < prevSample.F`
    - promql/functions.go:2789 funcChanges, :2824 NaN-aware inequality
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 40.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/eval/range_fn.rs:128-135 resets: `w[1].1 < w[0].1`'
    - 'crates/parqtel-query/src/eval/range_fn.rs:119-127 changes: plain `!=`, so NaN != NaN counts as a change'
    - crates/parqtel-query/src/eval/range_fn.rs:214-226 segment_increase handles resets
```

### CR3  `resets(c[60s])`

Fixture:

- `c @ 10s step: 1 0 0 NaN 1`

Evaluation: instant query at t=40s.

Why it matters: NaN comparisons are false: only 1->0 counts

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / funcResets / funcChanges`: `{} => 1@40`

**Parqtel observed:** `{__name__="c"} => 1@40.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: CR3
  topic: counter-resets
  mode: instant
  query: resets(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '1'
      - '0'
      - '0'
      - NaN
      - '1'
  eval:
    at_s: 40
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 40
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / funcResets / funcChanges
    cites:
    - promql/functions.go:700-709 reset accumulation in extrapolatedRate
    - promql/functions.go:2717 funcResets, :2771 `curSample.F < prevSample.F`
    - promql/functions.go:2789 funcChanges, :2824 NaN-aware inequality
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 40.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/range_fn.rs:128-135 resets: `w[1].1 < w[0].1`'
    - 'crates/parqtel-query/src/eval/range_fn.rs:119-127 changes: plain `!=`, so NaN != NaN counts as a change'
    - crates/parqtel-query/src/eval/range_fn.rs:214-226 segment_increase handles resets
```

### CR4  `changes(x[60s])`

Fixture:

- `x @ 10s step: 1 1 NaN NaN 2`

Evaluation: instant query at t=40s.

Why it matters: NaN->NaN not a change; 1->NaN and NaN->2 are

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / funcResets / funcChanges`: `{} => 2@40`

**Parqtel observed:** `{__name__="x"} => 2@40.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: CR4
  topic: counter-resets
  mode: instant
  query: changes(x[60s])
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '1'
      - NaN
      - NaN
      - '2'
  eval:
    at_s: 40
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 40
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / funcResets / funcChanges
    cites:
    - promql/functions.go:700-709 reset accumulation in extrapolatedRate
    - promql/functions.go:2717 funcResets, :2771 `curSample.F < prevSample.F`
    - promql/functions.go:2789 funcChanges, :2824 NaN-aware inequality
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 40.0
        - '2'
    cites:
    - 'crates/parqtel-query/src/eval/range_fn.rs:128-135 resets: `w[1].1 < w[0].1`'
    - 'crates/parqtel-query/src/eval/range_fn.rs:119-127 changes: plain `!=`, so NaN != NaN counts as a change'
    - crates/parqtel-query/src/eval/range_fn.rs:214-226 segment_increase handles resets
```


## irate / idelta with fewer than 2 samples, and reset handling  (`irate-idelta`)

`instantValue` returns nothing with fewer than two samples. `irate` substitutes the last value when the pair is a reset; `idelta` never corrects resets and may be negative.

Prometheus source:

- `promql/functions.go:1029 instantValue`
- `promql/functions.go:1046 `< 2` drop`
- `promql/functions.go:1100 zero interval drop`
- `promql/functions.go:1106-1109 reset only when isRate`
- `promql/functions.go:1020-1027 funcIrate/funcIdelta`

Parqtel code:

- `crates/parqtel-query/src/eval/range_fn.rs:32-47 irate`
- `crates/parqtel-query/src/eval/range_fn.rs:60-78 idelta applies a reset correction (`if lv >= pv { lv - pv } else { lv }`)`
- `crates/parqtel-query/src/aggregation.rs:431-439 instant_rate (legacy)`

### IR1  `irate(c[60s])`

Fixture:

- `c @ 10s step: 5`

Evaluation: instant query at t=0s.

Why it matters: <2 samples: dropped

**Expected (Prometheus) [SOURCE-DERIVED]** from `instantValue (funcIrate/funcIdelta)`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: IR1
  topic: irate-idelta
  mode: instant
  query: irate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: instantValue (funcIrate/funcIdelta)
    cites:
    - promql/functions.go:1029 instantValue
    - promql/functions.go:1046 `< 2` drop
    - promql/functions.go:1100 zero interval drop
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:32-47 irate
    - crates/parqtel-query/src/eval/range_fn.rs:60-78 idelta applies a reset correction (`if lv >= pv { lv - pv } else { lv }`)
    - crates/parqtel-query/src/aggregation.rs:431-439 instant_rate (legacy)
```

### IR2  `irate(c[60s])`

Fixture:

- `c @ 10s step: 5 9 3`

Evaluation: instant query at t=20s.

Why it matters: last pair 9->3 is a reset: result is last value 3 over 10s

**Expected (Prometheus) [SOURCE-DERIVED]** from `instantValue (funcIrate/funcIdelta)`: `{} => 0.3@20`

**Parqtel observed:** `{__name__="c"} => 0.3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: IR2
  topic: irate-idelta
  mode: instant
  query: irate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
      - '9'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '0.3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: instantValue (funcIrate/funcIdelta)
    cites:
    - promql/functions.go:1029 instantValue
    - promql/functions.go:1046 `< 2` drop
    - promql/functions.go:1100 zero interval drop
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 20.0
        - '0.3'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:32-47 irate
    - crates/parqtel-query/src/eval/range_fn.rs:60-78 idelta applies a reset correction (`if lv >= pv { lv - pv } else { lv }`)
    - crates/parqtel-query/src/aggregation.rs:431-439 instant_rate (legacy)
```

### IR3  `idelta(c[60s])`

Fixture:

- `c @ 10s step: 5 9 3`

Evaluation: instant query at t=20s.

Why it matters: idelta never applies reset handling: 3-9=-6

**Expected (Prometheus) [SOURCE-DERIVED]** from `instantValue (funcIrate/funcIdelta)`: `{} => -6@20`

**Parqtel observed:** `{__name__="c"} => -6@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: IR3
  topic: irate-idelta
  mode: instant
  query: idelta(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
      - '9'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '-6'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: instantValue (funcIrate/funcIdelta)
    cites:
    - promql/functions.go:1029 instantValue
    - promql/functions.go:1046 `< 2` drop
    - promql/functions.go:1100 zero interval drop
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 20.0
        - '-6'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:32-47 irate
    - crates/parqtel-query/src/eval/range_fn.rs:60-78 idelta applies a reset correction (`if lv >= pv { lv - pv } else { lv }`)
    - crates/parqtel-query/src/aggregation.rs:431-439 instant_rate (legacy)
```

### IR4  `idelta(c[60s])`

Fixture:

- `c @ 10s step: 5 3 9`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `instantValue (funcIrate/funcIdelta)`: `{} => 6@20`

**Parqtel observed:** `{__name__="c"} => 6@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: IR4
  topic: irate-idelta
  mode: instant
  query: idelta(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
      - '3'
      - '9'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '6'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: instantValue (funcIrate/funcIdelta)
    cites:
    - promql/functions.go:1029 instantValue
    - promql/functions.go:1046 `< 2` drop
    - promql/functions.go:1100 zero interval drop
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 20.0
        - '6'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:32-47 irate
    - crates/parqtel-query/src/eval/range_fn.rs:60-78 idelta applies a reset correction (`if lv >= pv { lv - pv } else { lv }`)
    - crates/parqtel-query/src/aggregation.rs:431-439 instant_rate (legacy)
```

### IR5  `idelta(c[60s])`

Fixture:

- `c @ 10s step: 5`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `instantValue (funcIrate/funcIdelta)`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: IR5
  topic: irate-idelta
  mode: instant
  query: idelta(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: instantValue (funcIrate/funcIdelta)
    cites:
    - promql/functions.go:1029 instantValue
    - promql/functions.go:1046 `< 2` drop
    - promql/functions.go:1100 zero interval drop
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:32-47 irate
    - crates/parqtel-query/src/eval/range_fn.rs:60-78 idelta applies a reset correction (`if lv >= pv { lv - pv } else { lv }`)
    - crates/parqtel-query/src/aggregation.rs:431-439 instant_rate (legacy)
```


## deriv and predict_linear regression  (`deriv-predict`)

Both use least-squares linear regression over float samples (Kahan-summed). `deriv` anchors at the first sample; `predict_linear` anchors at the evaluation timestamp, so the intercept is the fitted value at eval time. Constant Y short-circuits to slope 0; constant +/-Inf returns NaN.

Prometheus source:

- `promql/functions.go:2307 linearRegression`
- `promql/functions.go:2318-2336 constY short-circuit`
- `promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T`
- `promql/functions.go:2378 funcPredictLinear, :2395 anchor at enh.Ts`

Parqtel code:

- `crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression`
- `crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0`
- `crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression`

### DV1  `deriv(g[60s])`

Fixture:

- `g @ 10s step: 0 10 20 30`

Evaluation: instant query at t=30s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDeriv -> linearRegression`: `{} => 1@30`

**Parqtel observed:** `{__name__="g"} => 1@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DV1
  topic: deriv-predict
  mode: instant
  query: deriv(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDeriv -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 30.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### DV2  `deriv(g[60s])`

Fixture:

- `g @ 10s step: 1 3 2 4`

Evaluation: instant query at t=30s.

Why it matters: OLS slope: cov=190-60*10/4=40, var=1400-60^2/4=500 => 0.08 (endpoint slope would be 0.1)

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDeriv -> linearRegression`: `{} => 0.08@30`

**Parqtel observed:** `{__name__="g"} => 0.08@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DV2
  topic: deriv-predict
  mode: instant
  query: deriv(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '1'
      - '3'
      - '2'
      - '4'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '0.08'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDeriv -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 30.0
        - '0.08'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### DV3  `deriv(g[60s])`

Fixture:

- `g @ 10s step: 5`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDeriv -> linearRegression`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DV3
  topic: deriv-predict
  mode: instant
  query: deriv(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '5'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDeriv -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### DV4  `deriv(g[60s])`

Fixture:

- `g @ 10s step: 7 7 7`

Evaluation: instant query at t=20s.

Why it matters: constant y short-circuits to slope 0

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDeriv -> linearRegression`: `{} => 0@20`

**Parqtel observed:** `{__name__="g"} => 0@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DV4
  topic: deriv-predict
  mode: instant
  query: deriv(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '7'
      - '7'
      - '7'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDeriv -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 20.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### DV5  `deriv(g[60s])`

Fixture:

- `g @ 10s step: Inf Inf`

Evaluation: instant query at t=10s.

Why it matters: constant +Inf returns NaN

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDeriv -> linearRegression`: `{} => NaN@10`

**Parqtel observed:** `{__name__="g"} => NaN@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DV5
  topic: deriv-predict
  mode: instant
  query: deriv(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - Inf
      - Inf
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDeriv -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 10.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### DV6  `deriv(g[60s])`

Fixture:

- `g @ 10s step: 1 Inf Inf`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDeriv -> linearRegression`: `{} => NaN@20`

**Parqtel observed:** `{__name__="g"} => NaN@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DV6
  topic: deriv-predict
  mode: instant
  query: deriv(g[60s])
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '1'
      - Inf
      - Inf
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDeriv -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 20.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### PL1  `predict_linear(g[60s], 60)`

Fixture:

- `g @ 10s step: 0 10 20 30`

Evaluation: instant query at t=30s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcPredictLinear -> linearRegression`: `{} => 90@30`

**Parqtel observed:** `{__name__="g"} => 90@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: PL1
  topic: deriv-predict
  mode: instant
  query: predict_linear(g[60s], 60)
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '90'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcPredictLinear -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 30.0
        - '90'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### PL2  `predict_linear(g[60s], 0)`

Fixture:

- `g @ 10s step: 1 3 2 4`

Evaluation: instant query at t=30s.

Why it matters: intercept evaluated at eval time 30: 2.5+0.08*15=3.7

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcPredictLinear -> linearRegression`: `{} => 3.7@30`

**Parqtel observed:** `{__name__="g"} => 3.7@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: PL2
  topic: deriv-predict
  mode: instant
  query: predict_linear(g[60s], 0)
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '1'
      - '3'
      - '2'
      - '4'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '3.7'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcPredictLinear -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 30.0
        - '3.7'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### PL3  `predict_linear(g[60s], 0)`

Fixture:

- `g @ 10s step: 1 3 2 4`

Evaluation: instant query at t=40s.

Why it matters: same 4 samples, intercept at t=40: 2.5+0.08*25=4.5

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcPredictLinear -> linearRegression`: `{} => 4.5@40`

**Parqtel observed:** `{__name__="g"} => 4.5@40.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: PL3
  topic: deriv-predict
  mode: instant
  query: predict_linear(g[60s], 0)
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '1'
      - '3'
      - '2'
      - '4'
  eval:
    at_s: 40
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 40
      - '4.5'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcPredictLinear -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 40.0
        - '4.5'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### PL4  `predict_linear(g[60s], 30+30)`

Fixture:

- `g @ 10s step: 0 10 20 30`

Evaluation: instant query at t=30s.

Why it matters: scalar expression as horizon

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcPredictLinear -> linearRegression`: `{} => 90@30`

**Parqtel observed:** `{__name__="g"} => 90@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: PL4
  topic: deriv-predict
  mode: instant
  query: predict_linear(g[60s], 30+30)
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '90'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcPredictLinear -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 30.0
        - '90'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```

### PL5  `predict_linear(g[60s], 60)`

Fixture:

- `g @ 10s step: 1 1 1 1`

Evaluation: instant query at t=30s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcPredictLinear -> linearRegression`: `{} => 1@30`

**Parqtel observed:** `{__name__="g"} => 1@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: PL5
  topic: deriv-predict
  mode: instant
  query: predict_linear(g[60s], 60)
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '1'
      - '1'
      - '1'
      - '1'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcPredictLinear -> linearRegression
    cites:
    - promql/functions.go:2307 linearRegression
    - promql/functions.go:2318-2336 constY short-circuit
    - promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 30.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression
    - 'crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0'
    - crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression
```


## lookback delta, staleness markers and range-selector bounds  (`lookback-staleness`)

An instant selector returns the newest sample with `t > evalTime - lookback` (exclusive at the far edge). A stale marker (NaN with bits 0x7ff0000000000002) at or before the eval time hides the series. A range selector is left-open: `(t-range, t]`.

Prometheus source:

- `promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found`
- `promql/engine.go:3388 value.IsStaleNaN`
- `model/value/value.go:31-34 IsStaleNaN`
- `promql/engine.go:3580 `floats[drop].T <= mint` (matrix window is left-open)`
- `promql/engine.go:1496-1516 selector time range: start -= lookback - 1ms`

Parqtel code:

- `crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)`
- `crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)`
- `no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)`

### LB1  `m`

Fixture:

- `m @ 10s step: 1`

Evaluation: instant query at t=299s.

Why it matters: sample 299s old: inside 5m

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.vectorSelectorSingle`: `{__name__="m"} => 1@299`

**Parqtel observed:** `{__name__="m"} => 1@299.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: LB1
  topic: lookback-staleness
  mode: instant
  query: m
  fixture:
    series:
    - name: m
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 299
  expected:
    type: vector
    result:
    - metric:
        __name__: m
      value:
      - 299
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.vectorSelectorSingle
    cites:
    - promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found
    - promql/engine.go:3388 value.IsStaleNaN
    - model/value/value.go:31-34 IsStaleNaN
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: m
        value:
        - 299.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)
    - crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)
    - 'no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)'
```

### LB2  `m`

Fixture:

- `m @ 10s step: 1`

Evaluation: instant query at t=300s.

Why it matters: sample exactly lookback old: excluded (t <= refTime-lookback)

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.vectorSelectorSingle`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: LB2
  topic: lookback-staleness
  mode: instant
  query: m
  fixture:
    series:
    - name: m
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 300
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.vectorSelectorSingle
    cites:
    - promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found
    - promql/engine.go:3388 value.IsStaleNaN
    - model/value/value.go:31-34 IsStaleNaN
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result: []
    cites:
    - crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)
    - crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)
    - 'no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)'
```

### LB3  `m`

Fixture:

- `m @ 10s step: 1`

Evaluation: instant query at t=301s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.vectorSelectorSingle`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: LB3
  topic: lookback-staleness
  mode: instant
  query: m
  fixture:
    series:
    - name: m
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 301
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.vectorSelectorSingle
    cites:
    - promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found
    - promql/engine.go:3388 value.IsStaleNaN
    - model/value/value.go:31-34 IsStaleNaN
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result: []
    cites:
    - crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)
    - crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)
    - 'no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)'
```

### LB4  `m`

Fixture:

- `m @ 10s step: 1`

Evaluation: instant query at t=299.999s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.vectorSelectorSingle`: `{__name__="m"} => 1@299.999`

**Parqtel observed:** `{__name__="m"} => 1@299.999` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: LB4
  topic: lookback-staleness
  mode: instant
  query: m
  fixture:
    series:
    - name: m
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 299.999
  expected:
    type: vector
    result:
    - metric:
        __name__: m
      value:
      - 299.999
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.vectorSelectorSingle
    cites:
    - promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found
    - promql/engine.go:3388 value.IsStaleNaN
    - model/value/value.go:31-34 IsStaleNaN
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: m
        value:
        - 299.999
        - '1'
    cites:
    - crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)
    - crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)
    - 'no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)'
```

### ST1  `m`

Fixture:

- `m @ 10s step: 1 _ stale 4`

Evaluation: instant query at t=20s.

Why it matters: stale marker at t=20 hides the series at 20 even though a 1 is within lookback

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.vectorSelectorSingle (value.IsStaleNaN)`: `(empty)`

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: ST1
  topic: lookback-staleness
  mode: instant
  query: m
  fixture:
    series:
    - name: m
      labels: {}
      step_s: 10
      values:
      - '1'
      - _
      - stale
      - '4'
  eval:
    at_s: 20
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.vectorSelectorSingle (value.IsStaleNaN)
    cites:
    - promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found
    - promql/engine.go:3388 value.IsStaleNaN
    - model/value/value.go:31-34 IsStaleNaN
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)
    - crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)
    - 'no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)'
```

### ST2  `m`

Fixture:

- `m @ 10s step: 1 _ stale 4`

Evaluation: range query start=0s end=40s step=10s.

Why it matters: range: points at 0,10 (=1), 20 absent, 30,40 (=4)

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.vectorSelectorSingle (value.IsStaleNaN)`: `{__name__="m"} => 1@0 1@10 4@30 4@40`

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: ST2
  topic: lookback-staleness
  mode: range
  query: m
  fixture:
    series:
    - name: m
      labels: {}
      step_s: 10
      values:
      - '1'
      - _
      - stale
      - '4'
  eval:
    start_s: 0
    end_s: 40
    step_s: 10
  expected:
    type: matrix
    result:
    - metric:
        __name__: m
      values:
      - - 0
        - '1'
      - - 10
        - '1'
      - - 30
        - '4'
      - - 40
        - '4'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.vectorSelectorSingle (value.IsStaleNaN)
    cites:
    - promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found
    - promql/engine.go:3388 value.IsStaleNaN
    - model/value/value.go:31-34 IsStaleNaN
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)
    - crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)
    - 'no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)'
```

### WB1  `count_over_time(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30 40 50 60`

Evaluation: instant query at t=60s.

Why it matters: range selector is left-open (mint, maxt]: sample at t=0 excluded

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.matrixIterSlice / funcCountOverTime`: `{} => 6@60`

**Parqtel observed:** `{__name__="c"} => 6@60.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: WB1
  topic: lookback-staleness
  mode: instant
  query: count_over_time(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
      - '40'
      - '50'
      - '60'
  eval:
    at_s: 60
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 60
      - '6'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.matrixIterSlice / funcCountOverTime
    cites:
    - promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found
    - promql/engine.go:3388 value.IsStaleNaN
    - model/value/value.go:31-34 IsStaleNaN
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 60.0
        - '6'
    cites:
    - crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)
    - crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)
    - 'no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)'
```

### WB2  `count_over_time(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30 40 50 60`

Evaluation: instant query at t=59s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.matrixIterSlice / funcCountOverTime`: `{} => 6@59`

**Parqtel observed:** `{__name__="c"} => 6@59.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: WB2
  topic: lookback-staleness
  mode: instant
  query: count_over_time(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
      - '40'
      - '50'
      - '60'
  eval:
    at_s: 59
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 59
      - '6'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.matrixIterSlice / funcCountOverTime
    cites:
    - promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found
    - promql/engine.go:3388 value.IsStaleNaN
    - model/value/value.go:31-34 IsStaleNaN
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 59.0
        - '6'
    cites:
    - crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)
    - crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)
    - 'no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)'
```


## step alignment and the range-query final step; subquery alignment  (`step-alignment`)

Range evaluation visits `start, start+step, ...` while `ts <= end`. Subquery timestamps are aligned to absolute multiples of the subquery step.

Prometheus source:

- `promql/engine.go:1970 numSteps = (end-start)/interval + 1`
- `promql/engine.go:2060 `for ts := start; ts <= end; ts += interval``
- `promql/engine.go:2524-2535 subqueryEvaluationTimes (subqStart aligned to subqInterval multiples)`

Parqtel code:

- `crates/parqtel-query/src/eval/mod.rs:142 `while ts < end_ns` (exclusive: the final step is never evaluated)`
- `crates/parqtel-query/src/eval/selectors.rs:124-125 subquery starts at `window_start + step`, not aligned to a multiple of the step`
- `crates/parqtel-query/src/aggregation.rs:326,351 legacy path windows `[current, current+step)` averaged`

### SA1  `x`

Fixture:

- `x @ 10s step: 1 2 3 4 5`

Evaluation: range query start=0s end=35s step=15s.

Why it matters: end not on grid: last step 30

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.rangeEval / subqueryEvaluationTimes`: `{__name__="x"} => 1@0 2@15 4@30`

**Parqtel observed:** `{__name__="x"} => 1@0.0 2@15.0 4@30.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: SA1
  topic: step-alignment
  mode: range
  query: x
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '5'
  eval:
    start_s: 0
    end_s: 35
    step_s: 15
  expected:
    type: matrix
    result:
    - metric:
        __name__: x
      values:
      - - 0
        - '1'
      - - 15
        - '2'
      - - 30
        - '4'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.rangeEval / subqueryEvaluationTimes
    cites:
    - promql/engine.go:1970 numSteps = (end-start)/interval + 1
    - promql/engine.go:2060 `for ts := start; ts <= end; ts += interval`
    - promql/engine.go:2524-2535 subqueryEvaluationTimes (subqStart aligned to subqInterval multiples)
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: x
        values:
        - - 0.0
          - '1'
        - - 15.0
          - '2'
        - - 30.0
          - '4'
    cites:
    - 'crates/parqtel-query/src/eval/mod.rs:142 `while ts < end_ns` (exclusive: the final step is never evaluated)'
    - crates/parqtel-query/src/eval/selectors.rs:124-125 subquery starts at `window_start + step`, not aligned to a multiple of the step
    - crates/parqtel-query/src/aggregation.rs:326,351 legacy path windows `[current, current+step)` averaged
```

### SA2  `x`

Fixture:

- `x @ 10s step: 1 2 3 4 5`

Evaluation: range query start=0s end=40s step=20s.

Why it matters: end on grid: final step 40 is included (ts <= end)

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.rangeEval / subqueryEvaluationTimes`: `{__name__="x"} => 1@0 3@20 5@40`

**Parqtel observed:** `{__name__="x"} => 1@0.0 3@20.0 5@40.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: SA2
  topic: step-alignment
  mode: range
  query: x
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '5'
  eval:
    start_s: 0
    end_s: 40
    step_s: 20
  expected:
    type: matrix
    result:
    - metric:
        __name__: x
      values:
      - - 0
        - '1'
      - - 20
        - '3'
      - - 40
        - '5'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.rangeEval / subqueryEvaluationTimes
    cites:
    - promql/engine.go:1970 numSteps = (end-start)/interval + 1
    - promql/engine.go:2060 `for ts := start; ts <= end; ts += interval`
    - promql/engine.go:2524-2535 subqueryEvaluationTimes (subqStart aligned to subqInterval multiples)
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: x
        values:
        - - 0.0
          - '1'
        - - 20.0
          - '3'
        - - 40.0
          - '5'
    cites:
    - 'crates/parqtel-query/src/eval/mod.rs:142 `while ts < end_ns` (exclusive: the final step is never evaluated)'
    - crates/parqtel-query/src/eval/selectors.rs:124-125 subquery starts at `window_start + step`, not aligned to a multiple of the step
    - crates/parqtel-query/src/aggregation.rs:326,351 legacy path windows `[current, current+step)` averaged
```

### SA3  `x`

Fixture:

- `x @ 10s step: 1 2 3 4 5`

Evaluation: range query start=0s end=40s step=40s.

Why it matters: single step plus end

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.rangeEval / subqueryEvaluationTimes`: `{__name__="x"} => 1@0 5@40`

**Parqtel observed:** `{__name__="x"} => 1@0.0 5@40.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: SA3
  topic: step-alignment
  mode: range
  query: x
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '5'
  eval:
    start_s: 0
    end_s: 40
    step_s: 40
  expected:
    type: matrix
    result:
    - metric:
        __name__: x
      values:
      - - 0
        - '1'
      - - 40
        - '5'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.rangeEval / subqueryEvaluationTimes
    cites:
    - promql/engine.go:1970 numSteps = (end-start)/interval + 1
    - promql/engine.go:2060 `for ts := start; ts <= end; ts += interval`
    - promql/engine.go:2524-2535 subqueryEvaluationTimes (subqStart aligned to subqInterval multiples)
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: x
        values:
        - - 0.0
          - '1'
        - - 40.0
          - '5'
    cites:
    - 'crates/parqtel-query/src/eval/mod.rs:142 `while ts < end_ns` (exclusive: the final step is never evaluated)'
    - crates/parqtel-query/src/eval/selectors.rs:124-125 subquery starts at `window_start + step`, not aligned to a multiple of the step
    - crates/parqtel-query/src/aggregation.rs:326,351 legacy path windows `[current, current+step)` averaged
```

### SA4  `sum_over_time(vector(time())[30s:10s])`

Fixture:

- `x @ 10s step: 1 2 3 4 5`

Evaluation: instant query at t=34s.

Why it matters: subquery steps align to absolute multiples of 10s: 10,20,30

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.rangeEval / subqueryEvaluationTimes`: `{} => 60@34`

**Parqtel observed:** `{} => 60@34.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: SA4
  topic: step-alignment
  mode: instant
  query: sum_over_time(vector(time())[30s:10s])
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '5'
  eval:
    at_s: 34
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 34
      - '60'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.rangeEval / subqueryEvaluationTimes
    cites:
    - promql/engine.go:1970 numSteps = (end-start)/interval + 1
    - promql/engine.go:2060 `for ts := start; ts <= end; ts += interval`
    - promql/engine.go:2524-2535 subqueryEvaluationTimes (subqStart aligned to subqInterval multiples)
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 34.0
        - '60'
    cites:
    - 'crates/parqtel-query/src/eval/mod.rs:142 `while ts < end_ns` (exclusive: the final step is never evaluated)'
    - crates/parqtel-query/src/eval/selectors.rs:124-125 subquery starts at `window_start + step`, not aligned to a multiple of the step
    - crates/parqtel-query/src/aggregation.rs:326,351 legacy path windows `[current, current+step)` averaged
```

### SA5  `sum_over_time(vector(time())[30s:10s])`

Fixture:

- `x @ 10s step: 1 2 3 4 5`

Evaluation: instant query at t=30s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.rangeEval / subqueryEvaluationTimes`: `{} => 60@30`

**Parqtel observed:** `{} => 60@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: SA5
  topic: step-alignment
  mode: instant
  query: sum_over_time(vector(time())[30s:10s])
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '5'
  eval:
    at_s: 30
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 30
      - '60'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.rangeEval / subqueryEvaluationTimes
    cites:
    - promql/engine.go:1970 numSteps = (end-start)/interval + 1
    - promql/engine.go:2060 `for ts := start; ts <= end; ts += interval`
    - promql/engine.go:2524-2535 subqueryEvaluationTimes (subqStart aligned to subqInterval multiples)
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 30.0
        - '60'
    cites:
    - 'crates/parqtel-query/src/eval/mod.rs:142 `while ts < end_ns` (exclusive: the final step is never evaluated)'
    - crates/parqtel-query/src/eval/selectors.rs:124-125 subquery starts at `window_start + step`, not aligned to a multiple of the step
    - crates/parqtel-query/src/aggregation.rs:326,351 legacy path windows `[current, current+step)` averaged
```


## NaN and Inf propagation  (`nan-inf`)

IEEE arithmetic. Aggregations skip NaN when any number is present (max/min) but propagate it through sum. Range functions return NaN rather than dropping the sample. Comparisons without `bool` filter by truth and return the vector sample's own value (including 0).

Prometheus source:

- `promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)``
- `promql/engine.go:4526 min`
- `promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool`
- `promql/functions.go:1766-1778 funcMaxOverTime/funcMinOverTime (`|| math.IsNaN(maxVal)`)`
- `promql/functions.go:1423 funcAvgOverTime`

Parqtel code:

- `crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)`
- `crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf`
- `crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample`
- `crates/parqtel-query/src/eval/binary.rs:19-27 filter_cmp drops a comparison result whose value is 0.0`
- `crates/parqtel-query/src/eval/binary.rs:92-103 bool_f: comparison without `bool` returns the LHS operand `a`, not the vector sample, when the scalar is on the left`

### NI1  `x / 0`

Fixture:

- `x @ 10s step: 1 2 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => +Inf@20`

**Parqtel observed:** `{__name__="x"} => inf@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI1
  topic: nan-inf
  mode: instant
  query: x / 0
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - +Inf
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 20.0
        - inf
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI2  `x / 0`

Fixture:

- `x @ 10s step: 0`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => NaN@0`

**Parqtel observed:** `{__name__="x"} => NaN@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI2
  topic: nan-inf
  mode: instant
  query: x / 0
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 0.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI3  `max(x)`

Fixture:

- `x{s="1"} @ 10s step: NaN`
- `x{s="2"} @ 10s step: 2`

Evaluation: instant query at t=0s.

Why it matters: max/min ignore NaN when a number is present

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => 2@0`

**Parqtel observed:** `{} => 2@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI3
  topic: nan-inf
  mode: instant
  query: max(x)
  fixture:
    series:
    - name: x
      labels:
        s: '1'
      step_s: 10
      values:
      - NaN
    - name: x
      labels:
        s: '2'
      step_s: 10
      values:
      - '2'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - '2'
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI4  `min(x)`

Fixture:

- `x{s="1"} @ 10s step: NaN`
- `x{s="2"} @ 10s step: 2`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => 2@0`

**Parqtel observed:** `{} => 2@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI4
  topic: nan-inf
  mode: instant
  query: min(x)
  fixture:
    series:
    - name: x
      labels:
        s: '1'
      step_s: 10
      values:
      - NaN
    - name: x
      labels:
        s: '2'
      step_s: 10
      values:
      - '2'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - '2'
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI5  `sum(x)`

Fixture:

- `x{s="1"} @ 10s step: NaN`
- `x{s="2"} @ 10s step: 2`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => NaN@0`

**Parqtel observed:** `{} => NaN@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI5
  topic: nan-inf
  mode: instant
  query: sum(x)
  fixture:
    series:
    - name: x
      labels:
        s: '1'
      step_s: 10
      values:
      - NaN
    - name: x
      labels:
        s: '2'
      step_s: 10
      values:
      - '2'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI6  `max(x)`

Fixture:

- `x @ 10s step: NaN`

Evaluation: instant query at t=0s.

Why it matters: only NaN: result is NaN, not -Inf

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => NaN@0`

**Parqtel observed:** `{} => NaN@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI6
  topic: nan-inf
  mode: instant
  query: max(x)
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI7  `min(x)`

Fixture:

- `x @ 10s step: Inf`

Evaluation: instant query at t=0s.

Why it matters: single +Inf value

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => +Inf@0`

**Parqtel observed:** `{} => inf@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI7
  topic: nan-inf
  mode: instant
  query: min(x)
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - Inf
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - +Inf
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - inf
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI8  `max_over_time(x[60s])`

Fixture:

- `x @ 10s step: 1 NaN`

Evaluation: instant query at t=10s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => 1@10`

**Parqtel observed:** `{__name__="x"} => 1@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI8
  topic: nan-inf
  mode: instant
  query: max_over_time(x[60s])
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - NaN
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 10.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI9  `max_over_time(x[60s])`

Fixture:

- `x @ 10s step: NaN NaN`

Evaluation: instant query at t=10s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => NaN@10`

**Parqtel observed:** `{__name__="x"} => NaN@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI9
  topic: nan-inf
  mode: instant
  query: max_over_time(x[60s])
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - NaN
      - NaN
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 10.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI10  `avg_over_time(x[60s])`

Fixture:

- `x @ 10s step: 1 NaN`

Evaluation: instant query at t=10s.

Why it matters: NaN result is returned, not dropped

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{} => NaN@10`

**Parqtel observed:** `{__name__="x"} => NaN@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI10
  topic: nan-inf
  mode: instant
  query: avg_over_time(x[60s])
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - NaN
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 10.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI11  `z == 0`

Fixture:

- `z @ 10s step: 0`

Evaluation: instant query at t=0s.

Why it matters: comparison true on a 0 value must keep the 0 sample

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{__name__="z"} => 0@0`

**Parqtel observed:** `{__name__="z"} => 0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI11
  topic: nan-inf
  mode: instant
  query: z == 0
  fixture:
    series:
    - name: z
      labels: {}
      step_s: 10
      values:
      - '0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: z
      value:
      - 0
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: z
        value:
        - 0.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI12  `z > -1`

Fixture:

- `z @ 10s step: 0`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{__name__="z"} => 0@0`

**Parqtel observed:** `{__name__="z"} => 0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI12
  topic: nan-inf
  mode: instant
  query: z > -1
  fixture:
    series:
    - name: z
      labels: {}
      step_s: 10
      values:
      - '0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: z
      value:
      - 0
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: z
        value:
        - 0.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI13  `z == z`

Fixture:

- `z @ 10s step: NaN`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI13
  topic: nan-inf
  mode: instant
  query: z == z
  fixture:
    series:
    - name: z
      labels: {}
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI14  `z != 1`

Fixture:

- `z @ 10s step: NaN`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{__name__="z"} => NaN@0`

**Parqtel observed:** `{__name__="z"} => NaN@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI14
  topic: nan-inf
  mode: instant
  query: z != 1
  fixture:
    series:
    - name: z
      labels: {}
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: z
      value:
      - 0
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: z
        value:
        - 0.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI15  `1 < x`

Fixture:

- `x{a="1"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: scalar lhs filter comparison returns the vector sample value, not the scalar

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{__name__="x",a="1"} => 3@0`

**Parqtel observed:** `{__name__="x",a="1"} => 3@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI15
  topic: nan-inf
  mode: instant
  query: 1 < x
  fixture:
    series:
    - name: x
      labels:
        a: '1'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: '1'
      value:
      - 0
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: '1'
        value:
        - 0.0
        - '3'
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI16  `5 > bool x`

Fixture:

- `x{a="1"} @ 10s step: 3`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{a="1"} => 1@0`

**Parqtel observed:** `{__name__="x",a="1"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI16
  topic: nan-inf
  mode: instant
  query: 5 > bool x
  fixture:
    series:
    - name: x
      labels:
        a: '1'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        a: '1'
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: '1'
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```

### NI17  `3 == x`

Fixture:

- `x{a="1"} @ 10s step: 3`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `aggregation (engine.go:4286) / compareOverTime / vectorElemBinop`: `{__name__="x",a="1"} => 3@0`

**Parqtel observed:** `{__name__="x",a="1"} => 3@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NI17
  topic: nan-inf
  mode: instant
  query: 3 == x
  fixture:
    series:
    - name: x
      labels:
        a: '1'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: '1'
      value:
      - 0
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: aggregation (engine.go:4286) / compareOverTime / vectorElemBinop
    cites:
    - 'promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`'
    - promql/engine.go:4526 min
    - promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: '1'
        value:
        - 0.0
        - '3'
    cites:
    - crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)
    - crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf
    - crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample
```


## empty-vector rules  (`empty-vector`)

Aggregations and binary operations over an empty vector are empty. `absent` yields `{matchers with a single equality}` = 1. `scalar()` of anything other than exactly one float sample is NaN.

Prometheus source:

- `promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)`
- `promql/functions.go:2091 funcAbsentOverTime`
- `promql/functions.go:1379 funcScalar`
- `promql/functions.go:2881 funcVector`

Parqtel code:

- `crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)`
- `crates/parqtel-query/src/eval/calls.rs:107-120 scalar`
- `crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time`

### EV1  `absent(nothere)`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{} => 1@0`

**Parqtel observed:** `{} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV1
  topic: empty-vector
  mode: instant
  query: absent(nothere)
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV2  `absent(x)`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV2
  topic: empty-vector
  mode: instant
  query: absent(x)
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV3  `absent(nothere{job=~"a", env="b"})`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: only equality matchers become labels

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{env="b"} => 1@0`

**Parqtel observed:** `{env="b"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV3
  topic: empty-vector
  mode: instant
  query: absent(nothere{job=~"a", env="b"})
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        env: b
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          env: b
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV4  `absent(nothere{job="a", job="b"})`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: duplicate equality matcher on one name drops the label

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{} => 1@0`

**Parqtel observed:** `{} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV4
  topic: empty-vector
  mode: instant
  query: absent(nothere{job="a", job="b"})
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV5  `absent(sum(nothere))`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{} => 1@0`

**Parqtel observed:** `{} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV5
  topic: empty-vector
  mode: instant
  query: absent(sum(nothere))
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV6  `absent_over_time(nothere[1m])`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{} => 1@0`

**Parqtel observed:** `{} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV6
  topic: empty-vector
  mode: instant
  query: absent_over_time(nothere[1m])
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV7  `scalar(nothere)`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{} => NaN@0`

**Parqtel observed:** `{} => NaN@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV7
  topic: empty-vector
  mode: instant
  query: scalar(nothere)
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: scalar
    result:
    - metric: {}
      value:
      - 0
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - NaN
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV8  `scalar(x)`

Fixture:

- `x{a="1"} @ 10s step: 1`
- `x{a="2"} @ 10s step: 2`

Evaluation: instant query at t=0s.

Why it matters: two series: NaN

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{} => NaN@0`

**Parqtel observed:** `{} => NaN@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV8
  topic: empty-vector
  mode: instant
  query: scalar(x)
  fixture:
    series:
    - name: x
      labels:
        a: '1'
      step_s: 10
      values:
      - '1'
    - name: x
      labels:
        a: '2'
      step_s: 10
      values:
      - '2'
  eval:
    at_s: 0
  expected:
    type: scalar
    result:
    - metric: {}
      value:
      - 0
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - NaN
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV9  `sum(nothere)`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV9
  topic: empty-vector
  mode: instant
  query: sum(nothere)
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV10  `count(nothere)`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV10
  topic: empty-vector
  mode: instant
  query: count(nothere)
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV11  `x + on() nothere`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV11
  topic: empty-vector
  mode: instant
  query: x + on() nothere
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV12  `x or nothere`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{__name__="x"} => 1@0`

**Parqtel observed:** `{__name__="x"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV12
  topic: empty-vector
  mode: instant
  query: x or nothere
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV13  `x unless on() nothere`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{__name__="x"} => 1@0`

**Parqtel observed:** `{__name__="x"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV13
  topic: empty-vector
  mode: instant
  query: x unless on() nothere
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```

### EV14  `vector(scalar(nothere))`

Fixture:

- `x @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAbsent / funcScalar / VectorBinop`: `{} => NaN@0`

**Parqtel observed:** `{} => NaN@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: EV14
  topic: empty-vector
  mode: instant
  query: vector(scalar(nothere))
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAbsent / funcScalar / VectorBinop
    cites:
    - promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)
    - promql/functions.go:2091 funcAbsentOverTime
    - promql/functions.go:1379 funcScalar
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - NaN
    cites:
    - 'crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)'
    - crates/parqtel-query/src/eval/calls.rs:107-120 scalar
    - crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time
```


## __name__ dropping per function  (`name-dropping`)

Functions that change a series' meaning drop `__name__`: all range-vector functions except last_over_time/first_over_time, instant math/clamp/round, timestamp, histogram_*, arithmetic and `bool` comparison, unary minus, aggregations. Selectors, offset/@, filter comparisons, set operators, topk/bottomk, sort and label_replace/label_join keep it. With delayed name removal (a feature flag, default off) the drop happens at the end instead.

Prometheus source:

- `promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time``
- `promql/engine.go:3076-3090 unary minus DropName`
- `promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)`
- `promql/engine.go:5128-5135 changesMetricSchema = ADD SUB DIV MUL POW MOD ATAN2`
- `promql/engine.go:4106-4113 comparison drops name only with `bool``
- `promql/functions.go:1335,2111,2271,2411,2511,2562,2953 per-function `DropName: true``
- `promql/functions.go:2866-2872 label_replace sets DropName=false only when dst is __name__`

Parqtel code:

- `crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__``
- `crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back`
- `crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__``

### NM1  `up`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: bare selector keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: NM1
  topic: name-dropping
  mode: instant
  query: up
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM2  `up offset 0s`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: offset keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM2
  topic: name-dropping
  mode: instant
  query: up offset 0s
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM3  `up @ 0`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: @ keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM3
  topic: name-dropping
  mode: instant
  query: up @ 0
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM4  `last_over_time(up[60s])`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: last_over_time keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM4
  topic: name-dropping
  mode: instant
  query: last_over_time(up[60s])
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM5  `first_over_time(up[60s])`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: first_over_time keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM5
  topic: name-dropping
  mode: instant
  query: first_over_time(up[60s])
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM6  `rate(up[60s])`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: range functions drop name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 0@20`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "up" (1:6)']

**Parqtel observed:** `{__name__="up",job="x"} => 0@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM6
  topic: name-dropping
  mode: instant
  query: rate(up[60s])
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '0'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "up" (1:6)'
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '0'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM7  `max_over_time(up[60s])`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM7
  topic: name-dropping
  mode: instant
  query: max_over_time(up[60s])
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM8  `changes(up[60s])`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 0@20`

**Parqtel observed:** `{__name__="up",job="x"} => 0@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM8
  topic: name-dropping
  mode: instant
  query: changes(up[60s])
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '0'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM9  `abs(up)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: instant math drops name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: NM9
  topic: name-dropping
  mode: instant
  query: abs(up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM10  `ceil(up)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: NM10
  topic: name-dropping
  mode: instant
  query: ceil(up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM11  `clamp(up, 0, 2)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 2@20`

**Parqtel observed:** `{__name__="up",job="x"} => 2@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM11
  topic: name-dropping
  mode: instant
  query: clamp(up, 0, 2)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '2'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM12  `timestamp(up)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 20@20`

**Parqtel observed:** `{__name__="up",job="x"} => 20@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM12
  topic: name-dropping
  mode: instant
  query: timestamp(up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '20'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '20'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM13  `up + 1`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: arithmetic drops name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 4@20`

**Parqtel observed:** `{__name__="up",job="x"} => 4@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM13
  topic: name-dropping
  mode: instant
  query: up + 1
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '4'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '4'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM14  `up > 1`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: filter comparison keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM14
  topic: name-dropping
  mode: instant
  query: up > 1
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM15  `up > bool 1`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: bool comparison drops name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 1@20`

**Parqtel observed:** `{__name__="up",job="x"} => 1@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM15
  topic: name-dropping
  mode: instant
  query: up > bool 1
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM16  `-up`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: unary minus drops name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => -3@20`

**Parqtel observed:** `{__name__="up",job="x"} => -3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM16
  topic: name-dropping
  mode: instant
  query: -up
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '-3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '-3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM17  `sum(up)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: aggregation drops name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{} => 3@20`

**Parqtel observed:** `{} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM17
  topic: name-dropping
  mode: instant
  query: sum(up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM18  `sum by (job) (up)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{job="x"} => 3@20`

**Parqtel observed:** `{job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM18
  topic: name-dropping
  mode: instant
  query: sum by (job) (up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM19  `topk(1, up)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: topk keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM19
  topic: name-dropping
  mode: instant
  query: topk(1, up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM20  `count_values("v", up)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{v="3"} => 1@20`

**Parqtel observed:** `{v="3"} => 1@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM20
  topic: name-dropping
  mode: instant
  query: count_values("v", up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        v: '3'
      value:
      - 20
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          v: '3'
        value:
        - 20.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM21  `sort(up)`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: sort keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM21
  topic: name-dropping
  mode: instant
  query: sort(up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM22  `up and up`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: set ops keep name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM22
  topic: name-dropping
  mode: instant
  query: up and up
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM23  `up or up`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM23
  topic: name-dropping
  mode: instant
  query: up or up
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM24  `label_replace(up, "j", "$1", "job", "(.*)")`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: label_replace keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",j="x",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",j="x",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM24
  topic: name-dropping
  mode: instant
  query: label_replace(up, "j", "$1", "job", "(.*)")
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        j: x
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          j: x
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM25  `label_join(up, "j", "-", "job")`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: label_join keeps name

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="up",j="x",job="x"} => 3@20`

**Parqtel observed:** `{__name__="up",j="x",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM25
  topic: name-dropping
  mode: instant
  query: label_join(up, "j", "-", "job")
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: up
        j: x
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          j: x
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```

### NM26  `label_replace(up, "__name__", "y", "job", "x")`

Fixture:

- `up{job="x"} @ 10s step: 3 3 3`

Evaluation: instant query at t=20s.

Why it matters: writing __name__ explicitly keeps it

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go eval (DropName) / resultMetric`: `{__name__="y",job="x"} => 3@20`

**Parqtel observed:** `{__name__="y",job="x"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: NM26
  topic: name-dropping
  mode: instant
  query: label_replace(up, "__name__", "y", "job", "x")
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
      - '3'
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        __name__: y
        job: x
      value:
      - 20
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go eval (DropName) / resultMetric
    cites:
    - promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`
    - promql/engine.go:3076-3090 unary minus DropName
    - 'promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: y
          job: x
        value:
        - 20.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`'
    - crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back
    - crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`
```


## duplicate-series errors  (`duplicate-series`)

Any function or operator whose output contains two series with an identical labelset fails the query with `vector cannot contain metrics with the same labelset`.

Prometheus source:

- `promql/engine.go:2100,2121 (rangeEval output)`
- `promql/engine.go:4941 (label_replace/label_join via mergeSeriesWithSameLabelset, :4953)`
- `promql/engine.go:4999-5013 duplicate timestamps in merged series`

Parqtel code:

- `no equivalent check anywhere in crates/parqtel-query/src (grep 'same labelset|duplicate series|many-to-many': no hits)`

### DS1  `label_replace(x, "s", "same", "s", ".*")`

Fixture:

- `x{s="1"} @ 10s step: 1`
- `x{s="2"} @ 10s step: 2`

Evaluation: instant query at t=0s.

Why it matters: two series collapse to the same labelset

**Expected (Prometheus) [SOURCE-DERIVED]** from `mergeSeriesWithSameLabelset / VectorBinop`: `ERR: vector cannot contain metrics with the same labelset`

**Parqtel observed:** `ERR: Validation error: vector cannot contain metrics with the same labelset` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DS1
  topic: duplicate-series
  mode: instant
  query: label_replace(x, "s", "same", "s", ".*")
  fixture:
    series:
    - name: x
      labels:
        s: '1'
      step_s: 10
      values:
      - '1'
    - name: x
      labels:
        s: '2'
      step_s: 10
      values:
      - '2'
  eval:
    at_s: 0
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: vector cannot contain metrics with the same labelset
  expected_label: SOURCE-DERIVED
  source:
    go: mergeSeriesWithSameLabelset / VectorBinop
    cites:
    - promql/engine.go:2100,2121 (rangeEval output)
    - promql/engine.go:4941 (label_replace/label_join via mergeSeriesWithSameLabelset, :4953)
    - promql/engine.go:4999-5013 duplicate timestamps in merged series
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: 'Validation error: vector cannot contain metrics with the same labelset'
      result: []
    cites:
    - 'no equivalent check anywhere in crates/parqtel-query/src (grep ''same labelset|duplicate series|many-to-many'': no hits)'
```


## empty label values are missing labels  (`empty-label-value`)

A label set never stores an empty value: setting a label to "" deletes it.

Prometheus source:

- `model/labels/labels_common.go:188-192 Builder.Set deletes on empty value`

Parqtel code:

- `crates/parqtel-core/src/models/labels.rs:56-76 try_from_iter keeps empty values`
- `crates/parqtel-query/src/eval/calls.rs:372-376 label_join always merges the joined value`

### DS2  `label_join(x, "s", "", "t")`

Fixture:

- `x{s="1",t="q"} @ 10s step: 1`
- `x{s="2"} @ 10s step: 2`

Evaluation: instant query at t=0s.

Why it matters: second series has no t, so the joined value is empty: Prometheus deletes s (empty label == missing label, Builder.Set)

**Expected (Prometheus) [SOURCE-DERIVED]** from `mergeSeriesWithSameLabelset / VectorBinop`: `{__name__="x",s="q",t="q"} => 1@0; {__name__="x"} => 2@0`

**Parqtel observed:** `{__name__="x",s="q",t="q"} => 1@0.0; {__name__="x"} => 2@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DS2
  topic: empty-label-value
  mode: instant
  query: label_join(x, "s", "", "t")
  fixture:
    series:
    - name: x
      labels:
        s: '1'
        t: q
      step_s: 10
      values:
      - '1'
    - name: x
      labels:
        s: '2'
      step_s: 10
      values:
      - '2'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        s: q
        t: q
      value:
      - 0
      - '1'
    - metric:
        __name__: x
      value:
      - 0
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: mergeSeriesWithSameLabelset / VectorBinop
    cites:
    - model/labels/labels_common.go:188-192 Builder.Set deletes on empty value
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          s: q
          t: q
        value:
        - 0.0
        - '1'
      - metric:
          __name__: x
        value:
        - 0.0
        - '2'
    cites:
    - crates/parqtel-core/src/models/labels.rs:56-76 try_from_iter keeps empty values
    - crates/parqtel-query/src/eval/calls.rs:372-376 label_join always merges the joined value
```


## duplicate-series errors  (`duplicate-series`)

Any function or operator whose output contains two series with an identical labelset fails the query with `vector cannot contain metrics with the same labelset`.

Prometheus source:

- `promql/engine.go:2100,2121 (rangeEval output)`
- `promql/engine.go:4941 (label_replace/label_join via mergeSeriesWithSameLabelset, :4953)`
- `promql/engine.go:4999-5013 duplicate timestamps in merged series`

Parqtel code:

- `no equivalent check anywhere in crates/parqtel-query/src (grep 'same labelset|duplicate series|many-to-many': no hits)`

### DS3  `sum without (a) (x) + on() x`

Fixture:

- `x{a="1"} @ 10s step: 1`
- `x{a="2"} @ 10s step: 2`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `mergeSeriesWithSameLabelset / VectorBinop`: `ERR: found duplicate series for the match group {} on the right hand-side of the operation: [{__name__="x", a="1"},`

**Parqtel observed:** `ERR: Validation error: found duplicate series for the match group {} on the right hand-side of the operation: [{__n` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: DS3
  topic: duplicate-series
  mode: instant
  query: sum without (a) (x) + on() x
  fixture:
    series:
    - name: x
      labels:
        a: '1'
      step_s: 10
      values:
      - '1'
    - name: x
      labels:
        a: '2'
      step_s: 10
      values:
      - '2'
  eval:
    at_s: 0
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'found duplicate series for the match group {} on the right hand-side of the operation: [{__name__="x", a="1"}, {__name__="x", a="2"}];many-to-many matching not allowed: matching labels must
      be unique on one side'
  expected_label: SOURCE-DERIVED
  source:
    go: mergeSeriesWithSameLabelset / VectorBinop
    cites:
    - promql/engine.go:2100,2121 (rangeEval output)
    - promql/engine.go:4941 (label_replace/label_join via mergeSeriesWithSameLabelset, :4953)
    - promql/engine.go:4999-5013 duplicate timestamps in merged series
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: 'Validation error: found duplicate series for the match group {} on the right hand-side of the operation: [{__name__="x", a="1"}, {__name__="x", a="2"}];many-to-many matching not allowed: matching
        labels must be unique on one side'
      result: []
    cites:
    - 'no equivalent check anywhere in crates/parqtel-query/src (grep ''same labelset|duplicate series|many-to-many'': no hits)'
```


## vector-matching cardinality errors  (`vector-matching`)

One-to-one matching fails when either side has several series per match group. `group_left`/`group_right` require the 'one' side to be unique. Set operators ignore `group_*` (a parse error) and match on the full label set unless `on`/`ignoring` is given. `group_left(w)` copies `w` from the 'one' side and keeps all labels of the 'many' side.

Prometheus source:

- `promql/engine.go:3848 VectorBinop`
- `promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side``
- `promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)``
- `promql/engine.go:3957 `multiple matches for labels: grouping labels must ensure unique matches``
- `promql/engine.go:4029-4072 resultMetric: Include labels from the one side`
- `promql/engine.go:3771-3846 VectorAnd/Or/Unless use matching signatures`
- `promql/parser/parse.go:838 `no grouping allowed for "and" operation``

Parqtel code:

- `crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says 'Prometheus: many-to-many not allowed' but no error is returned)`
- `crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check`
- `crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()`

### VM1  `a * on(k) b`

Fixture:

- `a{k="1"} @ 10s step: 1`
- `a{k="1",z="q"} @ 10s step: 2`
- `b{k="1"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: many on the lhs, one on the rhs, no group_left

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `ERR: multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`

**Parqtel observed:** `ERR: Validation error: multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM1
  topic: vector-matching
  mode: instant
  query: a * on(k) b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
      step_s: 10
      values:
      - '1'
    - name: a
      labels:
        k: '1'
        z: q
      step_s: 10
      values:
      - '2'
    - name: b
      labels:
        k: '1'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)'
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: 'Validation error: multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)'
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM2  `b * on(k) a`

Fixture:

- `a{k="1"} @ 10s step: 1`
- `a{k="1",z="q"} @ 10s step: 2`
- `b{k="1"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: many on the rhs

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `ERR: found duplicate series for the match group {k="1"} on the right hand-side of the operation: [{__name__="a", k=`

**Parqtel observed:** `ERR: Validation error: found duplicate series for the match group {k="1"} on the right hand-side of the operation: ` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM2
  topic: vector-matching
  mode: instant
  query: b * on(k) a
  fixture:
    series:
    - name: a
      labels:
        k: '1'
      step_s: 10
      values:
      - '1'
    - name: a
      labels:
        k: '1'
        z: q
      step_s: 10
      values:
      - '2'
    - name: b
      labels:
        k: '1'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'found duplicate series for the match group {k="1"} on the right hand-side of the operation: [{__name__="a", k="1", z="q"}, {__name__="a", k="1"}];many-to-many matching not allowed: matching
      labels must be unique on one side'
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: 'Validation error: found duplicate series for the match group {k="1"} on the right hand-side of the operation: [{__name__="a", k="1", z="q"}, {__name__="a", k="1"}];many-to-many matching not
        allowed: matching labels must be unique on one side'
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM3  `a * on(k) group_left b`

Fixture:

- `a{k="1"} @ 10s step: 1`
- `b{i="x",k="1"} @ 10s step: 3`
- `b{i="y",k="1"} @ 10s step: 4`

Evaluation: instant query at t=0s.

Why it matters: group_left needs the 'one' side (rhs) unique

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `ERR: found duplicate series for the match group {k="1"} on the right hand-side of the operation: [{__name__="b", i=`

**Parqtel observed:** `ERR: Validation error: found duplicate series for the match group {k="1"} on the right hand-side of the operation: ` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM3
  topic: vector-matching
  mode: instant
  query: a * on(k) group_left b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
      step_s: 10
      values:
      - '1'
    - name: b
      labels:
        k: '1'
        i: x
      step_s: 10
      values:
      - '3'
    - name: b
      labels:
        k: '1'
        i: y
      step_s: 10
      values:
      - '4'
  eval:
    at_s: 0
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'found duplicate series for the match group {k="1"} on the right hand-side of the operation: [{__name__="b", i="x", k="1"}, {__name__="b", i="y", k="1"}];many-to-many matching not allowed: matching
      labels must be unique on one side'
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: 'Validation error: found duplicate series for the match group {k="1"} on the right hand-side of the operation: [{__name__="b", i="x", k="1"}, {__name__="b", i="y", k="1"}];many-to-many matching
        not allowed: matching labels must be unique on one side'
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM4  `a + on(k) group_right b`

Fixture:

- `a{k="1"} @ 10s step: 1`
- `a{k="1",x="y"} @ 10s step: 2`
- `b{k="1"} @ 10s step: 3`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `ERR: found duplicate series for the match group {k="1"} on the left hand-side of the operation: [{__name__="a", k="`

**Parqtel observed:** `ERR: Validation error: found duplicate series for the match group {k="1"} on the left hand-side of the operation: [` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM4
  topic: vector-matching
  mode: instant
  query: a + on(k) group_right b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
      step_s: 10
      values:
      - '1'
    - name: a
      labels:
        k: '1'
        x: y
      step_s: 10
      values:
      - '2'
    - name: b
      labels:
        k: '1'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'found duplicate series for the match group {k="1"} on the left hand-side of the operation: [{__name__="a", k="1", x="y"}, {__name__="a", k="1"}];many-to-many matching not allowed: matching labels
      must be unique on one side'
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: 'Validation error: found duplicate series for the match group {k="1"} on the left hand-side of the operation: [{__name__="a", k="1", x="y"}, {__name__="a", k="1"}];many-to-many matching not
        allowed: matching labels must be unique on one side'
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM5  `a * on(k) group_left b`

Fixture:

- `a{k="1"} @ 10s step: 1`
- `a{k="1",z="q"} @ 10s step: 2`
- `b{k="1"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: group_left keeps all lhs labels; result labelsets stay distinct

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `{k="1",z="q"} => 6@0; {k="1"} => 3@0`

**Parqtel observed:** `{k="1"} => 3@0.0; {k="1",z="q"} => 6@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM5
  topic: vector-matching
  mode: instant
  query: a * on(k) group_left b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
      step_s: 10
      values:
      - '1'
    - name: a
      labels:
        k: '1'
        z: q
      step_s: 10
      values:
      - '2'
    - name: b
      labels:
        k: '1'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        k: '1'
        z: q
      value:
      - 0
      - '6'
    - metric:
        k: '1'
      value:
      - 0
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          k: '1'
        value:
        - 0.0
        - '3'
      - metric:
          k: '1'
          z: q
        value:
        - 0.0
        - '6'
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM6  `a * on(k) group_left(w) b`

Fixture:

- `a{k="1",z="q"} @ 10s step: 1`
- `b{k="1",w="r"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: include label w copied from rhs; lhs label z kept

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `{k="1",w="r",z="q"} => 3@0`

**Parqtel observed:** `{k="1",w="r",z="q"} => 3@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM6
  topic: vector-matching
  mode: instant
  query: a * on(k) group_left(w) b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
        z: q
      step_s: 10
      values:
      - '1'
    - name: b
      labels:
        k: '1'
        w: r
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        k: '1'
        w: r
        z: q
      value:
      - 0
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          k: '1'
          w: r
          z: q
        value:
        - 0.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM7  `a + on() b`

Fixture:

- `a @ 10s step: 1`
- `b @ 10s step: 2`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `{} => 3@0`

**Parqtel observed:** `{} => 3@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM7
  topic: vector-matching
  mode: instant
  query: a + on() b
  fixture:
    series:
    - name: a
      labels: {}
      step_s: 10
      values:
      - '1'
    - name: b
      labels: {}
      step_s: 10
      values:
      - '2'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric: {}
        value:
        - 0.0
        - '3'
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM8  `a == on(k) b`

Fixture:

- `a{k="1"} @ 10s step: 1`
- `b{k="1"} @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `{k="1"} => 1@0`

**Parqtel observed:** `{k="1"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM8
  topic: vector-matching
  mode: instant
  query: a == on(k) b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
      step_s: 10
      values:
      - '1'
    - name: b
      labels:
        k: '1'
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        k: '1'
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          k: '1'
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM9  `a and on(k) b`

Fixture:

- `a{k="1",z="1"} @ 10s step: 1`
- `b{k="1",z="2"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: set op matches on k only

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `{__name__="a",k="1",z="1"} => 1@0`

**Parqtel observed:** `{__name__="a",k="1",z="1"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM9
  topic: vector-matching
  mode: instant
  query: a and on(k) b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
        z: '1'
      step_s: 10
      values:
      - '1'
    - name: b
      labels:
        k: '1'
        z: '2'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: a
        k: '1'
        z: '1'
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: a
          k: '1'
          z: '1'
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM10  `a and b`

Fixture:

- `a{k="1",z="1"} @ 10s step: 1`
- `b{k="1",z="2"} @ 10s step: 3`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM10
  topic: vector-matching
  mode: instant
  query: a and b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
        z: '1'
      step_s: 10
      values:
      - '1'
    - name: b
      labels:
        k: '1'
        z: '2'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM11  `a or on(k) b`

Fixture:

- `a{k="1",z="1"} @ 10s step: 1`
- `b{k="1",z="2"} @ 10s step: 3`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `{__name__="a",k="1",z="1"} => 1@0`

**Parqtel observed:** `{__name__="a",k="1",z="1"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM11
  topic: vector-matching
  mode: instant
  query: a or on(k) b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
        z: '1'
      step_s: 10
      values:
      - '1'
    - name: b
      labels:
        k: '1'
        z: '2'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: a
        k: '1'
        z: '1'
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: a
          k: '1'
          z: '1'
        value:
        - 0.0
        - '1'
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM12  `a unless ignoring(z) b`

Fixture:

- `a{k="1",z="1"} @ 10s step: 1`
- `b{k="1",z="2"} @ 10s step: 3`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `(empty)`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM12
  topic: vector-matching
  mode: instant
  query: a unless ignoring(z) b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
        z: '1'
      step_s: 10
      values:
      - '1'
    - name: b
      labels:
        k: '1'
        z: '2'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```

### VM13  `a + b`

Fixture:

- `a{k="1"} @ 10s step: 1`
- `b{k="1"} @ 10s step: 3`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `VectorBinop / resultMetric`: `{k="1"} => 4@0`

**Parqtel observed:** `{k="1"} => 4@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VM13
  topic: vector-matching
  mode: instant
  query: a + b
  fixture:
    series:
    - name: a
      labels:
        k: '1'
      step_s: 10
      values:
      - '1'
    - name: b
      labels:
        k: '1'
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        k: '1'
      value:
      - 0
      - '4'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: VectorBinop / resultMetric
    cites:
    - promql/engine.go:3848 VectorBinop
    - 'promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`'
    - 'promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`'
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          k: '1'
        value:
        - 0.0
        - '4'
    cites:
    - 'crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says ''Prometheus: many-to-many not allowed'' but no error is returned)'
    - crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check
    - crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()
```


## regex anchoring in label_replace, label_join and selector matchers  (`regex-anchoring`)

`label_replace` compiles `^(?s:<regex>)$` and expands the replacement with Go `Regexp.Expand` (`$1`, `${1}`; `$1x` names a group `1x`). Selector regex matchers are fully anchored the same way.

Prometheus source:

- `promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")``
- `promql/functions.go:2865 regex.ExpandString`
- `promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin`
- `model/labels/regexp.go:76 selector matcher regexp.Compile("^(?s:" + ... + ")$")`

Parqtel code:

- `crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures``
- `crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal`
- `crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers`
- `crates/parqtel-query/src/executor/series.rs:180-181 and :231-237 same unanchored matchers on the read path`

### LR1  `label_replace(x, "b", "$1", "a", "fo")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: regex is anchored ^(?s:...)$: 'fo' does not match 'foo'

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR1
  topic: regex-anchoring
  mode: instant
  query: label_replace(x, "b", "$1", "a", "fo")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR2  `label_replace(x, "b", "v", "a", "fo|foo")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: alternation inside the anchor

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo",b="v"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo",b="v"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR2
  topic: regex-anchoring
  mode: instant
  query: label_replace(x, "b", "v", "a", "fo|foo")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
        b: v
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
          b: v
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR3  `label_replace(x, "b", "$1", "a", "f(o)o")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo",b="o"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo",b="o"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR3
  topic: regex-anchoring
  mode: instant
  query: label_replace(x, "b", "$1", "a", "f(o)o")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
        b: o
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
          b: o
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR4  `label_replace(x, "b", "y-$1", "missing", "(.*)")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: absent source label is the empty string

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo",b="y-"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo",b="y-"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR4
  topic: regex-anchoring
  mode: instant
  query: label_replace(x, "b", "y-$1", "missing", "(.*)")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
        b: y-
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
          b: y-
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR5  `label_replace(x, "b", "$1x", "a", "(foo)")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: Go Expand: $1x is group named '1x' -> empty -> label not set

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR5
  topic: regex-anchoring
  mode: instant
  query: label_replace(x, "b", "$1x", "a", "(foo)")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR6  `label_replace(x, "b", "${1}x", "a", "(foo)")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo",b="foox"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo",b="foox"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR6
  topic: regex-anchoring
  mode: instant
  query: label_replace(x, "b", "${1}x", "a", "(foo)")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
        b: foox
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
          b: foox
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR7  `label_replace(x, "a", "", "a", "foo")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: empty replacement deletes the label

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x"} => 1@0`

**Parqtel observed:** `{__name__="x"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR7
  topic: regex-anchoring
  mode: instant
  query: label_replace(x, "a", "", "a", "foo")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR8  `label_replace(x, "b", "v", "a", "(")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: invalid regex is an error

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `ERR: invalid regular expression in label_replace(): (`

**Parqtel observed:** `ERR: Validation error: label_replace regex: regex parse error:
    ^(?s:()$
     ^
error: unclosed group` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR8
  topic: regex-anchoring
  mode: instant
  query: label_replace(x, "b", "v", "a", "(")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'invalid regular expression in label_replace(): ('
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: "Validation error: label_replace regex: regex parse error:\n    ^(?s:()$\n     ^\nerror: unclosed group"
      result: []
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR9  `label_join(x, "b", "-", "a", "a")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo",b="foo-foo"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo",b="foo-foo"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR9
  topic: regex-anchoring
  mode: instant
  query: label_join(x, "b", "-", "a", "a")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
        b: foo-foo
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
          b: foo-foo
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR10  `label_join(x, "b", "-", "a", "nope")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: missing source joins as empty

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo",b="foo-"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo",b="foo-"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR10
  topic: regex-anchoring
  mode: instant
  query: label_join(x, "b", "-", "a", "nope")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
        b: foo-
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
          b: foo-
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```

### LR11  `label_join(x, "b", "-")`

Fixture:

- `x{a="foo"} @ 10s step: 1`

Evaluation: instant query at t=0s.

Why it matters: no sources: empty value, label not set

**Expected (Prometheus) [SOURCE-DERIVED]** from `evalLabelReplace / evalLabelJoin`: `{__name__="x",a="foo"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LR11
  topic: regex-anchoring
  mode: instant
  query: label_join(x, "b", "-")
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evalLabelReplace / evalLabelJoin
    cites:
    - promql/functions.go:2849 `regexp.Compile("^(?s:" + regexStr + ")$")`
    - promql/functions.go:2865 regex.ExpandString
    - promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: x
          a: foo
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`
    - 'crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace("$N", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal'
    - crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers
```


## selector regex matchers  (`regex-anchoring-selector`)

See regex-anchoring.

Prometheus source:

- `model/labels/regexp.go:76`

Parqtel code:

- `crates/parqtel-query/src/matcher.rs:40,61-62`

### RM1  `x{a=~"fo"}`

Fixture:

- `x{a="foo"} @ 10s step: 1`
- `x{a="xfoox"} @ 10s step: 2`
- `x{a="fo"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: selector regex matchers are fully anchored

**Expected (Prometheus) [SOURCE-DERIVED]** from `labels.FastRegexMatcher`: `{__name__="x",a="fo"} => 3@0`

**Parqtel observed:** `{__name__="x",a="fo"} => 3@0.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: RM1
  topic: regex-anchoring-selector
  mode: instant
  query: x{a=~"fo"}
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
    - name: x
      labels:
        a: xfoox
      step_s: 10
      values:
      - '2'
    - name: x
      labels:
        a: fo
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: fo
      value:
      - 0
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: labels.FastRegexMatcher
    cites:
    - model/labels/regexp.go:76
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: x
          a: fo
        value:
        - 0.0
        - '3'
    cites:
    - crates/parqtel-query/src/matcher.rs:40,61-62
```

### RM2  `x{a=~"fo|foo"}`

Fixture:

- `x{a="foo"} @ 10s step: 1`
- `x{a="xfoox"} @ 10s step: 2`
- `x{a="fo"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: selector regex matchers are fully anchored

**Expected (Prometheus) [SOURCE-DERIVED]** from `labels.FastRegexMatcher`: `{__name__="x",a="fo"} => 3@0; {__name__="x",a="foo"} => 1@0`

**Parqtel observed:** `{__name__="x",a="foo"} => 1@0.0; {__name__="x",a="fo"} => 3@0.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: RM2
  topic: regex-anchoring-selector
  mode: instant
  query: x{a=~"fo|foo"}
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
    - name: x
      labels:
        a: xfoox
      step_s: 10
      values:
      - '2'
    - name: x
      labels:
        a: fo
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: fo
      value:
      - 0
      - '3'
    - metric:
        __name__: x
        a: foo
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: labels.FastRegexMatcher
    cites:
    - model/labels/regexp.go:76
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: x
          a: foo
        value:
        - 0.0
        - '1'
      - metric:
          __name__: x
          a: fo
        value:
        - 0.0
        - '3'
    cites:
    - crates/parqtel-query/src/matcher.rs:40,61-62
```

### RM3  `x{a!~"fo"}`

Fixture:

- `x{a="foo"} @ 10s step: 1`
- `x{a="xfoox"} @ 10s step: 2`
- `x{a="fo"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: selector regex matchers are fully anchored

**Expected (Prometheus) [SOURCE-DERIVED]** from `labels.FastRegexMatcher`: `{__name__="x",a="foo"} => 1@0; {__name__="x",a="xfoox"} => 2@0`

**Parqtel observed:** `{__name__="x",a="foo"} => 1@0.0; {__name__="x",a="xfoox"} => 2@0.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: RM3
  topic: regex-anchoring-selector
  mode: instant
  query: x{a!~"fo"}
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
    - name: x
      labels:
        a: xfoox
      step_s: 10
      values:
      - '2'
    - name: x
      labels:
        a: fo
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
      value:
      - 0
      - '1'
    - metric:
        __name__: x
        a: xfoox
      value:
      - 0
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: labels.FastRegexMatcher
    cites:
    - model/labels/regexp.go:76
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: x
          a: foo
        value:
        - 0.0
        - '1'
      - metric:
          __name__: x
          a: xfoox
        value:
        - 0.0
        - '2'
    cites:
    - crates/parqtel-query/src/matcher.rs:40,61-62
```

### RM4  `x{a=~".*foo.*"}`

Fixture:

- `x{a="foo"} @ 10s step: 1`
- `x{a="xfoox"} @ 10s step: 2`
- `x{a="fo"} @ 10s step: 3`

Evaluation: instant query at t=0s.

Why it matters: selector regex matchers are fully anchored

**Expected (Prometheus) [SOURCE-DERIVED]** from `labels.FastRegexMatcher`: `{__name__="x",a="foo"} => 1@0; {__name__="x",a="xfoox"} => 2@0`

**Parqtel observed:** `{__name__="x",a="foo"} => 1@0.0; {__name__="x",a="xfoox"} => 2@0.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: RM4
  topic: regex-anchoring-selector
  mode: instant
  query: x{a=~".*foo.*"}
  fixture:
    series:
    - name: x
      labels:
        a: foo
      step_s: 10
      values:
      - '1'
    - name: x
      labels:
        a: xfoox
      step_s: 10
      values:
      - '2'
    - name: x
      labels:
        a: fo
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        __name__: x
        a: foo
      value:
      - 0
      - '1'
    - metric:
        __name__: x
        a: xfoox
      value:
      - 0
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: labels.FastRegexMatcher
    cites:
    - model/labels/regexp.go:76
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: x
          a: foo
        value:
        - 0.0
        - '1'
      - metric:
          __name__: x
          a: xfoox
        value:
        - 0.0
        - '2'
    cites:
    - crates/parqtel-query/src/matcher.rs:40,61-62
```


## native-histogram mixed float/histogram handling  (`native-histogram`)

Mixed windows produce annotations and drop the series, or ignore the histograms, depending on the function. Not executed on parqtel: the evaluator's `SeriesData` is float-only; parqtel keeps OTLP explicit-bucket histograms in a separate `HistData` channel and exposes only histogram_* (crates/parqtel-query/src/eval/calls.rs:192-215, ast.rs:232).

Prometheus source:

- `promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning`
- `promql/functions.go:1146 instantValue mixed`
- `promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation`
- `promql/functions.go:1429,1786 avg/sum_over_time mixed warning`
- `promql/functions.go:1656,1747,1879 histogram ignored in mixed range (info)`
- `promql/engine.go:4354,4514 histogram ignored in max/min aggregation (info)`
- `promql/engine.go:4570,4615 sum/avg float+histogram warning`
- `promql/engine.go:3388 stale histogram check`

Parqtel code:

- `crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type`
- `crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data``

### NH1  `rate(h[60s])`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=20s.

Why it matters: float+histogram in one window

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `(empty)`  warnings=['PromQL warning: encountered a mix of histograms and floats for metric name "h" (1:6)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH1
  topic: native-histogram
  mode: instant
  query: rate(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result: []
    warnings:
    - 'PromQL warning: encountered a mix of histograms and floats for metric name "h" (1:6)'
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH2  `irate(h[60s])`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `(empty)`  warnings=['PromQL warning: encountered a mix of histograms and floats for metric name "h" (1:7)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH2
  topic: native-histogram
  mode: instant
  query: irate(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result: []
    warnings:
    - 'PromQL warning: encountered a mix of histograms and floats for metric name "h" (1:7)'
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH3  `deriv(h[60s])`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=10s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `(empty)`  infos=['PromQL info: ignored histograms in a range containing both floats and histograms for metric name "h" (1:7)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH3
  topic: native-histogram
  mode: instant
  query: deriv(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 10
  expected:
    type: vector
    result: []
    warnings: []
    infos:
    - 'PromQL info: ignored histograms in a range containing both floats and histograms for metric name "h" (1:7)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH4  `avg_over_time(h[60s])`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `(empty)`  warnings=['PromQL warning: encountered a mix of histograms and floats for metric name "h" (1:15)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH4
  topic: native-histogram
  mode: instant
  query: avg_over_time(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result: []
    warnings:
    - 'PromQL warning: encountered a mix of histograms and floats for metric name "h" (1:15)'
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH5  `sum_over_time(h[60s])`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `(empty)`  warnings=['PromQL warning: encountered a mix of histograms and floats for metric name "h" (1:15)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH5
  topic: native-histogram
  mode: instant
  query: sum_over_time(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result: []
    warnings:
    - 'PromQL warning: encountered a mix of histograms and floats for metric name "h" (1:15)'
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH6  `max_over_time(h[60s])`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `{} => 3@20`  infos=['PromQL info: ignored histograms in a range containing both floats and histograms for metric name "h" (1:15)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH6
  topic: native-histogram
  mode: instant
  query: max_over_time(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '3'
    warnings: []
    infos:
    - 'PromQL info: ignored histograms in a range containing both floats and histograms for metric name "h" (1:15)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH7  `changes(h[60s])`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `{} => 2@20`

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH7
  topic: native-histogram
  mode: instant
  query: changes(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH8  `resets(h[60s])`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `{} => 2@20`

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH8
  topic: native-histogram
  mode: instant
  query: resets(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH9  `predict_linear(h[60s], 10)`

Fixture:

- `h @ 10s step: 1 H 3`

Evaluation: instant query at t=10s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `(empty)`  infos=['PromQL info: ignored histograms in a range containing both floats and histograms for metric name "h" (1:16)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH9
  topic: native-histogram
  mode: instant
  query: predict_linear(h[60s], 10)
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - '1'
      - H
      - '3'
  eval:
    at_s: 10
  expected:
    type: vector
    result: []
    warnings: []
    infos:
    - 'PromQL info: ignored histograms in a range containing both floats and histograms for metric name "h" (1:16)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH10  `sum(f)`

Fixture:

- `f{s="a"} @ 10s step: 1`
- `f{s="b"} @ 10s step: H`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `(empty)`  warnings=['PromQL warning: encountered a mix of histograms and floats for aggregation (1:5)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH10
  topic: native-histogram
  mode: instant
  query: sum(f)
  fixture:
    series:
    - name: f
      labels:
        s: a
      step_s: 10
      values:
      - '1'
    - name: f
      labels:
        s: b
      step_s: 10
      values:
      - H
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings:
    - 'PromQL warning: encountered a mix of histograms and floats for aggregation (1:5)'
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH11  `max(f)`

Fixture:

- `f{s="a"} @ 10s step: 1`
- `f{s="b"} @ 10s step: H`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `{} => 1@0`  infos=['PromQL info: ignored histogram in max aggregation (1:5)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH11
  topic: native-histogram
  mode: instant
  query: max(f)
  fixture:
    series:
    - name: f
      labels:
        s: a
      step_s: 10
      values:
      - '1'
    - name: f
      labels:
        s: b
      step_s: 10
      values:
      - H
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 0
      - '1'
    warnings: []
    infos:
    - 'PromQL info: ignored histogram in max aggregation (1:5)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH12  `avg(f)`

Fixture:

- `f{s="a"} @ 10s step: 1`
- `f{s="b"} @ 10s step: H`

Evaluation: instant query at t=0s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `(empty)`  warnings=['PromQL warning: encountered a mix of histograms and floats for aggregation (1:5)']

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH12
  topic: native-histogram
  mode: instant
  query: avg(f)
  fixture:
    series:
    - name: f
      labels:
        s: a
      step_s: 10
      values:
      - '1'
    - name: f
      labels:
        s: b
      step_s: 10
      values:
      - H
  eval:
    at_s: 0
  expected:
    type: vector
    result: []
    warnings:
    - 'PromQL warning: encountered a mix of histograms and floats for aggregation (1:5)'
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```

### NH13  `rate(h[60s])`

Fixture:

- `h @ 10s step: H H2`

Evaluation: instant query at t=10s.

Why it matters: pure histogram counter

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue / aggregation`: `{} => H {count:0.1, sum:0.25, (0.5,1]:0.025, (1,2]:0.05, (2,4]:0.025}`

**Parqtel:** untested - parqtel evaluator cannot load this fixture (native histograms / stale markers). Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).

```yaml
- id: NH13
  topic: native-histogram
  mode: instant
  query: rate(h[60s])
  fixture:
    series:
    - name: h
      labels: {}
      step_s: 10
      values:
      - H
      - H2
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      histogram: '{count:0.1, sum:0.25, (0.5,1]:0.025, (1,2]:0.05, (2,4]:0.025}'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue / aggregation
    cites:
    - 'promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning'
    - promql/functions.go:1146 instantValue mixed
    - 'promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation'
  parqtel:
    verdict: untested
    observed: null
    cites:
    - crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type
    - crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`
```


## annotations (warnings and infos)  (`annotations`)

Annotations are collected during evaluation and returned in the HTTP `warnings` and `infos` arrays, each suffixed with a position `(line:col)`. `rate`/`increase` over a float series whose name lacks _total/_sum/_count/_bucket adds an info.

Prometheus source:

- `promql/engine.go:3001-3015 possible non-counter info`
- `util/annotations/annotations.go:90 AsStrings splits warnings/infos and appends the position`
- `util/annotations/annotations.go:150-164 annotation texts`
- `web/api/v1/api.go:211 `Infos []string json:"infos,omitempty"``

Parqtel code:

- `crates/parqtel-server/src/handlers/query/common.rs:12-19 PrometheusResponse has `warnings` only; there is no `infos` field`
- `crates/parqtel-query/src/executor/metrics.rs:72,122,329 warnings are truncation/step notes, not PromQL annotations; the evaluator returns none`

### AN1  `rate(c[60s])`

Fixture:

- `c @ 10s step: 0 10`

Evaluation: instant query at t=10s.

Why it matters: name without _total/_sum/_count/_bucket

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go:3001 annotation + annotations.AsStrings`: `{} => 0.16666666666666666@10`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:6)']

**Parqtel observed:** `{__name__="c"} => 0.16666666666666666@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: AN1
  topic: annotations
  mode: instant
  query: rate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - '0.16666666666666666'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:6)'
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go:3001 annotation + annotations.AsStrings
    cites:
    - promql/engine.go:3001-3015 possible non-counter info
    - util/annotations/annotations.go:90 AsStrings splits warnings/infos and appends the position
    - util/annotations/annotations.go:150-164 annotation texts
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 10.0
        - '0.16666666666666666'
    cites:
    - crates/parqtel-server/src/handlers/query/common.rs:12-19 PrometheusResponse has `warnings` only; there is no `infos` field
    - crates/parqtel-query/src/executor/metrics.rs:72,122,329 warnings are truncation/step notes, not PromQL annotations; the evaluator returns none
```

### AN2  `rate(c_total[60s])`

Fixture:

- `c_total @ 10s step: 0 10`

Evaluation: instant query at t=10s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go:3001 annotation + annotations.AsStrings`: `{} => 0.16666666666666666@10`

**Parqtel observed:** `{__name__="c_total"} => 0.16666666666666666@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: AN2
  topic: annotations
  mode: instant
  query: rate(c_total[60s])
  fixture:
    series:
    - name: c_total
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - '0.16666666666666666'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go:3001 annotation + annotations.AsStrings
    cites:
    - promql/engine.go:3001-3015 possible non-counter info
    - util/annotations/annotations.go:90 AsStrings splits warnings/infos and appends the position
    - util/annotations/annotations.go:150-164 annotation texts
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c_total
        value:
        - 10.0
        - '0.16666666666666666'
    cites:
    - crates/parqtel-server/src/handlers/query/common.rs:12-19 PrometheusResponse has `warnings` only; there is no `infos` field
    - crates/parqtel-query/src/executor/metrics.rs:72,122,329 warnings are truncation/step notes, not PromQL annotations; the evaluator returns none
```

### AN3  `increase(c[60s])`

Fixture:

- `c @ 10s step: 0 10`

Evaluation: instant query at t=10s.

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go:3001 annotation + annotations.AsStrings`: `{} => 10@10`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 10@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: AN3
  topic: annotations
  mode: instant
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - '10'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go:3001 annotation + annotations.AsStrings
    cites:
    - promql/engine.go:3001-3015 possible non-counter info
    - util/annotations/annotations.go:90 AsStrings splits warnings/infos and appends the position
    - util/annotations/annotations.go:150-164 annotation texts
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 10.0
        - '10'
    cites:
    - crates/parqtel-server/src/handlers/query/common.rs:12-19 PrometheusResponse has `warnings` only; there is no `infos` field
    - crates/parqtel-query/src/executor/metrics.rs:72,122,329 warnings are truncation/step notes, not PromQL annotations; the evaluator returns none
```

### AN4  `histogram_quantile(0.5, c)`

Fixture:

- `c @ 10s step: 0 10`

Evaluation: instant query at t=10s.

Why it matters: series without le label

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go:3001 annotation + annotations.AsStrings`: `(empty)`  warnings=['PromQL warning: bucket label "le" is missing or has a malformed value of "" (1:25)']

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: AN4
  topic: annotations
  mode: instant
  query: histogram_quantile(0.5, c)
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
  eval:
    at_s: 10
  expected:
    type: vector
    result: []
    warnings:
    - 'PromQL warning: bucket label "le" is missing or has a malformed value of "" (1:25)'
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go:3001 annotation + annotations.AsStrings
    cites:
    - promql/engine.go:3001-3015 possible non-counter info
    - util/annotations/annotations.go:90 AsStrings splits warnings/infos and appends the position
    - util/annotations/annotations.go:150-164 annotation texts
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - crates/parqtel-server/src/handlers/query/common.rs:12-19 PrometheusResponse has `warnings` only; there is no `infos` field
    - crates/parqtel-query/src/executor/metrics.rs:72,122,329 warnings are truncation/step notes, not PromQL annotations; the evaluator returns none
```

### AN5  `delta(c[60s])`

Fixture:

- `c @ 10s step: 0 10`

Evaluation: instant query at t=10s.

Why it matters: delta is for gauges: no counter-name info

**Expected (Prometheus) [SOURCE-DERIVED]** from `engine.go:3001 annotation + annotations.AsStrings`: `{} => 15@10`

**Parqtel observed:** `{__name__="c"} => 15@10.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: AN5
  topic: annotations
  mode: instant
  query: delta(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
  eval:
    at_s: 10
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 10
      - '15'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: engine.go:3001 annotation + annotations.AsStrings
    cites:
    - promql/engine.go:3001-3015 possible non-counter info
    - util/annotations/annotations.go:90 AsStrings splits warnings/infos and appends the position
    - util/annotations/annotations.go:150-164 annotation texts
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        value:
        - 10.0
        - '15'
    cites:
    - crates/parqtel-server/src/handlers/query/common.rs:12-19 PrometheusResponse has `warnings` only; there is no `infos` field
    - crates/parqtel-query/src/executor/metrics.rs:72,122,329 warnings are truncation/step notes, not PromQL annotations; the evaluator returns none
```


## timestamp()  (`timestamp-fn`)

`timestamp(v)` returns the timestamp of the sample that was selected. Applied to a non-selector expression it is the evaluation time.

Prometheus source:

- `promql/functions.go:2262-2274 funcTimestamp uses el.T`
- `promql/engine.go:3277 rangeEvalTimestampFunctionOverVectorSelector (selects with the original sample timestamp)`

Parqtel code:

- `crates/parqtel-query/src/eval/calls.rs:150-160 timestamp returns the evaluation time for every present series (comment at :152-159 says so)`

### TS1  `timestamp(up)`

Fixture:

- `up{job="x"} @ 10s step: 3`

Evaluation: instant query at t=20s.

Why it matters: sample is 20s old; timestamp() returns the sample time, not eval time

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcTimestamp`: `{job="x"} => 0@20`

**Parqtel observed:** `{__name__="up",job="x"} => 0@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: TS1
  topic: timestamp-fn
  mode: instant
  query: timestamp(up)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcTimestamp
    cites:
    - promql/functions.go:2262-2274 funcTimestamp uses el.T
    - promql/engine.go:3277 rangeEvalTimestampFunctionOverVectorSelector (selects with the original sample timestamp)
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:150-160 timestamp returns the evaluation time for every present series (comment at :152-159 says so)
```

### TS2  `timestamp(up + 0)`

Fixture:

- `up{job="x"} @ 10s step: 3`

Evaluation: instant query at t=20s.

Why it matters: through an expression the value is the eval time

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcTimestamp`: `{job="x"} => 20@20`

**Parqtel observed:** `{__name__="up",job="x"} => 20@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: TS2
  topic: timestamp-fn
  mode: instant
  query: timestamp(up + 0)
  fixture:
    series:
    - name: up
      labels:
        job: x
      step_s: 10
      values:
      - '3'
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        job: x
      value:
      - 20
      - '20'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcTimestamp
    cites:
    - promql/functions.go:2262-2274 funcTimestamp uses el.T
    - promql/engine.go:3277 rangeEvalTimestampFunctionOverVectorSelector (selects with the original sample timestamp)
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: up
          job: x
        value:
        - 20.0
        - '20'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:150-160 timestamp returns the evaluation time for every present series (comment at :152-159 says so)
```


## range queries over the last window steps  (`range-tail`)

Range queries for the rate family. The server evaluates `rate`, `irate`, `increase` and `delta` on the AST path (`matcher.rs` needs_ast), so these run through `eval_steps_into`, which includes the final step.

Prometheus source:

- `promql/engine.go:2060`

Parqtel code:

- `crates/parqtel-query/src/eval/mod.rs eval_steps_into`

### LG1  `rate(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30 40 50 60 70 80 90`

Evaluation: range query start=30s end=60s step=10s.

Why it matters: range query over the last window step; the server evaluates rate-family calls on the AST path (matcher.rs needs_ast)

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue`: `{} => 0.5@30 0.6666666666666666@40 0.8333333333333334@50 1@60`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:6)']

**Parqtel observed:** `{__name__="c"} => 0.5@30.0 0.6666666666666666@40.0 0.8333333333333334@50.0 1@60.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LG1
  topic: range-tail
  mode: range
  query: rate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
      - '40'
      - '50'
      - '60'
      - '70'
      - '80'
      - '90'
  eval:
    start_s: 30
    end_s: 60
    step_s: 10
  expected:
    type: matrix
    result:
    - metric: {}
      values:
      - - 30
        - '0.5'
      - - 40
        - '0.6666666666666666'
      - - 50
        - '0.8333333333333334'
      - - 60
        - '1'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:6)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        values:
        - - 30.0
          - '0.5'
        - - 40.0
          - '0.6666666666666666'
        - - 50.0
          - '0.8333333333333334'
        - - 60.0
          - '1'
    cites:
    - crates/parqtel-query/src/eval/mod.rs eval_steps_into
```

### LG2  `irate(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30 40 50 60 70 80 90`

Evaluation: range query start=30s end=60s step=10s.

Why it matters: range query over the last window step; the server evaluates rate-family calls on the AST path (matcher.rs needs_ast)

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue`: `{} => 1@30 1@40 1@50 1@60`

**Parqtel observed:** `{__name__="c"} => 1@30.0 1@40.0 1@50.0 1@60.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LG2
  topic: range-tail
  mode: range
  query: irate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
      - '40'
      - '50'
      - '60'
      - '70'
      - '80'
      - '90'
  eval:
    start_s: 30
    end_s: 60
    step_s: 10
  expected:
    type: matrix
    result:
    - metric: {}
      values:
      - - 30
        - '1'
      - - 40
        - '1'
      - - 50
        - '1'
      - - 60
        - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        values:
        - - 30.0
          - '1'
        - - 40.0
          - '1'
        - - 50.0
          - '1'
        - - 60.0
          - '1'
    cites:
    - crates/parqtel-query/src/eval/mod.rs eval_steps_into
```

### LG3  `increase(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30 40 50 60 70 80 90`

Evaluation: range query start=30s end=60s step=10s.

Why it matters: range query over the last window step; the server evaluates rate-family calls on the AST path (matcher.rs needs_ast)

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue`: `{} => 30@30 40@40 50@50 60@60`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 30@30.0 40@40.0 50@50.0 60@60.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LG3
  topic: range-tail
  mode: range
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
      - '40'
      - '50'
      - '60'
      - '70'
      - '80'
      - '90'
  eval:
    start_s: 30
    end_s: 60
    step_s: 10
  expected:
    type: matrix
    result:
    - metric: {}
      values:
      - - 30
        - '30'
      - - 40
        - '40'
      - - 50
        - '50'
      - - 60
        - '60'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        values:
        - - 30.0
          - '30'
        - - 40.0
          - '40'
        - - 50.0
          - '50'
        - - 60.0
          - '60'
    cites:
    - crates/parqtel-query/src/eval/mod.rs eval_steps_into
```

### LG4  `delta(c[60s])`

Fixture:

- `c @ 10s step: 0 10 20 30 40 50 60 70 80 90`

Evaluation: range query start=30s end=60s step=10s.

Why it matters: range query over the last window step; the server evaluates rate-family calls on the AST path (matcher.rs needs_ast)

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue`: `{} => 35@30 45@40 60@50 60@60`

**Parqtel observed:** `{__name__="c"} => 35@30.0 45@40.0 60@50.0 60@60.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LG4
  topic: range-tail
  mode: range
  query: delta(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '0'
      - '10'
      - '20'
      - '30'
      - '40'
      - '50'
      - '60'
      - '70'
      - '80'
      - '90'
  eval:
    start_s: 30
    end_s: 60
    step_s: 10
  expected:
    type: matrix
    result:
    - metric: {}
      values:
      - - 30
        - '35'
      - - 40
        - '45'
      - - 50
        - '60'
      - - 60
        - '60'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        values:
        - - 30.0
          - '35'
        - - 40.0
          - '45'
        - - 50.0
          - '60'
        - - 60.0
          - '60'
    cites:
    - crates/parqtel-query/src/eval/mod.rs eval_steps_into
```

### LG5  `increase(c[60s])`

Fixture:

- `c @ 10s step: 1 11 21 31`

Evaluation: range query start=30s end=40s step=10s.

Why it matters: RX3 fixture, range query: one step at t=30

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue`: `{} => 31.000000000000004@30 41@40`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 31.000000000000004@30.0 41@40.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LG5
  topic: range-tail
  mode: range
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '1'
      - '11'
      - '21'
      - '31'
  eval:
    start_s: 30
    end_s: 40
    step_s: 10
  expected:
    type: matrix
    result:
    - metric: {}
      values:
      - - 30
        - '31.000000000000004'
      - - 40
        - '41'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        values:
        - - 30.0
          - '31.000000000000004'
        - - 40.0
          - '41'
    cites:
    - crates/parqtel-query/src/eval/mod.rs eval_steps_into
```

### LG6  `increase(c[60s])`

Fixture:

- `c @ 10s step: 100 110 120 0 10 20`

Evaluation: range query start=50s end=60s step=10s.

Why it matters: CR1 fixture, range query: one step at t=50

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue`: `{} => 48@50 45@60`  infos=['PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)']

**Parqtel observed:** `{__name__="c"} => 48@50.0 45@60.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LG6
  topic: range-tail
  mode: range
  query: increase(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '100'
      - '110'
      - '120'
      - '0'
      - '10'
      - '20'
  eval:
    start_s: 50
    end_s: 60
    step_s: 10
  expected:
    type: matrix
    result:
    - metric: {}
      values:
      - - 50
        - '48'
      - - 60
        - '45'
    warnings: []
    infos:
    - 'PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: "c" (1:10)'
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        values:
        - - 50.0
          - '48'
        - - 60.0
          - '45'
    cites:
    - crates/parqtel-query/src/eval/mod.rs eval_steps_into
```

### LG7  `irate(c[60s])`

Fixture:

- `c @ 10s step: 5 9 3`

Evaluation: range query start=20s end=30s step=10s.

Why it matters: IR2 fixture, range query: one step at t=20

**Expected (Prometheus) [SOURCE-DERIVED]** from `extrapolatedRate / instantValue`: `{} => 0.3@20 0.3@30`

**Parqtel observed:** `{__name__="c"} => 0.3@20.0 0.3@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: LG7
  topic: range-tail
  mode: range
  query: irate(c[60s])
  fixture:
    series:
    - name: c
      labels: {}
      step_s: 10
      values:
      - '5'
      - '9'
      - '3'
  eval:
    start_s: 20
    end_s: 30
    step_s: 10
  expected:
    type: matrix
    result:
    - metric: {}
      values:
      - - 20
        - '0.3'
      - - 30
        - '0.3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: extrapolatedRate / instantValue
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: c
        values:
        - - 20.0
          - '0.3'
        - - 30.0
          - '0.3'
    cites:
    - crates/parqtel-query/src/eval/mod.rs eval_steps_into
```


## server routing: legacy plan path vs AST engine  (`legacy-plan-path`)

Default ParQL mode serves a plain selector range query through the legacy plan path, not the AST evaluator. These cases run `aggregation::downsample_plan` directly as a library call, with the arguments the executor uses for a range query.

Prometheus source:

- `promql/engine.go:2060`

Parqtel code:

- `crates/parqtel-query/src/matcher.rs:497-537 needs_ast decides the route`
- `crates/parqtel-server/src/handlers/query/metrics.rs:145 instant route, :350-351 range route`
- `crates/parqtel-query/src/executor/metrics.rs:468-490 downsample_plan for a range; with step_ns None (instant) the scanned points are returned raw`
- `crates/parqtel-query/src/aggregation.rs:233-299 downsample_plan, :344-399 windowed path`

### SAL1  `x`

Fixture:

- `x @ 10s step: 1 2 3 4 5`

Evaluation: range query start=0s end=35s step=15s (parqtel side run through `downsample_plan`).

Why it matters: SA1 fixture through legacy range path (plain selector => Avg over [t,t+step) windows)

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.rangeEval / subqueryEvaluationTimes`: `{__name__="x"} => 1@0 2@15 4@30`

**Parqtel observed:** `{} => 1.5@0.0 3@15.0 4.5@30.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: disagrees.** legacy plan path (aggregation::downsample_plan) called directly

```yaml
- id: SAL1
  topic: legacy-plan-path
  mode: range
  query: x
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '5'
  eval:
    start_s: 0
    end_s: 35
    step_s: 15
  expected:
    type: matrix
    result:
    - metric:
        __name__: x
      values:
      - - 0
        - '1'
      - - 15
        - '2'
      - - 30
        - '4'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.rangeEval / subqueryEvaluationTimes
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: disagrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric: {}
        values:
        - - 0.0
          - '1.5'
        - - 15.0
          - '3'
        - - 30.0
          - '4.5'
    cites:
    - crates/parqtel-query/src/matcher.rs:497-537 needs_ast decides the route
    - crates/parqtel-server/src/handlers/query/metrics.rs:145 instant route, :350-351 range route
    - crates/parqtel-query/src/executor/metrics.rs:468-490 downsample_plan for a range; with step_ns None (instant) the scanned points are returned raw
```

### SAL2  `x`

Fixture:

- `x @ 10s step: 1 2 3 4 5`

Evaluation: range query start=0s end=40s step=20s (parqtel side run through `downsample_plan`).

Why it matters: SA2 fixture through legacy range path

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.rangeEval / subqueryEvaluationTimes`: `{__name__="x"} => 1@0 3@20 5@40`

**Parqtel observed:** `{} => 1.5@0.0 3.5@20.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: disagrees.** legacy plan path (aggregation::downsample_plan) called directly

```yaml
- id: SAL2
  topic: legacy-plan-path
  mode: range
  query: x
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '5'
  eval:
    start_s: 0
    end_s: 40
    step_s: 20
  expected:
    type: matrix
    result:
    - metric:
        __name__: x
      values:
      - - 0
        - '1'
      - - 20
        - '3'
      - - 40
        - '5'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.rangeEval / subqueryEvaluationTimes
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: disagrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric: {}
        values:
        - - 0.0
          - '1.5'
        - - 20.0
          - '3.5'
    cites:
    - crates/parqtel-query/src/matcher.rs:497-537 needs_ast decides the route
    - crates/parqtel-server/src/handlers/query/metrics.rs:145 instant route, :350-351 range route
    - crates/parqtel-query/src/executor/metrics.rs:468-490 downsample_plan for a range; with step_ns None (instant) the scanned points are returned raw
```

### SAL3  `x`

Fixture:

- `x @ 10s step: 1 2 3 4 5`

Evaluation: range query start=0s end=40s step=40s (parqtel side run through `downsample_plan`).

Why it matters: SA3 fixture through legacy range path

**Expected (Prometheus) [SOURCE-DERIVED]** from `evaluator.rangeEval / subqueryEvaluationTimes`: `{__name__="x"} => 1@0 5@40`

**Parqtel observed:** `{} => 2.5@0.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: disagrees.** legacy plan path (aggregation::downsample_plan) called directly

```yaml
- id: SAL3
  topic: legacy-plan-path
  mode: range
  query: x
  fixture:
    series:
    - name: x
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '5'
  eval:
    start_s: 0
    end_s: 40
    step_s: 40
  expected:
    type: matrix
    result:
    - metric:
        __name__: x
      values:
      - - 0
        - '1'
      - - 40
        - '5'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: evaluator.rangeEval / subqueryEvaluationTimes
    cites:
    - promql/engine.go:2060
  parqtel:
    verdict: disagrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric: {}
        values:
        - - 0.0
          - '2.5'
    cites:
    - crates/parqtel-query/src/matcher.rs:497-537 needs_ast decides the route
    - crates/parqtel-server/src/handlers/query/metrics.rs:145 instant route, :350-351 range route
    - crates/parqtel-query/src/executor/metrics.rs:468-490 downsample_plan for a range; with step_ns None (instant) the scanned points are returned raw
```


## experimental functions against the oracle with experimental functions enabled  (`experimental-fn`)

The production engine rejects these functions, so the expected values come from the same pinned engine run with experimental functions enabled (`PROM_MODE=experimental`). Parqtel runs them with `query.experimental_functions` on.

Prometheus source:

- `promql/functions.go`

Parqtel code:

- `crates/parqtel-query/src/eval/range_fn.rs`
- `crates/parqtel-query/src/eval/calls.rs`

### XT1  `ts_of_max_over_time(v[60s])`

Fixture:

- `v @ 10s step: 1 5 2 6 3`

Evaluation: instant query at t=40s.

Why it matters: ties: the first maximum wins; returns the sample time in seconds

**Expected (Prometheus) [SOURCE-DERIVED]** from ``: `ERR: PARSE: 1:1: parse error: function "ts_of_max_over_time" is not enabled`

**Parqtel observed:** `{__name__="v"} => 30@40.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: XT1
  topic: experimental-fn
  mode: instant
  query: ts_of_max_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels: {}
      step_s: 10
      values:
      - '1'
      - '5'
      - '2'
      - '6'
      - '3'
  eval:
    at_s: 40
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "ts_of_max_over_time" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: ''
    cites:
    - promql/functions.go
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
        value:
        - 40.0
        - '30'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs
    - crates/parqtel-query/src/eval/calls.rs
```

### XT2  `ts_of_min_over_time(v[60s])`

Fixture:

- `v @ 10s step: 4 1 2 5 3`

Evaluation: instant query at t=40s.

Why it matters: minimum at 10s, distinct from the maximum at 30s, so a max/min mix-up fails

**Expected (Prometheus) [SOURCE-DERIVED]** from ``: `ERR: PARSE: 1:1: parse error: function "ts_of_min_over_time" is not enabled`

**Parqtel observed:** `{__name__="v"} => 10@40.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: XT2
  topic: experimental-fn
  mode: instant
  query: ts_of_min_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels: {}
      step_s: 10
      values:
      - '4'
      - '1'
      - '2'
      - '5'
      - '3'
  eval:
    at_s: 40
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "ts_of_min_over_time" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: ''
    cites:
    - promql/functions.go
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
        value:
        - 40.0
        - '10'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs
    - crates/parqtel-query/src/eval/calls.rs
```

### XT3  `ts_of_first_over_time(v[60s])`

Fixture:

- `v @ 10s step: 4 1 2`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from ``: `ERR: PARSE: 1:1: parse error: function "ts_of_first_over_time" is not enabled`

**Parqtel observed:** `{__name__="v"} => 0@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: XT3
  topic: experimental-fn
  mode: instant
  query: ts_of_first_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels: {}
      step_s: 10
      values:
      - '4'
      - '1'
      - '2'
  eval:
    at_s: 20
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "ts_of_first_over_time" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: ''
    cites:
    - promql/functions.go
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
        value:
        - 20.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs
    - crates/parqtel-query/src/eval/calls.rs
```

### XT4  `ts_of_last_over_time(v[60s])`

Fixture:

- `v @ 10s step: 4 1 2`

Evaluation: instant query at t=20s.

**Expected (Prometheus) [SOURCE-DERIVED]** from ``: `ERR: PARSE: 1:1: parse error: function "ts_of_last_over_time" is not enabled`

**Parqtel observed:** `{__name__="v"} => 20@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: XT4
  topic: experimental-fn
  mode: instant
  query: ts_of_last_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels: {}
      step_s: 10
      values:
      - '4'
      - '1'
      - '2'
  eval:
    at_s: 20
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "ts_of_last_over_time" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: ''
    cites:
    - promql/functions.go
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
        value:
        - 20.0
        - '20'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs
    - crates/parqtel-query/src/eval/calls.rs
```

### XT5  `start_timestamp(v)`

Fixture:

- `v @ 10s step: 1 2 3`

Evaluation: instant query at t=20s.

Why it matters: no start timestamps loaded: nothing to report

**Expected (Prometheus) [SOURCE-DERIVED]** from ``: `ERR: PARSE: 1:1: parse error: function "start_timestamp" is not enabled`

**Parqtel observed:** `(empty)` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: XT5
  topic: experimental-fn
  mode: instant
  query: start_timestamp(v)
  fixture:
    series:
    - name: v
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
  eval:
    at_s: 20
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "start_timestamp" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: ''
    cites:
    - promql/functions.go
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result: []
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs
    - crates/parqtel-query/src/eval/calls.rs
```

### XQ1  `histogram_quantiles(b, "q", 0.5, 0.9)`

Fixture:

- `b{le="1"} @ 10s step: 2`
- `b{le="+Inf"} @ 10s step: 4`

Evaluation: instant query at t=0s.

Why it matters: two quantiles, one series each, labelled q

**Expected (Prometheus) [SOURCE-DERIVED]** from ``: `ERR: PARSE: 1:1: parse error: function "histogram_quantiles" is not enabled`

**Parqtel observed:** `{q="0.5"} => 1@0.0; {q="0.9"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: XQ1
  topic: experimental-fn
  mode: instant
  query: histogram_quantiles(b, "q", 0.5, 0.9)
  fixture:
    series:
    - name: b
      labels:
        le: '1'
      step_s: 10
      values:
      - '2'
    - name: b
      labels:
        le: +Inf
      step_s: 10
      values:
      - '4'
  eval:
    at_s: 0
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "histogram_quantiles" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: ''
    cites:
    - promql/functions.go
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          q: '0.5'
        value:
        - 0.0
        - '1'
      - metric:
          q: '0.9'
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs
    - crates/parqtel-query/src/eval/calls.rs
```

### XI1  `info(v)`

Fixture:

- `v{job="a"} @ 10s step: 1 2 3`
- `target_info{job="a",k="v"} @ 10s step: 1 1 1`

Evaluation: instant query at t=20s.

Why it matters: target_info joins k="v" onto v

**Expected (Prometheus) [SOURCE-DERIVED]** from ``: `ERR: PARSE: 1:1: parse error: function "info" is not enabled`

**Parqtel observed:** `{__name__="v",job="a",k="v"} => 3@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: XI1
  topic: experimental-fn
  mode: instant
  query: info(v)
  fixture:
    series:
    - name: v
      labels:
        job: a
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
    - name: target_info
      labels:
        job: a
        k: v
      step_s: 10
      values:
      - '1'
      - '1'
      - '1'
  eval:
    at_s: 20
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "info" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: ''
    cites:
    - promql/functions.go
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          job: a
          k: v
        value:
        - 20.0
        - '3'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs
    - crates/parqtel-query/src/eval/calls.rs
```


## function availability  (`function-gating`)

`holt_winters` no longer exists. `double_exponential_smoothing` is experimental and rejected unless the feature flag `promql-experimental-functions` is set.

Prometheus source:

- `promql/parser/functions.go:220-225 double_exponential_smoothing Experimental: true`
- `promql/parser/generated_parser.y.go:1533 `function %q is not enabled``
- `cmd/prometheus/main.go:1030-1056 EngineOpts (Parser options from the feature flags)`

Parqtel code:

- `crates/parqtel-query/src/eval/range_fn.rs:168 accepts both names`

### FN1  `holt_winters(g[60s], 0.5, 0.5)`

Fixture:

- `g @ 10s step: 1 2 3 4`

Evaluation: instant query at t=30s.

Why it matters: holt_winters was removed upstream

**Expected (Prometheus) [SOURCE-DERIVED]** from `parser (generated_parser.y.go)`: `ERR: PARSE: 1:1: parse error: unknown function with name "holt_winters"`

**Parqtel observed:** `{__name__="g"} => 4@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: disagrees.** 

```yaml
- id: FN1
  topic: function-gating
  mode: instant
  query: holt_winters(g[60s], 0.5, 0.5)
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
  eval:
    at_s: 30
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: unknown function with name "holt_winters"'
  expected_label: SOURCE-DERIVED
  source:
    go: parser (generated_parser.y.go)
    cites:
    - 'promql/parser/functions.go:220-225 double_exponential_smoothing Experimental: true'
    - promql/parser/generated_parser.y.go:1533 `function %q is not enabled`
    - cmd/prometheus/main.go:1030-1056 EngineOpts (Parser options from the feature flags)
  parqtel:
    verdict: disagrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 30.0
        - '4'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:168 accepts both names
```

### FN2  `double_exponential_smoothing(g[60s], 0.5, 0.5)`

Fixture:

- `g @ 10s step: 1 2 3 4`

Evaluation: instant query at t=30s.

Why it matters: experimental: parse error unless EnableExperimentalFunctions (parser.Options)

**Expected (Prometheus) [SOURCE-DERIVED]** from `parser (generated_parser.y.go)`: `ERR: PARSE: 1:1: parse error: function "double_exponential_smoothing" is not enabled`

**Parqtel observed:** `{__name__="g"} => 4@30.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: FN2
  topic: function-gating
  mode: instant
  query: double_exponential_smoothing(g[60s], 0.5, 0.5)
  fixture:
    series:
    - name: g
      labels: {}
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
  eval:
    at_s: 30
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "double_exponential_smoothing" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: parser (generated_parser.y.go)
    cites:
    - 'promql/parser/functions.go:220-225 double_exponential_smoothing Experimental: true'
    - promql/parser/generated_parser.y.go:1533 `function %q is not enabled`
    - cmd/prometheus/main.go:1030-1056 EngineOpts (Parser options from the feature flags)
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: g
        value:
        - 30.0
        - '4'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:168 accepts both names
```


## VERIFY functions from compat/promql-parity.yaml  (`verify-fn`)

One case per function marked VERIFY in `compat/promql-parity.yaml`, with NaN, Inf, signed-zero and calendar-boundary inputs. Date functions read the sample value as epoch seconds and truncate toward zero before extracting UTC components (a NaN timestamp converts to an integer by a platform-dependent Go rule: 0 on arm64, which is where these values were produced). Each item names its producing Go function and the parqtel code it exercises.

Prometheus source:

- `promql/functions.go:2932 dateWrapper`
- `promql/functions.go:2129 funcFloor and the other simple float functions`

Parqtel code:

- `crates/parqtel-query/src/eval/functions.rs:116 date_component`
- `crates/parqtel-query/src/eval/functions.rs:58 map_values drops series whose result is NaN`
- `crates/parqtel-query/src/eval/range_fn.rs:329 range functions drop a NaN result`

### VF_asinh  `asinh(v)`

Fixture:

- `v{e="0"} @ 10s step: -Inf`
- `v{e="1"} @ 10s step: NaN`
- `v{e="2"} @ 10s step: +Inf`
- `v{e="3"} @ 10s step: -0.0`

Evaluation: instant query at t=0s.

Why it matters: asinh(-Inf)=-Inf, NaN propagates, -0 keeps its sign

Provenance: case `VF_asinh` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAsinh`: `{e="0"} => -Inf@0; {e="1"} => NaN@0; {e="2"} => +Inf@0; {e="3"} => -0@0`

**Parqtel observed:** `{__name__="v",e="0"} => -inf@0.0; {__name__="v",e="1"} => NaN@0.0; {__name__="v",e="2"} => inf@0.0; {__name__="v",e="3"} => -0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_asinh
  topic: verify-fn
  mode: instant
  query: asinh(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - +Inf
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '-0.0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - -Inf
    - metric:
        e: '1'
      value:
      - 0
      - NaN
    - metric:
        e: '2'
      value:
      - 0
      - +Inf
    - metric:
        e: '3'
      value:
      - 0
      - '-0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAsinh
    cites:
    - promql/functions.go:2214 funcAsinh
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - -inf
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - inf
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '-0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_asinh in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_atan  `atan(v)`

Fixture:

- `v{e="0"} @ 10s step: -Inf`
- `v{e="1"} @ 10s step: +Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: -0.0`

Evaluation: instant query at t=0s.

Why it matters: atan(+-Inf)=+-pi/2

Provenance: case `VF_atan` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcAtan`: `{e="0"} => -1.5707963267948966@0; {e="1"} => 1.5707963267948966@0; {e="2"} => NaN@0; {e="3"} => -0@0`

**Parqtel observed:** `{__name__="v",e="0"} => -1.5707963267948966@0.0; {__name__="v",e="1"} => 1.5707963267948966@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => -0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_atan
  topic: verify-fn
  mode: instant
  query: atan(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - +Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '-0.0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '-1.5707963267948966'
    - metric:
        e: '1'
      value:
      - 0
      - '1.5707963267948966'
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '-0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcAtan
    cites:
    - promql/functions.go:2194 funcAtan
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '-1.5707963267948966'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '1.5707963267948966'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '-0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_atan in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_cos  `cos(v)`

Fixture:

- `v{e="0"} @ 10s step: +Inf`
- `v{e="1"} @ 10s step: -Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: 0`

Evaluation: instant query at t=0s.

Why it matters: cos(+-Inf) is NaN, not an error

Provenance: case `VF_cos` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcCos`: `{e="0"} => NaN@0; {e="1"} => NaN@0; {e="2"} => NaN@0; {e="3"} => 1@0`

**Parqtel observed:** `{__name__="v",e="0"} => NaN@0.0; {__name__="v",e="1"} => NaN@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_cos
  topic: verify-fn
  mode: instant
  query: cos(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - +Inf
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - NaN
    - metric:
        e: '1'
      value:
      - 0
      - NaN
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcCos
    cites:
    - promql/functions.go:2174 funcCos
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_cos in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_cosh  `cosh(v)`

Fixture:

- `v{e="0"} @ 10s step: 711`
- `v{e="1"} @ 10s step: -711`
- `v{e="2"} @ 10s step: -Inf`
- `v{e="3"} @ 10s step: NaN`

Evaluation: instant query at t=0s.

Why it matters: cosh overflows to +Inf near |x|~710.5

Provenance: case `VF_cosh` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcCosh`: `{e="0"} => +Inf@0; {e="1"} => +Inf@0; {e="2"} => +Inf@0; {e="3"} => NaN@0`

**Parqtel observed:** `{__name__="v",e="0"} => inf@0.0; {__name__="v",e="1"} => inf@0.0; {__name__="v",e="2"} => inf@0.0; {__name__="v",e="3"} => NaN@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_cosh
  topic: verify-fn
  mode: instant
  query: cosh(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '711'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '-711'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - +Inf
    - metric:
        e: '1'
      value:
      - 0
      - +Inf
    - metric:
        e: '2'
      value:
      - 0
      - +Inf
    - metric:
        e: '3'
      value:
      - 0
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcCosh
    cites:
    - promql/functions.go:2204 funcCosh
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - inf
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - inf
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - inf
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_cosh in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_days_in_month  `days_in_month(v)`

Fixture:

- `v{e="0"} @ 10s step: 1709251199`
- `v{e="1"} @ 10s step: 4107542399`
- `v{e="2"} @ 10s step: 4107542400`
- `v{e="3"} @ 10s step: NaN`

Evaluation: instant query at t=0s.

Why it matters: Feb 2024 leap=29, Feb 2100 non-leap century=28, Mar 2100=31; NaN timestamp

Provenance: case `VF_days_in_month` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDaysInMonth`: `{e="0"} => 29@0; {e="1"} => 28@0; {e="2"} => 31@0; {e="3"} => 31@0`

**Parqtel observed:** `{__name__="v",e="0"} => 29@0.0; {__name__="v",e="1"} => 28@0.0; {__name__="v",e="2"} => 31@0.0; {__name__="v",e="3"} => 31@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_days_in_month
  topic: verify-fn
  mode: instant
  query: days_in_month(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '1709251199'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '4107542399'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '4107542400'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '29'
    - metric:
        e: '1'
      value:
      - 0
      - '28'
    - metric:
        e: '2'
      value:
      - 0
      - '31'
    - metric:
        e: '3'
      value:
      - 0
      - '31'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDaysInMonth
    cites:
    - promql/functions.go:2960 funcDaysInMonth
    - promql/functions.go:2932 dateWrapper
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '29'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '28'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '31'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '31'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:116 date_component
    - crates/parqtel-query/src/eval/calls.rs:275 date call arm
  provenance: case VF_days_in_month in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_day_of_month  `day_of_month(v)`

Fixture:

- `v{e="0"} @ 10s step: 951868800`
- `v{e="1"} @ 10s step: 1709251199`
- `v{e="2"} @ 10s step: -1`
- `v{e="3"} @ 10s step: NaN`

Evaluation: instant query at t=0s.

Why it matters: 2000-03-01=1, 2024-02-29=29, 1969-12-31=31; NaN timestamp

Provenance: case `VF_day_of_month` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDayOfMonth`: `{e="0"} => 1@0; {e="1"} => 29@0; {e="2"} => 31@0; {e="3"} => 1@0`

**Parqtel observed:** `{__name__="v",e="0"} => 1@0.0; {__name__="v",e="1"} => 29@0.0; {__name__="v",e="2"} => 31@0.0; {__name__="v",e="3"} => 1@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_day_of_month
  topic: verify-fn
  mode: instant
  query: day_of_month(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '951868800'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '1709251199'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '-1'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '1'
    - metric:
        e: '1'
      value:
      - 0
      - '29'
    - metric:
        e: '2'
      value:
      - 0
      - '31'
    - metric:
        e: '3'
      value:
      - 0
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDayOfMonth
    cites:
    - promql/functions.go:2967 funcDayOfMonth
    - promql/functions.go:2932 dateWrapper
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '1'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '29'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '31'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:116 date_component
    - crates/parqtel-query/src/eval/calls.rs:275 date call arm
  provenance: case VF_day_of_month in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_day_of_week  `day_of_week(v)`

Fixture:

- `v{e="0"} @ 10s step: 946684800`
- `v{e="1"} @ 10s step: -1`
- `v{e="2"} @ 10s step: 1709251200`
- `v{e="3"} @ 10s step: -2208988801`

Evaluation: instant query at t=0s.

Why it matters: Sunday=0: 2000-01-01=6, 1969-12-31=3, 2024-03-01=5, 1899-12-31=0 (pre-1900)

Provenance: case `VF_day_of_week` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDayOfWeek`: `{e="0"} => 6@0; {e="1"} => 3@0; {e="2"} => 5@0; {e="3"} => 0@0`

**Parqtel observed:** `{__name__="v",e="0"} => 6@0.0; {__name__="v",e="1"} => 3@0.0; {__name__="v",e="2"} => 5@0.0; {__name__="v",e="3"} => 0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_day_of_week
  topic: verify-fn
  mode: instant
  query: day_of_week(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '946684800'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '-1'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '1709251200'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '-2208988801'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '6'
    - metric:
        e: '1'
      value:
      - 0
      - '3'
    - metric:
        e: '2'
      value:
      - 0
      - '5'
    - metric:
        e: '3'
      value:
      - 0
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDayOfWeek
    cites:
    - promql/functions.go:2974 funcDayOfWeek
    - promql/functions.go:2932 dateWrapper
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '6'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '3'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '5'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:116 date_component
    - crates/parqtel-query/src/eval/calls.rs:275 date call arm
  provenance: case VF_day_of_week in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_day_of_year  `day_of_year(v)`

Fixture:

- `v{e="0"} @ 10s step: 1704067199`
- `v{e="1"} @ 10s step: 1709251200`
- `v{e="2"} @ 10s step: 946684800`
- `v{e="3"} @ 10s step: 4107542399`

Evaluation: instant query at t=0s.

Why it matters: 2023-12-31=365, 2024-03-01=61 (leap), 2000-01-01=1, 2100-02-28=59

Provenance: case `VF_day_of_year` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDayOfYear`: `{e="0"} => 365@0; {e="1"} => 61@0; {e="2"} => 1@0; {e="3"} => 59@0`

**Parqtel observed:** `{__name__="v",e="0"} => 365@0.0; {__name__="v",e="1"} => 61@0.0; {__name__="v",e="2"} => 1@0.0; {__name__="v",e="3"} => 59@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_day_of_year
  topic: verify-fn
  mode: instant
  query: day_of_year(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '1704067199'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '1709251200'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '946684800'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '4107542399'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '365'
    - metric:
        e: '1'
      value:
      - 0
      - '61'
    - metric:
        e: '2'
      value:
      - 0
      - '1'
    - metric:
        e: '3'
      value:
      - 0
      - '59'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDayOfYear
    cites:
    - promql/functions.go:2981 funcDayOfYear
    - promql/functions.go:2932 dateWrapper
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '365'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '61'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '1'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '59'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:116 date_component
    - crates/parqtel-query/src/eval/calls.rs:275 date call arm
  provenance: case VF_day_of_year in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_deg  `deg(v)`

Fixture:

- `v{e="0"} @ 10s step: 3.141592653589793`
- `v{e="1"} @ 10s step: -Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: 0`

Evaluation: instant query at t=0s.

Why it matters: pi radians = 180 degrees; infinities stay infinite

Provenance: case `VF_deg` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcDeg`: `{e="0"} => 180@0; {e="1"} => -Inf@0; {e="2"} => NaN@0; {e="3"} => 0@0`

**Parqtel observed:** `{__name__="v",e="0"} => 180@0.0; {__name__="v",e="1"} => -inf@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => 0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_deg
  topic: verify-fn
  mode: instant
  query: deg(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '3.141592653589793'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '180'
    - metric:
        e: '1'
      value:
      - 0
      - -Inf
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcDeg
    cites:
    - promql/functions.go:2236 funcDeg
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '180'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - -inf
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_deg in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_exp  `exp(v)`

Fixture:

- `v{e="0"} @ 10s step: 710`
- `v{e="1"} @ 10s step: -Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: -745.2`

Evaluation: instant query at t=0s.

Why it matters: exp(-Inf)=0, exp(710) overflows to +Inf, denormal near -745

Provenance: case `VF_exp` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcExp`: `{e="0"} => +Inf@0; {e="1"} => 0@0; {e="2"} => NaN@0; {e="3"} => 0@0`

**Parqtel observed:** `{__name__="v",e="0"} => inf@0.0; {__name__="v",e="1"} => 0@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => 0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_exp
  topic: verify-fn
  mode: instant
  query: exp(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '710'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '-745.2'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - +Inf
    - metric:
        e: '1'
      value:
      - 0
      - '0'
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcExp
    cites:
    - promql/functions.go:2134 funcExp
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - inf
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '0'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_exp in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_floor  `floor(v)`

Fixture:

- `v{e="0"} @ 10s step: -0.5`
- `v{e="1"} @ 10s step: NaN`
- `v{e="2"} @ 10s step: -Inf`
- `v{e="3"} @ 10s step: 2.5`

Evaluation: instant query at t=0s.

Why it matters: floor rounds toward -Inf: -0.5 -> -1

Provenance: case `VF_floor` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcFloor`: `{e="0"} => -1@0; {e="1"} => NaN@0; {e="2"} => -Inf@0; {e="3"} => 2@0`

**Parqtel observed:** `{__name__="v",e="0"} => -1@0.0; {__name__="v",e="1"} => NaN@0.0; {__name__="v",e="2"} => -inf@0.0; {__name__="v",e="3"} => 2@0.0` (observed through the AST evaluator; the server would instead route this query to the legacy plan path (see LG items)). **Verdict: agrees.** 

```yaml
- id: VF_floor
  topic: verify-fn
  mode: instant
  query: floor(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '-0.5'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '2.5'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '-1'
    - metric:
        e: '1'
      value:
      - 0
      - NaN
    - metric:
        e: '2'
      value:
      - 0
      - -Inf
    - metric:
        e: '3'
      value:
      - 0
      - '2'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcFloor
    cites:
    - promql/functions.go:2129 funcFloor
  parqtel:
    verdict: agrees
    observed:
      route: legacy-plan (this value observed via the AST evaluator, a different engine)
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '-1'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - -inf
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '2'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_floor in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_hour  `hour(v)`

Fixture:

- `v{e="0"} @ 10s step: -1`
- `v{e="1"} @ 10s step: 4107542399`
- `v{e="2"} @ 10s step: 1709251200`
- `v{e="3"} @ 10s step: NaN`

Evaluation: instant query at t=0s.

Why it matters: UTC hour: 1969-12-31 23:59 -> 23; NaN timestamp

Provenance: case `VF_hour` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcHour`: `{e="0"} => 23@0; {e="1"} => 23@0; {e="2"} => 0@0; {e="3"} => 0@0`

**Parqtel observed:** `{__name__="v",e="0"} => 23@0.0; {__name__="v",e="1"} => 23@0.0; {__name__="v",e="2"} => 0@0.0; {__name__="v",e="3"} => 0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_hour
  topic: verify-fn
  mode: instant
  query: hour(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '-1'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '4107542399'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '1709251200'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '23'
    - metric:
        e: '1'
      value:
      - 0
      - '23'
    - metric:
        e: '2'
      value:
      - 0
      - '0'
    - metric:
        e: '3'
      value:
      - 0
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcHour
    cites:
    - promql/functions.go:2988 funcHour
    - promql/functions.go:2932 dateWrapper
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '23'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '23'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '0'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:116 date_component
    - crates/parqtel-query/src/eval/calls.rs:275 date call arm
  provenance: case VF_hour in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_mad_over_time  `mad_over_time(v[60s])`

Fixture:

- `v{e="0"} @ 10s step: 1 2 3 4 100`
- `v{e="1"} @ 10s step: 1 NaN 3 4 100`

Evaluation: instant query at t=40s.

Why it matters: experimental: rejected by Prometheus unless experimental functions are enabled; a NaN sample makes the result NaN

Provenance: case `VF_mad_over_time` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcMadOverTime`: `ERR: PARSE: 1:1: parse error: function "mad_over_time" is not enabled`

**Parqtel observed:** `{__name__="v",e="0"} => 1@40.0; {__name__="v",e="1"} => NaN@40.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_mad_over_time
  topic: verify-fn
  mode: instant
  query: mad_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '1'
      - '2'
      - '3'
      - '4'
      - '100'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '1'
      - NaN
      - '3'
      - '4'
      - '100'
  eval:
    at_s: 40
  expected:
    type: error
    result: []
    warnings: []
    infos: []
    error: 'PARSE: 1:1: parse error: function "mad_over_time" is not enabled'
  expected_label: SOURCE-DERIVED
  source:
    go: funcMadOverTime
    cites:
    - promql/functions.go:1646 funcMadOverTime
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 40.0
        - '1'
      - metric:
          __name__: v
          e: '1'
        value:
        - 40.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:214 mad_over_time
    - crates/parqtel-query/src/eval/range_fn.rs:329 a NaN result becomes no sample
  provenance: case VF_mad_over_time in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
  expected_with_experimental_functions:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 40
      - '1'
    - metric:
        e: '1'
      value:
      - 40
      - NaN
    warnings: []
    infos: []
```

### VF_min_over_time  `min_over_time(v[60s])`

Fixture:

- `v{e="0"} @ 10s step: 1 NaN 2`
- `v{e="1"} @ 10s step: -Inf 3 Inf`
- `v{e="2"} @ 10s step: NaN NaN NaN`

Evaluation: instant query at t=20s.

Why it matters: NaN is ignored while a number is present; an all-NaN window gives NaN; -Inf is the minimum

Provenance: case `VF_min_over_time` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcMinOverTime`: `{e="0"} => 1@20; {e="1"} => -Inf@20; {e="2"} => NaN@20`

**Parqtel observed:** `{__name__="v",e="0"} => 1@20.0; {__name__="v",e="1"} => -inf@20.0; {__name__="v",e="2"} => NaN@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_min_over_time
  topic: verify-fn
  mode: instant
  query: min_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '1'
      - NaN
      - '2'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - -Inf
      - '3'
      - Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
      - NaN
      - NaN
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 20
      - '1'
    - metric:
        e: '1'
      value:
      - 20
      - -Inf
    - metric:
        e: '2'
      value:
      - 20
      - NaN
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcMinOverTime
    cites:
    - promql/functions.go:1773 funcMinOverTime
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 20.0
        - '1'
      - metric:
          __name__: v
          e: '1'
        value:
        - 20.0
        - -inf
      - metric:
          __name__: v
          e: '2'
        value:
        - 20.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:230 min_over_time
    - crates/parqtel-query/src/eval/range_fn.rs:329 a NaN result becomes no sample
  provenance: case VF_min_over_time in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_minute  `minute(v)`

Fixture:

- `v{e="0"} @ 10s step: 1709251260`
- `v{e="1"} @ 10s step: 1709251199`
- `v{e="2"} @ 10s step: -0.5`
- `v{e="3"} @ 10s step: NaN`

Evaluation: instant query at t=0s.

Why it matters: 2024-03-01 00:01 -> 1; 23:59 -> 59; -0.5 truncates to epoch 0 -> 0; NaN timestamp

Provenance: case `VF_minute` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcMinute`: `{e="0"} => 1@0; {e="1"} => 59@0; {e="2"} => 0@0; {e="3"} => 0@0`

**Parqtel observed:** `{__name__="v",e="0"} => 1@0.0; {__name__="v",e="1"} => 59@0.0; {__name__="v",e="2"} => 0@0.0; {__name__="v",e="3"} => 0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_minute
  topic: verify-fn
  mode: instant
  query: minute(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '1709251260'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '1709251199'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '-0.5'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '1'
    - metric:
        e: '1'
      value:
      - 0
      - '59'
    - metric:
        e: '2'
      value:
      - 0
      - '0'
    - metric:
        e: '3'
      value:
      - 0
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcMinute
    cites:
    - promql/functions.go:2995 funcMinute
    - promql/functions.go:2932 dateWrapper
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '1'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '59'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '0'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:116 date_component
    - crates/parqtel-query/src/eval/calls.rs:275 date call arm
  provenance: case VF_minute in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_month  `month(v)`

Fixture:

- `v{e="0"} @ 10s step: 1709251199`
- `v{e="1"} @ 10s step: 1709251200`
- `v{e="2"} @ 10s step: -1`
- `v{e="3"} @ 10s step: 4107542400`

Evaluation: instant query at t=0s.

Why it matters: Feb=2, Mar=3, 1969-12-31=12, Mar 2100=3

Provenance: case `VF_month` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcMonth`: `{e="0"} => 2@0; {e="1"} => 3@0; {e="2"} => 12@0; {e="3"} => 3@0`

**Parqtel observed:** `{__name__="v",e="0"} => 2@0.0; {__name__="v",e="1"} => 3@0.0; {__name__="v",e="2"} => 12@0.0; {__name__="v",e="3"} => 3@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_month
  topic: verify-fn
  mode: instant
  query: month(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '1709251199'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '1709251200'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '-1'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '4107542400'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '2'
    - metric:
        e: '1'
      value:
      - 0
      - '3'
    - metric:
        e: '2'
      value:
      - 0
      - '12'
    - metric:
        e: '3'
      value:
      - 0
      - '3'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcMonth
    cites:
    - promql/functions.go:3002 funcMonth
    - promql/functions.go:2932 dateWrapper
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '2'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '3'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '12'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '3'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:116 date_component
    - crates/parqtel-query/src/eval/calls.rs:275 date call arm
  provenance: case VF_month in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_pi  `pi() * v`

Fixture:

- `v{e="0"} @ 10s step: Inf`
- `v{e="1"} @ 10s step: NaN`
- `v{e="2"} @ 10s step: 0`
- `v{e="3"} @ 10s step: -1`

Evaluation: instant query at t=0s.

Why it matters: pi() is a scalar; multiplying by Inf, NaN, zero and -1 keeps IEEE semantics

Provenance: case `VF_pi` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcPi`: `{e="0"} => +Inf@0; {e="1"} => NaN@0; {e="2"} => 0@0; {e="3"} => -3.141592653589793@0`

**Parqtel observed:** `{__name__="v",e="0"} => inf@0.0; {__name__="v",e="1"} => NaN@0.0; {__name__="v",e="2"} => 0@0.0; {__name__="v",e="3"} => -3.141592653589793@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_pi
  topic: verify-fn
  mode: instant
  query: pi() * v
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - Inf
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '0'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '-1'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - +Inf
    - metric:
        e: '1'
      value:
      - 0
      - NaN
    - metric:
        e: '2'
      value:
      - 0
      - '0'
    - metric:
        e: '3'
      value:
      - 0
      - '-3.141592653589793'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcPi
    cites:
    - promql/functions.go:2243 funcPi
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - inf
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '0'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '-3.141592653589793'
    cites:
    - crates/parqtel-query/src/eval/calls.rs:168 pi
  provenance: case VF_pi in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_present_over_time  `present_over_time(v[60s])`

Fixture:

- `v @ 10s step: NaN _ Inf`

Evaluation: instant query at t=20s.

Why it matters: any sample, including NaN or Inf, counts as present

Provenance: case `VF_present_over_time` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcPresentOverTime`: `{} => 1@20`

**Parqtel observed:** `{__name__="v"} => 1@20.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_present_over_time
  topic: verify-fn
  mode: instant
  query: present_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels: {}
      step_s: 10
      values:
      - NaN
      - _
      - Inf
  eval:
    at_s: 20
  expected:
    type: vector
    result:
    - metric: {}
      value:
      - 20
      - '1'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcPresentOverTime
    cites:
    - promql/functions.go:2096 funcPresentOverTime
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
        value:
        - 20.0
        - '1'
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:244 present_over_time
    - crates/parqtel-query/src/eval/range_fn.rs:329 a NaN result becomes no sample
  provenance: case VF_present_over_time in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_rad  `rad(v)`

Fixture:

- `v{e="0"} @ 10s step: 180`
- `v{e="1"} @ 10s step: Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: -0.0`

Evaluation: instant query at t=0s.

Why it matters: 180 degrees = pi radians; -0 keeps its sign

Provenance: case `VF_rad` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcRad`: `{e="0"} => 3.141592653589793@0; {e="1"} => +Inf@0; {e="2"} => NaN@0; {e="3"} => -0@0`

**Parqtel observed:** `{__name__="v",e="0"} => 3.141592653589793@0.0; {__name__="v",e="1"} => inf@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => -0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_rad
  topic: verify-fn
  mode: instant
  query: rad(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '180'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '-0.0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '3.141592653589793'
    - metric:
        e: '1'
      value:
      - 0
      - +Inf
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '-0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcRad
    cites:
    - promql/functions.go:2229 funcRad
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '3.141592653589793'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - inf
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '-0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_rad in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_sin  `sin(v)`

Fixture:

- `v{e="0"} @ 10s step: Inf`
- `v{e="1"} @ 10s step: -Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: 0`

Evaluation: instant query at t=0s.

Why it matters: sin(+-Inf) is NaN

Provenance: case `VF_sin` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcSin`: `{e="0"} => NaN@0; {e="1"} => NaN@0; {e="2"} => NaN@0; {e="3"} => 0@0`

**Parqtel observed:** `{__name__="v",e="0"} => NaN@0.0; {__name__="v",e="1"} => NaN@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => 0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_sin
  topic: verify-fn
  mode: instant
  query: sin(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - Inf
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - NaN
    - metric:
        e: '1'
      value:
      - 0
      - NaN
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcSin
    cites:
    - promql/functions.go:2169 funcSin
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_sin in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_sinh  `sinh(v)`

Fixture:

- `v{e="0"} @ 10s step: 711`
- `v{e="1"} @ 10s step: -Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: -0.0`

Evaluation: instant query at t=0s.

Why it matters: sinh overflows to +Inf near 710.5; sinh(-Inf)=-Inf

Provenance: case `VF_sinh` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcSinh`: `{e="0"} => +Inf@0; {e="1"} => -Inf@0; {e="2"} => NaN@0; {e="3"} => -0@0`

**Parqtel observed:** `{__name__="v",e="0"} => inf@0.0; {__name__="v",e="1"} => -inf@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => -0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_sinh
  topic: verify-fn
  mode: instant
  query: sinh(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '711'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '-0.0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - +Inf
    - metric:
        e: '1'
      value:
      - 0
      - -Inf
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '-0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcSinh
    cites:
    - promql/functions.go:2199 funcSinh
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - inf
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - -inf
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '-0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_sinh in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_stddev_over_time  `stddev_over_time(v[60s])`

Fixture:

- `v @ 10s step: 2 4 4 4 5 5 7 9`
- `v{e="1"} @ 10s step: 1 2 Inf 4 5 6 7 8`

Evaluation: instant query at t=65s.

Why it matters: eval at 65 so both engines see t=10..60 (range window is left-open in Prometheus); Inf in the window makes the deviation NaN

Provenance: case `VF_stddev_over_time` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcStddevOverTime`: `{e="1"} => NaN@65; {} => 1.0671873729054748@65`

**Parqtel observed:** `{__name__="v"} => 1.0671873729054748@65.0; {__name__="v",e="1"} => NaN@65.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_stddev_over_time
  topic: verify-fn
  mode: instant
  query: stddev_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels: {}
      step_s: 10
      values:
      - '2'
      - '4'
      - '4'
      - '4'
      - '5'
      - '5'
      - '7'
      - '9'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '1'
      - '2'
      - Inf
      - '4'
      - '5'
      - '6'
      - '7'
      - '8'
  eval:
    at_s: 65
  expected:
    type: vector
    result:
    - metric:
        e: '1'
      value:
      - 65
      - NaN
    - metric: {}
      value:
      - 65
      - '1.0671873729054748'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcStddevOverTime
    cites:
    - promql/functions.go:2065 funcStddevOverTime
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
        value:
        - 65.0
        - '1.0671873729054748'
      - metric:
          __name__: v
          e: '1'
        value:
        - 65.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:245 stddev_over_time
    - crates/parqtel-query/src/eval/range_fn.rs:329 a NaN result becomes no sample
  provenance: case VF_stddev_over_time in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_stdvar_over_time  `stdvar_over_time(v[60s])`

Fixture:

- `v @ 10s step: 2 4 4 4 5 5 7 9`
- `v{e="1"} @ 10s step: 1 2 Inf 4 5 6 7 8`

Evaluation: instant query at t=65s.

Why it matters: eval at 65 so both engines see t=10..60 (range window is left-open in Prometheus); Inf in the window makes the variance NaN

Provenance: case `VF_stdvar_over_time` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcStdvarOverTime`: `{e="1"} => NaN@65; {} => 1.138888888888889@65`

**Parqtel observed:** `{__name__="v"} => 1.138888888888889@65.0; {__name__="v",e="1"} => NaN@65.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_stdvar_over_time
  topic: verify-fn
  mode: instant
  query: stdvar_over_time(v[60s])
  fixture:
    series:
    - name: v
      labels: {}
      step_s: 10
      values:
      - '2'
      - '4'
      - '4'
      - '4'
      - '5'
      - '5'
      - '7'
      - '9'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '1'
      - '2'
      - Inf
      - '4'
      - '5'
      - '6'
      - '7'
      - '8'
  eval:
    at_s: 65
  expected:
    type: vector
    result:
    - metric:
        e: '1'
      value:
      - 65
      - NaN
    - metric: {}
      value:
      - 65
      - '1.138888888888889'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcStdvarOverTime
    cites:
    - promql/functions.go:2070 funcStdvarOverTime
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
        value:
        - 65.0
        - '1.138888888888889'
      - metric:
          __name__: v
          e: '1'
        value:
        - 65.0
        - NaN
    cites:
    - crates/parqtel-query/src/eval/range_fn.rs:246 stdvar_over_time
    - crates/parqtel-query/src/eval/range_fn.rs:329 a NaN result becomes no sample
  provenance: case VF_stdvar_over_time in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_tan  `tan(v)`

Fixture:

- `v{e="0"} @ 10s step: 1.5707963267948966`
- `v{e="1"} @ 10s step: Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: -0.0`

Evaluation: instant query at t=0s.

Why it matters: tan(pi/2) is a large finite value; tan(Inf) is NaN

Provenance: case `VF_tan` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcTan`: `{e="0"} => 16331239353195392@0; {e="1"} => NaN@0; {e="2"} => NaN@0; {e="3"} => -0@0`

**Parqtel observed:** `{__name__="v",e="0"} => 16331239353195370@0.0; {__name__="v",e="1"} => NaN@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => -0@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_tan
  topic: verify-fn
  mode: instant
  query: tan(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '1.5707963267948966'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '-0.0'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '16331239353195392'
    - metric:
        e: '1'
      value:
      - 0
      - NaN
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '-0'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcTan
    cites:
    - promql/functions.go:2179 funcTan
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '16331239353195370'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '-0'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_tan in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_tanh  `tanh(v)`

Fixture:

- `v{e="0"} @ 10s step: Inf`
- `v{e="1"} @ 10s step: -Inf`
- `v{e="2"} @ 10s step: NaN`
- `v{e="3"} @ 10s step: 0.5`

Evaluation: instant query at t=0s.

Why it matters: tanh saturates to +-1 at infinity

Provenance: case `VF_tanh` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcTanh`: `{e="0"} => 1@0; {e="1"} => -1@0; {e="2"} => NaN@0; {e="3"} => 0.46211715726000974@0`

**Parqtel observed:** `{__name__="v",e="0"} => 1@0.0; {__name__="v",e="1"} => -1@0.0; {__name__="v",e="2"} => NaN@0.0; {__name__="v",e="3"} => 0.46211715726000974@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_tanh
  topic: verify-fn
  mode: instant
  query: tanh(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - Inf
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - -Inf
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - NaN
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - '0.5'
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '1'
    - metric:
        e: '1'
      value:
      - 0
      - '-1'
    - metric:
        e: '2'
      value:
      - 0
      - NaN
    - metric:
        e: '3'
      value:
      - 0
      - '0.46211715726000974'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcTanh
    cites:
    - promql/functions.go:2209 funcTanh
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '1'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '-1'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - NaN
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '0.46211715726000974'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:5 math_fn
    - crates/parqtel-query/src/eval/functions.rs:58 map_values drops NaN results
  provenance: case VF_tanh in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

### VF_year  `year(v)`

Fixture:

- `v{e="0"} @ 10s step: -2208988801`
- `v{e="1"} @ 10s step: 4107542400`
- `v{e="2"} @ 10s step: 951782400`
- `v{e="3"} @ 10s step: NaN`

Evaluation: instant query at t=0s.

Why it matters: 1899-12-31 -> 1899; 2100-03-01 -> 2100; 2000-02-29 -> 2000; NaN timestamp

Provenance: case `VF_year` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.

**Expected (Prometheus) [SOURCE-DERIVED]** from `funcYear`: `{e="0"} => 1899@0; {e="1"} => 2100@0; {e="2"} => 2000@0; {e="3"} => 1970@0`

**Parqtel observed:** `{__name__="v",e="0"} => 1899@0.0; {__name__="v",e="1"} => 2100@0.0; {__name__="v",e="2"} => 2000@0.0; {__name__="v",e="3"} => 1970@0.0` (observed through the AST evaluator; the server also uses the AST engine for this query). **Verdict: agrees.** 

```yaml
- id: VF_year
  topic: verify-fn
  mode: instant
  query: year(v)
  fixture:
    series:
    - name: v
      labels:
        e: '0'
      step_s: 10
      values:
      - '-2208988801'
    - name: v
      labels:
        e: '1'
      step_s: 10
      values:
      - '4107542400'
    - name: v
      labels:
        e: '2'
      step_s: 10
      values:
      - '951782400'
    - name: v
      labels:
        e: '3'
      step_s: 10
      values:
      - NaN
  eval:
    at_s: 0
  expected:
    type: vector
    result:
    - metric:
        e: '0'
      value:
      - 0
      - '1899'
    - metric:
        e: '1'
      value:
      - 0
      - '2100'
    - metric:
        e: '2'
      value:
      - 0
      - '2000'
    - metric:
        e: '3'
      value:
      - 0
      - '1970'
    warnings: []
    infos: []
  expected_label: SOURCE-DERIVED
  source:
    go: funcYear
    cites:
    - promql/functions.go:3009 funcYear
    - promql/functions.go:2932 dateWrapper
  parqtel:
    verdict: agrees
    observed:
      route: AST
      error: null
      result:
      - metric:
          __name__: v
          e: '0'
        value:
        - 0.0
        - '1899'
      - metric:
          __name__: v
          e: '1'
        value:
        - 0.0
        - '2100'
      - metric:
          __name__: v
          e: '2'
        value:
        - 0.0
        - '2000'
      - metric:
          __name__: v
          e: '3'
        value:
        - 0.0
        - '1970'
    cites:
    - crates/parqtel-query/src/eval/functions.rs:116 date_component
    - crates/parqtel-query/src/eval/calls.rs:275 date call arm
  provenance: case VF_year in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py
```

## float formatting in JSON  (`json-format`)

Prometheus writes every sample value as a JSON string produced by `strconv.AppendFloat(f, fmt, -1, 64)` with `fmt='f'`, switching to `'e'` only when `abs < 1e-6` or `abs >= 1e21` (and `abs != 0`). Timestamps are written as a JSON number with up to three fractional digits and no trailing zeros beyond the millisecond (`1.5` is written `1.500`; whole seconds as an integer). NaN, +Inf and -Inf are the strings `NaN`, `+Inf`, `-Inf`.

Prometheus source:

- `util/jsonutil/marshal.go:48-63` MarshalFloat (`abs < 1e-6 || abs >= 1e21` => 'e')
- `util/jsonutil/marshal.go:25-46` MarshalTimestamp (`t/1000`, `.` + 3 digits when `t%1000 != 0`)
- `web/api/v1/json_codec.go:165-170` marshalFPointJSON

Parqtel code:

- `crates/parqtel-server/src/handlers/query/metrics.rs:45,88,248` value is `s.value.to_string()` (Rust `f64` Display) and timestamp is `f64` seconds serialized by serde_json

**Expected [SOURCE-DERIVED]**: values produced by running `jsonutil.MarshalFloat` (Go) and `f64::to_string` (Rust 1.x, via rustc on this machine) on the same inputs.

| input | Prometheus string | parqtel string |
|---|---|---|
| 0.1 | `0.1` | `0.1` |
| 1e21 | `1e+21` | `1000000000000000000000` |
| 1e-7 | `1e-07` | `0.0000001` |
| 1e20 | `100000000000000000000` | `100000000000000000000` |
| 1e-6 | `0.000001` | `0.000001` |
| +Inf | `+Inf` | `inf` |
| -Inf | `-Inf` | `-inf` |
| NaN | `NaN` | `NaN` |
| -2.5 | `-2.5` | `-2.5` |

A second differential run over 3000 pseudo-random finite doubles (mantissa uniform in [0,1) times 10^e, e in -30..29) shows the two formatters produce the same digits for values in `[1e-6, 1e21)` except for 4 of 1358 in-range cases, where Go emits `...2` and Rust emits `...3` as the last digit of a 16-17 digit value (both strings parse to the same f64). Both are shortest-round-trip formatters; the differing last digit is a tie-break between two equal-length representations. Treat equality by parsed value, not by string, when comparing.

Timestamps: Prometheus `MarshalTimestamp(1500)` => `1.500`, `1000` => `1`, `5` => `0.005`. parqtel serializes `timestamp_ns as f64 / 1e9` through serde_json. A scratch run of serde_json on f64 gave `1767227400.0`, `1.5`, `1767227400.123`, `0.005`. Numerically equal to Prometheus; the text differs for whole seconds (`1767227400` vs `1767227400.0`) and for `1.500` vs `1.5`.

```yaml
- id: JF1
  topic: json-format
  mode: format
  query: '(none: encoding of the value 1e21)'
  expected:
    value_string: 1e+21
  expected_label: SOURCE-DERIVED
  source:
    go: jsonutil.MarshalFloat
    cites:
    - util/jsonutil/marshal.go:48-63
  parqtel:
    verdict: disagrees
    observed:
      value_string: '1000000000000000000000'
    cites:
    - crates/parqtel-server/src/handlers/query/metrics.rs:45
- id: JF2
  topic: json-format
  mode: format
  query: '(none: encoding of +Inf)'
  expected:
    value_string: +Inf
  expected_label: SOURCE-DERIVED
  source:
    go: jsonutil.MarshalFloat
    cites:
    - util/jsonutil/marshal.go:48-63
  parqtel:
    verdict: disagrees
    observed:
      value_string: inf
    cites:
    - crates/parqtel-server/src/handlers/query/metrics.rs:45
- id: JF3
  topic: json-format
  mode: format
  query: '(none: encoding of 1e-7)'
  expected:
    value_string: 1e-07
  expected_label: SOURCE-DERIVED
  source:
    go: jsonutil.MarshalFloat
    cites:
    - util/jsonutil/marshal.go:48-63
  parqtel:
    verdict: disagrees
    observed:
      value_string: '0.0000001'
    cites:
    - crates/parqtel-server/src/handlers/query/metrics.rs:45
- id: JF4
  topic: json-format
  mode: format
  query: '(none: encoding of NaN)'
  expected:
    value_string: NaN
  expected_label: SOURCE-DERIVED
  source:
    go: jsonutil.MarshalFloat
    cites:
    - util/jsonutil/marshal.go:48-63
  parqtel:
    verdict: agrees
    observed:
      value_string: NaN
    cites:
    - crates/parqtel-server/src/handlers/query/metrics.rs:45
```


## HTTP-level facts  (`http-api`)  [SOURCE-READ]

These were read from source and not executed against a server (no live parqtel server was started, per the task).

- Range query step cap. Prometheus rejects `end-start)/step > 11000` with `bad_data`, HTTP 400 (`web/api/v1/api.go:1229-1232`, `getDefaultErrorCode` `:2879`). Parqtel widens the step instead and adds a warning (`crates/parqtel-server/src/handlers/query/common.rs:36-51`, `crates/parqtel-query/src/plan.rs:71-95`); the cap is `query.max_samples_per_series` (default 10000, `crates/parqtel-core/src/config/query.rs:209`). **disagrees** by design.
- Evaluation errors. Prometheus returns HTTP 422 with `errorType: "execution"` for engine errors (`web/api/v1/api.go:1398`, `:2881-2882`); parqtel's `map_error` returns `"errorType": "bad_data"` for every error, HTTP 400 for validation and 500 otherwise (`crates/parqtel-server/src/handlers/query/common.rs:90-107`). **disagrees**.
- Annotations. Prometheus returns `warnings` and `infos` arrays (`web/api/v1/api.go:211`; texts from `util/annotations/annotations.go:150-164`, each with ` (line:col)`). Parqtel's response struct has `warnings` only (`common.rs:12-19`) and the evaluator produces no annotations. **disagrees**.
- Instant query value. For the legacy path the handler reports the last scanned sample as `value` (`handlers/query/metrics.rs:252`); the AST path takes one evaluation step (`:155`). **[SOURCE-READ]**, see open item O1.
- `resultType`. Prometheus returns `scalar` for scalar expressions (`web/api/v1/api.go:724`); parqtel hard-codes `"vector"` (`handlers/query/metrics.rs:62,262`) and `"matrix"` (`:101`). **disagrees**.

## Open items

No value in this document is guessed. Anything not derivable from the pinned source or an executed run is listed here.

- O1 Server-level instant `rate(x[5m])`: the legacy plan path with `step_ns = None` appears to return raw scanned samples and report the last as the value (`crates/parqtel-server/src/handlers/query/metrics.rs:190-252`, `crates/parqtel-query/src/executor/metrics.rs:468-490`). Derived by reading; not executed because no server was run. The `LG*` items exercise `downsample_plan` for range queries only.
- O2 Stale markers (`ST1`, `ST2`) and native histograms (`NH1`-`NH13`): the parqtel evaluator's `SeriesData` is `Vec<(i64, f64)>` (`crates/parqtel-query/src/ast.rs:211`) with no stale-marker representation (no hit for the stale NaN bit pattern in `crates/`). Parqtel behaviour is untested, not guessed. Oracle values are derived.
- O3 `use-start-timestamps` (start-time-aware `rate`, `resets`, `irate`; `promql/functions.go:640-745`, `engine.go:3055`) is off in the production-default engine used here and is not covered.
- O4 `promql-delayed-name-removal` (`cmd/prometheus/main.go:317`) changes name handling in chained expressions; not covered. Only the default (off) is catalogued.
- O5 Anchored and smoothed selectors (`promql/functions.go:472 extendedRate`, `engine.go:1500-1516`) are experimental syntax and not covered.
- O6 Annotation text carries a `(line:col)` position suffix and, for `histogram_quantile`, a metric name only when delayed name removal is on (`engine.go:1893-1897`). The harness compares annotation strings from the default engine; a runner should compare them modulo position unless it controls the query text.
- O7 Parqtel HTTP behaviour (JSON text, status codes, `resultType`, `infos`) is `[SOURCE-READ]` only (section `http-api`, items `JF1`-`JF4`). The `JF` parqtel strings come from `f64::to_string` on this machine's rustc, not from a running server.
- O8 Rollup tiers and the series cap (`query.max_series`) alter results on long ranges (`crates/parqtel-query/src/executor/rollup_plan.rs`, `executor/metrics.rs:93`). All parqtel observations here use raw in-memory `SeriesData` with no rollups.
- O9 The expected values come from the committed harness: Go scratch tests `compat/harness/prom/`, case table `compat/harness/cases/cases.py`, parqtel crate `compat/harness/parqtel/`. The Prometheus checkout and all generated JSON stay outside version control (`PROM_DIR`, `HARNESS_OUT`); see Reproducing. W7 can reproduce each value from the YAML `fixture` + `eval` + `query` fields against `prom/prometheus:v3.16.0`.

## Runner notes (W7)

- Each item carries one YAML block: `id`, `topic`, `mode` (`instant`|`range`|`format`), `query`, `fixture.series[]` (`name`, `labels`, `step_s`, `values`; sample *i* at `i*step_s` seconds; `_` = no sample, `stale` = stale marker, `H`/`H2` = native histogram literals `{{count:4 sum:10 buckets:[1 2 1]}}`/`{{count:8 sum:20 buckets:[2 4 2]}}`), `eval` (`at_s` or `start_s,end_s,step_s`), `expected` (`type`, `result[]` in the HTTP `metric`/`value`/`values` shape, `warnings`, `infos`, optional `error`), `expected_label: SOURCE-DERIVED`, `source.go` (producing Go function), and `parqtel` (`verdict`, `observed`, `cites`).
- Compare with the W7 rule: sorted labels, rel 1e-9 / abs 1e-12, NaN==NaN, series order only for `sort*`. Strip `__name__` before comparing parqtel results from the AST engine (see `name-dropping`).
- `error` in `expected` is the engine error text; compare as a substring (HTTP: status 422 `execution` on Prometheus).
