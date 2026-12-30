# Query Functions

> **Comprehensive guide:** the full query-language reference (metrics ParQL, ParqtelQL search, pipelines) now lives in [PQL Guide](pql-guide.md). This page covers the classic metric function set.

Parqtel exposes a Prometheus-compatible query API at `/api/v1/query` (instant) and `/api/v1/query_range` (range). All examples below use `localhost:9090` — the default compose port.

---

## Label Matchers

Supported in every selector inside `{}`.

| Operator | Example | Meaning |
|----------|---------|---------|
| `=`  | `{method="GET"}` | Exact equality |
| `!=` | `{status!="500"}` | Not equal |
| `=~` | `{host=~"api-.*"}` | Regex match (RE2) |
| `!~` | `{host!~"api-.*"}` | Regex not match |

Special label `__name__` matches the metric name: `{__name__="cpu_usage"}`.

**Resource-attribute labels**: `service.name`, `service.version`, and `k8s.*` resource attributes are stored in dedicated Parquet columns and injected back as labels, so matchers like `http_requests_total{service.name="api"}` work on both freshly-buffered and flushed data.

**Instant-query lookback**: `/api/v1/query` evaluates a **5-minute** window ending at `time` (Prometheus default, configurable via `query.lookback_delta_ns` — default 300000000000). Use `/api/v1/query_range` for older data.

---

## Aggregation Operators

Aggregations combine **series** at each evaluation step. They do not average samples inside a time window; use the `_over_time` functions below for that. Wrap the selector in `rate()` or another range function first when you want a per-second value.

Supported: `sum`, `avg`, `min`, `max`, `count`, `group`, `stddev`, `stdvar`, `topk`, `bottomk`, `quantile`, `count_values`. Grouping can be written before or after the arguments:

```
sum by (service) (http_requests_total)
sum(http_requests_total) by (service)
sum without (instance) (http_requests_total)
```

A legacy form with the clause inside the parentheses, `sum(http_requests_total{} by (service))`, is still accepted when the argument is a plain selector. It is not valid PromQL and fails with nested expressions, so prefer the forms above.

### avg / sum / min / max

Mean, total, minimum or maximum of the values of the series in each group.

```
avg(http_requests_total{method="GET"})
sum by (service, method) (http_requests_total)
min(cpu_usage{host=~"prod-.*"})
max(memory_bytes{service="api"})
```

```bash
curl "http://localhost:9090/api/v1/query_range?query=avg(http_requests_total%7Bmethod%3D%22GET%22%7D)&start=1700000000&end=1700003600&step=60s"
curl "http://localhost:9090/api/v1/query?query=sum%20by%20(service)%20(http_requests_total)"
```

### count / group

`count` is the number of series in each group, not the number of samples. `group` returns `1` for each group.

```
count(http_requests_total{status="500"})
group by (service) (up)
```

### stddev / stdvar

Population standard deviation and variance across the series in each group. A group with a single series produces no sample (Prometheus returns `0`).

```
stddev(response_time_ms{service="checkout"})
stdvar(cpu_usage)
```

### quantile / count_values

`quantile(φ, v)` is the φ-quantile of the values of each group. `count_values("label", v)` returns one series per distinct value in each group, with the value in `label` and the number of series holding it. Both honor `by`/`without`: `count_values by (g) ("v", x)` counts per `g`.

```
quantile(0.99, http_request_duration_ms)
count_values("value", up)
```

---

## Range Functions

Operate on the raw samples inside the `[range]` window that ends at each evaluation step.

**Range syntax.** A duration is one or more `number+unit` parts using `ms`, `s`, `m`, `h`, `d` or `w`, for example `5m`, `1h30m`, `250ms`, `2d`. A bare number of seconds (`[300]`) and duration expressions (`[2*1h]`) are accepted in both `promql` and `parql` modes.

**Subqueries.** `expr[range:step]` evaluates `expr` at every `step` inside `range`, for example `max_over_time(rate(http_requests_total[1m])[10m:1m])`. The step defaults to 1 minute. A subquery is only valid as the argument of a range function.

### rate

Per-second average rate of increase of a counter over the window. Needs at least 2 samples. Counter resets inside the window are corrected per segment. There is no Prometheus-style extrapolation to the window edges: the rate is the increase between the first and last sample divided by the time between them.

```
rate(metric_name[range])
rate(http_requests_total{service="api"}[5m])
```

> The range selector `[5m]` defines the lookback window evaluated at each step (Prometheus semantics): `rate(x[1m])` and `rate(x[5m])` return different values at the same timestamp.

```bash
curl "http://localhost:9090/api/v1/query_range?query=rate(http_requests_total%5B5m%5D)&start=1700000000&end=1700003600&step=60s"
```

### irate

Instantaneous rate using only the **last two samples** in the window. More responsive to spikes than `rate`; handles counter resets.

```
irate(http_requests_total{service="api"}[1m])
```

### increase

Total increase of a counter over the window (reset-safe): the per-second rate multiplied by the time between the first and last sample.

```
increase(http_requests_total{status="200"}[5m])
```

### delta / idelta

`delta` is the last sample minus the first (for **gauges**; can be negative). `idelta` is the last sample minus the one before it; a drop is treated as a reset and returns the last value.

```
delta(temperature_celsius{sensor="room1"}[10m])
idelta(temperature_celsius[5m])
```

### `_over_time` family

Aggregate the samples of each series inside the window.

| Function | Result |
|----------|--------|
| `avg_over_time`, `min_over_time`, `max_over_time`, `sum_over_time` | Mean, minimum, maximum, sum of the samples |
| `count_over_time` | Number of samples |
| `last_over_time` | Newest sample |
| `present_over_time` | `1` for every series that has samples |
| `stddev_over_time`, `stdvar_over_time` | Population standard deviation and variance |
| `quantile_over_time(φ, x[r])` | φ-quantile, `0 <= φ <= 1`; φ may be any scalar expression |
| `mad_over_time` | Median absolute deviation |
| `absent_over_time` | `1` (with the selector's equality labels) when no series has samples |

```
avg_over_time(cpu_usage[10m])
quantile_over_time(0.9, latency_ms[5m])
absent_over_time(job_missing{team="core"}[10m])
```

### changes / resets / deriv / predict_linear / double_exponential_smoothing

```
changes(config_reloads[1h])             # number of value changes
resets(counter_with_crashes[1d])        # number of decreases
deriv(trend_gauge[6h])                  # per-second slope between first and last sample
predict_linear(disk_free[1h], 14400)    # value 4h (14400 s) from the evaluation time
double_exponential_smoothing(trendy[1h], 0.1, 0.3)   # alias: holt_winters
```

`predict_linear` takes its horizon, and `double_exponential_smoothing` its smoothing and trend factors, as scalar expressions evaluated at each step. The factors default to `0.1` and `0.3` and are clamped to `[0, 1]`.

---

## Histogram Function

### histogram_quantile

Estimates the φ-quantile from classic `le`-labelled bucket series, or from a native OTLP histogram when the selector names one. For bucket series, wrap them in `sum by (le, ...) (rate(...))` as in Prometheus. The `le` label and the metric name are removed from the result. Use `0 < φ < 1`; the legacy single-selector path rejects values outside that range.

```
histogram_quantile(φ, metric_name{labels})
histogram_quantile(0.95, http_request_duration_ms{service="api"})
histogram_quantile(0.9, sum by (le, service.name) (rate(http_request_duration_bucket[5m])))
```

Other native-histogram functions take a plain histogram selector: `histogram_count`, `histogram_sum`, `histogram_avg`, `histogram_stddev`, `histogram_stdvar`, and `histogram_fraction(lower, upper, selector)`.

```bash
# p95 latency
curl "http://localhost:9090/api/v1/query?query=histogram_quantile(0.95,%20http_request_duration_ms)"
```

---

## Instant Transforms

Applied per series to the value at each step. No `[range]` is needed. A `NaN` result (for example `ln(-1)` or `asin(2)`) drops the series instead of returning a `NaN` sample.

| Group | Functions |
|-------|-----------|
| Rounding and sign | `abs`, `ceil`, `floor`, `round(v, to_nearest)`, `sgn` |
| Clamping | `clamp(v, min, max)`, `clamp_min(v, min)`, `clamp_max(v, max)` |
| Exponent and log | `sqrt`, `exp`, `ln`, `log2`, `log10` |
| Trigonometry (radians) | `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `sinh`, `cosh`, `tanh`, `asinh`, `acosh`, `atanh`, `atan2(v, x)`, `deg`, `rad`, `pi()` |
| Scalar and time | `scalar(v)`, `vector(x)`, `time()`, `timestamp(v)` |
| Date (UTC) | `minute`, `hour`, `day_of_week`, `day_of_month`, `day_of_year`, `days_in_month`, `month`, `year`. With no argument they use the evaluation time; with an argument they read each value as epoch seconds. |
| Presence | `absent(v)` |
| Sorting | `sort`, `sort_desc`, `sort_by_label(v, label)`, `sort_by_label_desc(v, label)` |

```
round(latency_ms, 5)       # nearest 5ms
round(cpu_fraction, 0.01)  # two decimal places
clamp_min(cpu_usage, 0)
clamp_max(cpu_usage, 100)
abs(net_bytes_delta{interface="eth0"})
```

```bash
curl "http://localhost:9090/api/v1/query?query=round(latency_ms,%200.5)"
curl "http://localhost:9090/api/v1/query?query=clamp_max(cpu_usage,%20100.0)"
```

---

## Ranking Functions

### topk / bottomk

Return the N series with the highest (`topk`) or lowest (`bottomk`) value at the evaluation step.

```
topk(5, http_requests_total{status="200"})
bottomk(3, cpu_usage{env="prod"})
topk(5, sum by (service.name) (rate(http_requests_total[5m])))
```

```bash
curl "http://localhost:9090/api/v1/query?query=topk(5,%20http_requests_total)"
```

`by`/`without` ranks per group: `topk by (service) (1, x)` and `topk(1, x) by (service)` both return the top series of each service.

---

## Grouping Clauses

`by` and `without` collapse the label space before aggregating. They apply to every aggregation, including `topk`, `bottomk`, `quantile` and `count_values`.

### by

Keep only the listed labels; all other labels are dropped. Series with the same resulting label set are merged.

```
sum by (service, status) (http_requests_total)
avg by (host) (cpu_usage{env="prod"})
```

### without

Drop the listed labels (and `__name__`); keep all others.

```
sum without (instance, pod) (http_requests_total)
avg without (host) (cpu_usage{env="prod"})
```

```bash
curl "http://localhost:9090/api/v1/query_range?query=sum%20without%20(instance)%20(http_requests_total)&start=1700000000&end=1700003600&step=60s"
```

---

## Label Manipulation

### label_replace

Applies a regex substitution to a source label and writes the result into a destination label.

```
label_replace(metric, "dst_label", "replacement", "src_label", "regex")
```

- `dst_label` — label to write to (created if absent)
- `replacement` — replacement string; `$1`, `$2` refer to capture groups
- `src_label` — label to read from
- `regex` — RE2 regular expression applied to the source value

```
label_replace(cpu_usage, "short_host", "$1", "host", "([^.]+).*")
label_replace(http_requests_total, "path_prefix", "$1", "path", "(/[^/]+).*")
```

```bash
curl "http://localhost:9090/api/v1/query?query=label_replace(cpu_usage,%20%22short_host%22,%20%22\$1%22,%20%22host%22,%20%22(%5B%5E.%5D%2B).*%22)"
```

### label_join / label_del

```
label_join(v, "dst_label", "separator", "src_label_1", "src_label_2")
label_del(v, "label_1", "label_2")      # non-standard: removes the named labels
```

---

## Binary Operators

Arithmetic `+ - * / % ^`, comparison `== != > < >= <=` (add `bool` to return `0`/`1` instead of filtering) and set operators `and`, `or`, `unless`. Precedence from high to low: `^`; `* / %`; `+ -`; comparisons; `and`, `unless`; `or`.

- **Vector matching.** `on(labels)` and `ignoring(labels)` choose the matching labels. `group_left(extra)` and `group_right(extra)` allow many-to-one matching and must follow `on` or `ignoring`. With no modifier, series match on all labels except `__name__`. A one-to-one match with more than one candidate on the right is dropped. The result keeps the left-hand labels (or only the `on` labels) without `__name__`; `group_left` adds the listed labels from the right-hand side.
- **Scalar operands** may be any scalar expression: `2 * x`, `x > 5`, `x * (2+3)` and `x * scalar(sum(x))` all work.
- **Set operators honor `on`/`ignoring`.** `and`, `or` and `unless` match on the labels the modifier names, or on the full label set without one.

```
errors_total * on(service.name) group_left(team) team_info
sum by (service.name) (rate(http_requests_errors_total[5m]))
  / sum by (service.name) (rate(http_requests_total[5m]))
cpu_usage > bool 80
```

---

## Constraints

| Constraint | Value |
|-----------|-------|
| Time range | Raw samples cover `storage.retention_days`; with `[rollup]` enabled, queries reach back to `rollup.retention_1h_days` (see [Querying past raw retention](#querying-past-raw-retention)) |
| Max series returned | 1000 — configurable via `query.max_series` |
| Max samples per series | 10000 — configurable via `query.max_samples_per_series` |
| `histogram_quantile` φ | `0 < φ < 1` on the legacy path; `quantile_over_time` accepts `0 <= φ <= 1` |
| `rate` / `irate` / `increase` minimum data | ≥ 2 samples in window |
| Step (`step` parameter) | Float seconds (`15`, `0.5`) or a number with `s`, `m`, `h` or `d` |
| Range durations (`[5m]`) | `ms`, `s`, `m`, `h`, `d`, `w`, combinable (`1h30m`) |

---

## Function Reference

Every function the engine registers, generated from `crates/parqtel-query/src/lang/functions.yaml`
(`cargo run -p xtask -- gen-functions`). "Modes" are the query languages that accept it; a function marked
experimental needs `query.experimental_functions`. The sections above describe behavior; this table is the
complete list.

<!-- @generated:function-reference begin -->
| Function | Arguments | Modes | Source | Rollup |
|---|---|---|---|---|
| `abs` | instant vector | promql, parql | Prometheus | no |
| `absent` | instant vector | promql, parql | Prometheus | no |
| `absent_over_time` | range vector | promql, parql | Prometheus | no |
| `acos` | instant vector | promql, parql | Prometheus | no |
| `acosh` | instant vector | promql, parql | Prometheus | no |
| `asin` | instant vector | promql, parql | Prometheus | no |
| `asinh` | instant vector | promql, parql | Prometheus | no |
| `atan` | instant vector | promql, parql | Prometheus | no |
| `atan2` | instant vector, scalar | parql | ParQL only | no |
| `atanh` | instant vector | promql, parql | Prometheus | no |
| `avg_over_time` | range vector | promql, parql | Prometheus | yes |
| `ceil` | instant vector | promql, parql | Prometheus | no |
| `changes` | range vector | promql, parql | Prometheus | no |
| `clamp` | instant vector, scalar, scalar | promql, parql | Prometheus | no |
| `clamp_max` | instant vector, scalar | promql, parql | Prometheus | no |
| `clamp_min` | instant vector, scalar | promql, parql | Prometheus | no |
| `cos` | instant vector | promql, parql | Prometheus | no |
| `cosh` | instant vector | promql, parql | Prometheus | no |
| `count_over_time` | range vector | promql, parql | Prometheus | yes |
| `day_of_month` | instant vector, ... | promql, parql | Prometheus | no |
| `day_of_month_iso` | instant vector, ... | parql | ParQL only | no |
| `day_of_week` | instant vector, ... | promql, parql | Prometheus | no |
| `day_of_year` | instant vector, ... | promql, parql | Prometheus | no |
| `days_in_month` | instant vector, ... | promql, parql | Prometheus | no |
| `deg` | instant vector | promql, parql | Prometheus | no |
| `delta` | range vector | promql, parql | Prometheus | yes |
| `deriv` | range vector | promql, parql | Prometheus | no |
| `double_exponential_smoothing` | range vector, scalar, scalar | promql, parql | Prometheus (experimental) | no |
| `end` | none | promql, parql | Prometheus (experimental) | no |
| `exp` | instant vector | promql, parql | Prometheus | no |
| `first_over_time` | range vector | promql, parql | Prometheus | no |
| `floor` | instant vector | promql, parql | Prometheus | no |
| `histogram_avg` | instant vector | promql, parql | Prometheus | no |
| `histogram_count` | instant vector | promql, parql | Prometheus | no |
| `histogram_fraction` | scalar, scalar, instant vector | promql, parql | Prometheus | no |
| `histogram_quantile` | scalar, instant vector | promql, parql | Prometheus | no |
| `histogram_quantiles` | instant vector, string, scalar, scalar, ... | promql, parql | Prometheus (experimental) | no |
| `histogram_stddev` | instant vector | promql, parql | Prometheus | no |
| `histogram_stdvar` | instant vector | promql, parql | Prometheus | no |
| `histogram_sum` | instant vector | promql, parql | Prometheus | no |
| `holt_winters` | range vector, scalar, scalar | parql | ParQL only | no |
| `hour` | instant vector, ... | promql, parql | Prometheus | no |
| `idelta` | range vector | promql, parql | Prometheus | no |
| `increase` | range vector | promql, parql | Prometheus | yes |
| `info` | instant vector, instant vector, ... | promql, parql | Prometheus (experimental) | no |
| `integral` | range vector, scalar, ... | promql, parql | Prometheus (experimental) | no |
| `irate` | range vector | promql, parql | Prometheus | no |
| `label_del` | instant vector, ... | parql | ParQL only | no |
| `label_join` | instant vector, string, string, string, ... | promql, parql | Prometheus | no |
| `label_replace` | instant vector, string, string, string, string | promql, parql | Prometheus | no |
| `last_over_time` | range vector | promql, parql | Prometheus | yes |
| `ln` | instant vector | promql, parql | Prometheus | no |
| `log10` | instant vector | promql, parql | Prometheus | no |
| `log2` | instant vector | promql, parql | Prometheus | no |
| `mad_over_time` | range vector | promql, parql | Prometheus (experimental) | no |
| `max_of` | scalar, scalar | promql, parql | Prometheus (experimental) | no |
| `max_over_time` | range vector | promql, parql | Prometheus | yes |
| `min_of` | scalar, scalar | promql, parql | Prometheus (experimental) | no |
| `min_over_time` | range vector | promql, parql | Prometheus | yes |
| `minute` | instant vector, ... | promql, parql | Prometheus | no |
| `month` | instant vector, ... | promql, parql | Prometheus | no |
| `pi` | none | promql, parql | Prometheus | no |
| `predict_linear` | range vector, scalar | promql, parql | Prometheus | no |
| `present_over_time` | range vector | promql, parql | Prometheus | yes |
| `quantile_over_time` | scalar, range vector | promql, parql | Prometheus | no |
| `rad` | instant vector | promql, parql | Prometheus | no |
| `range` | none | promql, parql | Prometheus (experimental) | no |
| `rate` | range vector | promql, parql | Prometheus | yes |
| `resets` | range vector | promql, parql | Prometheus | no |
| `round` | instant vector, scalar, ... | promql, parql | Prometheus | no |
| `scalar` | instant vector | promql, parql | Prometheus | no |
| `sgn` | instant vector | promql, parql | Prometheus | no |
| `sin` | instant vector | promql, parql | Prometheus | no |
| `sinh` | instant vector | promql, parql | Prometheus | no |
| `sort` | instant vector | promql, parql | Prometheus | no |
| `sort_by_label` | instant vector, string, ... | promql, parql | Prometheus (experimental) | no |
| `sort_by_label_desc` | instant vector, string, ... | promql, parql | Prometheus (experimental) | no |
| `sort_desc` | instant vector | promql, parql | Prometheus | no |
| `sqrt` | instant vector | promql, parql | Prometheus | no |
| `start` | none | promql, parql | Prometheus (experimental) | no |
| `start_timestamp` | instant vector | promql, parql | Prometheus (experimental) | no |
| `stddev_over_time` | range vector | promql, parql | Prometheus | no |
| `stdvar_over_time` | range vector | promql, parql | Prometheus | no |
| `step` | none | promql, parql | Prometheus (experimental) | no |
| `sum_over_time` | range vector | promql, parql | Prometheus | yes |
| `tan` | instant vector | promql, parql | Prometheus | no |
| `tanh` | instant vector | promql, parql | Prometheus | no |
| `time` | none | promql, parql | Prometheus | no |
| `timestamp` | instant vector | promql, parql | Prometheus | no |
| `ts_of_first_over_time` | range vector | promql, parql | Prometheus (experimental) | no |
| `ts_of_last_over_time` | range vector | promql, parql | Prometheus (experimental) | no |
| `ts_of_max_over_time` | range vector | promql, parql | Prometheus (experimental) | no |
| `ts_of_min_over_time` | range vector | promql, parql | Prometheus (experimental) | no |
| `vector` | scalar | promql, parql | Prometheus | no |
| `year` | instant vector, ... | promql, parql | Prometheus | no |
<!-- @generated:function-reference end -->

---

## Known Gaps

The parity gaps that remain against Prometheus v3.16.0 are listed, with how each was measured, in
[`compat/KNOWN_DEVIATIONS.md`](../../compat/KNOWN_DEVIATIONS.md). The main ones for a query author:

- **Bare set-operator results over native histograms.** `count`, `group`, `limitk` and `limit_ratio` over `and`, `or`
  and `unless` count native-histogram series, but a bare `m and m` or `sum(m and m)` carries only the float series.
- **`limitk` and `limit_ratio` over a native-histogram metric** add each histogram series as a presence-only `1`,
  which `sum` then reads.
- **`start_timestamp()`** is accepted, but the test harness cannot load start timestamps, so its results are unchecked.
- **Performance.** Range queries run 1.2x to 1.6x the pre-1.0 evaluator on the same benchmark; see the S5 entry there.

Offsets (`x offset 5m`, `rate(x[5m] offset 1h)`), the `@` modifier, `limitk`, `limit_ratio`, `first_over_time`, the
`ts_of_*_over_time` family, `by`/`without` on `topk`, `bottomk` and `quantile`, `on()`/`ignoring()` on set operators,
binary `atan2`, and non-literal scalar arguments (`x * (2+3)`, `x * scalar(sum(x))`, `predict_linear(x[1h], 4*3600)`)
are supported. `timestamp(x)` returns the time of the series' newest sample.

## Pre-aggregated range queries

`GET /api/v1/query_range?preaggregated=true` answers long ranges with less work.
It moves `start` and `end` down, and `step` up, to multiples of 5 minutes, and a
warning gives the range that was evaluated. Every value is exact at the time it
is labelled with: it is what the same query returns without the parameter for
those times.

The speed-up applies to functions, aggregations and binary operators over instant
selectors, such as `sum by (env) (metric)`. A bare selector gets the aligned
times but reads samples as usual. The server keeps the newest sample of each
series in each 5-minute step of a block in memory, computed the first time a
query needs it and held in a 192 MB cache. Blocks that hold histograms or
summaries, blocks only partly inside the range, and other queries read samples as
usual. A range covering more blocks than the cache holds gains little.

## Querying past raw retention

With `[rollup]` enabled, range queries that start before the oldest raw block read
5-minute buckets (up to `rollup.retention_5m_days` old) and 1-hour buckets
(older, up to `rollup.retention_1h_days`), then continue on raw samples.

- Functions answered from buckets: `sum_over_time`, `count_over_time`,
  `avg_over_time`, `min_over_time`, `max_over_time`, `last_over_time`,
  `present_over_time`, `rate`, `increase`, `delta`, and plain instant selectors.
  Any other function over expired history fails with a message naming the
  function. Subqueries and histograms are not rolled up.
- The step is widened to the bucket width (300 s or 3600 s) when finer, and the
  response `warnings` says so.
- Range functions include raw samples inside the inclusive window `[start, end]` and whole
  rollup buckets whose midpoint is after the window start and at or before its end. The
  sample at the window end is counted once: from raw when raw holds it, otherwise from the
  rollup bucket that starts there, if that bucket's first sample is at the window end.
  A bucket that straddles a window edge is counted or skipped whole, so a window whose edge
  falls inside a bucket can differ from raw evaluation. On hour-aligned windows the tests
  matched raw results for `rate`, `increase`, `sum(rate(...))`, `avg_over_time`,
  `max_over_time` and `count_over_time`, and the local benchmark matched raw results for
  `rate` and instant selectors. The response warns when rollups are used.
- If a retained raw sample overlaps a rollup bucket for the same series,
  the query returns a coverage error rather than guessing whether the bucket
  already includes that sample. Raw samples in buckets with no rollup row for
  their series remain queryable.
- Instant selectors show the last sample a bucket keeps (its first or last), so
  a series with a gap inside one bucket may look stale there.
