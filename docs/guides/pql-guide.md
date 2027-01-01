# Parqtel Query Language (PQL) — End-User Guide

**Version:** 0.7.0 · **Applies to:** Parqtel 0.7.0

PQL is the umbrella name for Parqtel's three query surfaces:

| Surface | Where | What it's for |
|---|---|---|
| **ParQL (PromQL-compatible)** | Metrics queries — `/api/v1/query`, `/api/v1/query_range`, Grafana, alert rules | Time-series selectors, functions, aggregations, binary math |
| **ParqtelQL (search)** | Logs (`/api/v1/logs?query=`) and traces (`/v1/traces/search?q=`) | Lenient search-box queries: terms, field filters, ranges |
| **PQL Pipeline** | `POST /v1/search` | Multi-stage analytics: `fetch … \| filter … \| stats …` across all three signals |

All three share one engine family, one config, and Prometheus-compatible
response shapes (Grafana works out of the box).

---

## 1. ParQL — Metrics (PromQL-compatible)

Parqtel supports many PromQL selectors, functions, aggregations and binary
operations, but its numeric and error semantics are not yet fully identical to
Prometheus. See the [parity matrix](../compat/promql-parity.md) for current gaps.

### Select a metrics query language

`/api/v1/query` and `/api/v1/query_range` default to `parql` for existing
dashboards unless `[query] language = "promql"` (or
`PARQTEL__QUERY__LANGUAGE=promql` / `parqtel --query-language promql serve`)
sets a different server default. Use `lang=promql` or `lang=parql` in the query
string, send `X-Parqtel-Query-Language: promql` (or `parql`), or use
`/promql/api/v1/query` and `/parql/api/v1/query` (also available for
`query_range`). Request param and header override the route; when neither is
supplied, the route overrides the server default. Unknown values or disagreeing
param/header values return HTTP 400 with `errorType: bad_data`.
`query.allow_language_override = false` ignores request and route selectors
and always uses the server default. Responses include
`X-Parqtel-Query-Language` with the effective mode.

`promql` rejects known ParQL-only syntax before query execution; it is not yet
Prometheus-exact. In particular, `@` modifiers, argument-type errors and
error positions still differ. Rules and non-metrics endpoints do not use this
HTTP selector.

### 1.1 Selectors

```promql
cpu_usage
http_requests_total{service.name="api-gateway"}
http_requests_total{service.name=~"api-.*", http.method!="POST"}
```

- Label matchers: `=` `!=` `=~` (regex) `!~`
- `service.name` (resource attributes) are first-class labels
- Instant selectors use a **5-minute lookback** (Prometheus default,
  configurable via `query.lookback_delta_ns`)

### 1.2 Range functions — `[range]` windows are honored

```promql
rate(http_requests_total[5m])            # per-second rate over 5m
increase(http_requests_total[1h])        # absolute growth over 1h
irate(cpu_usage[1m])                     # instant rate (last 2 samples)
delta(memory_usage[10m])                 # raw difference (gauges)
```

Ranges combine `ms`, `s`, `m`, `h`, `d` and `w` units: `5m`, `1h30m`, `2d`,
`250ms`. A bare number of seconds such as `[300]` and duration
expressions such as `[2*1h]` work in range selectors in both modes.
Counter resets inside a window are handled **per-segment** (multi-reset
safe). `rate` divides the increase between the first and last sample by the
time between them; it does not extrapolate to the window edges.

> `rate(x[1m])` and `rate(x[1h])` return different numbers — the window
> is the query's contract.

### 1.3 The `_over_time` family

```promql
avg_over_time(cpu_usage[10m])
max_over_time(http_request_duration[1h])
sum_over_time(disk_bytes_written[1d])
count_over_time(http_requests_total[5m])
last_over_time(cache_hits[5m])
stddev_over_time(latency_ms[30m])
changes(config_reloads[1h])              # value-change count
resets(counter_with_crashes[1d])         # counter-reset count
deriv(trend_gauge[6h])                   # per-second slope
predict_linear(disk_free[1h], 14400)     # value 4h (14400 s) from now
double_exponential_smoothing(trendy[1h], 0.1, 0.3)
quantile_over_time(0.9, latency_ms[5m])
absent_over_time(job_missing{team="core"}[10m])  # 1 if no data
```

The horizon of `predict_linear`, the φ of `quantile_over_time` and the
factors of `double_exponential_smoothing` must be number literals. An
expression such as `4*3600` is read as `0`.

Subqueries work inside range functions: `max_over_time(rate(x[1m])[10m:1m])`.

### 1.4 Aggregations with `by` / `without`

```promql
sum by (service.name) (http_requests_total)
avg without (instance) (cpu_usage)
count by (region) (up)
topk(5, sum by (service.name) (rate(http_requests_total[5m])))
bottomk(3, memory_usage)
quantile(0.99, http_request_duration_ms)
count_values("value", up)                # series count per distinct value
```

Aggregations combine series at each step; they do not average samples over
time (use `avg_over_time` for that). `count` is the number of series.
`topk`, `bottomk`, `quantile` and `count_values` ignore `by`/`without` and
work across all input series, so aggregate first (`topk(5, sum by (...) (...))`)
to rank groups. `sum(x) by (l)` and `sum by (l) (x)` are both accepted.

### 1.5 Composition — the reason the AST engine exists

```promql
# THE canonical RED query (was impossible before Parqtel 0.2.0):
sum by (service.name) (rate(http_requests_total[5m]))

# Error ratio:
sum by (service.name) (rate(http_requests_errors_total[5m]))
  / sum by (service.name) (rate(http_requests_total[5m]))

# p90 latency from classic histogram buckets:
histogram_quantile(0.9,
  sum by (le, service.name) (rate(http_request_duration_bucket[5m])))

# Join two metrics on shared labels (result keeps service.name and adds team):
errors_total * on(service.name) group_left(team) team_info
```

Binary operators: `+ - * / % ^`, comparisons (`> >= < <= == !=`, with
optional `bool` modifier returning 0/1), set ops (`and or unless`),
and vector matching (`on(labels)`, `ignoring(labels)`,
`group_left/right`, which must follow `on` or `ignoring`).

Limits: a scalar operand must be a number literal (`2 * x`, `x > 5`).
`x * (2+3)` and `x * scalar(sum(x))` return nothing. `and`, `or` and
`unless` compare full label sets and ignore `on`/`ignoring`.

### 1.6 Instant transforms

```promql
abs(-x)  ceil(x)  floor(x)  round(x, 0.5)
clamp(x, 0, 100)  clamp_min(x, 0)  clamp_max(x, 10)
sqrt(x)  exp(x)  ln(x)  log2(x)  log10(x)  sgn(x)
sin(x) cos(x) tan(x) asin(x) acos(x) atan(x) atan2(x, 2) deg(x) rad(x) pi()
label_replace(x, "team", "$1-tls", "service", "(.*)-gateway")
label_join(x, "endpoint", "/", "service", "route")
sort(x)  sort_desc(x)  sort_by_label(x, "service")
scalar(x)  vector(42)  time()
label_del(x, "host")             # non-standard: remove labels
absent(nonexistent{job="x"})     # 1 with {job="x"} when no series match
```

Date helpers over the evaluation timestamp (UTC):
`minute() hour() day_of_week() day_of_month() day_of_year() days_in_month() month() year()`

The full list of 91 functions is in [Query Functions](query-functions.md) and
in the console's query builder.

---

## 2. ParqtelQL — Log & Trace Search

A lenient, search-box-first grammar (ClickStack-inspired). Search queries do
not return a syntax error: input the parser cannot read (an unbalanced quote or
a non-numeric value after `>`) falls back to body search terms. Pipeline
`filter` stages, by contrast, report parse errors.

### 2.1 Logs

```
GET /api/v1/logs?query=<ParqtelQL>&start=<unix_s>&end=<unix_s>&limit=500
```

`query`, `start` and `end` are required. `limit` defaults to 1000 and is capped
at 10000. `order=asc|desc` (default `desc`), `severity_min=<1-24>` (OTLP
severity number) and `search=<text>` add a severity floor and a body term.
An empty query, `{}`, or a braced selector such as `{service_name="api"}` is read
as a label-matcher selector, not as ParqtelQL. Without braces, `service="api"` is
a ParqtelQL field filter. `/v1/logs/count` and log panels on dashboards read the
query the same way.

**Terms** (case-insensitive body search):

```
error
"connection refused by upstream"      # exact phrase
*timeout*                             # wildcard
error timeout -retry                  # exclude 'retry'
timeout OR latency                    # boolean (OR of ANDs)
(service=api AND error) OR (service=web AND timeout)
NOT service=api
```

**Field filters**:

```
service=api-gateway                   # or service:api-gateway
severity>=ERROR                       # thresholds: TRACE DEBUG INFO WARN ERROR
severity>=WARN
attr.http.status_code=500            # span/log attributes
res.k8s.pod_name=api-7f9-xyz          # resource attributes
url:https://api.example.com:8443/health   # colons inside values work
duration_ms>500                       # numeric comparison: > >= < <=
duration_ms:200-500                   # numeric range (also duration_ms:[200..500])
latency!=0                            # not equal
path=~"^/api/.*"                      # regex
trace_id:*                            # field exists
body:timeout                          # explicit body-contains search
```

Write numeric comparisons as `field>500`. `field:>500` is not a comparison: the
`>500` after the colon is read as a literal value. A severity
level covers its four severity numbers: `severity>WARN` means ERROR and above,
`severity<=WARN` means below ERROR, and `severity:WARN` means `>= WARN`.
In a comparison `FATAL`
is 21 and above; `severity:FATAL` means `>= ERROR`. Field equality on logs is case-sensitive; on
spans it ignores case. A numeric range works on any numeric log field but only
on `duration` and `duration_ms` for spans. A regular expression that does not
compile is an error (HTTP 400), not an empty result.

Fields resolve in order: dedicated columns (`body`, `severity`,
`service`, `trace_id`, `span_id`) → `attr.KEY` (attributes) → `res.KEY`
(resource attributes) → bare attribute fallback.

**Precedence:** `NOT` > implicit-AND > `OR`. Parentheses group.

### 2.2 Traces

```
GET /v1/traces/search?start=…&end=…&q=<ParqtelQL>
```

`start` defaults to `0` and `end` to now. Optional: `limit` (default 200, max
10000) and `trace_id` to fetch one trace. Same grammar, span fields:

```
service=checkout-service status=ERROR
duration>500                          # milliseconds (duration_ms also works)
duration:100-2000 kind=server
operation="GET /orders/{id}"        # name is an alias
attr.db.system=postgresql
```

Span fields: `service`, `name`/`operation`/`operation_name`, `status`
(`ERROR`, `OK`, `UNSET`), `kind` (`internal`, `server`, `client`, `producer`,
`consumer`), `trace_id`, `duration`/`duration_ms`, and any attribute (with or
without the `attr.` prefix). Bare terms match the span name and attribute
values. Severity filters have no effect on spans.

Predicates are pushed **into the scan** — filters don't lose matches to
result caps.

### 2.3 Saved searches

```
POST /api/v1/saved_searches   {"name": "api errors", "signal": "logs", "query": "service=api severity>=ERROR", "range_minutes": 60}
GET  /api/v1/saved_searches
DELETE /api/v1/saved_searches/{id}
```

Persisted server-side; shared across browsers and restarts.

### 2.4 Persisted dashboards

A dashboard is a named, ordered set of panels. Each panel stores a query and a
signal (`metrics` or `logs`); it never stores HTML. Dashboards survive restarts
in `<data_dir>/dashboards.json`.

```
POST /api/v1/dashboards
{"name":"API health","panels":[
  {"title":"requests","signal":"metrics","query":"rate(http_requests_total[5m])","step_secs":60},
  {"title":"errors","signal":"logs","query":"service=api severity>=ERROR","limit":50}
]}

GET  /api/v1/dashboards
GET  /api/v1/dashboards/{id}/render?start=1760000000&end=1760003600
PUT  /api/v1/dashboards/{id}
DELETE /api/v1/dashboards/{id}
```

`render` returns one entry per panel, with either `result` (the same shape the
query API returns) or `error`; one failing panel does not blank the dashboard.

---

### Proximity

`"connection refused"` matches that exact text. `"connection refused"~3` matches
records holding those words in that order, as whole words, with at most three
others between the first and the last; case is ignored.

Use `order=score` on `/api/v1/logs` to rank a ParqtelQL AND search by BM25
instead of timestamp. Include a positive word or phrase in `query`. Scores
are returned alongside the logs. For timestamp order without a match count
or volume histogram, use `count=false`.

Enable `term_index = true` under `[logs]` to write an optional positional word
index for log blocks. It can accelerate ranked searches over whole words and
proximity phrases. Older blocks and searches the index cannot answer fall
back to scanning. Proximity syntax also works without the index and in
pipeline filters. See [query cost and incomplete results](../reference/api.md#query-cost-and-incomplete-results).

## 3. PQL Pipeline — Cross-Signal Analytics

The Grail-shaped command language, run via `POST /v1/search`:

```json
POST /v1/search
{"query": "<pipeline>", "start": <unix_s>, "end": <unix_s>}
```

### 3.1 Stages

```
fetch <logs|metrics|traces>
  | filter <ParqtelQL predicate>
  | parse "<regex>" as <field>
  | stats <aggs> [by <fields>] [interval=<dur>]
  | limit <n>
  | correlate <traces|logs> [window=<dur>]
```

`fetch` must come first and appears once. `parse` uses the **first capture
group** of the regex on the `body` field; a numeric match is stored as a
number. Inside the JSON request, escape backslashes (`"duration_ms=(\\d+)"`).
Write `interval=` last in a `stats` stage, because anything after it is ignored.

Row fields by signal:

| Signal | Fields |
|--------|--------|
| logs | `timestamp_ns`, `body`, `severity`, `severity_number`, `trace_id`, `service`, every attribute (bare and as `attr.KEY`) and resource attribute |
| metrics (one row per point) | `timestamp_ns`, `__name__`, `value`, `service`, every label |
| traces (one row per span, at most 10,000) | `timestamp_ns`, `name`, `trace_id`, `duration_ms`, `status`, `kind`, `service`, every attribute |

Equality in `filter` ignores case.

### 3.2 Examples

**Log error rate by service:**

```
fetch logs
  | filter severity>=ERROR
  | stats count() by service interval=5m
```

**Extract latency from raw bodies, p95 per service:**

```
fetch logs
  | filter service=api-gateway
  | parse "duration_ms=(\d+)" as duration_ms
  | stats p95(duration_ms) by service
```

**Trace context for metric rows (the cross-signal headline):**

```
fetch metrics
  | filter service=api
  | correlate traces window=10m
  | stats max(correlated.span_count), max(correlated.trace_duration_ms) by service
```

**Slow failing traces:**

```
fetch traces
  | filter status=ERROR duration_ms>500
  | stats count() by service, name interval=1h
```

**Join logs onto metrics for context enrichment:**

```
fetch metrics
  | filter __name__=http_requests_total
  | correlate logs window=5m
  | stats max(correlated.max_severity_number) by service
```

### 3.3 Stats functions

`count()`, `avg(f)`, `min(f)`, `max(f)`, `sum(f)`, `p50(f)`, `p95(f)`,
`p99(f)` — with `as` aliases (`count() as total`) and `interval=` for
time-bucketed (timeseries) output. Every function except `count()` needs a
field argument. Percentiles interpolate between sorted values.

### 3.4 Rules

- `fetch` first, once; `stats` is terminal: `filter` and `parse` after it are
  rejected, and a `limit` or `correlate` after it is ignored
- `filter` accepts the full ParqtelQL boolean tree (OR/NOT/parens)
- Only the first `correlate` stage runs, and it runs before the other stages,
  so later `filter` and `stats` stages can use the `correlated.*` fields
- `correlate traces` joins by `trace_id` first, then service plus window, and
  adds `correlated.trace_services`, `correlated.span_count` and
  `correlated.trace_duration_ms`. `correlate logs` joins by service plus window
  and adds `correlated.log_count` and `correlated.max_severity_number`
- The default `window` is 5m
- Buckets are wall-clock snapped to `interval` boundaries
- Response: `{"status":"success","data":{"type":"rows","rows":[...]}}` without
  `stats`, or `{"type":"table","columns":[...],"rows":[...]}` with it. With
  `interval=`, `rows` is empty and `timeseries` holds `timestamps` and
  per-group `series`

---

## Correlation endpoint

`GET /v1/correlate` returns the records of one signal near an anchor in another.

| Parameter | Meaning |
|---|---|
| `anchor_signal`, `target_signal` | `logs`, `metrics` or `traces` |
| `anchor_timestamp_ns` | Centre of the time window |
| `anchor_labels` | JSON object; `trace_id` links exactly, otherwise resource names link |
| `window_ns` | Half-width of the window, default 5 s |
| `limit` | Default 50 |

`data.inferred` is true when no trace id linked the records, so they are only
near in time on a shared resource; namespace and environment must then match.
`data.truncated` is true when records were left out.

```bash
curl -sG localhost:8080/v1/correlate \
  --data-urlencode anchor_signal=traces --data-urlencode target_signal=logs \
  --data-urlencode anchor_timestamp_ns=1791000000000000000 \
  --data-urlencode 'anchor_labels={"service.name":"checkout","deployment.environment.name":"prod"}' \
  --data-urlencode window_ns=500000000
```

`scripts/demo/correlation_workflows.py` runs three investigations over data with
a known answer: error logs to slow spans to service rate, a metric exemplar to
its trace to the error logs, and a slow service to nearby errors with no ids.

## 4. Configuration

```toml
[query]
max_series = 1000
max_samples_per_series = 10000
timeout_secs = 30
lookback_delta_ns = 300000000000     # instant lookback (5m, Prometheus default)
```

## 5. What's intentionally different

| Behavior | Parqtel | Prometheus |
|---|---|---|
| Instant lookback | 5m (configurable) | 5m |
| Bare-word log queries | Body search (ClickStack parity) | n/a |

See [Query Functions](query-functions.md) for the supported surface and its
*Known Gaps* section, and [Troubleshooting](../operations/troubleshooting.md) for
interpreting an empty result.

**Range queries and the final step.** A range query evaluates steps from `start`
while `ts < end`, so the last evaluated instant is up to one `step` before
`end`. Samples newer than that are **not** visible to `/api/v1/query_range`,
though an instant `/api/v1/query` at the same `end` still sees them through
the 5-minute lookback. Use `step <= 15` for a window ending at "now", or end
the window at `now - step`. See [Troubleshooting](../operations/troubleshooting.md).
