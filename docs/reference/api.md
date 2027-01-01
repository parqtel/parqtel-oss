# HTTP API Reference

Complete endpoint list, verified against `crates/parqtel-server/src/router.rs`.
The machine-readable description is [`docs/api/openapi.yaml`](../api/openapi.yaml),
also served by a running instance at **`/oas`** (OpenAPI 3.0).

Base URL in the examples: `http://localhost:8080` (the single-container and binary
default). The Docker Compose stack publishes Parqtel on `9090` — see
[the port note](#ports).

## Ports

| Port | Protocol | Default | Note |
|---|---|---|---|
| `8080` | HTTP | `server.bind_address` = `0.0.0.0:8080` | API, embedded UI, Prometheus scrape |
| `4317` | gRPC | `server.grpc_bind_address` = `0.0.0.0:4317` | OTLP gRPC, the OTel SDK default. Empty string disables it. No token layer |

Authentication adds `/auth/login` and `/auth/callback`. Both answer `404` unless
`[auth.oidc]` is configured.

Which routes a process mounts depends on `server.role`. A `writer` serves ingest
and `/internal/v1/buffer`, a `reader` serves the query API and console, and a
`compactor` serves neither. See [Node roles](../operations/configuration.md#node-roles).

The Compose stack overrides the HTTP port to **`9090`**
(`deploy/compose/parqtel/config/dev.toml`) so it does not collide with
Prometheus, which is published on `9091` there.

## Ingestion (OTLP)

OTel SDKs export directly over **gRPC at `:4317`** (all three collector
services — no collector sidecar needed) or over HTTP with protobuf or JSON.

| Method | Endpoint | Description |
|---|---|---|
| POST | `/v1/metrics` | Ingest metrics (protobuf) |
| POST | `/v1/metrics/json` | Ingest metrics (JSON) |
| POST | `/v1/logs` | Ingest logs (protobuf) |
| POST | `/v1/logs/json` | Ingest logs (JSON) |
| POST | `/v1/traces` | Ingest traces (protobuf) |
| POST | `/v1/traces/json` | Ingest traces (JSON) |

HTTP request bodies may be gzip-compressed; the gRPC server accepts gzip too.

## Metrics query (Prometheus-compatible)

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/v1/query` | Instant query; optional `lookback_delta` overrides the 5m default (max 30d) |
| GET | `/api/v1/query_range` | Range query (`query`, `start`, `end`, `step`) |
| GET | `/api/v1/query_exemplars` | Trace-linked samples for matching series (`query`, `start`, `end`) |
| GET | `/promql/api/v1/query` | Instant query, with PromQL as the route language |
| GET | `/parql/api/v1/query` | Instant query, with ParQL as the route language |
| GET | `/promql/api/v1/query_range` | Range query, with PromQL as the route language |
| GET | `/parql/api/v1/query_range` | Range query, with ParQL as the route language |
| GET, POST | `/api/v1/series` | Distinct series label sets; requires at least one `match[]`, with optional `start`, `end`, `limit`. POST also accepts URL-encoded form data |
| GET, POST | `/api/v1/format_query` | Canonical query text; POST also accepts URL-encoded form data |
| GET, POST | `/api/v1/parse_query` | Query syntax tree; POST also accepts URL-encoded form data |
| GET | `/api/v1/status/buildinfo` | Build information |
| GET | `/api/v1/features` | Enabled query features |
| GET | `/api/v1/targets` | Not supported: returns HTTP 500 `unavailable` |
| GET | `/api/v1/targets/metadata` | Not supported: returns HTTP 500 `unavailable` |
| GET | `/api/v1/scrape_pools` | Not supported: returns HTTP 500 `unavailable` |
| GET | `/api/v1/alertmanagers` | Not supported: returns HTTP 500 `unavailable` |
| GET | `/api/v1/status/walreplay` | Not supported: returns HTTP 500 `unavailable` |
| GET | `/api/v1/status/tsdb` | Not supported: returns HTTP 500 `unavailable` |
| POST | `/api/v1/sql` | Read-only SQL over `metrics`, `logs` and `traces`; only on role `all` with the `sql` build feature |
| GET | `/api/v1/labels` | List all label names; `signal=metrics\|logs` with `start` and `end` lists one signal's names in that window |
| GET | `/api/v1/label/__name__/values` | List metric names |
| GET | `/api/v1/label/:name/values` | List values for a label |
| GET | `/api/v1/metadata` | Metric name to `type`, `help` and `unit` (`metric`, `limit`, `limit_per_metric`) |

A SQL request reads every row of each table it names in `[start, end)` before
`ORDER BY` or `LIMIT` apply, and fails if that is more than
`min(query.max_pipeline_rows, query.max_raw_samples, 250000)` rows. Narrow the
range. In the console's SQL mode, an example query that is over the limit runs
on a shorter recent range when that still returns the same newest rows, and any
other query over the limit offers shorter ranges to run. The console shows
result timestamps in local time; the API returns UTC.

The console has one query bar for `PromQL` (metrics), `ParqtelQL` (logs) or a
trace ID, each switchable to SQL. Its label suggestions and builder lists come
from the last hour of data; for a named metric, from that metric's series.

Instant queries use a 5-minute lookback (`query.lookback_delta_ns`, default
`300000000000`). Range steps run from `start` up to and including `end` if it
falls on the step grid. Times are Unix seconds; `step` can be seconds or a
duration such as `30s`.

When `query.allow_language_override` is enabled, `lang` or the
`x-parqtel-query-language` request header takes precedence over the route
prefix, then the server default applies. If both are supplied they must agree.
The response reports the effective language in `x-parqtel-query-language`.

For long range queries, `preaggregated=true` moves the bounds down and the step
up to five-minute multiples. A warning reports any alignment change. Eligible
instant selectors can use cached five-minute samples; other expressions still
use the aligned grid. See [pre-aggregated range queries](../guides/query-functions.md#pre-aggregated-range-queries).

Exemplar results group `exemplars` under `seriesLabels`. Each exemplar has
`labels` (including `trace_id` when supplied), a string `value`, and a numeric
Unix-second `timestamp`. Results come from this ingest node's bounded exemplar
store (`ingest.max_exemplars`, default 100,000; `0` disables it). A reader has
no local exemplars and returns an empty result with a warning.

`/api/v1/metadata` returns `type` from the kind stored with each metric:
`Gauge` is `gauge`, `Sum` is `counter`, `Histogram` is `histogram`, `Summary` is
`summary`, and anything else (for example a name only in the in-memory buffer)
is `unknown`. Two limits apply:

- Remote write stores every series as `Gauge`, so Prometheus-ingested counters
  report `gauge`.
- `Sum` is reported as `counter` without checking whether it is monotonic, so a
  non-monotonic OTLP sum also reports `counter`.

`help` and `unit` are always empty: ingest decodes them but does not store them.
Treat `type` as the stored kind, not as the source system's authoritative type.

A range query returns at most `query.max_samples_per_series` points per series.
A finer `step` is widened to fit, and the response says so in `warnings`
(`step widened from 1s to 777.6s ...`). A query that would read more than
`query.max_raw_samples` raw samples fails with HTTP 400 rather than returning
only part of the data. `query.max_series` caps output series, not input series
used to calculate an aggregation. `start` and `end` must be finite and `start < end`.

## Logs and traces

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/v1/logs` | Query logs with filters |
| GET | `/v1/logs/count` | Count matching logs |
| GET | `/v1/logs/fields` | List available log fields |
| GET | `/v1/logs/field_values` | List values for a log field |
| GET | `/v1/traces/search` | Search spans (per-span `trace_id` included for client-side grouping) |
| GET | `/v1/correlate` | Cross-signal correlation for a time window |
| GET | `/api/v1/logs/tail` | SSE live tail over buffered logs (`service_name`, `body_contains`, `limit`; default 100, clamped to 1–1,000) |
| GET | `/api/v1/logs/stream` | Chunked NDJSON log results in five-minute slices, each with its own result limit |
| POST | `/v1/search` | Run a pipeline search |
| POST | `/api/v1/ingest` | Generic JSON log ingest; service from `X-Parqtel-Service` |
| POST | `/api/v1/write` | Prometheus remote_write (snappy + protobuf) |

`/api/v1/logs` takes `query`, `start` and `end` (Unix seconds). `limit` defaults
to 1,000 and is capped at 10,000. By default it returns newest matches first,
with `total_matched`, `volume_summary` and `truncated` (more matches than the
return limit). Use `order=asc` for oldest first. With `count=false`, the scan can
stop once it has enough results; `total_matched` and `volume_summary` are null,
and `truncated` is omitted. Put all filters in `query` in that mode rather than
in `severity_min` or `search`.

`order=score` ranks a ParqtelQL AND search by BM25 and returns a parallel
`data.scores` array. It returns a match count but no volume histogram, and
does not use the `count=false` shortcut. Put all filters in `query` here too.
See the [ParqtelQL guide](../guides/pql-guide.md#proximity) for phrase syntax
and the optional word index.

`/v1/traces/search` defaults to 200 spans, capped at 10,000. Its
`data.scan_complete` describes the scan, separately from `data.truncated`,
which relates to the number of matches returned. `/v1/correlate` defaults to
50 results and caps them at 10,000.

## Alerts and rules

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/v1/alerts` | List all alerts |
| GET | `/api/v1/alerts/:id` | Get alert details |
| POST | `/api/v1/alerts/:id/acknowledge` | Acknowledge an alert |
| POST | `/api/v1/alerts/:id/resolve` | Resolve an alert |
| GET | `/api/v1/alerts/:id/evidence.json` | Evidence and root-cause analysis for an alert |
| GET | `/api/v1/alerts/:id/evidence.svg` | Evidence graph rendered as SVG |
| POST | `/api/v1/alerts/:id/noise` | Mark a firing alert as noise (state `noise_flagged`, `noise_score` 1). Returns `409` for any other state |
| POST | `/api/v1/alerts/:id/signal` | Clear the noise flag and restore the alert to firing |
| GET | `/api/v1/alerts/routes` | List notification routes (plus the redacted `[alerting.routing]` tree) |
| POST | `/api/v1/alerts/routes` | Replace notification routes |
| POST | `/api/v1/alerts/test_route` | Dry-run route/group/silence/inhibition evaluation for a label set |
| GET | `/api/v1/alerts/silences` | List silences |
| POST | `/api/v1/alerts/silences` | Create a silence |
| DELETE | `/api/v1/alerts/silences/:name` | Delete a silence |
| GET | `/api/v1/rules` | List alert rules |
| POST | `/api/v1/rules` | Create an alert rule |
| PUT | `/api/v1/rules/:id` | Update a rule |
| DELETE | `/api/v1/rules/:id` | Delete a rule |
| GET | `/api/v1/saved_searches` | List saved searches |
| GET | `/api/v1/dashboards` | List persisted dashboards |
| POST | `/api/v1/dashboards` | Create a dashboard (`name`, `panels[]`) |
| PUT | `/api/v1/dashboards/{id}` | Replace a dashboard's name and panels |
| DELETE | `/api/v1/dashboards/{id}` | Delete a dashboard |
| GET | `/api/v1/dashboards/{id}/render?start=&end=` | Execute every panel and return its result |
| POST | `/api/v1/saved_searches` | Save a search |
| DELETE | `/api/v1/saved_searches/:id` | Delete a saved search |

## Pipelines and recording rules

| Method | Endpoint | Description |
|---|---|---|
| GET | `/api/v1/pipelines` | List pipeline definitions |
| POST | `/api/v1/pipelines` | Create a pipeline |
| DELETE | `/api/v1/pipelines/:name` | Delete a pipeline |
| GET | `/api/v1/recording_rules` | List recording rule groups |
| POST | `/api/v1/recording_rules` | Create a recording rule group |
| DELETE | `/api/v1/recording_rules/:name` | Delete a recording rule group |
| GET | `/api/v1/rules/status` | Registry generation, definitions, load errors, and persisted ruler state |

> **Mutation gate.** Route, recording-rule, and pipeline `POST`/`PUT`/`DELETE`
> endpoints return `403` unless `alerts.allow_runtime_updates = true`. Enable it
> only behind `admin` auth or an authenticating proxy. Mutations are persisted:
> routes to `data/alert_routes.json`, definitions to `rules/recording/` and
> `rules/pipelines/`, and both are reloaded at startup. Creating a definition
> validates its expressions and compiles pipelines first; a bad definition
> returns `400` with the stage or rule name and is not stored.
>
> When `[auth]` is enabled, data routes require a token/OIDC identity: `read`
> for queries and metadata, `write` for ingest, `admin` for mutations. `/health`,
> `/ready`, `/ui`, `/oas`, `/`, `/auth/login` and `/auth/callback` stay public.

## Grafana SimpleJSON

| Method | Endpoint | Description |
|---|---|---|
| POST | `/search` | List available metrics |
| POST | `/query` | Execute a time-series query |
| POST | `/annotations` | Query annotations |
| POST | `/tag-keys` | List tag keys |
| POST | `/tag-values` | List tag values |

## Operations and self-monitoring

| Method | Endpoint | Description |
|---|---|---|
| GET | `/health` | Liveness check (static) |
| GET | `/ready` | Readiness check — reads the block index, `503` when storage is unusable |
| GET | `/metrics` | Prometheus metrics (self-monitoring) |
| GET | `/api/v1/stats` | Storage, buffer and config snapshot |
| GET | `/api/v1/ingest_rates` | Live per-signal rates: current plus 60s/5m/15m averages, `gap_secs`, sparkline via `history_secs` (default 180s, max 900s) |
| GET | `/debug/pprof/profile` | CPU profile (404 unless `telemetry.profiling_enabled`) |
| GET | `/debug/pprof/summary` | Profile summary (404 unless enabled) |
| GET | `/debug/pprof/memory` | Memory snapshot (always available) |
| GET | `/oas` | OpenAPI 3.0 specification |
| GET | `/` | Redirect to `/ui` |
| GET | `/ui` | Built-in web console |

## Authentication

| Method | Endpoint | Description |
|---|---|---|
| GET | `/auth/login` | Start the OIDC authorization-code login. Public. `404` without `[auth.oidc]` |
| GET | `/auth/callback` | OIDC redirect target that completes the login. Public. `404` without `[auth.oidc]` |

## Internal (writer to reader)

| Method | Endpoint | Description |
|---|---|---|
| POST | `/internal/v1/buffer` | Returns a writer's buffered rows for a reader's time range, skipping blocks the reader already names. Requires `Authorization: Bearer <query.internal_auth_token>` (`401` on mismatch). Answers `404` while that token is unset. Mounted on `all` and `writer` only |

## Response envelope

Metrics queries answer in the Prometheus envelope. An instant query that matches
one series looks like this:

```json
{
  "status": "success",
  "data": {
    "resultType": "vector",
    "result": [
      {
        "metric": { "__name__": "http_requests_total", "method": "GET", "service.name": "demo" },
        "value": [1731000123.456, "42"],
        "values": [[1731000123.456, "42"]]
      }
    ],
    "totalSeriesCount": 1,
    "volumeSummary": []
  }
}
```

`values` is always populated (the embedded UI charts it for both query kinds);
`value` is present for instant vector results. An empty match returns
`"result": []` with `"status": "success"`.

## Query cost and incomplete results

Use `explain=true` on metric instant/range queries (including prefixed routes),
log search/count, trace search and correlation. For pipeline and SQL requests,
pass `"explain": true` in the JSON body. The result is `data.explain`, except on
`/v1/logs/count`, where `explain` sits beside the `data` array. It reports block
and row counts, scan-slot waits, read and evaluation time, and fallback reasons.
It does not include row values or count the buffer and writer fan-out as block
work.

Check response headers and any top-level `warnings` before using a result as
complete:

- `x-parqtel-incomplete: true` means the answer may be missing rows, for example
  because a reader has a stale catalog view, cannot reach a writer, or could
  not include all buffered rows. Successful JSON objects also carry the reasons
  in `warnings`; JSON arrays do not. NDJSON exports can emit separate
  `{"warning":"..."}` records as slices are read.
- `x-parqtel-truncated: true` marks a capped scan on routes that report
  truncation. This is distinct from capping the number of returned records.
  `query.max_scan_blocks` defaults to 1,024.
- `x-parqtel-missing-blocks: true` marks an indexed block read failure. This
  check is process-wide, so concurrent requests can also be marked.

`query.max_queries_per_principal`, `query.max_scans_per_principal` and
`query.max_bytes_per_principal` optionally limit authenticated clients. They
default to `0` (unlimited). Queries can wait for admission; exceeding the
decoded-block byte budget fails with HTTP 400.

## Errors

```json
{ "status": "error", "errorType": "bad_data", "error": "..." }
```

The status depends on the endpoint: for example, `400` for validation,
`408` for a query timeout, and `503` for a source that changed during the scan.
Not all endpoints use the same error envelope.
