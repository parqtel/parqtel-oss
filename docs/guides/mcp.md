# MCP (Model Context Protocol) Integration

Parqtel ships with **`parqtel-mcp-parqtel`**, a standalone MCP server built on
`parqtel-mcp-core` that gives AI agents read access to Parqtel's metrics, logs,
alerts, ingestion rates, and service topology.

## Overview

The Model Context Protocol enables AI agents (Claude, GPT, etc.) to query
observability data through a standardized JSON-RPC interface:

- Run instant and range PromQL queries
- Discover metric names and label values
- Search stored log records with severity and time filters
- Inspect live per-signal ingestion rates and stall gaps
- Read alert history, observed service topology, and rule noise statistics

## Architecture

![MCP topology: an LLM or agent speaks JSON-RPC to parqtel-mcp-parqtel over Streamable HTTP, which calls the Parqtel HTTP API; Parqtel reads local or S3-backed telemetry](../assets/diagrams/mcp-topology.svg)

The MCP server:

- Exposes `POST /mcp` — MCP Streamable HTTP (spec `2025-06-18`), the endpoint
  every agent/SDK speaks (`initialize` → `notifications/initialized` →
  `tools/list` / `tools/call` / `ping`; `GET /mcp` SSE keepalive,
  `DELETE /mcp` session close). Stateless: no session required; one is
  minted on `initialize` for stateful clients.
- Exposes `/health` for liveness probes; the response reports the registered tool count
- Echoes the `protocolVersion` the client requests in `initialize`, and answers `2025-06-18` when the client sends none
- Reports tool failures that originate upstream (Parqtel unreachable, non-JSON or error response) as a result with `isError: true`. Invalid arguments return a JSON-RPC error.
- Implements rate limiting on `tools/call`: a token bucket per `client_id`, sized to `MCP_RATE_LIMIT` requests per minute, starting full and refilling continuously. A client identifies itself with `client_id` in the `tools/call` params; clients that send none share the `anonymous` bucket. An exhausted bucket returns a tool error `Rate limit exceeded`.
- Registers tools with typed JSON Schema inputs
- Sanitizes sensitive parameters before writing them to the audit log (any key containing `token`, `key`, `password`, `secret`, `credential`, `auth`, `session`, `cookie` or `private`)
- Has no authentication of its own. With `PARQTEL_API_TOKEN` set it sends that token to Parqtel for every caller, so anyone who can reach port `3007` reads with it. Compose publishes the port on `127.0.0.1` only
- Refuses requests whose `Origin` is not `localhost`, `127.0.0.1` or `[::1]`, so a web page on another host cannot drive it

### Release image

Releases after 0.6.3 publish `ghcr.io/parqtel/parqtel-mcp-parqtel:X.Y.Z` for
linux/amd64 and linux/arm64. It listens on `3000`:

```bash
docker run --rm -p 127.0.0.1:3007:3000 \
  -e PARQTEL_API_URL=http://host.docker.internal:9090 \
  ghcr.io/parqtel/parqtel-mcp-parqtel:X.Y.Z
```

### Connecting from Cline / Claude Desktop / any agent

```json
{
  "mcpServers": {
    "parqtel": { "type": "streamableHttp", "url": "http://localhost:3007/mcp" }
  }
}
```

> Host port is `3007` (`MCP_PARQTEL_PORT:-3007` in `deploy/compose/docker-compose.yml`);
> `3000` inside the container is Grafana on the host. The legacy
> `GET /tools/list` / `POST /tools/call` aliases still work but are
> deprecated — point agents at `/mcp`.

## Configuration

| Variable | Description | Default |
|----------|-------------|---------|
| `MCP_HOST` | Bind address | `0.0.0.0` |
| `MCP_PORT` | Listen port | `3000` |
| `MCP_RATE_LIMIT` | Requests per minute per `client_id` (the Compose file sets `600`) | `60` |
| `PARQTEL_API_URL` | Parqtel server URL (e.g., `http://parqtel:9090` in Compose) | `http://127.0.0.1:8080` |
| `PARQTEL_API_TOKEN` | Bearer token sent to Parqtel, for a server with `[auth]` enabled. The MCP server has no authentication of its own, so anyone who can reach it uses this token: give it `read` scope and keep the port private | unset |

## Tools (`parqtel-mcp-parqtel`)

`parqtel-mcp-parqtel` registers **eleven** read-only tools:

### `query_metrics`
Execute a PromQL expression. Only `query` is required; the mode is chosen by the other parameters:

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `query` | string | ✓ | PromQL expression, e.g. `sum(rate(http_requests_total[5m])) by (service.name)` |
| `start` | number | | Range start, **epoch seconds** (range mode) |
| `end` | number | | Range end, **epoch seconds** (range mode) |
| `step_secs` | number | | Range step interval in seconds (default 60, minimum 1, range mode only) |
| `window_secs` | number | | Convenience trailing-N-seconds range, 1 to 2,592,000 (30 days); used when `start`/`end` are omitted |
| `start_ns` / `end_ns` | number | | Legacy aliases: same instants in nanoseconds (converted) |

With only `query`, the tool evaluates the expression instantly at the current time (5-minute lookback). Giving only one of `start`/`end` (or `start_ns`/`end_ns`) is an error, as is `end < start`. Precedence: `start`/`end`, then `start_ns`/`end_ns`, then `window_secs`.

### `query_metrics_labels`
Discover metric/label metadata — call this before `query_metrics` to build selectors.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `label` | string | | Label name (`__name__` for metric names, `service_name`, `service.name`, `host`, …). Dotted names are accepted and URL-encoded automatically. Omit to list all indexed label names. |

### `query_logs`
Search stored log records. Defaults to the last hour, newest first. Returns
matched records, the match count and a 60-bucket volume summary for the data
scanned.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `query` | string | | Label selector, e.g. `{}` (all) or `{service_name="api"}` (default `{}`). Free-text [ParqtelQL](pql-guide.md#2-parqtelql--log--trace-search) such as `service=api error` is also accepted. |
| `start` / `end` | number | | Range bounds, **epoch seconds** (default now-1h … now) |
| `limit` | number | | Max records returned, capped at 2000 (default 100) |
| `order` | string | | `asc` or `desc` by timestamp (default `desc` = newest first) |
| `severity_min` | string | | Minimum severity: `TRACE`, `DEBUG`, `INFO`, `WARN`, `ERROR`, `FATAL` (aliases `WARNING`, `ERR`, `CRITICAL`), or a numeric OTLP severity 1–24. The tool converts it to the number the API expects. |

`query_logs` sends a `{service_name="..."}` selector through the label-matcher path. When `severity_min` is set, the query is evaluated as ParqtelQL, where the service field is `service`; write `service=api` in that case.

### `query_traces`
Search spans with a ParqtelQL predicate (sent to `/v1/traces/search` as `q`). Returns spans with `trace_id`; pass
`trace_id` to fetch one trace.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `query` | string | | ParqtelQL span predicate |
| `start` / `end` | number | | Epoch seconds (default now-1h … now) |
| `limit` | number | | Max spans (default 200, capped at 2000) |
| `trace_id` | string | | Fetch one trace by id |

### `get_storage_stats`
Storage, buffer, and config snapshot. Pass `dataset=<service.name>` for matching
blocks/rows/bytes, metric count, sidecar bytes, and compaction lag. When some
blocks do not record their services (written by older versions), the
`dataset` object is `available: false` with `unknown_blocks` and no counts.

`object_store` is `{"enabled": false}` on local storage. Otherwise it gives the
provider (`s3`, `azure`, `gcs`), bucket, prefix and endpoint, whether this node
lost its writer lease, and its request and byte counters since start. It never
includes credentials and describes only the node `PARQTEL_API_URL` points at.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `dataset` | string | | `service.name` to summarize |

### `correlate`
Records of one signal related to a record of another, through `/v1/correlate`.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `anchor_signal` | string | yes | `metrics`, `logs` or `traces` |
| `anchor_timestamp_ns` | integer | yes | Anchor time, epoch nanoseconds |
| `anchor_labels` | object | yes | Anchor labels, e.g. `trace_id` or `service.name` |
| `target_signal` | string | yes | Signal to return |
| `window_secs` | number | | Window around the anchor (default 5) |
| `limit` | number | | At most 2000 (default 50) |

### `get_pipelines`
Recording-rule and pipeline registry status: generation, definitions, load
errors, ruler enabled flag, and persisted evaluation state. Takes no parameters.

### `ingest_rates`
Live per-signal ingestion rates (metrics/logs/traces): current + 60s/5m/15m averages, wire bytes/sec, seconds since the last ingested item (gap), lifetime totals, and per-second event counts. Use to detect ingestion spikes, stalls, or gaps.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `history_secs` | number | | Length of the per-second history arrays, 1–900 (default 180; the server keeps a 15-minute wheel) |

### `get_alert_history`
Return alert instances fired within a lookback window, optionally filtered by service or pod. Includes state, severity, labels, and annotations. `noise_score` is the fraction of recent firings that resolved without acknowledgement (0..1). It drives delivery suppression after repeated noisy firing cycles.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `service_name` | string | | Service name filter (`service.name` / `service_name` / `service`) |
| `pod_name` | string | | Pod name filter (`pod` / `pod_name` / `k8s.pod.name`) |
| `since_hours` | number | | Lookback window in hours (default 24) |

### `get_topology`
Snapshot the observed service landscape: indexed service names (from the `service_name` label, falling back to `service`), storage footprint per signal, and in-memory buffer counts.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `namespace` | string | | Keep only services whose name contains this substring |

### `get_noise_statistics`
Return per-rule alert noise statistics: total/firing/resolved alert counts, average and maximum `noise_score`. The score is derived from each instance's transition history: unacknowledged firings that later resolve score high; acknowledged or still-firing alerts score low.

| Parameter | Type | Required | Description |
|-----------|------|----------|-------------|
| `rule_id` | string | | Specific rule ID (omit for all) |

## Running the MCP Server

### Standalone

```bash
cargo build --release -p parqtel-mcp-parqtel
PARQTEL_API_URL=http://localhost:8080 MCP_PORT=3007 ./target/release/parqtel-mcp-parqtel
```

### Docker Compose

`mcp-parqtel` is enabled by default in `deploy/compose/docker-compose.yml` on port `3007`:

```bash
make mcp-up     # Start Parqtel + mcp-parqtel and wait until healthy
make mcp-smoke  # Verify tools/list responds
```

### Kubernetes (Helm)

Enable `mcp.parqtel` in your Helm values:

```yaml
mcp:
  parqtel:
    enabled: true
    env:
      PARQTEL_API_URL: "http://parqtel:8080"
```
