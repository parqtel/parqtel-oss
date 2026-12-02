# Parqtel Tutorials

This guide provides step-by-step tutorials for common SRE and DevOps scenarios using Parqtel.

## 1. Monitoring Nginx Logs

In this scenario, we will ingest Nginx access logs into Parqtel and extract metrics (Request Rate and Error Rate).

### Step 1: Define the Pipeline
Create a file named `rules/pipelines/nginx-access-logs.yaml` (the repo ships a complete example at that path — adapt it rather than writing from scratch):

```yaml
pipelines:
  - name: nginx-access-logs
    description: "Parse Nginx access logs, extract request counter, mask client IPs"
    match:
      signal: logs
      conditions:
        - field: service_name
          op: "="
          value: "nginx"

    stages:
      # Stage 1: Extract fields from the Nginx combined log format
      - type: processor
        name: parse_nginx_log
        processor: regex_extract
        source_field: body
        pattern: |
          (?P<client_ip>\d+\.\d+\.\d+\.\d+) - (?P<user>[^ ]*) \[(?P<timestamp>[^\]]+)\] "(?P<method>[A-Z]+) (?P<path>[^ ]*) HTTP/[\d.]+" (?P<status>\d+) (?P<bytes>\d+) "[^"]*" "[^"]*" (?P<duration_ms>[\d.]+)
        target_fields:
          http.method: method
          http.target: path
          http.status_code: status
          http.duration_ms: duration_ms
        on_parse_failure: keep_original

      # Stage 2: Extract a request counter metric
      - type: metric_extract
        name: extract_request_count
        metric_name: nginx_requests_total
        metric_type: counter
        value_field: "constant:1"
        dimensions: [http.method, http.status_code, service_name]

      # Stage 3: Mask client IP addresses before storage
      - type: masker
        name: mask_client_ips
        rules:
          - field: body
            pattern: '\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}'
            replacement: "[IP_MASKED]"

      # Stage 4: Drop health-check noise
      - type: router
        name: drop_health_checks
        conditions:
          - field: http.target
            op: "=~"
            value: "^/(health|ready|live)"
        action: drop
```

Valid stage `type` values are `preprocessor`, `processor`, `metric_extract`, `masker`, and `router`; metric stages take `metric_name`/`metric_type`/`value_field`/`dimensions`/`condition`, and filtering uses `condition:` (`field`/`op`/`value`) — not a `filter:` expression. See [docs/operations/configuration.md](../operations/configuration.md#pipeline-yaml) for the full schema.

### Step 2: Stream Logs to Parqtel
Use an OTLP-compatible collector (like the OpenTelemetry Collector) to tail Nginx logs and send them to `http://parqtel:9090/v1/logs` (port 9090 in the compose stack; 8080 for a bare `parqtel serve`).

### Step 3: Visualize in the UI
Go to the Parqtel UI and search for the `nginx_requests_total` metric. You can now build a Grafana dashboard using these extracted metrics.

---

## 2. High-Latency Alerting

In this scenario, we will set up an alert for high HTTP latency and consume the firing alert via the API and MCP.

### Step 1: Define the Alert Rule
Create `rules/latency-high.yaml`. The rule schema splits the PromQL selector (`query`) from the threshold (`condition`) — there is no single `expression` field:

```yaml
id: api-latency-high
name: API Latency High
signal: metrics
query: 'http_request_duration_seconds'
condition:
  type: threshold
  operator: ">"
  value: 0.5
  for_duration_secs: 120
severity: critical
labels:
  team: backend
annotations:
  summary: "API Latency is > 500ms"
  description: "Latency stayed above the threshold for the sustain window."
enabled: true
```

Rules are evaluated by the global 15s loop (there is no per-rule `interval_secs`); `for_duration_secs` is the sustain window before the alert fires.

### Step 2: Consume the Alert
Once latency exceeds 500ms for the sustain window, Parqtel transitions the alert
to `Firing`. Firing alerts are exposed two ways:

```bash
# The alert stream (also rendered in the UI at /ui)
curl http://localhost:8080/api/v1/alerts

# An MCP client can pull alert history as a tool call
curl -X POST http://localhost:3007/mcp -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call",
       "params":{"name":"get_alert_history","arguments":{"since_hours":1}}}'
```

Parqtel dispatches firing and resolved alerts itself when routing is configured.
Add a receiver and route in `[alerting.routing]` (Slack, PagerDuty, Teams or a
generic webhook), or keep the legacy webhook table for a single sink. Delivery
is fail-closed for private addresses by default; opt in explicitly for an
internal receiver. See [Alerting](../operations/alerting.md).

```toml
[[alerting.routing.receivers]]
name = "slack-oncall"
[[alerting.routing.receivers.slack_configs]]
webhook_url = "${SLACK_WEBHOOK_URL}"
send_resolved = true

[alerting.routing.route]
receiver = "slack-oncall"
group_by = ["service.name"]
```

Use `POST /api/v1/alerts/test_route` to dry-run a label set without sending.

---

## 3. High-Cardinality Analysis

Parqtel excels at high-cardinality data because of its columnar Parquet storage.

### Scenario: Per-User Latency Tracking
If you have 100,000 users and want to track latency per user:

1. Send metrics with a `user_id` label.
2. In Prometheus/TSDB, this would cause a "cardinality explosion".
3. In Parqtel, this is just another column in a Parquet file.
4. Querying a specific user is extremely fast:
   ```bash
   curl "http://localhost:8080/api/v1/query" --get --data-urlencode 'query=http_request_duration_seconds{user_id="user_999"}' 
   ```

---

## Next Steps
Have a specific scenario you want to see? Open an issue!
