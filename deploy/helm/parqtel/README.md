# parqtel Helm Chart

parqtel is an ultra-lightweight SRE observability engine — streaming OTel metrics, logs, and traces into compressed Apache Parquet files.

## Features

- **OTLP Ingestion**: Native support for Protobuf and JSON OTLP over HTTP and gRPC (port 4317).
- **Kubernetes Custom Metrics Provider**: Not implemented in this build. The `provider.*` values render an APIService, Service, RBAC and config for a provider listener that the `parqtel` binary does not start (`[k8s_provider]` is parsed but inert). Leave `provider.enabled` set to `false`.
- **Resource Efficient**: Hard memory targets (<50MB RSS at idle).
- **Parquet Storage**: Columnar storage with built-in compression (zstd, snappy, lz4, none).
- **Prometheus Compatible**: Drop-in replacement for Prometheus datasources in Grafana (SimpleJSON).
- **Multi-signal**: Unified storage for metrics, logs, and traces with cross-signal correlation.
- **Alerting & Pipelines**: Built-in rule evaluation, recording rules, and stream processing.

## Installation

```bash
# Published chart (public GHCR package, no login needed)
helm install parqtel oci://ghcr.io/parqtel/charts/parqtel --version 0.6.2

# From the charts directory
helm install my-parqtel ./charts/parqtel

# Or with a values overlay
helm install parqtel ./charts/parqtel \
  --namespace parqtel \
  --create-namespace \
  -f deploy/k8s/overlays/production/values.yaml
```

## Security

This chart follows strict security defaults:
- **Non-root**: Runs as UID 65534.
- **Read-only Filesystem**: The container root filesystem is read-only.
- **Capabilities**: All Linux capabilities are dropped.
- **Seccomp**: Uses the `RuntimeDefault` profile.
- **Privilege Escalation**: Explicitly disabled.

## Configuration

Refer to [values.yaml](values.yaml) for a full list of configuration options.

### Common Settings

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `image.repository` | string | `ghcr.io/parqtel/parqtel-oss` | Container image repository |
| `replicaCount` | int | `1` | Number of replicas. Values above 1 require `ha.enabled: true` |
| `ha.enabled` | bool | `false` | Use independent StatefulSet replicas with per-pod storage, anti-affinity, and disruption protection |
| `ha.storageSize` | string | `30Gi` | PVC size per HA replica; storage class and access mode use `storage.*` values |
| `storage.size` | string | `10Gi` | Size of the persistent volume |
| `storage.storageClassName` | string | `""` | Storage class (empty = cluster default) |
| `service.port` | int | `8080` | HTTP service port |
| `ingestion.grpc.enabled` | bool | `true` | Enable OTLP gRPC ingestion on port 4317 |
| `provider.enabled` | bool | `false` | **Not implemented in this build.** Renders an APIService and Service that point at a listener the binary does not start, which leaves the aggregated API unavailable. Keep `false` |
| `provider.port` | int | `6443` | Port for the provider HTTPS listener |
| `provider.tlsSecretName` | string | `parqtel-provider-tls` | Name of the Secret to store/load provider TLS certificates |
| `parqtel.telemetry.logLevel` | string | `info` | Server log level |
| `parqtel.telemetry.logFormat` | string | `json` | Log format (text or json) |
| `parqtel.telemetry.otlpEnabled` | bool | `false` | Export Parqtel's own traces + SLI metrics over OTLP/gRPC |
| `parqtel.telemetry.otlpEndpoint` | string | `http://127.0.0.1:4317` | OTLP collector endpoint (`http://` = plaintext, `https://` = TLS) |
| `parqtel.telemetry.otlpTraceLevel` | string | `info` | Minimum span level exported (independent of `logLevel`) |
| `parqtel.telemetry.exportIntervalSecs` | int | `30` | SLI metric push interval |
| `parqtel.telemetry.profilingEnabled` | bool | `false` | Enable `/debug/pprof/*` endpoints (404 while disabled — restrict with a NetworkPolicy) |
| `parqtel.telemetry.profilingFrequency` | int | `99` | CPU sampling frequency (Hz) |
| `parqtel.ingest.walEnabled` | bool | `false` | Enable WAL for metrics |
| `parqtel.ingest.logWalEnabled` | bool | `true` | Enable WAL for logs |

Enable HA with `ha.enabled: true` and `replicaCount: 2` or more. HA mode creates
one PVC per pod, requires replicas to schedule on separate nodes, and always keeps
one pod available during voluntary disruptions. The regular Service selects both
replicas for queries; the headless Service provides per-pod DNS for direct ingest.

### Parqtel Engine Configuration (under `parqtel.`)

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `storage.blockDurationSecs` | int | `7200` | Metric block duration (2h) |
| `storage.maxRowsPerBlock` | int | `1000000` | Max rows per metric block |
| `storage.compression` | string | `zstd` | Parquet compression codec |
| `storage.retentionDays` | int | `7` | Metric data retention |
| `storage.compactionIntervalSecs` | int | `3600` | Compaction interval (1h) |
| `storage.rowGroupSize` | int | `100000` | Parquet row group size |
| `logs.blockDurationSecs` | int | `1800` | Log block duration (30m) |
| `logs.maxRowsPerBlock` | int | `200000` | Max rows per log block |
| `logs.compression` | string | `zstd` | Log compression codec |
| `logs.retentionDays` | int | `3` | Log data retention |
| `logs.compactionIntervalSecs` | int | `3600` | Log compaction interval |
| `logs.rowGroupSize` | int | `20000` | Log row group size |
| `ingest.maxBodySize` | int | `10485760` | Max request body (10MB) |
| `ingest.walEnabled` | bool | `false` | Enable WAL for metrics |
| `ingest.logWalEnabled` | bool | `true` | Enable WAL for logs |
| `query.maxSeries` | int | `1000` | Max series per query |
| `query.maxSamplesPerSeries` | int | `10000` | Max points per series in a range response; a finer step is widened |
| `query.maxRawSamples` | int | `5000000` | Max raw samples one query may read; a larger query fails |
| `query.timeoutSecs` | int | `30` | Query timeout |
| `query.lookbackDeltaNs` | int | `300000000000` | Instant query lookback (5m) |
| `ui.enabled` | bool | `true` | Enable built-in UI |
| `alerts.rulesDir` | string | `/etc/parqtel/rules` | Alert rules directory |
| `alerts.noiseWindowFirings` | int | `30` | Noise analysis window |
| `alerts.refinementEnabled` | bool | `true` | Enable alert refinement |
| `alerts.noiseSuppressionThreshold` | float | `0.7` | Noise suppression threshold |

### Alert Rules

Mount alert rule YAML files into `/etc/parqtel/rules` via ConfigMap or volume to enable alerting.

```yaml
# Example values snippet to mount rules
extraVolumes:
  - name: alert-rules
    configMap:
      name: my-alert-rules
extraVolumeMounts:
  - name: alert-rules
    mountPath: /etc/parqtel/rules
    readOnly: true
```

### MCP Server

The Parqtel MCP server exposes this instance's metrics, logs and alerts to MCP
clients. Enable it under `mcp.parqtel.enabled` and point
`mcp.parqtel.env.PARQTEL_API_URL` at the Parqtel service:

```yaml
mcp:
  parqtel:
    enabled: true
    env:
      PARQTEL_API_URL: "http://parqtel:8080"
```

### Sharded Topology

With `mode: sharded`, writers, readers and the compactor always run with
`server.alert_evaluator = false`, because every replica would otherwise
evaluate every rule and duplicate notifications. Set
`sharding.alertEvaluator.enabled: true` to add exactly one dedicated evaluator
Deployment (Recreate strategy) that queries the reader-facing storage and posts
notifications. Never scale it above one replica.

```yaml
mode: sharded
sharding:
  alertEvaluator:
    enabled: true
    cacheSize: 2Gi
    resources: {}
```

### Value Overlays

Pre-configured value files for different environments (in `deploy/k8s/overlays/`):

| File | Use Case |
|------|----------|
| `minimal/values.yaml` | Minimal resources, single replica |
| `dev/values.yaml` | Development with debug logging |
| `production/values.yaml` | Production with HPA, PDB, NetworkPolicy |
| `load-test/values.yaml` | High-resource for load testing |
| `ci/values.yaml` | CI/CD pipeline testing |
| `ci/production-values.yaml` | Example for one pod at 1k pts/s with 120 s blocks (3 GiB limit); see `docs/operations/performance-sizing.md` |
| `orbstack/values.yaml` | OrbStack local development |

---

*Maintained by the parqtel team.*
