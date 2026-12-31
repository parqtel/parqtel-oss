# Configuration Reference

Parqtel uses [Figment](https://github.com/SergioBenitez/Figment) for layered
configuration. Settings resolve in this order, highest priority first:

1. **CLI flags** — `--bind`, `--data-dir`, `--log-level`, `--role`, `--node-id`, `--query-language` (and `--config`, which selects the TOML file)
2. **Environment variables** — prefix `PARQTEL__`, separator `__`
   (`PARQTEL_SERVER__BIND_ADDRESS` with a single underscore is accepted as an
   alias)
3. **TOML file** — `--config PATH` / `PARQTEL_CONFIG`, or `config/default.toml`
   if present
4. **Built-in defaults** — hardcoded in `parqtel-core/src/config/`

The merged configuration is validated at startup. Invalid values fail the
process with every error listed, rather than starting with a silent fallback.

![Configuration layers: defaults, TOML, environment and CLI merge through Figment into a validated runtime configuration](../assets/diagrams/config-layers.svg)

## Annotated example

This is a complete, valid starting point. Every section is optional; omitted
keys take the defaults in the tables below.

```toml
[server]
dataset = "default"                 # one dataset per process; non-default prefixes data dirs
# role = "all"                      # all | writer | reader | compactor (also --role / PARQTEL_ROLE)
# node_id = "writer-0"              # catalog identity; defaults to $HOSTNAME (also --node-id)
# alert_evaluator = false           # run alerting on a reader; ignored by the other roles
bind_address = "0.0.0.0:8080"
grpc_bind_address = "0.0.0.0:4317"  # "" disables OTLP gRPC
max_connections = 1024              # parsed; not enforced in this build
shutdown_timeout_secs = 30
flush_interval_secs = 5
alert_interval_secs = 15
retention_interval_secs = 3600
grpc_concurrency_limit = 64
index_persist_interval_secs = 2
# [server.tls]
# cert_path = "/etc/parqtel/tls.crt"
# key_path = "/etc/parqtel/tls.key"

[storage]
backend = "parquet"
data_dir = "data"
block_duration_secs = 7200
max_rows_per_block = 1000000
compression = "zstd"                # zstd | snappy | lz4 | none
# compression_level = 1             # zstd 1..22; unset = codec default
retention_days = 7
compaction_interval_secs = 300
row_group_size = 100000
compaction_max_merge_blocks = 12
compaction_max_merges_per_pass = 8
compaction_max_level_one_merges_per_pass = 2
compaction_max_tier_two_merges_per_pass = 2
compaction_max_rows_per_pass = 16000000

[logs]
data_dir = "data/logs"
block_duration_secs = 1800
max_rows_per_block = 200000
compression = "zstd"
# compression_level = 1
retention_days = 3
compaction_interval_secs = 3600
row_group_size = 20000
compaction_max_merge_blocks = 12
compaction_max_merges_per_pass = 8
compaction_max_level_one_merges_per_pass = 2
compaction_max_tier_two_merges_per_pass = 2
compaction_max_rows_per_pass = 16000000
# term_index = true

[ingest]
max_body_size = 10485760            # decompressed body limit
wal_enabled = true                  # metrics + trace WAL; background flush worker
log_wal_enabled = true
wal_sync_mode = "interval"          # none | interval | always
wal_sync_interval_ms = 1000
wal_max_segment_bytes = 67108864
max_inflight_flushes = 4
rotator_shards = 4                  # clamped 1..256
label_interner_capacity = 1048576   # >= 2x active series count
buffer_max_points = 5000000         # 0 disables the row bound
buffer_max_bytes = 2147483648       # 0 disables the byte bound
buffer_overflow_policy = "drop_oldest" # drop_oldest | reject_new
max_concurrent_requests = 64
load_shed_retry_after_secs = 1
json_timestamp_field = "timestamp"
json_body_field = "message"
json_severity_field = "level"
series_limit_per_metric = 1000000  # 0 disables
max_exemplars = 100000             # newest exemplars kept for query_exemplars; 0 disables
classic_histogram_series = true    # also store explicit-bucket histograms as _bucket{le}, _sum, _count

[ingest.tail_sampling]
keep_errors = true
# slow_trace_ms = 1000
sampling_ratio = 1.0

# Per-service overrides replace the global policy for that service:
# [ingest.tail_sampling.per_service.noisy-service]
# keep_errors = false
# sampling_ratio = 0.05

# Optional Kafka consumers. The log consumer always runs; the metrics and
# traces consumers start only when their topic is set. All topics must differ.
# [ingest.kafka]
# enabled = true
# brokers = "kafka-1:9092,kafka-2:9092"
# topic = "parqtel-logs"           # log topic (kept for backwards compatibility)
# logs_topic = "parqtel-logs"      # optional override for topic
# metrics_topic = "parqtel-metrics" # optional; OTLP protobuf
# traces_topic = "parqtel-traces"   # optional; OTLP protobuf
# group_id = "parqtel"
# service = "kafka-apps"
# format = "json"                   # json | otlp_proto (log topic only)

[query]
max_series = 1000
max_samples_per_series = 10000
max_raw_samples = 5000000
max_pipeline_rows = 250000
timeout_secs = 30
lookback_delta_ns = 300000000000    # 5 minutes
footer_cache_bytes = 201326592      # 192 MiB; must be greater than 0
index_cache_bytes = 201326592       # 192 MiB; parsed series tables and log indexes; must be greater than 0
max_scan_blocks = 1024              # per-metric scan cap; must be greater than 0
# max_concurrent_scans defaults to the CPU count, capped at 8; must be greater than 0.
# max_concurrent_scans = 8
compaction_scan_slots = 2           # background compaction scan budget; must be greater than 0
max_scans_per_principal = 0         # scan slots one token or OIDC subject may hold; 0 = no limit
max_queries_per_principal = 0       # queries one token or OIDC subject may run at once; 0 = no limit
max_bytes_per_principal = 0         # bytes of records one principal's running queries may decode; 0 = no limit
experimental_functions = false      # Prometheus experimental functions and range modifiers
# Reader-tier buffer fan-out (sharded mode). Both are required for it to work:
# writer_endpoints = ["http://parqtel-writer-0.parqtel-writer:8080"]
# internal_auth_token = "<shared secret>"   # literal value; or set PARQTEL__QUERY__INTERNAL_AUTH_TOKEN
# writer_fanout_timeout_ms = 2000

[ui]
enabled = true                      # parsed; the console is always mounted at /ui in this build

[telemetry]
log_level = "info"
log_format = "text"                 # text | json
otlp_enabled = false
otlp_endpoint = "http://127.0.0.1:4317"
otlp_trace_level = "info"
export_interval_secs = 30           # clamped 5..300
profiling_enabled = false
profiling_frequency = 99            # clamped 10..999

# Optional object storage. See object-storage.md for the deployment guide.
# [object_store]
# enabled = true
# provider = "s3"                # or "azure", "gcs"; see object-storage.md
# bucket = "parqtel-blocks"
# region = "eu-north-1"
# endpoint = "http://127.0.0.1:9000" # MinIO; omit for AWS
# access_key = "<access key id>"   # optional; unset uses the AWS credential chain
# secret_key = "<secret access key>"   # or set PARQTEL__OBJECT_STORE__SECRET_KEY
# prefix = "parqtel"
# cache_dir = "/var/lib/parqtel/cache"
# cache_bytes = 1073741824
# catalog_interval_secs = 5
# request_timeout_secs = 30   # one request, body included
# retry_timeout_secs = 180    # a request and its retries together
# max_retries = 10

# Optional scoped authentication.
# [auth]
# enabled = true
# header = "authorization"
#
# [[auth.tokens]]
# name = "grafana"
# token_sha256 = "<64 lowercase hex>"   # sha256 of the token; plaintext `token` is also accepted
# actions = ["read"]
# datasets = ["api-*"]
#
# [auth.oidc]
# issuer = "https://idp.example.com"
# client_id = "parqtel"
# client_secret = "<secret>"   # literal; or set PARQTEL__AUTH__OIDC__CLIENT_SECRET
# redirect_url = "https://parqtel.example.com/auth/callback"
# scopes = ["openid", "profile", "email"]
# roles_claim = "roles"
# admin_role = "parqtel-admin"
# write_role = "parqtel-write"

# Optional forwarding of flushed metric blocks to Parqtel Enterprise. Parsed and
# validated, but the server refuses to start with it enabled.
# [forward]
# enabled = false
# endpoint = "https://parqtel.example.com"
# api_key = "pqt_ing_..."             # or set PARQTEL__FORWARD__API_KEY
# source_id = "node-a"
# max_held_bytes = 10737418240
# max_held_age_secs = 86400
# ledger_dir = "/var/lib/parqtel/data/forward"

[audit]
enabled = true
path = "audit.jsonl"                # relative to storage.data_dir, or absolute

[alerts]
rules_dir = "rules"
noise_window_firings = 30           # recent firing cycles used by noise_score
refinement_enabled = true           # parsed; not read by this build
noise_suppression_threshold = 0.7   # default for rules without an override
allow_runtime_updates = false       # gate routes, recording rules, pipelines
recording_rules_enabled = true

[alerts.presets]
mode = "auto"                       # auto | all | off
include = []
exclude = []

# Not implemented in this build; parsed for forward compatibility.
# [alerts.postmortem]
# enabled = false
# auto_draft = false
# postmortem_delay_minutes = 5
# auto_publish_slack = false

[alerts.notifications]
send_timeout_secs = 30              # only this key is read by this build
# dedup_flush_interval_secs = 300
# max_concurrent_sends = 10
# self_monitoring_failure_threshold = 0.5

[alerts.notifications.egress]
allow_private = false
allow_hosts = []

# Alertmanager-compatible routing. When present, it replaces the legacy
# [alerts.notifications.routes] table. Secrets may be ${ENV_VAR} or {env:ENV_VAR}.
# [alerting.routing.global]
# resolve_timeout = "5m"
# http_timeout = "10s"
# retry_initial_backoff = "1s"
# retry_max_backoff = "30s"
# retry_max_attempts = 3
#
# [alerting.routing]
# max_active_groups = 10000
#
# [alerting.routing.egress]
# allow_private = false
# allow_hosts = ["*.internal.example"]
#
# [alerting.routing.route]
# receiver = "slack-default"
# group_by = ["service.name"]
# group_wait = "30s"
# group_interval = "5m"
# repeat_interval = "4h"
#
# [[alerting.routing.route.routes]]
# matchers = ["severity = critical"]
# receiver = "pagerduty-oncall"
# continue = true
#
# [[alerting.routing.inhibit_rules]]
# source_matchers = ["severity = critical"]
# target_matchers = ["severity = warning"]
# equal = ["service.name"]
#
# [[alerting.routing.receivers]]
# name = "slack-default"
# [[alerting.routing.receivers.slack_configs]]
# webhook_url = "${SLACK_WEBHOOK_URL}"
# send_resolved = true
#
# [[alerting.routing.receivers]]
# name = "pagerduty-oncall"
# [[alerting.routing.receivers.pagerduty_configs]]
# routing_key = "${PAGERDUTY_ROUTING_KEY}"
# send_resolved = true

# Not implemented in this build; parsed but inert.
[k8s_provider]
enabled = false
bind_address = "0.0.0.0:6443"
cache_expiry_secs = 30
query_timeout_secs = 10
max_concurrent = 10
tls_secret_name = "parqtel-provider-tls"
```

## `[server]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `dataset` | String | `"default"` | Logical dataset served by this process. Non-default values prefix the metrics and logs data directories. Allowed characters: letters, digits, `-`, `_`, `.`. |
| `role` | String | `"all"` | Subsystems this process runs: `all`, `writer`, `reader` or `compactor`. See [Node roles](#node-roles). Invalid values stop startup. |
| `node_id` | String | unset | Identity written as this node's block-catalog writer lease. Falls back to `HOSTNAME`, then a process-local id. |
| `replica_id` | String | `$HOSTNAME`, else empty | Operator-visible replica identity. Reported by `/api/v1/stats` and as a label on self-metrics. |
| `bind_address` | String | `"0.0.0.0:8080"` | HTTP listen address. Must not be empty. |
| `grpc_bind_address` | String | `"0.0.0.0:4317"` | OTLP gRPC listen address; empty disables it. |
| `max_connections` | Integer | `1024` | Parsed but not enforced in this build: the server sets no TCP connection cap. Use `ingest.max_concurrent_requests` to shed ingest load, or a proxy to cap connections. |
| `shutdown_timeout_secs` | Integer | `30` | Grace period for in-flight requests. |
| `flush_interval_secs` | Integer | `5` | How often the flush tick asks each rotator whether its block duration elapsed. It bounds flush lateness, not write frequency. |
| `alert_interval_secs` | Integer | `15` | Alert evaluation interval. |
| `retention_interval_secs` | Integer | `3600` | Retention sweep interval. |
| `grpc_concurrency_limit` | Integer | `64` | Concurrent OTLP exports per gRPC connection. |
| `index_persist_interval_secs` | Integer | `2` | Debounce for block-index sidecar writes. A durable flush forces an immediate write. |
| `alert_evaluator` | Boolean | `false` | Run alert evaluation on a `reader`. Always on for `all`, and never on for `writer` or `compactor`: alerts follow the query tier, so a sharded install keeps alerting off the ingest pods and turns it on in one reader-shaped pod (the chart's `sharding.alertEvaluator`). |
| `tls` | Table | unset | Optional [`server.tls`](#servertls). |

### Node roles

`server.role` decides which subsystems start. `all` is the previous single-node
behaviour and is the default; the other roles split a deployment without
changing stored data.

| Role | Ingest (HTTP, gRPC, Kafka, remote write) | Query API and console | Compaction | Retention | Alerts | Catalog publish |
|------|:---:|:---:|:---:|:---:|:---:|:---:|
| `all` | yes | yes | yes | yes | yes | yes |
| `writer` | yes | no | no | no | no | yes |
| `reader` | no | yes | no | no | no | no |
| `compactor` | no | no | yes | yes | no | yes |

Every role still serves `/health`, `/ready` and `/metrics`. Routes a role does
not run are not mounted, so they answer `404`; there are no stub handlers.

A `reader` has no ingest path, so the newest seconds of each signal live in the
writers' memory until the next flush. Point `query.writer_endpoints` at the
writers' per-pod DNS names and set `query.internal_auth_token` on every pod;
the reader then merges each writer's buffered rows into
the query result. Without endpoints the reader sees only catalogued blocks.
If a configured writer does not answer, the reader uses the catalog and
the replies it did receive. See [partial-result warnings](troubleshooting.md#queries-are-queued-behind-each-other) and
[Sharded writers and stateless readers](deployment.md#sharded-writers-and-stateless-readers).

Retention and compaction only act on blocks a node owns: with
`object_store.enabled`, a `reader` or `compactor` never retires a block another
node wrote, and the writer that produced a block keeps externality tags off it.
A standalone (`mode: standalone`, no bucket) install keeps the previous
behaviour — every local block is fair game.

`--role` (`PARQTEL_ROLE`) and `--node-id` (`PARQTEL_NODE_ID`) override the file
for any invocation, including bare `parqtel` (which serves by default).

```bash
parqtel --role reader --node-id reader-2
PARQTEL_ROLE=writer parqtel serve
```

### `[server.tls]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `cert_path` | String | required | PEM certificate chain. |
| `key_path` | String | required | PEM private key (PKCS#8, PKCS#1 or SEC1). |

When set, HTTP serves TLS only — there is no plaintext listener — and the OTLP
gRPC listener uses the same identity. There is no hot reload.

```toml
[server.tls]
cert_path = "/etc/parqtel/tls.crt"
key_path = "/etc/parqtel/tls.key"
```

## `[storage]` and `[logs]`

Most keys are shared. `backend` and `[storage.traces]` are storage-only;
`term_index` is logs-only. Validation is shared between metrics and logs.

| Key | Metrics default | Logs default | Description |
|-----|-----------------|--------------|-------------|
| `backend` | `"parquet"` | — | Storage backend. Only `parquet` is implemented. |
| `data_dir` | `"data"` | `"data/logs"` | Block directory. Must not be empty. |
| `block_duration_secs` | `7200` | `1800` | Nominal block span. The flush tick checks this every 5 s. |
| `max_rows_per_block` | `1000000` | `200000` | Row cap that forces rotation. |
| `compression` | `"zstd"` | `"zstd"` | `zstd`, `snappy`, `lz4` or `none`. |
| `compression_level` | unset | unset | Zstd level `1`–`22`; unset uses the codec default. Out-of-range values are rejected; snappy/lz4/none ignore the level. |
| `retention_days` | `7` | `3` | Time-based retention. |
| `compaction_interval_secs` | `300` | `3600` | Compaction pass interval. Metric passes are floored at 60 s. |
| `row_group_size` | `100000` | `20000` | Rows per Parquet row group. Must be `> 0` and `<= max_rows_per_block`. |
| `compaction_max_merge_blocks` | `12` | `12` | Maximum source blocks merged into one output. |
| `compaction_max_merges_per_pass` | `8` | `8` | Maximum merges one cycle performs. Also caps consecutive immediate reruns while a pass leaves work behind. |
| `compaction_max_level_one_merges_per_pass` | `2` | `2` | Maximum L0 to L1 metric merges one pass performs. |
| `compaction_max_tier_two_merges_per_pass` | `2` | `2` | Maximum L1 to L2 metric merges one pass performs. |
| `compaction_max_rows_per_pass` | `16000000` | `16000000` | Maximum rows one pass rewrites across its merges. A group that would exceed the remaining budget waits for a later pass. |
| `term_index` | n/a | `false` | `[logs]` only. Write a word index beside each log block, which makes ranked, phrase and proximity search faster and costs disk. A compacting node also indexes older blocks. |

**Trace blocks** use the metrics `BlockConfig` and live under
`<storage.data_dir>/traces`, with their own `index.json`. Do not set
`logs.data_dir` equal to `storage.data_dir`; that would mix signal directories.

**Compaction pass.** Every `compaction_interval_secs` the loop merges small log
blocks, runs the tiered log merge, rolls metric L0 blocks into five-minute L1
windows, and merges completed L1 windows into two-hour L2 windows. Metric files
are readable by level:

| Prefix | Meaning |
|---|---|
| `m_l0_` | One ingest flush, series-sorted by query-visible labels |
| `m_n_` | A legacy block normalised into the same order |
| `m_l1_` | A coalesced five-minute window |
| `m_l2_` | A coalesced two-hour window, built from L1 sources |

Both metric passes are bounded (8 sources, 2 groups, 16M rows, at most two L2
merges per pass) and reserve their own scan slots (`query.compaction_scan_slots`,
default 2). `parqtel compact` runs the same passes offline.

**Trace blocks.** Trace blocks are written under `<data_dir>/traces` with the
`[storage]` settings. `[storage.traces]` overrides four of them for traces only,
because spans are wider than metric points and are looked up by trace id. A key
you leave out inherits the `[storage]` value.

```toml
[storage.traces]
block_duration_secs = 3600
max_rows_per_block = 200000
row_group_size = 10000
retention_days = 3
```

The resolved trace row group size must be greater than 0 and no larger than the
resolved trace block size; startup rejects a config where it is not. The
`compression`, compaction and `data_dir` keys are not overridable here. Trace
compaction uses the `[storage]` compaction budgets, and the trace WAL stays under
the `[storage]` `data_dir`.

**Compactor role.** `server.role = "compactor"` serves no ingest or queries, so
it starts from larger budgets in both `[storage]` and `[logs]`:
`compaction_max_rows_per_pass = 64000000`,
`compaction_max_level_one_merges_per_pass = 8`,
`compaction_max_tier_two_merges_per_pass = 8` and
`compaction_max_merges_per_pass = 32`. A value you set in the config file, the
environment or on the command line replaces the role's value. Other roles keep
the defaults in the table above. Scan slots (`query.compaction_scan_slots`) are
unchanged, so raise them too when a compactor has spare cores.

## `[ingest]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `max_body_size` | Integer | `10485760` | Maximum **decompressed** body size. gzip is expanded before this check. |
| `wal_enabled` | Boolean | `true` | Metrics **and trace** WAL. Also gates the background flush worker; without it flushing falls back to synchronous. A WAL that cannot open fails startup. |
| `log_wal_enabled` | Boolean | `true` | Log WAL. |
| `wal_sync_mode` | String | `"interval"` | `none` (process-crash safe only), `interval`, or `always`. |
| `wal_sync_interval_ms` | Integer | `1000` | fsync period in `interval` mode. |
| `wal_max_segment_bytes` | Integer | `67108864` | WAL segment roll size. |
| `max_inflight_flushes` | Integer | `4` | Blocks sealed, encoding or awaiting their index receipt. Reached capacity delays the request before it is acknowledged. |
| `rotator_shards` | Integer | `4` | Metrics writer shards. Clamped to 1–256; shards are merged into one block. |
| `label_interner_capacity` | Integer | `1048576` | Distinct label sets interned. Set to at least twice the active series count. |
| `buffer_max_points` | Integer | `5000000` | Maximum buffered rows across signals; `0` disables. |
| `buffer_max_bytes` | Integer | `2147483648` | Approximate buffered bytes; `0` disables. |
| `buffer_overflow_policy` | String | `"drop_oldest"` | `drop_oldest` or `reject_new`. Both count drops. |
| `max_concurrent_requests` | Integer | `64` | Concurrent HTTP ingest requests. Saturation returns `429` + `Retry-After`. |
| (fixed) span-metrics queue | 64 batches | A trace request needs a free slot in the RED queue and room in a 262,144-span budget (held until the metrics path has ingested the batch) before it is accepted. When the metrics path falls behind, HTTP returns `429` + `Retry-After: 1` and gRPC returns `UNAVAILABLE`. Nothing was written, so retry the whole request. |
| `load_shed_retry_after_secs` | Integer | `1` | `Retry-After` value; clamped to at least 1 s. |
| `json_timestamp_field` | String | `"timestamp"` | Generic JSON timestamp field. RFC3339 or integer s/ms/µs/ns. |
| `json_body_field` | String | `"message"` | Generic JSON body field; absent uses the whole object. |
| `json_severity_field` | String | `"level"` | Generic JSON severity field. |
| `series_limit_per_metric` | Integer | `1000000` | New-series cap per metric; existing series continue. `0` disables. |
| `classic_histogram_series` | Boolean | `true` | Also store each OTLP explicit-bucket histogram as `<name>_bucket{le}` (cumulative), `<name>_sum` and `<name>_count`, as Prometheus's OTLP receiver exposes them. Costs about one extra series per bucket. Applies to data ingested after the change. |
| `max_exemplars` | Integer | `100000` | Newest metric exemplars each ingest node keeps under `<data_dir>/exemplars` for `/api/v1/query_exemplars`. Written before the request is acknowledged, without fsync. `0` disables. |

Buffer and rejection counters:

- `parqtel_buffer_points{signal}`
- `parqtel_buffer_bytes`
- `parqtel_buffer_limit_points`
- `parqtel_buffer_limit_bytes`
- `parqtel_buffer_dropped_total{signal,reason}`
- `parqtel_ingest_rejected_total`
- `parqtel_series_rejected_total{metric}`

### `[ingest.tail_sampling]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `keep_errors` | Boolean | `true` | Keep traces containing ERROR-status spans. |
| `slow_trace_ms` | Integer | unset | Keep traces whose server spans exceed this duration. |
| `sampling_ratio` | Float | `1.0` | Fraction of remaining traces kept; deterministic trace-id hash. |
| `per_service` | Table | `{}` | Per-service policy that replaces the global policy entirely. |

### `[ingest.kafka]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | Boolean | `false` | Start the consumers. |
| `brokers` | String | `""` | Comma-separated broker list; required when enabled. |
| `topic` | String | `""` | Log topic, kept for backwards compatibility. Required when enabled unless `logs_topic` is set. |
| `logs_topic` | String | unset | Overrides `topic` for the log consumer. |
| `metrics_topic` | String | unset | Starts the metrics consumer; messages are OTLP protobuf. |
| `traces_topic` | String | unset | Starts the traces consumer; messages are OTLP protobuf. |
| `group_id` | String | `"parqtel"` | Consumer group. Each signal uses a separate consumer. |
| `service` | String | `"kafka"` | Service name attached to logs decoded from generic JSON. |
| `format` | String | `"json"` | Log encoding: `json` (generic JSON) or `otlp_proto` (OTLP protobuf). Metrics and traces always use OTLP protobuf. |

The log consumer always runs. The metrics and traces consumers start only when
their topic is set. All configured topics must be distinct, because consumers
in the same group would otherwise split one topic's partitions between signals.

Offsets commit only after the batch is written through the normal durable
ingest path. A decode or ingest failure leaves the offset uncommitted, so a
restart redelivers rather than loses the batch; this applies to metrics, logs,
and traces.

## `[query]` and `[ui]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `query.max_series` | Integer | `1000` | Maximum series returned; a cut result carries a warning. Aggregations and joins still read every series, within `query.max_raw_samples`. |
| `query.max_samples_per_series` | Integer | `10000` | Maximum points per series in a range response. A finer `step` is widened to `ceil((end - start) / max_samples_per_series)` and the response carries a `step widened` warning. Input samples are never dropped. |
| `query.max_raw_samples` | Integer | `5000000` | Maximum raw samples one query may read from storage, summed over every metric it names (buffered points count). A query over the budget fails with HTTP 400 instead of returning a partial result; narrow the range or the selector. Must be greater than 0. |
| `query.max_pipeline_rows` | Integer | `250000` | Maximum rows one ParqtelQL pipeline may materialize, and spans a `correlate traces` stage may load. A pipeline over the budget fails with HTTP 400 instead of aggregating a partial set; filter right after `fetch` or narrow the range. A log pipeline whose first stage after the leading filters is a `stats` of only `count()` is counted while scanning, so it fails only when both the matching records and the result cells (groups times time buckets) exceed the limit. Independently of this setting, a `stats` table may hold at most 4,000,000 values (groups times time buckets times aggregations). Must be greater than 0. |
| `query.timeout_secs` | Integer | `30` | Scan-endpoint timeout. Ingest is excluded. A query that times out stops its block reads at the next batch and its evaluation at the next step. |
| `query.lookback_delta_ns` | Integer | `300000000000` | Instant-query lookback (5 minutes). |
| `query.language` | String | `parql` | Default language for metrics instant/range queries: `parql` or `promql`. Set via `PARQTEL__QUERY__LANGUAGE` or `--query-language` (CLI wins over environment and TOML). |
| `query.allow_language_override` | Boolean | `true` | Allow request param/header and route-prefix language selection. When false, all metrics queries use `query.language` regardless of selectors. |
| `query.experimental_functions` | Boolean | `false` | Enable Prometheus experimental functions and range modifiers (`anchored`, `smoothed`, `limitk`, `limit_ratio`, and similar). Off matches Prometheus; when off these are rejected at parse time. |
| `query.footer_cache_bytes` | Integer | `201326592` | Process-wide LRU budget for cached block footers; must be greater than 0. |
| `query.index_cache_bytes` | Integer | `201326592` | Process-wide LRU budget for parsed series tables and log skip indexes, kept apart from footers so a few large indexes do not evict hot footers; must be greater than 0. Before this key existed, footers and indexes shared the 192 MiB of `footer_cache_bytes`; the two budgets now add up, so a node that fills both holds up to 192 MiB more than before. Lower either to keep the old total. |
| `query.max_scan_blocks` | Integer | `1024` | Maximum blocks scanned per query metric. A scan that hits the cap returns `"warnings": ["scan truncated to N of M blocks"]` and the response header `X-Parqtel-Truncated: true`; must be greater than 0. |
| `query.max_concurrent_scans` | Integer | CPU count, capped at 8 | Query scan admission limit, shared by all query paths. Must be greater than 0. Fixed at startup; a second install is ignored. Streamed exports (`/api/v1/logs/stream`) together hold at most half of these, and at least one. |
| `query.max_scans_per_principal` | Integer | `0` | Scan slots one authenticated principal (token `name` or OIDC subject) may hold at once, so one client cannot take all of `query.max_concurrent_scans`. `0` sets no limit, and without `[auth]` there is nothing to limit. A query over its share waits. The wait counts toward `query.timeout_secs` on query routes (dashboard rendering has no deadline) and is included in the scan slot wait that `explain` and `parqtel_scan_admission_wait_seconds_total` report. A token `name` equal to an OIDC subject shares one limit with it. The limit is per process. |
| `query.max_queries_per_principal` | Integer | `0` | Queries one authenticated principal may run at once; more wait, and the wait counts toward `query.timeout_secs`. A query's own memory is bounded by limits such as `query.max_raw_samples` and `query.max_pipeline_rows`, so this bounds what one client can hold to roughly that many times as much. It does not measure bytes. It covers the query API routes, a response counts until it is sent, and `/api/v1/logs/stream` per slice until the client has read it; rule evaluation and dashboard rendering are not counted. `0` sets no limit, and without `[auth]` there is nothing to limit. The limit is per process. |
| `query.max_bytes_per_principal` | Integer | `0` | Bytes of records one principal's running queries may have decoded from blocks between them; a query that would pass it fails with HTTP 400. `0` sets no limit; needs authentication. It is an estimate, not a memory ceiling: columns read only to filter or rank, cached steps, unflushed and remote rows, aggregation state and the encoded response are not counted, and a record decoded and then discarded stays charged until the response is sent. |
| `query.compaction_scan_slots` | Integer | `2` | Scan slots reserved for background compaction, so maintenance never starves queries. Must be greater than 0. |
| `query.writer_endpoints` | Array of strings | `[]` | Writer base URLs a `reader` asks for its unflushed buffer, e.g. `["http://parqtel-writer-0.parqtel-writer:8080"]`. Empty on a reader means it answers from the bucket alone; ignored by every other role. |
| `query.internal_auth_token` | String | unset | Bearer token for `/internal/v1/buffer`. The writers reject the endpoint with `404` while it is unset, so an unauthenticated buffer is impossible. Set it on every sharded pod. |
| `query.writer_fanout_timeout_ms` | Integer | `2000` | Per-writer timeout for one buffer query. A writer that misses it is skipped with a warning; the query still answers from the bucket. |
| `ui.enabled` | Boolean | `true` | Parsed but not read in this build. The console is always served at `/ui`. |

`GET /api/v1/query` accepts `lookback_delta` as a duration or float seconds
(positive, maximum 30 days), overriding the configured default for that request.

## `[forward]` — not implemented in the server

These settings are parsed and validated, but this build has no forwarder. The
server refuses to start with `forward.enabled = true`.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | Boolean | `false` | When set, validation requires `server.role = "all"` and `ingest.wal_enabled = true`. |
| `endpoint` | String | `""` | Enterprise base URL; required when enabled. |
| `api_key` | String | unset | Enterprise ingest key; required when enabled. |
| `source_id` | String | unset | Stable source identity for a forwarding ledger. |
| `max_held_bytes` | Integer | `10737418240` | Intended byte bound for unacknowledged blocks; must be greater than 0 when enabled. |
| `max_held_age_secs` | Integer | `86400` | Intended age bound for unacknowledged blocks; must be greater than 0 when enabled. |
| `ledger_dir` | Path | unset | Override for the forwarding ledger directory. |

## `[rollup]`

Numeric metrics are also summarised into two durable tiers under
`<storage.data_dir>/rollups/`: 5-minute buckets (`5m/`) and 1-hour buckets
(`1h/`). Each has its own block index and sidecar, so raw reconcile never
adopts them. A block covers one whole UTC window (an hour for `5m`, a day for
`1h`) and is built once, after the window has settled.

Rollups run only with `server.role = "all"` and local storage. With any other
role, or with `object_store.enabled`, `rollup.enabled` is ignored and a startup
warning says so. Supported historical range queries can read the tiers after
raw retention expires; see [Querying past raw retention](../guides/query-functions.md#querying-past-raw-retention).

```toml
[rollup]
enabled = true
retention_5m_days = 14
retention_1h_days = 90
interval_secs = 600
settle_secs = 900
max_points_per_build = 20000000
```

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `rollup.enabled` | Boolean | `true` | Build and keep the tiers. |
| `rollup.retention_5m_days` | Integer | `14` | Days the 5-minute tier is kept; must be greater than 0. |
| `rollup.retention_1h_days` | Integer | `90` | Days the 1-hour tier is kept; at least `retention_5m_days`. |
| `rollup.interval_secs` | Integer | `600` | Seconds between build passes; at least 10. Each pass builds at most 24 hour windows and 2 day windows. |
| `rollup.settle_secs` | Integer | `900` | Minimum age of a window before it is built. The effective value is never below `storage.block_duration_secs` + 300 so buffered samples are in blocks first. |
| `rollup.max_points_per_build` | Integer | `20000000` | Raw samples one metric may hold in memory while an hour is built. A larger metric-hour is not summarised: it is listed as `skipped` in the block footer and stays served from raw data. |

Each row holds `count`, `sum`, `min`, `max`, the first and last sample with
their timestamps, and the reset-corrected counter `increase` inside the bucket.
These merge exactly, so an hourly bucket equals the bucket computed from the
raw samples. Histogram and summary values are never summarised.

A window is built once. A sample that reaches storage after its window was
built stays in the raw blocks but is not added to the rollup.

Raw retention (`storage.retention_days`, default 7) is held back while a window
is not yet rolled up, so raw data is never deleted before a rollup covers it.
The same applies from the 5-minute tier to the 1-hour tier. If builds stall,
disk use grows instead of data being lost; watch `parqtel_rollup_backlog_age_seconds`.
Raw and 5-minute data older than the first day `rollup.retention_1h_days` keeps is never
built into a higher tier. Raw retention removes that raw data at `storage.retention_days`
without waiting for a rollup, so the 1-hour tier starts at the first kept day.

Metrics: `parqtel_rollup_windows_built_total`, `parqtel_rollup_deferred_total`,
`parqtel_rollup_backlog_age_seconds` and `parqtel_rollup_bytes`, each labelled
by `tier`.

## `[object_store]`

Object storage is optional. When enabled, blocks are uploaded to the configured
bucket (S3 or S3-compatible, Azure Blob or GCS, selected by `provider`) after
the local file is durable and renamed to its final Parquet name. Local disk
remains the WAL staging area and read cache.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | Boolean | `false` | Upload blocks and use the shared catalog. |
| `provider` | String | `"s3"` | `s3` (AWS and S3-compatible), `azure` (Blob container in `bucket`) or `gcs`. See [object-storage.md](object-storage.md#azure-blob-storage-and-google-cloud-storage). |
| `bucket` | String | `""` | Bucket or container name; required when enabled. |
| `region` | String | `"us-east-1"` | AWS region; required when enabled for `s3`. |
| `endpoint` | String | unset | Custom service URL, e.g. MinIO, Ceph RGW, Azure private endpoint or GCS emulator. `http://` permits plaintext. |
| `access_key` | String | unset | S3 access key ID (set together with `secret_key`), or Azure storage account name. GCS rejects this key. |
| `secret_key` | String | unset | S3 secret access key or Azure storage account key. GCS rejects this key. |
| `prefix` | String | `"parqtel"` | Key prefix; must not be empty. |
| `cache_dir` | Path | unset | Read-cache directory; defaults to `<storage.data_dir>/cache`. |
| `cache_bytes` | Integer | `1073741824` | LRU cache quota; must be greater than 0. A quarter of it, at most 256 MiB, is also held in memory as chunks of blocks read by byte range (4 MiB and larger), on top of the footer and index cache budgets. In memory, chunks a second query reused are kept, up to half that budget, ahead of chunks read by one query only, so one wide scan does not empty it. Each block being scanned also keeps the last 8 chunks it used (up to 8 MiB a scan), so a cache too small for the scan does not make it fetch them again. |
| `catalog_interval_secs` | Integer | `5` | Catalog publish/poll interval; must be greater than 0. |
| `request_timeout_secs` | Integer | `30` | Longest one request to the store may take, its response body included. Raise it on a slow link: a block upload or download must fit. Raise `retry_timeout_secs` with it. |
| `retry_timeout_secs` | Integer | `180` | Longest a request and its retries may take together. At least `request_timeout_secs`. |
| `max_retries` | Integer | `10` | Retries of a failed request (server errors, throttling, timeouts of safe requests). `0` for none. |

Validation: enabled requires non-empty bucket and prefix, a region for S3,
and positive cache, catalog interval and timeout values. The retry timeout
must be at least the request timeout. See the
[object-storage guide](object-storage.md) for bucket policy, multi-node
topology and failure behaviour.

```toml
[object_store]
enabled = true
bucket = "parqtel-blocks"
region = "eu-north-1"
prefix = "prod"
cache_dir = "/var/lib/parqtel/cache"
cache_bytes = 4294967296
catalog_interval_secs = 5
```

## `[auth]`

Authentication is optional and off by default. When enabled, every data route
needs a token or OIDC identity. Public routes: `/health`, `/ready`, `/ui`,
`/oas`, `/`, `/auth/login`, `/auth/callback`, and CORS preflight.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | Boolean | `false` | Require authentication on non-public routes. |
| `header` | String | `"authorization"` | Header carrying the token. `Bearer <token>` and a raw value are accepted. |
| `tokens` | Array | `[]` | Static token entries. |
| `oidc` | Table | unset | Optional OpenID Connect login and bearer validation. |

### `[[auth.tokens]]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `name` | String | required | Actor name used in logs and audit records. Must be unique. |
| `token` | String | unset | Plaintext token, hashed at startup. Used literally: `${ENV_VAR}` is not expanded for auth tokens. Prefer `token_sha256` so the secret stays out of the file. |
| `token_sha256` | String | unset | Lowercase hex SHA-256 instead of `token`. |
| `actions` | Array | `[]` | `read`, `write`, `admin`. Empty grants read. |
| `datasets` | Array | `[]` | Allowed dataset names or `*` globs. Empty means all. |

At least one of `token` or `token_sha256` is required for each token.
`auth.enabled = true` requires at least one token or an OIDC block.

### `[auth.oidc]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `issuer` | String | required | Issuer URL; discovery from `/.well-known/openid-configuration`. |
| `client_id` | String | required | OIDC client id and expected token audience. |
| `client_secret` | String | unset | Required for the authorization-code flow. Used literally; set `PARQTEL__AUTH__OIDC__CLIENT_SECRET` to keep it out of the file. |
| `redirect_url` | String | required | Registered callback URL. |
| `scopes` | Array | `["openid","profile","email"]` | Requested scopes. |
| `roles_claim` | String | `"roles"` | Claim carrying role names. |
| `admin_role` | String | `"parqtel-admin"` | Role mapped to `admin`. |
| `write_role` | String | unset | Optional role mapped to `write`. |

Every authenticated user gets `read`; the configured roles add `write` or
`admin`. JWKS is cached and refreshed once when a new key id appears. Tokens
must carry `exp`, `iss` and `aud`.

Generate a hash with:

```bash
printf %s "$TOKEN" | sha256sum
```

Auth does not add TLS. Pair it with in-process TLS or a TLS terminator.

## `[audit]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `enabled` | Boolean | `true` | Append one JSON line per configuration mutation. |
| `path` | String | `"audit.jsonl"` | Relative to `storage.data_dir`, or absolute. |

Recorded mutations: alert rules, routes, silences, recording rules and
pipelines. Each record carries timestamp, actor, action, target and
before/after values. Webhook URLs and secrets are redacted.

## `[alerts]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `rules_dir` | String | `"rules"` | Alert rule YAML directory. |
| `noise_window_firings` | Integer | `30` | Recent firing cycles used by `noise_score`. |
| `refinement_enabled` | Boolean | `true` | Parsed; not read by this build. |
| `noise_suppression_threshold` | Float | `0.7` | Default suppression threshold for rules that do not override it. |
| `allow_runtime_updates` | Boolean | `false` | Permit REST mutations of notification routes, recording rules and pipelines. Alert-rule and silence endpoints are not gated by this key. |
| `recording_rules_enabled` | Boolean | `true` | Evaluate `<rules_dir>/recording/` groups and write results through ingest. Only roles that run ingest (`all`, `writer`) evaluate them. |

`noise_score` is **implemented**: it is derived from the recent window of an alert instance's
transition history (unacknowledged firing→resolved events raise it). The global
threshold and window above apply when a rule does not override them.

### `[alerts.presets]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `mode` | String | `"auto"` | `auto` (activate on canary metric), `all`, or `off`. |
| `include` | Array or comma string | `[]` | Include-only pack keys; wins over `exclude`. |
| `exclude` | Array or comma string | `[]` | Pack keys to skip when `include` is empty. |

Built-in pack keys: `kubernetes`, `coredns`, `external-secrets`,
`service-red`, `parqtel`. Packs are embedded in the binary; a rule with the
same id in `rules_dir` or via the API always wins.

### `[alerts.notifications]` — legacy routes

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `send_timeout_secs` | Integer | `0` without an `[alerts.notifications]` table; `30` when the table is present and the key is omitted | Effective webhook timeout, clamped to at least 1 s. Set it explicitly. |
| `dedup_flush_interval_secs` | Integer | `0` without the table; `300` when present | Parsed; not read by this build. |
| `max_concurrent_sends` | Integer | `0` without the table; `10` when present | Parsed; not read by this build. |
| `self_monitoring_failure_threshold` | Float | `0.0` without the table; `0.5` when present | Parsed; not read by this build. |
| `routes` | Array | `[]` | Legacy severity/label webhook table. |
| `egress` | Table | fail-closed | Outbound destination policy. |

`[[alerts.notifications.routes]]` requires `name` and `webhook_url`.
`match_severity` defaults to `info`, `match_labels` to `{}`, and
`repeat_minutes` to `240` (`0` disables repeats). The first matching route wins.
This table is used only when `[alerting.routing]` is absent. Its `webhook_url` is
used as written. `${VAR}` placeholders are expanded only in `[alerting.routing]`
receivers.

```toml
[[alerts.notifications.routes]]
name = "slack-critical"
match_severity = "critical"
match_labels = { team = "platform" }
webhook_url = "https://hooks.slack.com/services/T000/B000/XXXX"
repeat_minutes = 240
```

### Egress policy

Both the legacy router and the Alertmanager dispatcher check every outbound
destination immediately before the POST.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `allow_private` | Boolean | `false` | Permit loopback, private, link-local, CGNAT and ULA destinations. |
| `allow_hosts` | Array | `[]` | Exact hosts or `*.suffix` patterns that bypass the address check. |

Redirects are disabled. A receiver on an internal network must opt in
explicitly:

```toml
[alerts.notifications.egress]
allow_private = false
allow_hosts = ["*.internal.example"]
```

`[alerting.routing.egress]` is a separate policy for the dispatcher; set both
when both paths are configured.

### `[alerts.postmortem]` — not implemented

The section is parsed but no postmortem engine is wired up, so these keys are
inert.

| Key | Built-in default |
|-----|------------------|
| `enabled` | `true` |
| `auto_draft` | `true` |
| `postmortem_delay_minutes` | `5` |
| `template_path` | unset |
| `auto_publish_notion` | `false` |
| `auto_publish_gdocs` | `false` |
| `auto_publish_slack` | `true` |
| `auto_create_jira_actions` | `false` |
| `min_duration_minutes` | `5` |
| `min_severity` | `"warning"` |
| `max_knowledge_entries` | `1000` |

When deserializing a postmortem table without the server's merged defaults,
the field defaults for `enabled` and `auto_draft` are `false`.

## `[alerting.routing]`

Alertmanager-compatible routing, grouping, inhibition, silences and native
receivers. When present, firing and resolved alerts flow through it; the legacy
`[alerts.notifications.routes]` table is disabled. Configuring both logs a
warning. Validation rejects `max_active_groups = 0`, bad matchers or durations, empty or
duplicate receiver names, a route naming an unknown receiver, a leaf route with
no receiver, and an Alertmanager receiver whose `resend_ttl` is not longer than
the route's `repeat_interval`.

Startup is fail-fast: a routing section that cannot be built — an unresolved
`${VAR}` secret, an invalid receiver URL — aborts the process instead of
running with no dispatcher. The server never evaluates alerts whose
notifications have nowhere to go.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `global` | Table | defaults below | Resolve timeout, HTTP timeout and retry policy. |
| `max_active_groups` | Integer | `10000` | Bound on in-memory alert groups. |
| `route` | Table | unset | Hierarchical route tree. |
| `inhibit_rules` | Array | `[]` | Source/target matcher rules. |
| `receivers` | Array | `[]` | Named Slack, PagerDuty, Teams, webhook and Alertmanager receivers. |
| `egress` | Table | fail-closed | Outbound policy for receivers. |

### `[alerting.routing.global]`

| Key | Default | Description |
|-----|---------|-------------|
| `resolve_timeout` | `"5m"` | Resolve timeout. |
| `http_timeout` | `"10s"` | Per-request HTTP timeout. |
| `retry_initial_backoff` | `"1s"` | First retry delay. |
| `retry_max_backoff` | `"30s"` | Maximum retry delay. |
| `retry_max_attempts` | `3` | Attempt count. |

Durations accept `ms`, `s`, `m`, `h`, `d`, `w` and compound forms (`1h30m`).

### Route fields

| Key | Default | Description |
|-----|---------|-------------|
| `matchers` | `[]` | `=` / `!=` / `=~` (anchored) / `!~`; empty matches everything. |
| `continue` | `false` | Continue evaluating sibling routes after a match. |
| `group_by` | inherits | Labels to group by; `["..."]` disables grouping. |
| `group_wait` | `"30s"` | First-notification buffer for a new group. |
| `group_interval` | `"5m"` | Minimum gap when new alerts join a group. |
| `repeat_interval` | `"4h"` | Re-notify an unchanged firing group. |
| `receiver` | inherits | Receiver for matched alerts. |
| `routes` | `[]` | Child routes, evaluated depth-first. |

### Inhibition

`source_matchers`, `target_matchers` and `equal` all default to `[]`. A target
is suppressed when a source alert matches and every `equal` label has the same
value.

### Receivers

`[[alerting.routing.receivers]]` requires a `name`. Each channel array
defaults to `[]`. `send_resolved` defaults to `false` where supported;
`headers` defaults to `{}`. URLs and routing keys below are required except for
the PagerDuty `url`, which defaults to `https://events.pagerduty.com/v2/enqueue`.
Other optional fields are unset unless specified.

- `slack_configs`: `webhook_url`, `channel`, `username`, `icon_emoji`,
  `send_resolved`.
- `pagerduty_configs`: `routing_key`, `url`, `severity`, `send_resolved`.
- `teams_configs`: `webhook_url`, `title`, `send_resolved`.
- `webhook_configs`: `url`, `headers`, `send_resolved`.
- `alertmanager_configs`: `url` (base URL, without `/api/v2/alerts`),
  `resend_ttl` (default `"1m"`). The route that targets it must set a
  `repeat_interval` shorter than `resend_ttl`.

Transient failures (`429` honoring `Retry-After`, `5xx`, timeouts) retry with
exponential backoff and jitter; `400`/`401`/`403`/`404` fail immediately.

`POST /api/v1/alerts/test_route` dry-runs a label set and reports matched
routes, receivers, grouping keys and silence/inhibition state.
`GET /api/v1/alerts/routes` returns the configured tree with secrets redacted.

## `[k8s_provider]` — not implemented

Parsed but no custom-metrics provider is started. Keys:
`enabled` (false), `bind_address` (`0.0.0.0:6443`), `cache_expiry_secs` (30),
`query_timeout_secs` (10), `max_concurrent` (10), `tls_secret_name`
(`parqtel-provider-tls`).

## `[telemetry]`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `log_level` | String | `"info"` | `trace`, `debug`, `info`, `warn`, `error`. |
| `log_format` | String | `"text"` | `text` or `json`. |
| `otlp_enabled` | Boolean | `false` | Export Parqtel's own traces and SLI metrics. |
| `otlp_endpoint` | String | `"http://127.0.0.1:4317"` | OTLP/gRPC endpoint; `https://` uses TLS. |
| `otlp_trace_level` | String | `"info"` | Span export level, independent of console log level. |
| `export_interval_secs` | Integer | `30` | SLI push interval; clamped 5–300. |
| `profiling_enabled` | Boolean | `false` | Enable `/debug/pprof/profile` and `/summary`; `/memory` is always available. |
| `profiling_frequency` | Integer | `99` | CPU sampling Hz; clamped 10–999. |

If OTLP self-telemetry fails to initialise, the reason is printed to stderr and
the server continues with console logging. Ingest is never blocked.

## Environment variables

Use `PARQTEL__` with `__` between sections and `_` inside a key. The single
underscore alias after `PARQTEL` is accepted.

```bash
# Server
export PARQTEL__SERVER__BIND_ADDRESS="0.0.0.0:9090"
export PARQTEL__SERVER__DATASET="api-prod"
export PARQTEL__SERVER__GRPC_BIND_ADDRESS="0.0.0.0:4317"
export PARQTEL__SERVER__GRPC_CONCURRENCY_LIMIT=64
export PARQTEL__SERVER__INDEX_PERSIST_INTERVAL_SECS=2

# Storage
export PARQTEL__STORAGE__DATA_DIR="/var/lib/parqtel/data"
export PARQTEL__STORAGE__COMPRESSION="zstd"
export PARQTEL__STORAGE__COMPRESSION_LEVEL=1
export PARQTEL__STORAGE__RETENTION_DAYS=14
export PARQTEL__STORAGE__ROW_GROUP_SIZE=50000
export PARQTEL__LOGS__DATA_DIR="/var/lib/parqtel/logs"
export PARQTEL__LOGS__RETENTION_DAYS=7

# Ingest
export PARQTEL__INGEST__MAX_BODY_SIZE=20971520
export PARQTEL__INGEST__ROTATOR_SHARDS=8
export PARQTEL__INGEST__WAL_ENABLED=true
export PARQTEL__INGEST__LABEL_INTERNER_CAPACITY=2097152
export PARQTEL__INGEST__BUFFER_MAX_POINTS=5000000
export PARQTEL__INGEST__BUFFER_MAX_BYTES=2147483648
export PARQTEL__INGEST__SERIES_LIMIT_PER_METRIC=1000000
export PARQTEL__INGEST__TAIL_SAMPLING__SAMPLING_RATIO=0.5

# Query
export PARQTEL__QUERY__TIMEOUT_SECS=60
export PARQTEL__QUERY__MAX_SERIES=5000
export PARQTEL__QUERY__LOOKBACK_DELTA_NS=300000000000
export PARQTEL__QUERY__FOOTER_CACHE_BYTES=536870912

# Object storage
export PARQTEL__OBJECT_STORE__ENABLED=true
export PARQTEL__OBJECT_STORE__BUCKET="parqtel-blocks"
export PARQTEL__OBJECT_STORE__REGION="eu-north-1"
export PARQTEL__OBJECT_STORE__PREFIX="prod"
export PARQTEL__OBJECT_STORE__CACHE_BYTES=4294967296

# Auth
export PARQTEL__AUTH__ENABLED=true
export PARQTEL__AUTH__OIDC__ISSUER="https://idp.example.com"
export PARQTEL__AUTH__OIDC__CLIENT_SECRET="..."

# Telemetry
export PARQTEL__TELEMETRY__LOG_LEVEL="debug"
export PARQTEL__TELEMETRY__LOG_FORMAT="json"

# Alerts
export PARQTEL__ALERTS__RULES_DIR="/etc/parqtel/rules"
export PARQTEL__ALERTS__ALLOW_RUNTIME_UPDATES=false
export PARQTEL__ALERTS__PRESETS__MODE=auto
export PARQTEL__ALERTS__PRESETS__INCLUDE=kubernetes,parqtel
```

Only `alerts.presets.include` and `alerts.presets.exclude` accept a bare
comma-separated string. Other array settings (`scopes`, `writer_endpoints`) need
Figment's bracket syntax, for example `PARQTEL__QUERY__WRITER_ENDPOINTS='[http://w-0:8080]'`.
Entries of `[[auth.tokens]]` cannot be set from the environment; use the TOML
file. Nested tables use the same `__` path.

## CLI

```text
parqtel [OPTIONS] [COMMAND]

Options:
  -c, --config <PATH>      TOML configuration file [env: PARQTEL_CONFIG]
  -b, --bind <ADDRESS>     TCP bind address [env: PARQTEL_BIND]
  -d, --data-dir <PATH>    Data directory [env: PARQTEL_DATA_DIR]
      --log-level <LEVEL>  Log level [env: RUST_LOG]
      --role <ROLE>        all | writer | reader | compactor [env: PARQTEL_ROLE]
      --node-id <ID>       Catalog identity [env: PARQTEL_NODE_ID]
      --query-language <LANG>  parql | promql
  -h, --help
  -V, --version

Commands:
  serve     Start the HTTP server (default)
  compact   Run bounded metrics compaction passes and exit; stop serving first
  inspect   Load the index and print a storage summary
  export    Export a metric range to CSV (--metric, --start, --end, -o/--output)
  lint      Check an expression for PromQL compatibility (--lang promql)
  translate Translate a ParQL expression where lossless (--from parql --to promql)
```

`--role`, `--node-id` and `--query-language` are global and also work after a subcommand.

`--data-dir` (and `PARQTEL_DATA_DIR`) overrides `storage.data_dir` and sets
`logs.data_dir` to `<data-dir>/logs`. A non-default `server.dataset` is then
appended to both directories.

## Alert rule YAML

Rules live in `alerts.rules_dir` (non-recursive, `.yaml` and `.yml`) and are
loaded once at startup; restart to pick up file edits. Use `---` between rules
in one file.

```yaml
id: http-error-rate-high
name: HTTP error rate high
signal: metrics                 # metrics | logs | traces
query: "rate(http_errors_total[5m])"
condition:
  type: threshold
  operator: ">"
  value: 0.5
  for_duration_secs: 300
severity: critical              # critical | warning | info
labels:
  team: platform
annotations:
  summary: "HTTP error rate above 0.5/sec"
  description: "Tune to your traffic profile."
  runbook: "https://wiki.example.com/runbooks/http-errors"
enabled: true
# Optional override; defaults to alerts.noise_suppression_threshold.
# noise_suppression_threshold: 0.7
```

A rule query is read as `/api/v1/query` reads it, so an aggregation such as
`avg(x)` or `max by (service) (x)` raises one alert per group. A threshold rule
checks the value of each result series at the evaluation time. Comparisons,
arithmetic and `absent()` are not supported; such a rule is logged and skipped.

One shape is wrong: a lone `rate`, `increase`, `delta` or `irate` over a
selector is not computed, and the rule compares the raw sample values. Inside an
aggregation or arithmetic the function is computed.

Learned anomaly rules use a `source` block with `type: learned_anomaly`,
`model`, `baseline_window_days`, `sensitivity` and `updated_at` (all required).
The rule still needs a `condition`, which is ignored. The loop queries the baseline, computes
median + MAD per series, and requires at least five samples. `noise_score` is
computed over the recent `alerts.noise_window_firings` window. After at least
three firing cycles, a score at or above the global or per-rule threshold
suppresses delivery and records the alert as `suppressed`; it remains queryable.

Presets ship under `rules/presets/` (embedded). See
[its README](../../rules/presets/README.md).

## Recording rule YAML

Files under `<alerts.rules_dir>/recording/` contain a `groups:` list. Each group runs on its
`interval`; each rule writes its expression result under `record` through the
normal metrics ingest path.

```yaml
groups:
  - name: http_service_aggregations
    interval: 1m
    rules:
      - record: service:http_requests:rate5m
        expr: sum by (service_name) (rate(http_requests_total[5m]))
        labels:
          aggregation: rate5m
        description: "Pre-aggregated request rate per service"
```

Invalid expressions are rejected at creation and logged/skipped on file load.
Optional rule fields are `labels`, `description`, `retention_override_days` and
`for`; a group's `interval` defaults to `1m`. Ruler state is persisted under
`<storage.data_dir>/ruler/state.json`.

## Pipeline YAML

Pipelines are a `pipelines:` list. Stage settings are flat fields — there is no
nested `config:` object. The first matching pipeline wins; unmatched logs pass
through unchanged.

```yaml
pipelines:
  - name: nginx-access-logs
    description: "Parse Nginx access logs and extract request counters"
    match:
      signal: logs
      conditions:
        - field: service_name
          op: "="
          value: "nginx"
    stages:
      - type: processor
        name: parse_nginx_log
        processor: regex_extract
        source_field: body
        pattern: '(?P<client_ip>\d+\.\d+\.\d+\.\d+) .* "(?P<method>[A-Z]+) (?P<path>[^ ]*)"'
        target_fields:
          http.client_ip: client_ip
          http.method: method
          http.target: path
        on_parse_failure: keep_original
      - type: metric_extract
        name: requests
        metric_name: nginx_requests_total
        metric_type: counter
        value_field: "constant:1"
        dimensions: [http.method, http.target, service_name]
      - type: masker
        name: mask_ips
        rules:
          - field: body
            pattern: '\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}'
            replacement: "[IP_MASKED]"
      - type: router
        name: drop_health
        conditions:
          - field: http.target
            op: "=~"
            value: '^/(health|ready|live)'
        action: drop
```

Stage types: `preprocessor`, `processor` (`regex_extract`, `add_fields`, `cast`),
`metric_extract` (`gauge`, `counter`, `histogram`), `masker`, and `router`
(`drop` only; a `route` action is rejected when the pipeline is loaded). Condition operators: `=`, `!=`, `>`, `>=`,
`<`, `<=`, `contains`, `=~`, `exists`, `in`, `between`.

The shipped example is
[`rules/pipelines/nginx-access-logs.yaml`](../../rules/pipelines/nginx-access-logs.yaml).
Pipelines created through the API require `alerts.allow_runtime_updates = true`;
they are validated and compiled before storage.

## Validation rules

| Section | Rule |
|---|---|
| `server` | `bind_address` non-empty; `dataset` non-empty and limited to letters, digits, `-`, `_`, `.` |
| `server.tls` | Both `cert_path` and `key_path` set |
| `storage` / `logs` | `data_dir` non-empty; codec in `zstd`, `snappy`, `lz4`, `none`; zstd level 1–22; `row_group_size` > 0 and ≤ `max_rows_per_block` |
| `object_store` | Enabled requires bucket, prefix, a region for S3, positive cache quota and catalog interval, and `retry_timeout_secs ≥ request_timeout_secs > 0`; GCS rejects static key fields |
| `forward` | Enabled requires an endpoint, API key, positive age and byte bounds, `server.role = "all"` and `ingest.wal_enabled = true` |
| `query` | Zero values for `footer_cache_bytes`, `index_cache_bytes`, `max_raw_samples`, `max_pipeline_rows`, `max_scan_blocks`, `max_concurrent_scans` and `compaction_scan_slots` are rejected while the file is parsed, before `validate()` runs |
| `rollup` | `retention_5m_days` > 0; `retention_1h_days` ≥ `retention_5m_days`; `interval_secs` ≥ 10; `max_points_per_build` > 0 |
| `ingest.kafka` | Enabled requires brokers, a log topic (`topic` or `logs_topic`), a non-empty group, format `json` or `otlp_proto`, and distinct signal topics |
| `ingest.tail_sampling` | Every ratio in `[0.0, 1.0]` |
| `telemetry` | `log_format` is `text` or `json` |
| `auth` | Enabled requires a token or OIDC; token names unique; each token has a secret; OIDC issuer/client/redirect set |
| `alerting.routing` | `max_active_groups > 0`; matchers, regexes and durations parse; receiver names non-empty and unique; route receivers exist and every leaf route has one; Alertmanager `resend_ttl` > route `repeat_interval` |

Errors are joined into one startup message, for example:

```text
Error: storage.compression must be one of: zstd, snappy, lz4, none; object_store.bucket is required when enabled
```

For the operational view, see [Deployment](deployment.md),
[Object storage](object-storage.md), [Security](security.md) and
[Known issues](known-issues.md).
