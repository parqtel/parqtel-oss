# Troubleshooting Guide

This guide helps you diagnose and resolve common issues encountered when running Parqtel.

## 1. Data Not Appearing

If you send data but queries return empty results, check the following:

### Check Ingestion Metrics
Visit `http://localhost:8080/metrics` and look for:
- `parqtel_batches_received_total`: Is the count increasing?
- `parqtel_ingested_points_total`: Are data points being counted?
- `parqtel_ingest_errors_total`: Are there any ingestion errors?

### Log Level
Set `RUST_LOG=debug` to see detailed ingestion logs.
```bash
PARQTEL__TELEMETRY__LOG_LEVEL=debug parqtel serve
```

### Time Range and Flush Behaviour
- **Instant queries** (`/api/v1/query`) look back **5 minutes** (the Prometheus default, via `query.lookback_delta_ns`). Older buffered data won't appear there — query it via `/api/v1/query_range` instead.
- **Metrics, logs, and traces** are all queryable immediately after ingest via the in-memory buffer (buffer drains on flush — no double-counting).
- **Live ingestion health**: `curl localhost:8080/api/v1/ingest_rates` shows per-signal current + 60s/5m/15m averages and a `gap_secs` field that counts how long since the last sample — a growing gap means data stopped arriving (see the UI's rate cards for the same data as a sparkline).
- If the `timeUnixNano` in your OTLP payload is outside the query range (or in the distant past/future), the data will be ignored.
- **Tip:** Ensure your system clocks are synchronized via NTP.

### WAL Recovery
If Parqtel crashed, it recovers from the Write-Ahead Log (WAL) at startup. Each signal logs one `WAL replay complete` line with `signal`, `records`, `skipped`, `truncated_bytes` and `elapsed_ms`. A non-zero `truncated_bytes` means a torn tail was cut off. If a signal's replay fails, startup stops with `<signal> WAL replay failed`.

## 2. Query Failures

### Timeout Errors
If a query times out (HTTP 408 `query timed out`, default 30s), it might be scanning too many blocks.
- **Solution:** Increase `PARQTEL__QUERY__TIMEOUT_SECS` or narrow your time range.

### "No such metric"
Verify the metric exists in the index:
```bash
curl http://localhost:8080/api/v1/label/__name__/values
```

### High Memory Usage during Query
Queries involving high cardinality (thousands of series) or large time ranges can consume significant memory.
- **Solution:** Use recording rules to pre-aggregate data for frequently used dashboards.

### Queries are queued behind each other
Block scans share a process-wide budget of `query.max_concurrent_scans` slots
(default `min(cpus, 8)`). When all are busy, a query waits for one. A query
wider than `query.max_scan_blocks` (default 1024) is truncated and says so in
`warnings` and the `x-parqtel-truncated: true` response header.

`x-parqtel-missing-blocks: true` means an indexed block was not on disk or in the
bucket while the query ran, so the result may be incomplete.
`parqtel_scan_missing_blocks_total` counts those reads; alert when it rises. A
block retired just before the query read it can raise it once.

`x-parqtel-incomplete: true` means the answer may be missing rows, and
`warnings` in the body says why:

- a writer did not answer, so its unflushed rows are missing;
- a writer held more unflushed rows than one reply carries (1,000,000);
- the reader has not synced the catalog for as long as writers keep flushed rows
  (three of the writer's `catalog_interval_secs`, at most 10 minutes);
- the query buffer of this node, or of a writer, overflowed for that time range
  less than one block duration plus one `server.flush_interval_secs` ago
  (`parqtel_buffer_dropped_total` rises);
- the endpoint does not read writers at all. On a reader that includes the live
  tail, the metric, label and field lists, and a search that does not name its
  metric. SQL is not mounted on readers.

The log export (`/api/v1/logs/stream`) adds a `{"warning": "..."}` line instead,
and MCP tools copy `warnings` into their results. A Grafana SimpleJSON `/query`
answer gets one extra empty series named `WARNING, results may be incomplete: ...`;
its `/search` and `/tag-keys` lists carry only the header, and the reader logs the
reasons.

An alert rule evaluated on incomplete data can still become pending or fire,
but cannot resolve an already-fired alert. `parqtel_alert_evals_incomplete_total`
counts those evaluations; alert on it, because a writer that stays down can
hold alerts open.

If one authenticated client is slow while others are not, check its
per-principal scan and query limits. Excess work waits and the query deadline
includes the wait. An HTTP 400 mentioning `query.max_bytes_per_principal`
means its concurrent queries hit the decoded-record budget: narrow the query
or retry when other queries using that identity finish.

| Metric | What it tells you |
|--------|-------------------|
| `parqtel_scan_slots_in_use` | Slots currently held by scans |
| `parqtel_scan_slots_limit` | The query budget (default `min(cpus, 8)`) |
| `parqtel_scan_admission_wait_seconds_total` | Total time scans spent waiting for admission |
| `parqtel_scan_low_priority_skips_total` | Background work skipped because no slot was free |
| `parqtel_scan_blocks_total` | Blocks scanned across all signals |
| `parqtel_scan_rows_considered_total` / `parqtel_scan_rows_returned_total` | Rows read vs rows kept — the ratio shows how well the series table and row-group pruning are working |
| `parqtel_scan_footer_cache_hits_total` / `parqtel_scan_footer_cache_misses_total` | Footer cache effectiveness |
| `parqtel_scan_footer_cache_bytes` / `parqtel_scan_index_cache_bytes` | Estimated memory used by cached footers and parsed indexes, respectively |
| `parqtel_scan_footer_cache_budget_bytes` / `parqtel_scan_index_cache_budget_bytes` | Their independent memory budgets |
| `parqtel_scan_footer_load_seconds_total` / `parqtel_scan_index_estimated_bytes_total` | Time loading footers and indexes, and estimated index bytes loaded |
| `parqtel_scan_background_slots_in_use` / `parqtel_scan_background_slots_limit` | In-use and available budget for dedicated alert-evaluation scans |
| `parqtel_rollup_queries_total` / `parqtel_rollup_rows_read_total` | Queries that read rollups, and bucket rows read |
| `parqtel_block_index_blocks{signal}` | Blocks in the in-memory index per signal |
| `parqtel_compaction_backlog_blocks{signal,level}` | Metric blocks by level (`l0`, `l1`, `l2`, `normalized`). Metrics only: logs and traces backlog is not measured, so use `parqtel_block_index_blocks` for their totals. A growing `l0` means compaction is behind |
| `parqtel_compaction_oldest_uncompacted_seconds{signal}` | Age of the oldest unmerged metric L0 block (`signal="metrics"` only), `0` when none. Alert on this for compaction lag. An L0 block alone in its 5-minute window (a sparse source) is promoted to L1 only once its 2-hour window has closed, so on a quiet server this age can reach about 2 hours plus the compaction interval without meaning compaction is behind |
| `parqtel_object_store_get_requests_total{kind}` / `parqtel_object_store_get_bytes_total` | GETs by kind (`block` cache fills, `catalog` manifest reads), and block-fill bytes |
| `parqtel_object_store_put_requests_total` / `parqtel_object_store_put_bytes_total` | Block PUTs that succeeded, and their bytes |
| `parqtel_catalog_manifest_bytes` | Size of the last catalog manifest read |
| `parqtel_catalog_not_modified_total` | Manifest reads the store answered "not modified" (no body downloaded or parsed) |
| `parqtel_catalog_reads_total` / `parqtel_catalog_sync_seconds` / `parqtel_catalog_syncs_total` | Catalog manifest reads, total read time, and read count (mean read latency = seconds / syncs) |
| `parqtel_catalog_publish_retries_total` | Refused conditional creates while appending a catalog delta; a sustained rise means the store is rejecting them |
| `parqtel_catalog_fold_retries_total` | Snapshot swaps a fold lost to another folder; a few are normal when a compactor and a writer both fold |

A rising `parqtel_scan_low_priority_skips_total` means background work is being
deferred because interactive queries are using the budget. That is the intended
priority order. Alert evaluation is not part of it: it has a slot of its own.

## 3. Storage & Disk Issues

### Disk Full
Parqtel will fail to rotate blocks if the disk is full.
- **Monitor:** Check `df -h` on the data directory.
- **Solution:** Decrease `PARQTEL__STORAGE__RETENTION_DAYS` to purge old data faster.

### Slow Compaction
If the compactor cannot keep up with the ingestion rate, you will have many small Parquet files, slowing down queries.
- **Diagnostic:** Check `parqtel_storage_blocks` / `parqtel_storage_bytes` / `parqtel_storage_rows` on `/metrics` for block accumulation, and watch server logs for `Log compaction failed`, `Metrics compaction failed` and `Tiered compaction failed` errors.
- **Solution:** Decrease `PARQTEL__STORAGE__COMPACTION_INTERVAL_SECS` (more frequent passes) or provide more CPU/IOPS.

### Many small metric files
Metric block files are named by level, so the store's shape is visible in `ls`:
`m_l0_` is one ingest flush, `m_n_` a normalised legacy block, `m_l1_` a
coalesced 5-minute window and `m_l2_` a coalesced 2-hour window.
- **A directory full of `m_l0_` files** means the L1 rollup is not keeping up.
  It runs every `PARQTEL__STORAGE__COMPACTION_INTERVAL_SECS` (default 300) and
  merges at most 8 sources, 2 groups and 16 M rows per pass. Lower the interval
  or give the pod more IOPS.
- **A pass that is skipped** leaves the blocks where they are. A pass skips
  when it cannot reserve its own compaction slots
  (`query.compaction_scan_slots`, default 2), or when the sources' WAL ranges
  are mixed or not contiguous — see
  `parqtel_scan_low_priority_skips_total` and the `... compaction failed` log
  lines.
- **`m_n_` files** are legacy blocks being normalised, one per pass. They
  disappear as the store converges.

## 4. Ingest latency (contention)

Metrics ingest is sharded (`ingest.rotator_shards`, default 4), so unrelated
metrics can continue while one shard flushes. Logs and traces each serialize on
one lock, and a block flush runs while that lock is held. These series make the
contention measurable instead of requiring a profiler:

| Metric | What it tells you |
|--------|-------------------|
| `parqtel_ingest_rotator_shards` | Writer shards in the metrics rotator. Reports 0 when an embedder never set it. |
| `parqtel_ingest_lock_wait_seconds{signal}` | How long a request waited for the ingest mutex or one of its writer shards. This is the best single predictor of ingest p99 — a p99 approaching the flush duration means requests are queueing behind a flush. |
| `parqtel_flush_duration_seconds{signal}` | Wall time of each flush that actually wrote rows (encode + compress + fsync), including capacity-triggered flushes inside a request, which the 5-second tick does not see. |
| `parqtel_flush_inflight{signal}` | Flushes currently running. Normally 0 or 1. |
| `parqtel_flush_rows_total{signal}` | Rows written to blocks since start — tells you how much work each flush is doing. |
| `parqtel_index_lock_wait_seconds` | How long the block-index writer waited for the write lock. Every query handler reads that lock, so this is why a query tail latency tracks the index. |
| `parqtel_index_sidecar_bytes{signal}` | Size of the block-index sidecar on disk. This is the number that predicts "disk full in N days", and it grows with the retention window. |
| `parqtel_index_pending_writes{signal}` | 1 when the in-memory index has changes not yet written to the sidecar. Persist runs on a debounce (`server.index_persist_interval_secs`); persistently stuck at 1 means writes are failing — check the logs for `failed to persist block index`. |

```promql
# p99 time an ingest request spent waiting for the mutex
histogram_quantile(0.99, sum by (le, signal) (rate(parqtel_ingest_lock_wait_seconds_bucket[5m])))

# flush pressure: how long each block write takes
histogram_quantile(0.99, sum by (le, signal) (rate(parqtel_flush_duration_seconds_bucket[15m])))
```

All signals are emitted from boot, including zero-valued series, so a
dashboard query does not have to handle series appearing and disappearing.

**If `parqtel_ingest_lock_wait_seconds` p99 is high:** the blocks are too
large or rotate too rarely, so each flush holds the lock for a long time.
Two levers, in order of preference:

1. Raise `PARQTEL__INGEST__ROTATOR_SHARDS` (default 4). Concurrent pushes
   then continue into fresh shard buffers while a flush encodes, so only the
   flush's *own* shard is blocked. Block count and durability are unchanged —
   the shards are merged into a single file on flush.
2. Lower `PARQTEL__STORAGE__MAX_ROWS_PER_BLOCK` (and `PARQTEL__LOGS__...` for
   logs) so each flush does less work.

Note that even fully sharded, a request that triggers a flush still waits for
that flush: it is not acknowledged until its data is on disk. The write-ahead log
already makes the data recoverable before that point; the request still waits
so that an acknowledgement means the block is on disk.

**If `parqtel_index_lock_wait_seconds` is high:** the index is being
re-serialised and rewritten while holding the write lock, so its cost scales
with the total index size — that is, with your retention window. Index writes
are debounced and happen off the lock, so sustained contention means either a
very large index or contending background maintenance (compaction/retention).
Raise `PARQTEL__SERVER__INDEX_PERSIST_INTERVAL_SECS` to write less often, and
`PARQTEL__SERVER__RETENTION_INTERVAL_SECS` to sweep less often.

### Object storage: uploads or catalog fail
- **`catalog publish failed` with 403/404** — check the bucket policy
  (`PutObject`/`GetObject`/`ListBucket` on the prefix) and the region. The
  process stays up; local ingest continues.
- **A redirect error from the S3 client** — the configured region is usually
  wrong for the bucket. The message comes from the S3 library, not Parqtel, so
  it is not quoted here.
- **`.tmp_` keys in the bucket** — an old build uploaded before the atomic
  rename. Upgrade; do not query those keys.
- **A query skips a block with a warning** — the object is missing. The scan
  treats not-found as a skipped block, not a failure.
- **A query returns 500 with a Parquet footer error** — the object is corrupt.
  Remove/replace it and delete the cached copy. See
  [Object storage](object-storage.md#failure-behaviour).
- **`ca-certificates` / TLS error in the scratch image** — mount a custom CA
  bundle at `/etc/ssl/certs/ca-certificates.crt`, not at `/etc/ssl/certs`.
- **Cache grows past `cache_bytes`** — the active block is never evicted, so a
  quota smaller than one block can be exceeded temporarily. Otherwise check for
  concurrent large queries and raise the quota.

### "Invalid timestamp column" / arrow2-era blocks
After the arrow2 → arrow 60 migration, Parquet blocks written by older builds are unreadable: compaction and scans log `Arrow error: Invalid timestamp column`. **Wipe the data directory** (`data/`, `data/logs/`, `data/traces/`) when upgrading across that boundary — old blocks cannot be converted in place.

### An older binary cannot read the data directory
Two on-disk shapes changed with the L0/L1 work:
- New metric blocks store labels only in the footer series table, so the
  row-level `labels` column is gone. An older binary cannot read them.
- The block-index sidecar is now `{"blocks": [...]}` with the autocomplete
  dictionary in a sibling `label_values.json`. An older binary cannot parse the
  compressed `PQZ1` sidecar; it also ignores the sibling dictionary.

Forward migration is automatic (the loader accepts the legacy bare-array
sidecar and the inline dictionary, then rewrites the new shape). **Rolling
back** is only safe once the superseded `m_l0_` sources have been removed and
the sidecars have been rewritten in the old format.

### Memory grows with points instead of series
The label interner lets every point of a series share one copy of its labels.
When the working set exceeds `PARQTEL__INGEST__LABEL_INTERNER_CAPACITY`
(default 1 048 576), the sharing is lost and memory grows with points instead
of series.
- **Diagnostic:** compare the active series count with the configured
  capacity. The label-values and series endpoints return a
  `total_series_count` alongside the values.
- **Solution:** raise the capacity to at least **twice** the active series
  count — each series is interned twice, once as received and once with
  `service.name` for the memory buffer.

### Stale Docker image
If the compose stack behaves oddly after a source change (panics referencing the pre-arrow-60 reader, missing endpoints), the image is stale. Run `make local-rebuild` — `make local-up` alone reuses the previously built image.

## 5. Self-Observability

### Traces / SLI metrics not exported
`telemetry.otlp_enabled = true` exports Parqtel's own traces and SLI metrics over OTLP/gRPC to `telemetry.otlp_endpoint`.
- **Check startup logs** — if the OTLP SDK failed to initialise, the server logs `telemetry.otlp_enabled=true but the OTLP SDK failed to initialise — continuing with console logs only` and continues with console logs only.
- **Trace level**: `otlp_trace_level` is independent of the console `log_level`, so trace export still works when console logs are raised to `warn`.
- **SLI push interval**: `export_interval_secs` (default 30).

### Profiling endpoints 404
`/debug/pprof/profile` and `/debug/pprof/summary` return 404 unless
`telemetry.profiling_enabled = true`. `/debug/pprof/memory` is always
available. Enable profiling, then capture a profile and view the flamegraph:
```bash
curl -o profile.pb.gz http://localhost:8080/debug/pprof/profile?seconds=30
go tool pprof -http=:0 profile.pb.gz
```
Restrict all three with a NetworkPolicy in Kubernetes — they expose runtime
internals.

## 6. MCP Connectivity

### "Connection Refused"
Ensure the MCP server is running and bound to the correct address.
- **Check:** `curl http://localhost:3007/health` (the Compose stack's `mcp-parqtel`; port set by `MCP_PARQTEL_PORT`).

### "Rate Limit Exceeded"
MCP servers have built-in rate limiting.
- **Solution:** Increase `MCP_RATE_LIMIT` in the environment variables of the MCP server (Compose default 600).

## 7. Built-in UI Issues

### UI Not Loading
Ensure `PARQTEL__UI__ENABLED=true` (default is true).

### Missing Graphs
The UI depends on the `/api/v1/*` endpoints. If those are blocked by a firewall or proxy, the UI will not show data.

## Getting More Help

1. **GitHub Issues:** Search existing issues or open a new one with your `RUST_LOG=debug` output.
2. **Community:** Join our Slack/Discord (if available) for real-time support.
3. **Logs:** Always include the last 100 lines of logs when reporting an issue.
