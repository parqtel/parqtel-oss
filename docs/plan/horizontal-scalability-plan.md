# Horizontal Scalability Plan — Sharded Writers & Stateless Readers

**Status:** Implemented (2026-11-28)  
**Target:** `parqtel-oss` (`parqtel-core`, `parqtel-ingest`, `parqtel-query`, `parqtel-server`, `deploy/helm/parqtel`)

---

## 1. Objective & Constraints

Enable **parqtel-oss** to scale **ingestion (`writer`)** and **querying (`reader`)** independently under load while guaranteeing:

1. **Zero duplicate data / zero duplicate ingestion:** Every OTLP batch (metric series, log stream, trace) is ingested by **at most one** writer at any point in time, and query results never double-count between in-memory buffers and flushed Parquet blocks.
2. **Zero overhead on single-node (`--role=all`) deployments:** Default behavior, ~15 MB `scratch` container, WAL durability, and local-disk path remain unchanged.
3. **Lean per-pod footprint in clustered mode:** Role-gating disables unused subsystems (e.g., writers disable query LRU caches; readers disable WAL/ingest/compaction).
4. **Codebase conventions:**
   - `#![forbid(unsafe_code)]` workspace-wide.
   - No `unwrap()`, `expect()`, or `panic!()` in non-test code (`clippy` denies them).
   - `thiserror` in library crates; `anyhow` in `parqtel-server`.
   - Keep functions small, share helpers across signals, and avoid duplicating ingest/query logic.

---

## 2. Baseline Inventory (Verified in Current Source)

| Component | Current State | Location |
|---|---|---|
| **CAS Block Catalog** | `ObjectCatalog::publish` uses `PutMode::Update(ETag)` with an 8-retry loop; `CatalogBlock.writer` already isolates retirement per writer, and `concurrent_writers_merge_without_split_brain` passes. | `crates/parqtel-core/src/storage/object_catalog.rs` |
| **Catalog Sync Task** | `spawn_catalog_sync_task` tags `catalog_block.writer = HOSTNAME` and skips `!block.path.exists()`. **Hazard:** once a reader materializes a cached block to disk, `path.exists()` becomes `true` and a reader could re-publish another writer's block as its own. | `crates/parqtel-server/src/tasks.rs` |
| **Ingest Sharding** | `BlockRotator` shards locks across `Mutex<BlockWriter>` inside one process and merges them into one block per flush. | `crates/parqtel-ingest/src/service/rotator.rs` |
| **WAL & Crash Safety** | Monotonic `WalPosition`, rename → commit → delete ordering. | `crates/parqtel-core/src/wal.rs` |
| **Stream Compactor** | Bounded L0→L1 k-way merge (`MAX_MERGE_FAN_IN = 8`, `MAX_COMPACTION_ROWS_PER_PASS = 16M`). | `crates/parqtel-core/src/storage/stream_compactor.rs` |
| **Kafka Consumer** | `spawn_kafka_consumer` consumes JSON logs only (`POST /api/v1/ingest` format) and commits offsets after `ingest_logs`. | `crates/parqtel-server/src/kafka.rs` |
| **CLI & Server Wiring** | `Commands::Serve` always starts ingest, query, catalog sync, flush, compaction, and alert evaluation in one process. | `crates/parqtel-server/src/cli.rs`, `server.rs` |

---

## 3. Target Architecture & Invariants

```text
OTLP Producers
   │
   ├───────────────────────────────────┐
   ▼                                   ▼
OTel Collector Gateway             Kafka Topics
(load_balancing exporter)          (partitioned OTLP)
   │ hash(service / traceID)           │ disjoint partitions
   ├──────────────┐                    ├──────────────┐
   ▼              ▼                    ▼              ▼
parqtel --role=writer (writer-0)   parqtel --role=writer (writer-1)
   │ If-None-Match: * + CAS            │ If-None-Match: * + CAS
   └──────────────┬────────────────────┘
                  ▼
      S3 Bucket (Parquet Blocks + CAS manifest.json)
                  ▲
                  │ read-only catalog + LRU cache
      ┌───────────┴───────────┐
      ▼                       ▼
parqtel --role=reader-0   parqtel --role=reader-1   ◄── /internal/v1/buffer_query (from writers)
      │
      ▼
Alert Evaluator / Compactor
```

### Non-Negotiable Invariants
1. **Single Owner per Telemetry Key:** Routing (OTel `load_balancing` or Kafka partitions) maps each `(signal, service.name)` or `traceID` to exactly one writer.
2. **Readers Never Publish to Catalog:** `--role=reader` only calls `ObjectCatalog::read()`, never `ObjectCatalog::publish()`.
3. **Immutable Block Uploads:** S3 block uploads use `PutMode::Create` (`If-None-Match: *`) so retries never overwrite an existing block.
4. **Watermark-Split Query Merge:** Readers query S3 blocks up to each writer's `flush_watermark_ns` and query writer `MemoryBuffer`s strictly above `flush_watermark_ns`.
5. **Single Alert Evaluation:** Alert rules evaluate against the Reader tier on a dedicated evaluator (not on every writer/reader pod).

---

## 4. Coding Agent Handover Tasks

Execute tasks sequentially. Each task must pass its **Evidence-Based Validation** before moving to the next.

---

### Task 1: `NodeRole` & `node_id` Configuration + Role-Gated Server Wiring

**Goal:** Split the `serve` command into composable roles (`all`, `writer`, `reader`, `compactor`) with zero behavioral change for the default `all` role.

**Files to touch:**
- `crates/parqtel-core/src/config/server.rs` (add `NodeRole` enum: `All`, `Writer`, `Reader`, `Compactor`; add `role: NodeRole` defaulting to `All`, and `node_id: Option<String>`).
- `crates/parqtel-server/src/cli.rs` (add `--role` / `PARQTEL_ROLE` and `--node-id` / `PARQTEL_NODE_ID` overrides on `Commands::Serve` or `Cli`).
- `crates/parqtel-server/src/server.rs` & `crates/parqtel-server/src/router.rs` (gate subsystems cleanly via helper predicates on `NodeRole`, e.g., `role.runs_ingest()`, `role.runs_query()`, `role.runs_compaction()`, `role.runs_alerts()`).

**Design notes:**
- Keep `NodeRole` capability methods (`runs_ingest(&self) -> bool`, etc.) in one place so `server.rs`, `router.rs`, and `tasks.rs` do not scatter `match role` branches.
- In `reader` mode: do not initialize `WalWriter`, `BlockRotator`, `SerialRotator`, `MemoryBuffer` ingest channels, or OTLP gRPC (`:4317`) / HTTP ingest routes (return `404` or omit from router).
- In `writer` mode: skip `spawn_alert_eval_task` and public UI/query routes if configured, while keeping `/health`, `/ready`, `/metrics`, and ingest routes active.

**Evidence-Based Validation:**
- Unit tests in `crates/parqtel-core/src/config/` verifying `NodeRole` defaults to `All`, Figment env/TOML parsing (`PARQTEL__SERVER__ROLE=reader`), and capability predicates.
- Integration test in `crates/parqtel-server/` confirming `reader` mode rejects `POST /v1/metrics` (not mounted) and `writer` mode serves `POST /v1/metrics` and `/health`.
- `cargo test --workspace` and `cargo clippy --workspace -- -D warnings` pass.

---

### Task 2: Harden `ObjectCatalog` & Fix Reader Re-Publish Hazard

**Goal:** Make multi-writer S3 catalog publishing safe under high concurrency and ensure readers never claim ownership of cached blocks.

**Files to touch:**
- `crates/parqtel-core/src/storage/object_catalog.rs`
- `crates/parqtel-core/src/storage/block_store.rs`
- `crates/parqtel-server/src/tasks.rs` (`spawn_catalog_sync_task`)

**Design notes:**
1. **Fix `tasks.rs` reader hazard:** Split `spawn_catalog_sync_task` (or parameterize `publish_local: bool`) so `--role=reader` only **reads** `ObjectCatalog` and adopts blocks into `BlockIndex`, never calling `catalog.publish(...)`.
2. **Explicit `writer_id`:** Replace raw `std::env::var("HOSTNAME")` in `tasks.rs` with `config.server.resolved_node_id()` (falls back to `HOSTNAME`, then a generated ULID).
3. **Configurable CAS retries + jittered backoff:** Replace the hardcoded `for _ in 0..8` in `ObjectCatalog::publish` with a configurable retry count (e.g., default `16`) and small exponential/jittered sleep (`tokio::time::sleep`) on `Precondition` / `AlreadyExists` so >8 concurrent writers don't starve.
4. **Immutable block upload (`PutMode::Create`):** Ensure `ObjectBlockStore` uploads new `.parquet` files with `PutMode::Create` (`If-None-Match: *`), treating `AlreadyExists` for the same immutable ULID key as idempotent success.

**Evidence-Based Validation:**
- Extend `object_catalog.rs` tests with a 16-way concurrent `publish` stress test (`tokio::join!` / `JoinSet`) asserting all 16 writers' blocks appear in the final manifest with zero lost updates.
- Add a unit test proving a `reader` sync pass adopts remote blocks without modifying `manifest.json` or overwriting `block.writer`.
- Add a test in `block_store.rs` verifying `PutMode::Create` prevents silent overwrite of an existing block key.

---

### Task 3: Deterministic OTLP Routing Infrastructure (Zero-Duplication Ingress)

**Goal:** Provide production-ready Kubernetes/Helm and OTel Collector configs that shard OTLP traffic across writer pods with zero duplication.

**Files to touch:**
- `deploy/helm/parqtel/values.yaml`
- `deploy/helm/parqtel/templates/` (separate `writer` `StatefulSet` + headless `Service`, and `reader` `Deployment` + `HorizontalPodAutoscaler`)
- `examples/agents/otel-collector-sharded.yaml` (OTel Collector `load_balancing` exporter config)

**Design notes:**
- **Writers:** `StatefulSet` with per-pod PVC (for WAL/staging) and a headless service (`clusterIP: None`) so the Collector `dns` resolver discovers individual writer pod IPs.
- **Readers:** Stateless `Deployment` + `HPA` targeting `/api/v1/*` and `/ui`, backed by S3 cache volume (`emptyDir` or local NVMe).
- **Routing keys:** `traceID` for traces; `service` for metrics and logs.
- Keep default Helm `values.yaml` backwards-compatible (`mode: standalone` / `--role=all`).

**Evidence-Based Validation:**
- `helm lint deploy/helm/parqtel` passes for both standalone and sharded `values` files.
- `helm template` renders valid `StatefulSet` (writer), `Deployment` + `HPA` (reader), and headless `Service` without duplicate service selectors.
- Run `make docs-check` if documentation links are updated.

---

### Task 4: Partitioned Kafka OTLP Ingestion (Metrics, Logs, Traces)

**Goal:** Allow Kafka-backed horizontal writer scaling without an OTel Collector `load_balancing` tier by supporting OTLP protobuf topics for all three signals.

**Files to touch:**
- `crates/parqtel-core/src/config/ingest.rs` (`KafkaConfig`: add optional `metrics_topic`, `traces_topic`, `logs_topic`, `format: json | otlp_proto`)
- `crates/parqtel-server/src/kafka.rs`

**Design notes:**
- Reuse the existing `parqtel-ingest` OTLP protobuf decode/ingest path (`ingest_metrics_proto`, `ingest_logs_proto`, `ingest_traces_proto` — do **not** duplicate decode logic).
- Keep the existing `BaseConsumer` + `enable.auto.commit = false` pattern: commit offsets **only** after the ingest call returns `Ok(())` (WAL durable).
- Share one generic polling/dispatch helper across topics/signals rather than copy-pasting three consumer loops.

**Evidence-Based Validation:**
- Unit tests in `crates/parqtel-server/src/kafka.rs` (or `crates/parqtel-ingest/`) decoding valid OTLP protobuf payloads for metrics, logs, and traces through the Kafka dispatch helper.
- Verify failed ingest leaves offsets uncommitted (existing guarantee preserved).
- `cargo test --workspace` and `cargo clippy --workspace -- -D warnings` pass.

---

### Task 5: Reader Hot-Buffer Fan-Out & Watermark-Split Merge

**Goal:** Eliminate the up-to-`block_duration_secs` real-time blind spot on `--role=reader` nodes without double-counting data already flushed to S3.

**Files to touch:**
- `crates/parqtel-core/src/config/query.rs` (add `writer_endpoints: Vec<String>` and optional `internal_auth_token: Option<String>`)
- `crates/parqtel-server/src/router.rs` & `crates/parqtel-server/src/handlers/query/`
- `crates/parqtel-query/src/` (merge helper for S3 + remote buffer results)

**Design notes:**
1. **Writer internal endpoint:** Expose `POST /internal/v1/buffer_query` (gated by `internal_auth_token` if configured, and only mounted on `writer`/`all`). It queries **only** `MemoryBuffer` and returns `{ watermark_ns, results }`, where `watermark_ns` is the highest flushed block timestamp / sealed epoch boundary.
2. **Reader fan-out:** When a query's `[start_ns, end_ns]` overlaps `(min_watermark_ns, now]`, the reader fans out concurrently (`futures::future::join_all` with bounded timeout) to `writer_endpoints`, scans S3 blocks up to each writer's watermark, and merges series/logs/traces cleanly.
3. **Graceful degradation:** If a writer is unreachable during fan-out, log a warning, set a response header/warning (`X-Parqtel-Partial: true`), and still return S3 block results rather than failing the whole query.

**Evidence-Based Validation:**
- Integration test with 2 in-process `writer` instances + 1 `reader` instance:
  1. Ingest disjoint metric series and logs into Writer A and Writer B (unflushed in `MemoryBuffer`).
  2. Query the Reader → assert results from **both** writers are returned with exact counts (no missing points).
  3. Trigger a block flush on Writer A → re-query the Reader → assert **zero duplicate** points/rows across the flush boundary.

---

### Task 6: Dedicated Compactor & Alert Evaluator Isolation

**Goal:** Offload L0→L1 and L1→L2 compaction (see [long-range-query-performance-plan.md](long-range-query-performance-plan.md)) and retention from writers (optional `--role=compactor`) and prevent duplicate alert firing in clustered mode.

**Files to touch:**
- `crates/parqtel-core/src/storage/stream_compactor.rs`
- `crates/parqtel-server/src/tasks.rs`
- `deploy/helm/parqtel/`

**Design notes:**
- Ensure `stream_compactor.rs` and `retention.rs` only retire/delete blocks owned by the configured `writer_id` (or when `--role=compactor` runs, it respects `CatalogBlock.writer` and commits via `ObjectCatalog::publish` CAS).
- In `server.rs`, `spawn_alert_eval_task` runs **only** when `role == All` or `alerting.enabled == true` on a designated evaluator pointing at the Reader tier.

**Evidence-Based Validation:**
- Unit/integration test confirming a writer's compaction pass does not delete or corrupt another writer's `CatalogBlock` entries in `manifest.json`.
- `make lint` and `make test` pass across the entire workspace.

---

## 5. Recommended Production Sizing (Sharded Mode)

For **10K–15K metrics/sec + 100K logs/min** with **continuous 1h–7d dashboard queries** and **7-day retention**:

| Role | Replicas | CPU (req / lim) | RAM (req / lim) | Storage / Notes |
|---|---|---|---|---|
| **Writer (`--role=writer`)** | 2 pods (~7.5K metrics/s + ~50K logs/m each) | 2 / 4 vCPU | 3 / 4 GiB | 20 GiB fast PVC each (WAL + L0 staging); set `max_rows_per_block = 500000`, `label_interner_capacity = 2097152`. |
| **Reader (`--role=reader`)** | 2+ pods (HPA on CPU) | 4 / 6 vCPU | 4 / 6 GiB | 50–100 GiB local NVMe/`emptyDir` LRU block cache; `footer_cache_bytes = 536870912` (512 MiB). |
| **Compactor (`--role=compactor`)** | 1 pod | 2 / 4 vCPU | 2 / 3 GiB | 50 GiB scratch PVC; runs streaming L0→L1→L2 merge (~8,192 rows/source in RAM) + retention. |

---

## 6. Final Verification Checklist (Before Handover Completion)

Run after the final edit:

```bash
make lint        # cargo fmt --check && cargo clippy --workspace -- -D warnings
make test        # cargo test --workspace
make docs-check  # validate links, anchors, OpenAPI, and router coverage
```

All new public config fields and CLI flags must be documented in `docs/operations/configuration.md` and `docs/operations/deployment.md` so `make docs-check` stays green.

---

## 7. Implementation Notes (2026-11-28)

| Task | Landing point | Behaviour |
|------|---------------|-----------|
| 1 | `config/server.rs`, `cli.rs`, `server.rs`, `router.rs` | `server.role` (`all`/`writer`/`reader`/`compactor`), `server.node_id`, `--role`/`--node-id`, `PARQTEL_ROLE`/`PARQTEL_NODE_ID`. Each subsystem and route group is gated by the role predicates; unmounted routes answer 404. |
| 2 | `storage/object_catalog.rs`, `storage/block_store.rs`, `tasks.rs` | CAS publish with jittered retries (`DEFAULT_PUBLISH_RETRIES = 16`), create-only block uploads, local-provenance check so a sharded node never overwrites or adopts a foreign block. |
| 3 | `deploy/helm/parqtel/` | `mode: sharded` renders a writer StatefulSet, reader Deployment + HPA and one compactor Deployment on a shared bucket; the chart injects `query.writer_endpoints` and the internal token. Example collector in `examples/agents/otel-collector-sharded.yaml`. |
| 4 | `config/ingest.rs`, `kafka.rs` | Per-signal Kafka topics (`logs_topic`/`metrics_topic`/`traces_topic`, `format = json\|otlp_proto`), each consumed independently with offsets committed only after a successful ingest. |
| 5 | `parqtel-query/src/remote.rs`, `parqtel-server/src/remote_buffer.rs`, `handlers/internal.rs` | A reader fetches rows newer than its newest block from every writer (`POST /internal/v1/buffer`, bearer token) and merges them into metrics, logs, traces and pipeline results. |
| 6 | `storage/ownership.rs`, `storage/retention.rs`, `storage/compactor.rs`, `storage/stream_compactor.rs` | Scoped `OwnershipRegistry`: with an object store, compaction and retention only retire blocks this node produced. `server.alert_evaluator` allows alerting on a reader. |

