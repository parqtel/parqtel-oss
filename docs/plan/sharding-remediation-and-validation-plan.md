# Sharding & Alerting Remediation + Validation Plan

**Status:** Action Required (Handover for Coding Agent)  
**Scope:** Remediate verified gaps from the review of [`alertmanager-routing-plan.md`](alertmanager-routing-plan.md) and [`horizontal-scalability-plan.md`](horizontal-scalability-plan.md), and enforce end-to-end validation before announcing completion.

---

## 1. Verified Findings Summary

While `make lint`, `make test`, `make docs-check`, and `helm lint` currently pass at the unit/chart-syntax level, deep code inspection revealed **4 production-blocking bugs** (plus 1 minor hardening gap) that violate zero-duplication, sharded compaction/retention, and multi-writer query correctness:

| ID | Severity | Area | Verified Root Cause |
|---|---|---|---|
| **R-1** | **Critical** | Ingestion Routing | `examples/agents/otel-collector-sharded.yaml` fans out 100% of every signal to **both** `parqtel-writer-0` and `parqtel-writer-1` instead of using OTel Collector's `load_balancing` exporter. This duplicates CPU, RAM, WAL, and S3 blocks and causes duplicate query results across S3 blocks. |
| **R-2** | **Critical** | Sharded Compaction & Retention | In `mode: sharded`, `--role=compactor` compacts and expires **0 blocks**: (1) `server.rs` creates `OwnershipRegistry::scoped()`, which marks all writer-tagged blocks as `foreign` and requires `is_locally_produced` (`key.exists()`); (2) `stream_compactor.rs::merged_wal_range()` fails on remote/multi-writer blocks because the compactor has `committed = 0` (no local WAL) and multi-writer WAL ranges are non-contiguous; (3) `ObjectCatalog::publish()` only retires manifest entries whose `block.writer == writer_lease`. Meanwhile, `--role=writer` has `runs_compaction() == false` and `runs_retention() == false`. |
| **R-3** | **Critical** | Multi-Writer Hot-Buffer Watermark | `QueryExecutor::remote_watermark_ns()` computes a single global `max(end_timestamp_ns)` across all blocks in the reader's index and passes that as `since_ns` to every writer (`POST /internal/v1/buffer`). If `writer-0` flushed up to `t = 10:05` while `writer-1` last flushed at `t = 10:00`, `writer-1`'s buffered rows in `(10:00, 10:05]` are silently skipped. |
| **R-4** | **High** | Sharded Alerting & Config Fail-Fast | (a) `deploy/helm/parqtel/templates/sharded-reader.yaml` shares one ConfigMap across all reader replicas (`minReplicas` / HPA): enabling `server.alert_evaluator = true` there runs duplicate alert evaluators on every reader pod. (b) `crates/parqtel-server/src/state.rs` soft-fails `AlertDispatcher::from_config` (`alert_dispatcher = None`) if a secret env var fails to resolve instead of failing fast at startup. |
| **R-5** | **Low** | Repo Hygiene | Untracked `parqtel-server/data/` directory exists at the repo root (stale local test artifact). |

---

## 2. Recommended Solution Steps

Execute in order. Preserve `#![forbid(unsafe_code)]`, zero `unwrap`/`expect`/`panic` in non-test code, and keep `--role=all` (single-node) behavior unchanged.

### Step 1 (R-1): Replace Fan-Out with Consistent-Hash Sharding in OTel Collector

**Files:**
- `examples/agents/otel-collector-sharded.yaml`
- `docs/operations/deployment.md` (if wording describes fan-out vs sharding)

**Changes:**
1. Replace the dual `otlp_grpc/parqtel-writer-0` and `otlp_grpc/parqtel-writer-1` pipeline exporters with the OTel Collector `load_balancing` exporter targeting the headless writer Service (`parqtel-writer.monitoring.svc.cluster.local:4317`, `resolver.dns`).
2. Configure signal-appropriate routing keys:
   - `traces` pipeline → `routing_key: "traceID"` (keeps spans of a trace together for tail sampling).
   - `metrics` and `logs` pipelines → `routing_key: "service"` (deterministic single-writer ownership per service).
3. Document explicitly in the YAML header that broadcast fan-out (`[writer-0, writer-1]`) is for **HA duplication** (`otel-collector-ha.yaml`), whereas `otel-collector-sharded.yaml` shards each item to **one** writer so data is never duplicated.

---

### Step 2 (R-2): Make `--role=compactor` Actually Compact (L0→L1→L2) & Expire Shared Blocks

**Files:**
- `crates/parqtel-core/src/storage/ownership.rs`
- `crates/parqtel-core/src/storage/object_catalog.rs`
- `crates/parqtel-core/src/storage/stream_compactor.rs`
- `crates/parqtel-core/src/storage/compactor.rs` & `retention.rs`
- `crates/parqtel-server/src/server.rs` & `tasks.rs`

**Design (keep it simple and conflict-free):**
1. **Compactor ownership mode:** In `server.rs`, when `role == NodeRole::Compactor` (which runs single-replica per bucket/prefix), pass a compactor-capable `OwnershipRegistry` (or `OwnershipRegistry::compactor()`) whose `may_retire()` returns `true` for adopted remote blocks, **while keeping `OwnershipRegistry::scoped()` for `NodeRole::Writer` and `NodeRole::Reader`**.
2. **WAL range handling on remote blocks (`stream_compactor.rs`):**
   - `merged_wal_range()` must not reject remote blocks on `--role=compactor` (where there is no local WAL, or when blocks come from different `writer` nodes).
   - Introduce an explicit mode or parameter (`wal_check: WalCheckMode::LocalWal | WalCheckMode::CatalogPublished`) so `--role=all` keeps strict local WAL commit checking, while `--role=compactor` treats blocks already published in the shared catalog as durable (`wal_range: None` on cross-writer merged outputs).
3. **Catalog retirement of superseded/expired blocks (`object_catalog.rs` & `tasks.rs`):**
   - Today `ObjectCatalog::publish(blocks, writer_lease)` only removes blocks where `block.writer == writer_lease`. When the compactor compacts `writer-0`'s L0s into an L1/L2 (or retention expires an old block), those source keys still carry `writer: Some("parqtel-writer-0")` and would stay orphaned in `manifest.json` forever.
   - Extend `ObjectCatalog::publish` (or add a dedicated `retire_keys: HashSet<String>` / `is_compactor: bool` parameter) so the compactor can atomically publish newly compacted blocks **and** remove the exact `superseded` / `expired` source keys it merged/deleted, while never removing active blocks belonging to writers that it did not touch.
   - Note: `NodeRole::Writer` must ignore `adopted` L1/L2 blocks in its local index (or let `OwnershipRegistry::scoped()` prevent writers from re-publishing or deleting compactor-produced blocks). Verify that a writer's next `catalog.publish` does not resurrect retired L0/L1 keys (i.e., `tasks.rs` must drop keys from the writer's local `BlockIndex` when they disappear from the remote manifest after being superseded/expired by the compactor!).

---

### Step 3 (R-3): Per-Writer Watermarks for Hot-Buffer Fan-Out

**Files:**
- `crates/parqtel-core/src/models/storage/mod.rs` (or `BlockMetadata` / `CatalogBlock`)
- `crates/parqtel-server/src/tasks.rs` (`spawn_catalog_sync_task`)
- `crates/parqtel-query/src/executor/mod.rs` & `crates/parqtel-query/src/remote.rs`
- `crates/parqtel-server/src/remote_buffer.rs`
- `crates/parqtel-server/src/handlers/internal.rs`

**Design:**
Option A (cleanest, zero extra RPCs):
1. Record `writer: Option<String>` on `BlockMetadata` (or maintain a per-signal `HashMap<String, i64>` of `writer_id -> max_end_timestamp_ns` updated during `spawn_catalog_sync_task` from `CatalogBlock.writer`).
2. Even simpler and decoupled from `writer_id` naming: on the **writer** inside `POST /internal/v1/buffer`, each writer already knows its **own** newest flushed block timestamp (`writer_flushed_watermark_ns` from its local `BlockIndex`). Have the writer filter `ts > writer_flushed_watermark_ns.min(request.since_ns)` (or let the reader pass `since_ns` per endpoint / let the writer clamp `since_ns` to its own `local_flushed_end_ns`!).
   - Wait — verify the edge case: if the reader has *not yet* adopted `writer-0`'s newly flushed block (up to `catalog_interval_secs` lag), `request.since_ns` (reader's known watermark for `writer-0`) is *lower* than `writer-0`'s `local_flushed_end_ns`, so using `min(reader_watermark_for_this_writer, writer_local_flushed_end_ns)` guarantees **zero gaps** during catalog sync lag AND **zero gaps** when `writer-1` flushes slower than `writer-0`!
   - Deduplication in `HttpWriterFanout` + `merge_remote_points` / log / trace mergers already collapses any overlap across the boundary. (Also verify log & trace executors deduplicate buffered vs scanned block rows across the flush boundary, not only metrics!)

---

### Step 4 (R-4 & R-5): Isolate Sharded Alert Evaluation, Fail Fast on Bad Secret Refs, Clean Repo

**Files:**
- `deploy/helm/parqtel/templates/` (`sharded-alert-evaluator.yaml` or `sharded-reader.yaml` + `values.yaml` + `values.schema.json`)
- `crates/parqtel-server/src/state.rs`
- Remove stale untracked `parqtel-server/data/`

**Changes:**
1. **Alert evaluator isolation in Helm:** Ensure `sharded-reader` (`Deployment` + HPA) defaults to `alert_evaluator = false`, and when `sharding.alertEvaluator.enabled: true`, render a dedicated single-replica `Deployment` (`replicas: 1`, `strategy: Recreate`, `--role=reader` with `PARQTEL__SERVER__ALERT_EVALUATOR=true`).
2. **Fail fast on broken `[alerting.routing]` secrets:** In `crates/parqtel-server/src/state.rs`, propagate `AlertDispatcher::from_config` errors as startup failure (`anyhow::Result` / `try_new`) rather than silently dropping `alert_dispatcher` to `None`, so misconfigured webhook/secret env vars fail loudly at boot.
3. **Cleanup:** Remove untracked `parqtel-server/data/` and ensure `docs/plan/` artifacts pass `make docs-check`.

---

## 3. Coding Agent Validation & Handover Prompt

Copy and send the prompt below to the coding agent to execute the fixes and prove correctness before declaring the task complete:

```text
Implement the remediations in docs/plan/sharding-remediation-and-validation-plan.md (R-1 through R-5).

Engineering & Quality Rules:
- Strictly obey #![forbid(unsafe_code)] and zero unwrap()/expect()/panic!() in non-test code.
- Keep functions small and single-purpose; reuse existing helpers rather than duplicating logic across signals (metrics/logs/traces).
- Do NOT break single-node (--role=all) behavior or local WAL recovery guarantees.
- Keep docs/operations/configuration.md, docs/operations/deployment.md, and docs/api/openapi.yaml in sync with any config/CLI/API changes.

Required Evidence-Based Validation (you MUST add/update automated tests for every item below and paste actual test & command outputs before claiming completion):

1. R-1 (Zero-Duplication OTel Routing):
   - Verify examples/agents/otel-collector-sharded.yaml uses the OTel Collector `load_balancing` exporter (NOT multi-exporter fan-out) with `traceID` for traces and `service` for metrics/logs.
   - Verify `helm lint` and `helm template` render the sharded writer headless service matching the collector DNS endpoint.

2. R-2 (Sharded Compaction & Retention End-to-End):
   - Add an integration test simulating a shared ObjectCatalog + ObjectBlockStore with 2 writers (`writer-0`, `writer-1`) and 1 compactor (`NodeRole::Compactor`):
     a) Writer-0 and Writer-1 each publish multiple L0 metric blocks, log blocks, and expired blocks to the shared S3/InMemory object store & catalog.
     b) Run the compactor's L0->L1 and L1->L2 compaction passes + retention pass.
     c) Assert the compactor actually produces compacted L1/L2 blocks in the object store, retires the superseded L0/L1 keys from `manifest.json`, deletes expired blocks, and preserves unexpired blocks.
     d) Run another catalog sync tick on Writer-0 and Writer-1 and assert neither writer resurrects retired/expired keys in `manifest.json`.

3. R-3 (Per-Writer Watermark / No Dropped Rows Across Skewed Writers):
   - Add an integration test in `parqtel-query` / `parqtel-server` with 2 writers where `writer-0` has flushed blocks up to `t = 1000` while `writer-1` has NOT flushed since `t = 200` and holds buffered points/logs/spans in `t = 300..900`.
   - Query the reader and assert 100% of `writer-1`'s buffered rows in `300..900` are returned alongside `writer-0`'s flushed rows, with zero duplicates when `writer-1` subsequently flushes.

4. R-4 (Sharded Alert Isolation & Config Fail-Fast):
   - Render `helm template` with `mode=sharded` and `sharding.alertEvaluator.enabled=true` and verify `PARQTEL__SERVER__ALERT_EVALUATOR=true` runs ONLY on the single-replica evaluator Deployment, never on the multi-replica/HPA reader Deployment.
   - Add a unit/integration test asserting startup fails fast (returns Err) when `[alerting.routing]` references an unresolved environment secret.

5. Full Verification Gate (must all exit 0 AFTER your final edit):
   - `make lint`
   - `make test`
   - `make docs-check`
   - `helm lint deploy/helm/parqtel`
   - `helm lint deploy/helm/parqtel -f deploy/helm/parqtel/ci/sharded-values.yaml`

Do not announce the task complete unless every check above passes after your final edit and you report the exact observed command outputs and test names.
```
