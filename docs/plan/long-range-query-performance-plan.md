# Long-Range Query Performance Plan

**Status:** Implemented (2026-11-28)  
**Target:** ≤ 5-second p99 for single-metric `query_range` over 1 day–7 days  
**Constraint:** No increase in steady-state storage footprint; compacted data must be smaller or equal

---

## 1. Findings — Where the Time Goes (Verified in Source)

### Finding 1: Block Explosion — No L2 Compaction

The streaming compactor merges L0 → L1 in **5-minute windows**
([`stream_compactor.rs:27`](../../crates/parqtel-core/src/storage/stream_compactor.rs#L27):
`LEVEL_ONE_WINDOW_NS = 5 * 60 * 1_000_000_000`).

While `m_l2_` prefixes are recognized in
[`index.rs:323`](../../crates/parqtel-core/src/storage/index.rs#L323) and
[`scanner/mod.rs:51`](../../crates/parqtel-core/src/storage/scanner/mod.rs#L51),
**no L1 → L2 merge pass exists anywhere in the codebase**.

| Query range | L1 blocks (5-min each) | Per-block cost |
|---|---|---|
| 6 hours | 72 | file open + footer parse + series-index load + row-group prune |
| 1 day | 288 | same × 288 |
| 7 days | 2,016 | same × 2,016 |

Each block open involves: `std::fs::File::open`, Parquet footer read (with page indexes),
`SeriesIndex` deserialization (zstd+base64 JSON, label interning, postings build), and
LRU eviction pressure on the 192 MiB footer cache
([`query.rs:26`](../../crates/parqtel-core/src/config/query.rs#L26)).
At ~2 ms per cold block open (measured in
[`block-pruning.md`](../../docs/performance/block-pruning.md)),
288 blocks = **~576 ms just on footer I/O**, before any data is decoded.

**Verdict: CONFIRMED — this is the primary bottleneck.**

### Finding 2: Silent `MAX_BLOCKS = 128` Truncation

[`scanner/mod.rs:75`](../../crates/parqtel-core/src/storage/scanner/mod.rs#L75):
```rust
const MAX_BLOCKS: usize = 128;
```

Applied via `.take(MAX_BLOCKS)` in
[`metrics.rs:315`](../../crates/parqtel-core/src/storage/scanner/metrics.rs#L315),
[`metrics.rs:367`](../../crates/parqtel-core/src/storage/scanner/metrics.rs#L367), and
[`logs.rs:317`](../../crates/parqtel-core/src/storage/scanner/logs.rs#L317).

At 5-minute L1 granularity: **128 blocks = 10 hours 40 minutes**. A 1-day query
silently drops the oldest 160 blocks (13 hours 20 minutes of data). A 7-day query
loses 93.6% of its range.

No warning, no error, no response header — the data simply does not appear.

**Verdict: CONFIRMED — this is a correctness bug for queries > ~10.5 hours.**

### Finding 3: 4-Slot Scan Semaphore Serializes Block Decoding

[`scanner/mod.rs:68`](../../crates/parqtel-core/src/storage/scanner/mod.rs#L68):
```rust
const MAX_CONCURRENT_BLOCK_SCANS: usize = 4;
```

The scan loop in `scan_filtered` (
[`metrics.rs:314–326`](../../crates/parqtel-core/src/storage/scanner/metrics.rs#L314-L326))
acquires a permit **per block**, spawns a `spawn_blocking` task, and the permit
is released when the task completes. With 128 blocks capped at 4 concurrent
scans, the scan serializes into ~32 sequential waves. If each block scan takes
~5 ms (series-index match + row-group prune + Arrow decode), that is
**128 × 5 ms / 4 slots = 160 ms** of scan time — acceptable for 128 blocks, but
the admission-wait overhead (lock contention on the semaphore) compounds under
concurrent queries.

The real cost is not 4 slots for 128 blocks — it is 4 slots for the **288–2,016
blocks that would exist if `MAX_BLOCKS` were lifted without L2 compaction**.

**Verdict: CONFIRMED — not the primary bottleneck today (masked by
`MAX_BLOCKS = 128`), but becomes critical once the cap is raised or L2 compaction
reduces block counts.**

### Finding 4: Compaction Throughput Cannot Keep Up Under Load

[`stream_compactor.rs:31–33`](../../crates/parqtel-core/src/storage/stream_compactor.rs#L31-L33):
```rust
const MAX_NORMALIZATIONS_PER_PASS: usize = 1;
const MAX_LEVEL_MERGES_PER_PASS: usize = 2;
```

One pass runs every `compaction_interval_secs` (default 300s =
[`storage.rs:67`](../../crates/parqtel-core/src/config/storage.rs#L67))
and needs 2 of the 4 scan slots
([`stream_compactor.rs:1169`](../../crates/parqtel-core/src/storage/stream_compactor.rs#L1169)).
Under query load those slots may not be free, deferring the pass entirely.
Result: L0 blocks accumulate, increasing per-query block counts within even a
6-hour window.

**Verdict: CONFIRMED — contributes to block accumulation; fix is secondary to L2.**

---

## 2. Confirmed Fix Plan

### Fix 1 (P0): L1 → L2 Tiered Compaction

**What:** Add a second compaction tier that merges 5-minute L1 blocks into
**2-hour L2 blocks** (`m_l2_` prefix, already recognized by the scanner and
index).

**Block count after compaction:**

| Query range | L1-only (today) | With L2 (2h windows) | Reduction |
|---|---|---|---|
| 6 hours | 72 | 3 | 24× |
| 1 day | 288 | 12 | 24× |
| 7 days | 2,016 | 84 | 24× |

**Storage impact:** L2 blocks contain exactly the same rows as their L1 sources
(no downsampling), just fewer files. Zstd compression is more effective on larger
files (better dictionary utilization), so total bytes on disk will be **equal or
smaller**. The 5-minute grace period (`SOURCE_DELETE_GRACE`) already handles
source cleanup.

**Implementation (in `stream_compactor.rs`):**
1. After the existing L0 → L1 pass, add an L1 → L2 pass using the same
   streaming k-way merge (`MAX_MERGE_FAN_IN = 8` batches of L1 blocks covering
   a 2-hour window, identified by `start_timestamp_ns` alignment).
2. L2 output carries `parqtel.compacted_sources` listing its L1 sources.
3. Reconcile drops superseded L1 blocks after the grace period.
4. The L2 pass is bounded: at most 2 L2 merges per cycle, 2 scan slots required.
5. Future option: an L2 → L3 pass (24-hour windows) for 7-day+ ranges, reducing
   84 blocks to 7.

**Why this hits the 5-second target:**
- 12 blocks for a 1-day query × ~2 ms footer open = **24 ms** (down from 576 ms).
- Series-index match + row-group prune + Arrow decode at ~5 ms/block = **60 ms**.
- Total scan: **~84 ms** — well within 5 seconds even with executor overhead.

### Fix 2 (P0): Raise `MAX_BLOCKS` and Add Explicit Truncation Warning

**What:** Replace the hardcoded `MAX_BLOCKS = 128` with a configurable
`query.max_scan_blocks` (default `1024`) in
[`QueryConfig`](../../crates/parqtel-core/src/config/query.rs).

When the block count exceeds the limit, **return a response header**
`X-Parqtel-Truncated: true` and a `warnings` field in the JSON response body
(matching the Prometheus API convention) rather than silently dropping data.

With L2 compaction in place, 1024 blocks covers **85 days** at 2-hour granularity —
no truncation for any reasonable dashboard range.

### Fix 3 (P1): Configurable Scan Concurrency

**What:** Replace `const MAX_CONCURRENT_BLOCK_SCANS: usize = 4` with
`query.max_concurrent_scans` in `QueryConfig`, defaulting to
`min(num_cpus, 8)`.

**Why:** On a 4-core UAT pod, 4 slots is correct. On an 8- or 16-core
production node, 4 slots leaves 50–75% of CPU idle during a large scan. The
semaphore is initialized once at process start
([`scanner/mod.rs:82–84`](../../crates/parqtel-core/src/storage/scanner/mod.rs#L82-L84)),
so making it configurable is a one-line `LazyLock` change.

### Fix 4 (P1): Background Compaction Uses Its Own Scan Budget

**What:** Give compaction its own semaphore (like
`background_admission()` for alerts) instead of contending for the query pool's
4 slots. This prevents query load from starving compaction and prevents
compaction from starving queries.

### Fix 5 (P2): Prefetch Block Footers Ahead of Scan Slots

**What:** In `scan_filtered` and `scan_filtered_limited`, split the scan loop
into two phases:
1. **Prefetch phase** (no scan slot needed): `open_block` for all candidate
   blocks concurrently (bounded by a separate prefetch semaphore, e.g., 16).
   This populates the footer cache.
2. **Decode phase** (scan slot acquired): `spawn_blocking` with a cached footer
   (cache hit guaranteed).

Today, `open_block` runs inside the `spawn_blocking` task that holds a scan
slot. A cold footer load (file open + read + decompress + parse) holds the slot
for ~2 ms without doing any CPU decode work. With 128 blocks and 4 slots, that
is 128 × 2 ms / 4 = 64 ms of wasted slot time. Prefetching eliminates this.

---

## 3. What This Plan Does NOT Include (And Why)

| Omitted | Rationale |
|---|---|
| **Pre-aggregated rollups / downsampling** | Adds write-path complexity, a second schema, and a query planner that selects raw vs. rolled-up data. L2 compaction alone hits the 5-second target for 7-day queries; rollups are a future optimization if the target moves to sub-second. |
| **Columnar projections per query step** | The series-index path already projects to 4 columns (`INDEXED_SCAN_COLUMNS`) and skips `labels`, `metric_name`, `service_name`. Further projection (e.g., skipping `value_int` when only `value_float` is used) saves <5% and adds fragility. |
| **Query-level caching / materialized views** | Adds stale-data risk and cache-invalidation complexity. Not needed to hit 5 seconds. |
| **Parallel block reads from S3** | Relevant only for the horizontal-scalability plan's `--role=reader`. Local-disk queries hit the 5-second target with L2 compaction alone. |

---

## 4. Memory Efficiency & Production Sizing (10K–15K metrics/s + 100K logs/m)

### Why 2-Hour L2 Blocks Do NOT Increase Ingest Memory
- **L2 compaction is disk-to-disk, not an in-memory buffer.** `stream_compactor.rs` reads already-flushed L1 files from disk using a streaming k-way merge (`MERGE_BATCH_ROWS = 8192` rows per batch per source — ~65K rows total across 8 sources, a few MB in RAM), writes one L2 file, and deletes the L1 sources after `SOURCE_DELETE_GRACE`.
- **Ingest memory is bounded by row caps, not `block_duration_secs`:** At 15K metrics/sec and `storage.max_rows_per_block = 500_000`, metric blocks flush every **~33 seconds**. At 100K logs/min (~1,667/sec) and `logs.max_rows_per_block = 200_000`, log blocks flush every **~2 minutes**.
- **Query selectivity is preserved on L2 blocks:** Three pruning layers ensure an L2 block decodes the same rows as an L1 block for narrow queries:
  1. Row-group `timestamp_ns` min/max pruning (`pruning.rs::row_groups_in_range`).
  2. Parquet page-level `ColumnIndex` pruning (`pruning.rs::page_ranges_in_time`).
  3. Per-block `SeriesIndex` row selection over 4 columns (`INDEXED_SCAN_COLUMNS` in `series_index.rs` / `metrics.rs`).
- **Footer cache efficiency improves:** 84 L2 footers (7 days) take less total footer cache (~17 MB est.) than 2,016 L1 footers (~30 MB est.).

### Recommended Single-Node Sizing (Continuous Dashboards, 7-Day Retention)

| Resource | Request | Limit | Rationale |
|---|---|---|---|
| **CPU** | **4 vCPU** | **6–8 vCPU** | ~17K combined rows/s ingest + zstd flushes every 33s/2m + L0→L1→L2 compaction + up to 8 concurrent dashboard scans. |
| **Memory (RAM)** | **4 GiB** | **6–8 GiB** | ~0.8–1.1 GiB baseline + ~1.0–1.5 GiB bounded buffer/flush + ~0.5–1.5 GiB `LabelInterner` (at ≤ 578K–1M active series, measured in `performance-sizing.md`) + 512 MiB footer cache + query headroom. Use **8 GiB** if active series > 500K. |
| **Disk** | **500 GiB** | **NVMe / gp3 (≥ 3,000 IOPS)** | Derived estimate for 7d zstd Parquet retention (~1.3B metrics/day + ~144M logs/day) + WAL + 2× compaction scratch headroom. |

### Recommended Production Config Knobs

```toml
[storage]
max_rows_per_block = 500000          # Flush metrics every ~33s at 15K/s (bounds flush RAM)
compaction_interval_secs = 300

[logs]
max_rows_per_block = 200000          # Flush logs every ~2m at 100K/min

[ingest]
buffer_max_points = 2000000          # ~2m pre-flush queryable buffer; WAL covers durability
buffer_max_bytes = 1073741824        # 1 GiB cap on MemoryBuffer
label_interner_capacity = 2097152    # Must be >= 2x active series count to avoid RSS blowup

[query]
footer_cache_bytes = 536870912       # 512 MiB so 7d L2 footers + log indexes stay warm
max_concurrent_scans = 8             # Matches 8-core CPU limit (Fix 3)
max_scan_blocks = 1024               # Covers >7d cleanly without truncation (Fix 2)
```

*(If ingest or concurrent dashboard traffic outgrows one node, see [horizontal-scalability-plan.md](horizontal-scalability-plan.md) for splitting Writer, Reader, and Compactor pods.)*

---

## 5. Time Budget Breakdown (1-Day Query, Post-Fix)

Assuming: 1 metric, 1 service, 2-hour L2 blocks, local NVMe, 8-core node.

| Phase | Blocks | Per-block | Concurrency | Wall time |
|---|---|---|---|---|
| Footer open (cached after first query) | 12 | 2 ms cold / 0.01 ms warm | 8 (prefetch) | **3 ms cold / 0.12 ms warm** |
| Series-index match + row-group prune | 12 | 0.5 ms | 8 (scan slots) | **0.75 ms** |
| Arrow decode (pruned row groups only) | 12 | 3 ms | 8 (scan slots) | **4.5 ms** |
| Executor: series grouping + eval | 1 | — | 1 | **~5 ms** |
| **Total** | | | | **~13.4 ms cold / ~10.4 ms warm** |

For a 7-day query with 84 L2 blocks: **~75 ms cold / ~55 ms warm**.

Both are **well under the 5-second target**.

---

## 6. Implementation Order

| Priority | Task | Files | Depends on |
|---|---|---|---|
| **P0-A** | L1 → L2 compaction pass | `stream_compactor.rs`, `index.rs` | — |
| **P0-B** | Configurable `MAX_BLOCKS` + truncation warning | `scanner/mod.rs`, `config/query.rs`, `handlers/query/` | — |
| **P1-A** | Configurable `MAX_CONCURRENT_BLOCK_SCANS` | `scanner/mod.rs`, `config/query.rs` | — |
| **P1-B** | Dedicated compaction scan budget | `scanner/mod.rs`, `stream_compactor.rs` | P1-A |
| **P2** | Footer prefetch ahead of scan slots | `scanner/metrics.rs`, `scanner/logs.rs` | P1-A |

### Validation per task

- **P0-A:** Unit test: write 24 L1 blocks covering 2 hours → compact → assert 1 L2 block
  with all rows, `m_l2_` prefix, `parqtel.compacted_sources` footer, and L1 sources
  deleted after grace period. Query correctness: `indexed_scan_equals_unindexed_scan`
  still passes over L2 blocks.
- **P0-B:** Unit test: 200 blocks, `max_scan_blocks = 50` → response contains
  `warnings: ["scan truncated to 50 of 200 blocks"]`.
- **P1-A/B:** Integration test: concurrent queries + compaction cycle → assert neither
  starves the other (both complete within timeout).
- **P2:** Benchmark: 100-block scan with cold footer cache, before/after prefetch →
  measure admission-wait reduction.

All tasks: `make lint && make test && make docs-check`.

---

## 7. Implementation Notes (2026-11-28)

| Task | Landing point | Behaviour |
|------|---------------|-----------|
| P0-A | `crates/parqtel-core/src/storage/stream_compactor.rs` | `LEVEL_TWO_WINDOW_NS` (2 h) and `MAX_TIER_TWO_MERGES_PER_PASS` (2); the L2 pass runs right after L0 → L1 in `compact_metrics_levels_once`, writes `m_l2_` blocks with the `parqtel.compacted_sources` footer, and shares the 16 M-row pass budget. |
| P0-B | `config/query.rs`, `scanner/`, `handlers/query/` | `query.max_scan_blocks` (default 1024). A truncated scan appends `scan truncated to N of M blocks` to `warnings`, sets `X-Parqtel-Truncated: true`, and reports `scanned_blocks`/`truncated_blocks`. |
| P1-A | `config/query.rs`, `scanner/mod.rs` | `query.max_concurrent_scans` (default `min(cpus, 8)`); `Scanner::configure_limits` installs the process-wide budget once. |
| P1-B | `scanner/mod.rs`, `storage/stream_compactor.rs` | `query.compaction_scan_slots` (default 2) gives compaction its own semaphore, so background merges never queue behind a query. |
| P2 | `scanner/metrics.rs`, `scanner/logs.rs` | `prefetch_block_footers` warms up to 16 footers ahead of slot acquisition, skipping cached blocks and single-block scans. |

Tests: `tier_two_compacts_one_completed_window_into_a_single_block`,
`tier_two_skips_window_containing_now`, `tier_two_second_pass_is_a_noop`,
`scan_prefetches_cold_footers_and_returns_the_same_points`,
`limited_scan_prefetches_cold_footers`,
`log_scan_prefetches_cold_footers_without_changing_results`,
`single_block_scan_skips_prefetch`.

