# Must-fix and should-fix implementation plan

## Release order

Start with WAL recovery. Do not ship replay alone: the first release gate also requires truthful index receipts, frame-aligned live writes, correct object-store startup, and the additional P1 blockers below. Otherwise startup can lose rows, accepted rules can advance without durable output, or scans can omit remote blocks. The original nine must-fix workstreams remain; the full review also identified four omitted release blockers and five should-fix workstreams. Keep existing WAL framing, Parquet and sidecar formats, sampling policy, and query defaults. Do not change retention policy, introduce a new storage service, or retroactively deduplicate historical data by value.

## 1. Recover from original WAL positions

**Start here.** [Recovery](../../crates/parqtel-server/src/recovery.rs) currently reads an entire segment as JSON values and sends it back through live ingestion. That appends fresh records and lets current admission, sampling and derived metric generation change what recovery restores. [WAL framing](../../crates/parqtel-core/src/wal.rs) already has the original offsets and CRC, but the current reader conflates corruption and an incomplete tail.

1. Start with a restart fixture that writes accepted metrics, logs and spans, including two legitimate identical observations. Record the old frame positions. The regression must compare recovered rows, file sizes/positions and the checkpoint, not just a replay counter.
2. Before opening append handles or starting ingest, retention, compaction, rollups or periodic catalog work, resolve storage (item 8), load trustworthy metadata, and inventory the WAL of each enabled signal. Metrics and traces use `ingest.wal_enabled`; logs use `ingest.log_wal_enabled`. Reader and compactor roles do not modify WAL. Use a stable input inventory and keep runtime maintenance behind the recovery barrier.
3. Stream typed, CRC-verified frames on bounded blocking work. Track the previous complete frame end and each original end. Do not use an empty segment's `position()` as coverage when an append rolls the file. Verify checkpoint and range boundaries; distinguish absent checkpoint from malformed checkpoint. Trim only a physically incomplete trailing header or payload in the newest segment. A complete bad CRC, valid-CRC invalid record, invalid offset, or missing uncommitted segment stops startup with the signal, segment and offset. No pruning or advance across the error.
4. Merge trusted `(from, to]` intervals once per signal and walk them with the frame cursor. Skip fully covered frames, including durable islands beyond a gap; reject partial frame coverage. A local file must be complete and readable. For remote storage, check the authoritative object and its ownership/publication state. Do not use adopted or mixed-writer compaction ranges as proof for this node's WAL. Same numeric position on two writers is not the same record.
5. Batch contiguous uncovered frames up to row and byte targets, closing each batch at a covered island. Write via the existing block encoders, with original WAL coverage in the footer. No live append, series admission, log pipeline, trace sampler or RED bridge. Never split one frame across separately acknowledged blocks. Allow one valid legacy oversized frame as its own replay unit, using bounded decode/row-group staging; reject corrupt lengths without allocating from the claimed length. For new writes, split oversized metric requests into frame-aligned chunks before rotation under the existing acceptance order. This is the necessary part of item 4 for the first release.
6. Persist block and index via item 2 before advancing the contiguous checkpoint; sync the checkpoint before unlinking strictly older, fully covered segments. Reopen append at the actual end without reusing offsets. A second restart with no new writes must not add blocks, rows or WAL bytes. Keep `none`, `interval`, and `always` append guarantees; syncing replacement blocks and checkpoints must not weaken any mode.

**Legacy preflight:** An untagged block or a tagged last fragment from an old inline split is not proof that its whole frame is durable. Neither row count nor timestamp bounds prove identity. Flag ambiguous volumes before cutover. Keep the WAL and blocks; require an operator to reconcile from an independent copy or verified provenance. Do not silently prune, replay over ambiguous rows, or promise repair for missing historical input.

**Gate:** Cover clean start, disabled WAL, one signal failing while the other two remain intact, rollover/empty tail, torn final frame, complete bad CRC, invalid payload, missing segment and valid legacy oversized frame. Inject a crash after local rename, remote upload, sidecar save and checkpoint (before unlink). Cover a failed earlier block with a durable later block, then restart twice. Assert same rows, same original coverage and no derived RED or re-sampling. Use `crates/parqtel-core/src/wal/tests.rs`, `crates/parqtel-server/src/recovery.rs`, and the ingest WAL tests.

## 2. Make flush receipts mean durable

[The index task](../../crates/parqtel-server/src/tasks.rs) acknowledges even if [sidecar persistence](../../crates/parqtel-core/src/storage/persist.rs) fails. Timer and immediate writes can race on the dirty bit and temp path. [Serial flush](../../crates/parqtel-ingest/src/service/serial.rs) can commit beyond an earlier failure; [metric flush](../../crates/parqtel-ingest/src/service/flush.rs) can retire rows after a receipt timeout.

- Define one receipt used by recovery and all three live writers: success covers an explicit index generation and block/WAL range. A closed channel, timeout or save failure is not success. A timeout is an unknown outcome; recover from verified state, not by blindly writing a second block.
- Give each signal one persistence owner. Coalesce timer, flush, catalog and shutdown saves behind it. Capture a generation under the lock; serialize and write off the hot lock on bounded blocking work. Acknowledge only generations actually captured and persisted. A concurrent edit schedules the next generation. Keep label-value sidecar and index from the same snapshot; reconcile a mismatched rebuildable cache after a crash between files.
- Establish the order: complete and sync the local block (including directory entry), or confirm the immutable object upload; durably save discovery metadata; then save and sync the WAL checkpoint before pruning. For split roles, include the catalog CAS when it is the reader's discovery path. Coalesce remote acknowledgments rather than adding a CAS per row. Exclude sources with unsettled WAL ownership from retirement, or preserve verifiable provenance through the catalog replacement; use exclusion for this release.
- Advance the checkpoint through successful contiguous ranges only, with one monotonic checkpoint owner per signal. Later success cannot cross a failed earlier range. Retain the WAL and gate admissions when an unrecoverable flush failure would otherwise create an unbounded backlog. Report failures and shutdown drain results. Do not treat readable-in-memory metadata as durable.

**Gate:** Deterministic barriers for timer versus explicit receipt, save/rename failure, closed receipt, timeout, B succeeding before A, checkpoint write failure, and restart after a persisted block but before commit. Assert no lost rows, checkpoint never regresses or crosses a hole, and multiple waiters can share one save.

## 3. Bound metric flush and RED staging

[Metric rotator](../../crates/parqtel-ingest/src/service/rotator.rs) drains a bounded channel into tasks waiting for permits; queued writers then escape the bound. Inline fallback escapes it too. [Trace ingest](../../crates/parqtel-ingest/src/service/traces.rs) sends RED to an unbounded queue before trace acceptance.

- Reserve from `ingest.max_inflight_flushes` **before** swapping or sealing shards. Count queued, encoding and receipt-pending blocks against the same limit; charge their rows against the admission budget until released. Remove the extra inline path for WAL-backed flushes. Keep WAL-off synchronous mode. On saturation, keep the active writer within its cap and apply backpressure before accepting new WAL work. Do not hold a lock the completion path needs while waiting for capacity.
- Bound RED by in-flight batches and their memory, not just item count. Reserve capacity before derivation. Derive from the pre-sampling population as today, but transfer the reserved payload only after trace acceptance. On saturation, use retryable pre-acceptance backpressure through existing HTTP/gRPC error mappings. Do not return a retryable trace response after acceptance because RED failed. Keep RED best-effort across process crashes; expose downstream failures rather than silently dropping them or endlessly retrying an ambiguous append.

**Gate:** Stall encoder/index and RED consumer independently. Assert held jobs and rows stay bounded, no extra inline encode, rejection adds no WAL rows, and resume produces RED only for accepted requests. Test a sampled-out trace that still contributes RED and verify shutdown under saturation.

## 4. Retire exactly the live rows a block owns

[Buffer](../../crates/parqtel-core/src/buffer.rs) retires log/trace prefixes by count after eviction may have removed some of that prefix. Metric cap checks can race outside the lock that orders acceptance.

- Reserve incoming plus active/staged capacity in the acceptance critical section. Assign monotonic row or batch identities in the existing writer order. Keep metric epochs where they identify complete owned ranges; use explicit ranges for logs/spans. Retire only the intersection with rows actually in the buffer, never the next `row_count` rows. Do not use timestamps as identity: late arrivals and equal timestamps are valid.
- Preserve the documented buffer policies: a cache rejection or eviction can affect live visibility without undoing accepted storage writes. Distinguish that from rejecting an ingest request because its writer budget is full. Verify this boundary for `RejectNew` and `DropOldest`; do not quietly turn buffer policy into a new API admission policy.
- Partition live oversized metric requests in one forward pass. Each block owns whole frames, without repeated tail copies. Hand off from buffer to indexed reads only after the block is readable and receipt is successful. Coordinate the query snapshot with the handoff so a racing read does not see neither or both copies. Release failed job resources without retiring its live rows or advancing its WAL coverage.

**Gate:** Evict part of A, accept B, then complete A; B remains visible. Repeat for skipped admission, late timestamps, competing producers at the cap, out-of-order receipts, failed receipts and a request larger than a block. A query paused across publication returns each accepted visible row once.

## 5. Fix interval lookup before trusting rollups

[BlockIndex](../../crates/parqtel-core/src/storage/index.rs) orders by start time but partitions on end time, which is not monotonic. [Rollups](../../crates/parqtel-core/src/storage/rollup.rs) can seal hours without all their sources and then release the raw retention hold.

- Bound candidates with the monotonic start order (`block.start <= query.end`), then check inclusive end overlap and existing signal/metric hints. Keep empty metric names as unknown. Apply scan limits after overlap filtering. Start with this correct baseline; add a cached interval accelerator only if the focused benchmark shows it is necessary.
- Make a failed or incomplete source scan ineligible to seal or release a retention hold. Use the same overlap contract for metrics, logs and traces. Audit existing sealed windows before enabling retention on a canary. Rebuild only windows with provably complete sources under an approved repair. If raw data expired, mark the window unverifiable instead of overwriting it with a partial rebuild.

**Gate:** Compare index results with a linear oracle for nested/reversed ends, touching endpoints and unknown metric metadata. Seed a long raw block starting before the hour; verify exact hourly and daily aggregates and the retention hold under both complete and failed scans.

## 6. Scan overlapping PromQL selectors once

[Selector collection](../../crates/parqtel-query/src/executor/series.rs) emits every leaf. [The metric loader](../../crates/parqtel-query/src/executor/metrics.rs) loads each leaf into the same dataset, so `sum(m) + sum(m)` can count each input twice within each leaf.

- Canonicalize identical matcher sets without changing absent-label or regex semantics. Group distinct selectors for the same metric, use the OR of their exact predicates for physical reads, and record membership per selector. Share sample storage; maintain each selector's deterministic series cap and totals instead of clipping the union at a single cap. Preserve selector offset and lookback evaluation and existing per-metric raw/rollup eligibility.
- Apply the expression-wide `query.max_raw_samples` contract to the physical union, including buffered samples, and fail on over-budget instead of returning partial data. Do not deduplicate real observations by labels and timestamp. Keep independent storage windows when a combined window would fetch unrelated rows.

**Gate:** Assert result values and physical reads for repeated, overlapping and disjoint selectors. Include missing labels, numeric/native histograms, equal timestamps, deterministic caps, offsets, lookback and mixed raw/rollup paths. Compare local, buffered and remote inputs; assert the configured budget error at its boundary.

## 7. Filter before limiting; preserve pipeline order

[Trace search](../../crates/parqtel-query/src/executor/traces.rs) caps candidate disk rows before applying span predicates. [ParqtelQL](../../crates/parqtel-query/src/executor/pipeline.rs) pushes the first filter and hoists correlation across other stages.

- Prepare trace filters once; evaluate them while scanning disk, live and remote spans, before result limiting. Preserve direct trace-ID pruning. Use bounded newest-K selection with a deterministic tie-breaker. Keep a separate physical work cap and report incompleteness via the existing truncation warning/header pattern, independently of whether more matches than the requested result limit were found. Do not label block-overlap metadata or a partial match count as an exact query-range count.
- Execute ParqtelQL stages in written order. Push only leading raw-field predicates whose meaning is unchanged by source decoding. Do not move a filter or `correlate` across `parse`, `limit` or another semantic barrier. Bound materialization and correlation work across all signals; fail explicitly at the budget rather than returning partial aggregates. Keep existing correlation matching rules.

**Gate:** Place a rare matching span after more than 10,000 non-matches, then compare newest-K across overlapping blocks and live/remote inputs. Test partial scan warnings and smaller result limits separately. Contrast `parse | filter` and `limit | filter` with the opposite order; include correlation order and a budget failure before aggregation.

## 8. Fix split-role storage initialization and compaction

[Main](../../crates/parqtel-server/src/main.rs) reconciles before [AppState](../../crates/parqtel-server/src/state.rs) attempts to install the backend. [BlockStore](../../crates/parqtel-core/src/storage/block_store.rs) can already have installed the local default. [Stream compaction](../../crates/parqtel-core/src/storage/stream_compactor.rs) opens a remote source through the store, then reopens its group/provenance data by logical local path.

- **8a, first WAL gate:** Resolve the configured backend once before reconciliation and role dispatch. Fail enabled remote initialization or required read/publish checks before serving; do not silently fall back. Preserve valid local configurations and CLI command intent; do not give a read command publication rights. Initialize catalog and ownership from the same configuration. Make a failed backend install explicit. Use scoped backend handles for touched source/recovery code or process-isolated startup tests; do not undertake a global dependency injection rewrite.
- Read the authoritative manifest before recovery decisions. Validate acknowledged objects by key, signal, ownership and real remote presence, not cache existence. Treat unknown HEAD errors as failures, not absence. A provably unpublished stage contributes no coverage: recover its original frames or finish publication under its existing immutable identity, never both. Never republish a retired key from stale local state. If existing metadata cannot distinguish a retired object from an unpublished stage, stop on that ambiguity; fix the reconciliation ordering, not by guessing or adding a second publish journal.
- **8b, compactor:** Use the backend-opened source (or a backend handle) for every input read, including row groups and compacted ancestry. Keep output staging local, then publish through the backend. Preserve owner checks, grace periods and atomic catalog publication with source retirement. Do not turn a cross-writer merged range into recovery proof.

**Gate:** With separate data/cache directories and an in-memory object-store backend, boot a writer with pending WAL and a reader that sees recovered data via the catalog. Simulate invalid config and remote operation failure without local fallback. Exercise staged-but-unpublished, uploaded-before-catalog, and retired keys on reboot. Compact two remote-only writer blocks and verify exact reader results before and after catalog cutover.

## 9. Make alert updates atomic and batch persistence

[AlertStore](../../crates/parqtel-alert/src/store/alert_store.rs) takes two locks in opposite orders and rewrites a full JSON snapshot per save under a read lock. [The evaluator](../../crates/parqtel-alert/src/evaluator/engine.rs) and [operator handlers](../../crates/parqtel-server/src/handlers/alerts.rs) can overwrite another transition using stale copies.

- Put instances and fingerprint lookup under one lock. Make transitions atomic at that seam or revalidate a version after asynchronous evaluation. Keep notification I/O outside it. Preserve existing state transitions and dispatch semantics.
- Use one ordered generation-based persistence owner per source file. Batch evaluator changes per tick, capture a coherent snapshot, and serialize/write on bounded blocking work without the state lock. Atomically replace and sync the existing `alerts.json`; no new snapshot format. A newer generation cannot be overwritten by an older one. An operator ACK/resolve succeeds only when the generation containing it is durable. Surface failures, bound queued work and drain on shutdown.

**Gate:** Race evaluator and operator changes with controlled barriers. Assert neither loses a valid transition, a blocked save does not block reads, many changed series use one tick snapshot, write failure does not acknowledge success, and restart retains acknowledged state and reads existing JSON.

## Additional release blockers from the full review

These P1 findings were absent from the original nine-item list. Include them before calling the release plan complete; do not defer them as should-fix work.

### A. Reject pipeline routes without a destination

[The compiler](../../crates/parqtel-pipeline/src/pipeline/compile.rs) accepts `route` and `route_to`, but [the executor](../../crates/parqtel-pipeline/src/pipeline/stage.rs) handles `RouteTo` as `Drop`. Live log ingest uses this executor, so accepted configuration can discard matching logs.

- Reject unsupported route stages during YAML and API compilation. Keep explicit `drop` behavior unchanged. Do not invent a routing destination as part of this fix.
- **Gate:** Compile each route spelling through both entry points and require a validation error. Verify explicit `drop` still drops and ordinary pipeline logs still persist.

### B. Commit recording-rule outputs atomically and retry idempotently

[The live sink](../../crates/parqtel-server/src/ruler.rs) currently uses `try_send`; queue admission is not ingest success. [Metric ingest](../../crates/parqtel-ingest/src/service/metrics.rs) may drop points at the series cap while returning `Ok`, or return `Err` after earlier metrics in the same batch were already written. [The evaluator](../../crates/parqtel-pipeline/src/ruler/evaluator.rs) logs sink errors but returns success, so [the scheduler](../../crates/parqtel-pipeline/src/ruler/scheduler.rs) advances `last_eval`. Shutdown saves that timestamp before aborting the queue consumer.

- Give each rule evaluation a stable batch identity. Require all-or-nothing batch admission before writes, then a receipt for the complete durable output; a partial series-cap drop or partial ingest is failure, not success. Do not advance `last_eval` on enqueue, partial acceptance, or unknown receipt outcome.
- Retry with the same identity. The storage path must return the prior receipt for a duplicate batch and retain deduplication state across the crash window where output committed but `last_eval` did not. Keep the idempotency record until scheduler progress is durable. Do not deduplicate by labels and timestamp; distinct real samples may share both.
- First prove an existing idempotency mechanism covers this crash window. If none exists, design the smallest durable batch-id deduplication seam before implementing retries. Until it exists, fail closed on ambiguous outcomes and narrow the exactly-once claim; never advance progress or claim each output exists exactly once.
- Drain accepted batches before persisting shutdown progress. Keep the work bounded and propagate sink, admission and durability failures to the scheduler.
- **Gate:** Saturate the queue, hit the series cap, fail a later metric after an earlier metric is stored, and inject crashes before commit, after commit but before progress save, and after progress save. Restart and retry with the same identity; assert complete output exactly once, no checkpoint past an incomplete batch, and no lost accepted output.

### C. Prevent receiver head-of-line blocking and premature notification

[The dispatcher](../../crates/parqtel-alert/src/dispatcher/mod.rs) awaits receiver enqueue serially; a full [worker queue](../../crates/parqtel-alert/src/dispatcher/worker.rs) can delay healthy receivers. [Group state](../../crates/parqtel-alert/src/dispatcher/group.rs) marks a batch notified before queue admission.

- Reserve each receiver's bounded queue without waiting on the shared tick. Keep a rejected batch pending under existing group limits; mark it notified only after successful admission. Keep network delivery outside the dispatcher lock.
- **Gate:** Fill one receiver queue and prove a healthy receiver gets the same tick's batch. Verify rejected batches remain pending, then deliver once after capacity returns.

### D. Coalesce and safely stream cold object-cache fills

[BlockStore](../../crates/parqtel-core/src/storage/block_store.rs) can fetch the same cold object concurrently into one temporary path. A losing rename can surface as a missing block, which the scanner may skip.

- Coalesce cache fills by object key. Stream each download into a unique temporary file, then atomically publish the completed cache entry outside eviction. Propagate incomplete fetch or rename errors; never treat a failed cache race as a missing block.
- **Gate:** Concurrently open one cold key and assert one fetch plus identical rows for every caller. Inject partial reads, rename loss and process interruption; reopen successfully or return an error without a partial cache hit.

## Should-fix optimization wave

Schedule these after the release blockers above and the original WAL/data-safety gates. Each change needs a before/after measurement; correctness and query results must remain identical.

### 10. Bound retained metric scan plans

[The metrics scanner](../../crates/parqtel-core/src/storage/scanner/metrics.rs) releases scan permits after planning but retains opened files and footers until the value pass. With wide concurrent queries, descriptors scale with queries multiplied by planned blocks.

- Keep compact block identity and required statistics in each plan, not open readers. Reopen under scan admission for the value pass; if source identity changed or disappeared, replan rather than reading stale state.
- **Gate:** Run concurrent wide queries near `query.max_scan_blocks`. Assert bounded open descriptors, stable series selection and exact results when a planned source is retired or replaced between passes. Measure peak descriptors and latency.

### 11. Skip unchanged object-catalog writes

[Catalog sync](../../crates/parqtel-server/src/tasks.rs) can issue compare-and-swap even when membership is unchanged; [the catalog](../../crates/parqtel-core/src/storage/object_catalog.rs) rereads and serializes the shared manifest for each attempt.

- Compare the desired snapshot with the authoritative snapshot and skip the CAS only when identical. For changed snapshots, retain every existing key and apply only intended additions or retirements; do not let the optimization drop peer entries.
- **Gate:** An idle writer with retained blocks issues no manifest PUT/CAS. New blocks, peer additions and compactor retirements still converge under concurrent writers. Measure manifest reads, serialization and writes per idle interval.

### 12. Report dataset storage statistics truthfully

[The stats handler](../../crates/parqtel-server/src/handlers/misc.rs) filters per-block `label_values`, but [the index](../../crates/parqtel-core/src/storage/index.rs) drains those values into a global dictionary. [The MCP handler](../../crates/parqtel-mcp-parqtel/src/handlers.rs) forwards the incorrect dataset count.

- Preserve compact service-to-block membership in index metadata and use it for dataset-scoped counts. For legacy metadata without membership, report unavailable rather than zero. Keep global label-value cardinality semantics unchanged.
- **Gate:** Compare counts for two services across index save/reload and catalog adoption. Verify legacy indexes return unavailable, not a false zero. Confirm MCP exposes the same result as HTTP.

### 13. Coalesce embedded-console overview refreshes

[The console](../../crates/parqtel-server/src/ui.html) can start another multi-request Overview refresh from timer or visibility events while the prior refresh is still running. Separate alert and label pollers also duplicate Overview requests.

- Allow one Overview refresh in flight; coalesce overlapping triggers into at most one follow-up refresh. Share alert and label results across pollers where the same snapshot and freshness suffice. Preserve stale-result protection and per-view behavior.
- **Gate:** Delay a response past the refresh interval and fire visibility changes. Assert bounded concurrent requests, eventual latest data and no stale overwrite. Verify tab switching and hidden-tab polling remain correct in a browser.

### 14. Make live log/span head eviction proportional to removed rows

[The shared buffer](../../crates/parqtel-core/src/buffer.rs) removes `Vec` prefixes with `drain`, shifting the retained suffix. First land item 4's exact row-ownership fix; then benchmark a deque or ring representation rather than combining data-structure and correctness changes.

- Preserve order, eviction policy and bounded capacity. Avoid copying retained rows on head eviction; do not add per-row heap allocation without a measured win.
- **Gate:** Re-run item 4's delayed-flush/eviction cases against the new representation. Benchmark eviction at small and near-capacity sizes and report copied bytes, allocations and p95 ingest latency.

## Should-fix execution gates

- Implement in order 10–14 after the shared storage and live-buffer contracts stabilize. Items 10–12 can proceed in parallel after catalog/index interfaces are agreed; item 13 is independent; item 14 follows item 4.
- Use focused crate tests and the UI browser gate above. Benchmark against fixed fixtures at low and high concurrency; record peak descriptors, object-store requests, manifest writes, stats correctness, overlapping browser requests, allocations and p95 latency.
- A should-fix optimization must not change data selection, object ownership, alert/recording-rule progress, API meaning or buffer admission. Stop if the benchmark shows no material improvement.

## Agent assignments and merge gates

Use `kiro/claude-haiku-5.5`. The model catalog did not list `openai-codex/luna-6`; use it only if available when execution starts. Run at most four active agents. After provider throttling, reduce concurrency before retrying; do not substitute another model silently. Work on isolated feature branches. Each agent owns its slice and focused checks. The integration owner sets interfaces, resolves shared-file edits, and runs gates after joining.

| Wave | Agent ownership | Join condition |
|---|---|---|
| A — WAL first | Recovery agent: framing, replay, crash fixtures. Receipt agent: index persistence and contiguous checkpoint contract. Storage agent: 8a backend/bootstrap and ownership. | Agree frame/receipt contract before parallel edits. Integration owner alone edits shared `main.rs`/`server.rs` startup order. No production rollout. |
| B — Complete data safety | Ingest agent: frame-aligned writes, 3 and 4, with receipt contract fixed. Index agent: 5. Compactor agent: 8b. Alerts agent: 9. | First rollout gate needs 1, 2, 8a and the frame-ownership/retirement prerequisites in 4. Do not enable retention on suspect rollup data before 5 and the audit. |
| C — Remaining P1 blockers | Pipeline agent: A. Recording-rules agent: B, after receipt contract. Alert-dispatch agent: C. Object-cache agent: D, coordinated with 8b/BlockStore ownership. | No release until all four gates pass. Keep each receiver and pipeline behavior backward-compatible except rejecting the currently unsupported route. |
| D — Query and should-fix work | PromQL agent: 6. Trace/ParqtelQL agent: 7. Scan-plan agent: 10. Catalog/stats agent: 11–12 with one owner for index/catalog metadata. UI agent: 13. Buffer agent: 14 after item 4. | Integrate query changes after interval and live-handoff contracts. Benchmark should-fix items before merge; discard optimizations without a material measured gain. |

## Verification and rollout

- Run focused crate tests after each slice's last edit, including callers: `parqtel-core`, `parqtel-ingest`, `parqtel-query`, `parqtel-pipeline`, `parqtel-alert`, `parqtel-server`, and `parqtel-mcp-parqtel`. Use `cargo test -p parqtel-server --bin parqtel recovery::tests` for replay. Add controlled queue, catalog, storage, and shutdown failure injection; never use sleeps for ordering. Verify UI refresh behavior in a browser. At integration, match CI: `cargo fmt --check` and `cargo clippy --workspace --all-targets --locked -- -D warnings`. Run `make docs-check` after updating documentation.
- Compare before/after on fixed, small fixtures: peak recovery memory versus segment size, WAL replay throughput, pending flush/RED memory, ingest p95, selector block/row reads, peak scan descriptors, cold object fetches, catalog writes, UI request concurrency, eviction allocations and alert snapshot count. Record fixture and configuration with each result. Crash, budget, and exact-result checks gate release regardless of speed.
- Snapshot the WAL, indexes, checkpoint and relevant catalog state before cutover. Rehearse a crash and restart on the copied backlog. Canary standalone first, then a writer/reader/compactor with isolated volumes and bucket prefix. Watch recovery counts, checkpoint lag, oldest pending receipt, queue occupancy, truncation warnings, alert persist lag and object-cache errors. Abort on unexplained count differences or a checkpoint crossing a gap.
- Never run old and new writers against the same WAL. Roll back only after draining and verifying a clean checkpoint, or restore the consistent snapshot and replay retained upstream input. Do not roll back onto an unresolved WAL backlog using the old replay path. No automatic deletion or repair of ambiguous legacy data.

## Execution status (fix/wal-recovery-original-positions)

Commits: `ac4399f` (item 1 core replay and island skip), `42f0fb7` (item 2 barrier tests), `75c6616` and `fed60de` (8a startup).

### Done
- 1 (core): replay from original WAL frames; island skip wired into `replay_all_wals` for logs, metrics, traces; each production-entry test asserts `records > 0` and fails when spans are withheld.
- 2 (barrier tests): later-receipt-first, unreported flush, failed receipt, closed receipt, timeout (paused clock), checkpoint write failure.
- 8a (startup): enabled object store fails startup on build error or read-probe error; no local fallback; atomic install (remote fatal, local tolerant of an existing store).

### Open: item 1 crash gates (integration owner's gate)
- Crash injection at upload and at sidecar save: covered by `d1b8e2e`.
- Missing segment at startup: a gap between two existing segments at or above the checkpoint's segment halts replay (`a_missing_middle_segment_halts_replay`); a hole below the checkpoint is covered data and does not (`a_missing_segment_below_the_checkpoint_does_not_halt_replay`).
- Oversized legacy frame with bounded decode staging: not done. `FrameCursor` allocates one frame's payload after checking it fits the segment limit, so staging is bounded by the segment size, not by a frame cap. A frame cap is a format decision.

### Item 2 status (updated after 6fcf1fc)
- Production audit: one index task (`tasks.rs:389`) serves logs, metrics and traces; `Durable` only after `persist_once`. Done.
- Mutants: a Failed-commits and a closed-commits mutant each fail their test. Checkpoint mutant fails its phase-1 assertion. Done.
- Positive control: a durable receipt commits through the same fixture, so the negatives are not vacuous.
- Open: the receipt tests assume `shutdown` drains the flush. The positive control confirms this for the durable path only.

### Item 8a status (audited)
- Catalog and ownership come from one `resolve_block_store` call (`state.rs:58`). Only `All`, `Writer` and `Compactor` run the publish probe (`main.rs:137`, `runs_catalog_publish`), and only for `serve`. A `Reader` never probes and never gets a receipt catalog (`server.rs:128`). The role table test (`config/server.rs`) pins `runs_catalog_publish` per role.
- Publish check: `a9909ec` and `82645a4` (a scratch-key write and delete, never the manifest).
- Not covered by a test: that a `Reader` skips the probe. The gate is a condition in `main.rs`, outside the unit-test seam.

### Status of the remaining items
Items 3, 4, 5, 8b, 9, Wave C (A to D) and Wave D (6, 6b, 7, 10 to 14) are implemented and committed on this branch, each with focused tests and mutants that fail them. The open points are the oversized-frame cap (item 1) and the `shutdown`-drains-the-flush assumption (item 2).

Measured results worth keeping:
- Item 11: an idle catalog publish issues no manifest PUT and leaves the generation alone; with 2,000 blocks it costs 16.2 ms against 27.7 ms. An idle sync tick is two manifest reads and no write. The writer lease is not part of the comparison, so two writers on one manifest also stop writing.
- Item 12: `/api/v1/stats?dataset=` counts from per-block service membership. A block that does not record its services (written before the field) makes the answer `available: false` with `unknown_blocks`; it clears as compaction rewrites those blocks.
- Item 13: with a held stats response and five visibility events, refreshes fall from 5 to 2, alert reads from 10 to 2, and peak concurrent stats requests from 2 to 1. A hidden tab makes no requests over 36 s.
- Item 14: evicting a batch of 100 rows from a 100,000-row log buffer takes 1.9 us instead of 635 us; at 1,000,000 rows, 3.0 us instead of 11.3 ms. Allocations are unchanged. Metric slots still drain a `Vec` prefix.
- Item 6b: all selectors of one metric share one scan; each keeps its own `query.max_series`. Rollup-served history with several selectors is tested against the raw answer (`overlapping_selectors_over_rollup_history_match_the_raw_answer`, `each_selector_over_rollup_history_keeps_its_own_capped_series`), but not the rolled series' own selector attribution: a mutant crediting every rolled series to every selector survives, because the fixture's raw tail holds the same hosts. Not tested with more than one selector: remote rows, native histograms under a cap.
- Peak descriptors for a 200-block limited scan: 17 above a baseline of 10.

Not run for the final gate: the object-store request counts at low and high concurrency, p95 ingest latency end to end, and the Docker smoke test.
