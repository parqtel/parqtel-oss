# Compaction

## Trace blocks merge into one-hour L1 blocks

Traces were never compacted in production. The server ran retention on the
trace index and no compaction, so trace blocks accumulated until retention
deleted them, and every trace query paid the per-block open, footer and decode
cost across all of them.

The compactor loop now runs a trace pass on the trace index (roles `all` and
`compactor`). It merges the `traces_` blocks of each completed one-hour window
into one `traces_l1_` block. The output is sorted by
`(service.name, trace_id, start_time_ns)`, so every span of a trace is one
contiguous run and `trace_id` row-group statistics and bloom filters can skip
whole row groups.

The merged block is not in time order, which the flushed blocks are. A scan with
a result limit and no trace id used to stop at the first `limit` in-window rows
in file order, which is only the oldest rows on a time-ordered block. For a
`traces_l1_` block the scan now reads every in-window row's timestamp and keeps
the oldest `limit`. Time pruning on `start_time_ns` page statistics is weaker
inside a compacted block.

The merge decodes and sorts its group in memory, so each group is trimmed to 2
million rows (`TRACE_MERGE_MAX_ROWS`). A window that does not fit merges in
several batches, and a large L1 block stays out of later merges. A lone L0 block
beside such an L1 absorbs the smallest one, so the window still converges. The
output records its sources in the footer, so a crash mid-merge is reconciled like
the other signals, and sources are deleted after the same five-minute grace
period. There is no trace L2 level.

Verified by `trace_compaction_keeps_every_span_and_groups_traces`,
`trace_compaction_group_never_exceeds_the_row_cap`,
`limited_trace_scan_on_compacted_block_matches_the_sources` and
`failing_trace_group_reports_no_pending_work`.

## Compaction no longer destroys the label-value index

`write_merged` emitted `label_values: Default::default()`. Compaction therefore
*deleted* the flush-time label-value dictionary, so
`/api/v1/label/:name/values` lost its metadata source on every merge and had to
fall back to decoding blocks — degrading progressively with every compaction
pass until the source blocks aged out.

The merged metadata now carries the **union** of its sources' dictionaries,
under the same per-field cap the flush path applies.
`test_compaction_preserves_label_values` asserts both hosts survive a merge,
and was verified to **fail against the old behaviour** (`no entry found for
key`).

## Merge limits are configuration, and a cycle can converge

- `compaction_max_merge_blocks` (default 12) replaces the literals 8 and 12. The streaming metric path clamps it to 2..=8 (`MAX_MERGE_FAN_IN` in `stream_compactor.rs`), so metrics merge at most 8 sources per group. Log groups use the setting unclamped. Trace blocks still use the classic small-block merge.
- `compaction_max_merges_per_pass` (default 8) replaces `break`ing after the
  first merge per signal. One merge per signal per hour cannot keep up with a
  cluster whose small blocks arrive faster than that; the cycle is now bounded
  but does real work. It also caps how many times the loop reruns a metrics
  pass at once while work is pending (see below).
- `compaction_max_level_one_merges_per_pass` (default 2) caps L0 to L1 metric
  merges per pass. It is separate from `compaction_max_merges_per_pass`, so
  raising the general cap does not change how many L0 windows one pass merges.
- `compaction_max_tier_two_merges_per_pass` (default 2) caps L1 to L2 metric
  merges per pass.
- `compaction_max_rows_per_pass` (default 16,000,000) bounds the rows one pass
  rewrites across both merge loops. A group that would exceed the remaining
  budget waits for a later pass.

**Backlog drain.** A metrics pass that completes at least one merge and stops
on a merge cap or the row budget reports pending work. The run loop then
reruns it immediately, up to `compaction_max_merges_per_pass` times in a row,
instead of waiting `compaction_interval_secs`. A pass whose groups all fail
does not rerun, because those groups fail again and an immediate retry would
spin on them. Each rerun still reserves the compaction scan budget, so it
defers when queries hold the budget.

## Logs use the same streaming levels

Log blocks merge through the same level machinery as metrics, with longer
windows: L0 (`logs_<start>_<end>_<uuid>`) to L1 (`logs_l1_...`) in completed
30-minute windows, then L1 to L2 (`logs_l2_...`) in completed 6-hour windows.
The merge is a time-ordered k-way merge that holds one Arrow batch per source,
so memory no longer grows with the merged block. The output's
`parqtel.log_index` skip index is rebuilt from the rows as they are written,
per 4,096-row granule, and the footer records the sources it replaces
(`parqtel.compacted_sources`) so a crash cannot leave both generations live.
The same limits apply: `compaction_max_level_one_merges_per_pass`,
`compaction_max_tier_two_merges_per_pass` and `compaction_max_rows_per_pass`
bound a pass, a first group is always admitted, and an L1 block at half the row
budget is not rewritten with later L0 blocks.

The earlier 6-hour and 24-hour tiered log merge and the small-block log merge
(under 10,000 rows) are removed. A block already on disk under the old naming
is an L0 source and merges normally.

## Metrics now roll up into 5-minute L1 blocks

Metrics no longer use the classic small-block merge. A **streaming k-way
merge** coalesces canonical blocks into one 5-minute window:

- **Canonical L0 order.** New flushes sort by the final query-visible label
  fingerprint (`service.name` merged), so a merge by label fingerprint is
  well-defined. Files are named `m_l0_`.
- **Normalize legacy blocks.** Older flushes sorted by raw point labels, which
  can disagree with their footer index. They are rewritten one per pass (500 K
  row cap) into `m_n_` files.
- **Streaming merge.** Up to 8 ordered blocks are merged into one `m_l1_`
  block, one Arrow batch (8 192 rows) at a time, so memory does not grow with
  block size.
- **WAL preflight.** A group is merged only when every source's WAL range is
  at or below the metrics WAL commit point. Mixed or gapped ranges are skipped.
- **Provenance.** The output footer records its sources under
  `parqtel.compacted_sources`; reconcile drops superseded sources after a
  crash, and sources are deleted after a 5-minute grace period.

One pass is bounded (constants in `stream_compactor.rs`: `MAX_MERGE_FAN_IN`=8, `MAX_LEVEL_MERGES_PER_PASS`=2 groups, `MAX_NORMALIZATIONS_PER_PASS`=1, `MAX_NORMALIZE_ROWS`=500 000, `MAX_COMPACTION_ROWS_PER_PASS`=16 M, `MAX_TIER_TWO_MERGES_PER_PASS`=2): 8 sources, 2 groups, 1 normalisation, 16 M rows, and its
own scan slots (`query.compaction_scan_slots`, default 2). A pass that cannot
reserve them is deferred rather than competing with interactive queries.

`parqtel compact` runs the same bounded passes offline. It is an offline
maintenance command — stop the service first.

## L1 windows roll up into 2-hour L2 blocks

![Metric block levels: every flush writes an m_l0_ block, up to eight ordered sources merge into a five-minute m_l1_ window gated on the WAL commit point, and closed windows merge into two-hour m_l2_ blocks; all passes share one 16M-row budget and sources keep a five-minute query grace](../assets/diagrams/metric-block-levels.svg)

The five-minute rollup bounds a short query but not a long one: a six-hour range
still touched 72 L1 windows plus their L0 tails, and every one of those blocks
costs an index lookup, a footer read and a row-group pass. A second level
merges **completed** five-minute windows into one block per two hours.

- **Window.** Two hours, aligned to the epoch. A window is merged only when its
  end is in the past, so the block cannot grow after publication.
- **Bounded.** At most two L2 merges per compaction cycle, sharing the same
  16 M-row budget as the L0 → L1 pass. A 72-window day fills in over a few
  cycles instead of in one long stall.
- **Provenance.** The output records its L1 sources under
  `parqtel.compacted_sources`; sources stay readable for the five-minute grace
  period and are then deleted in the normal retirement path.
- **Names.** Output files are `m_l2_*`; the series table and row order are the
  same contract as L0 and L1, so the scanner needs no special case.
- **Ownership.** With an object store, only the node that produced a block may
  merge or retire it (scoped ownership), so a compactor cannot consume a peer
  writer's data.

A six-hour range now reads three L2 blocks instead of 72 L1 blocks, and the
level is what keeps long-range panels off the L1 fan-out as retention grows.

## The label-value dictionary moved to the index

The flush-time per-field label-value sets are no longer carried per block.
`BlockIndex` owns **one shared dictionary per signal** (10 K values per field),
and the sidecar became `{"blocks": [...], "label_values": {...}}`. On 97 real
blocks the sidecar shrank from 73.5 MiB to 12.6 MiB (17 %), because the
per-block copies were ~85 % of it.

## Verified by unit test rather than a long container run

Compaction runs every `storage.compaction_interval_secs` (5 minutes for
metrics, 1 hour for logs), so observing a trace merge end-to-end in a
short-lived container is not practical without lowering the interval and
waiting. The merge behaviour is therefore pinned by unit tests that run the
real `compact_once` against real Parquet blocks. Live container checks confirmed
no regression: spans ingest, flush (`parqtel_flush_rows_total{signal="traces"}`),
and trace search returns correct results.
