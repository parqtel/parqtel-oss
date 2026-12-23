# Scale baseline (Phase 0)

Produced by `scale_fixture` (`crates/parqtel-query/examples/scale_fixture.rs`, release build) on an 8-core, 8 GB macOS arm64 laptop with a local SSD and a MinIO built from source on `127.0.0.1:9000`. Blocks come from `metric_runs_to_block` with a series index. Query runs install `BENCH_MAX_SCAN_BLOCKS=1000000`, so no query is truncated; every row below reports `truncated_blocks=0`. The product default is 1024.

Query fixtures: 4 series per block, 4 rows per series, 8 blocks per 5-minute window. Only the block count changes between sizes. The C1 fixture uses 1000 series per block (4000 rows).

| Measure | 10K blocks | 100K blocks |
|---|---|---|
| C6 index load | 6 ms | 65 ms |
| C6 index range query | 2 ms | 32 ms |
| Single series, full range, local (scanned blocks) | 1082 ms (10,000) | 15,415 ms (100,000) |
| 24 h `sum by (pod)`, local (scanned blocks) | 145 ms (2,312) | 146 ms (2,312) |
| Single series, full range, MinIO cold | 44,956 ms (68,443 ms before the evict fix), 10,000 GETs, 56.6 MB | 505,741 ms (8.4 min), 100,000 GETs, 566 MB |
| 24 h `sum by (pod)`, MinIO cold | 10,013 ms, 2,312 GETs, 13.1 MB | 9,005 ms, 2,312 GETs, 13.1 MB |
| C5 manifest size, catalog sync | 2.73 MB, 9 to 28 ms | 27.3 MB, 69 to 72 ms |

C1, 2,000 L0 blocks of 4,000 rows (8 M rows), looped until a pass merged nothing: 126 passes, 377 merges, 11.8 s total, 170 L0 blocks/s, 678 K rows/s, 0.031 s per merge, fully drained.

## Reading the numbers

- C2: a cold read fetches every block whole. A single-series query over 10K blocks costs 10,000 GETs and 68 s on MinIO against 1.1 s local. The 24 h `sum by` is bounded by the 24 h window (2,312 blocks), not total blocks.
- C6: single-series cost grows linearly with scanned blocks (1.1 s to 15.4 s for 10x). The index lookup itself stays small.
- C5: the manifest costs about 270 bytes per block. Catalog sync is 9 to 28 ms at 10K.
- C1: at 4,000 rows per block, one pass is limited by the cap of 3 merges, not by merge speed. Draining 2,000 blocks took 126 passes at 0.031 s per merge, so a node at the default interval is limited by passes per hour, not rows per second. The plan's 53 K rows/s ceiling is not reproduced: measured merge speed is 678 K rows/s on this disk.

## C2 finding: cache eviction rescanned every cached file per fill

`ObjectBlockStore::fill` called `evict` after every download. `evict` listed and stats every file in the cache directory, even when the cache was far below its quota, so a cold scan of N blocks cost O(N^2) stat calls. One scan-and-stat pass over 65,141 cached files took 0.21 to 0.30 s.

| Cold single-series read on MinIO | Before the fix | After the fix |
|---|---|---|
| 10K blocks | 68.4 s (146 blocks/s) | 45.0 s (222 blocks/s) |
| 100K blocks | stopped at 65,141 blocks after 49 min (about 22 blocks/s) | 505.7 s (198 blocks/s), finished |

Fix: `ObjectBlockStore` keeps a running byte total, seeded by one scan at construction, and scans the directory only when the total passes the quota. The scan resets the total, so drift from files removed outside the store corrects itself. Tests: `fills_under_quota_do_not_scan_the_cache_directory`, `going_over_quota_evicts_the_oldest_and_resets_the_total`, `a_new_store_counts_files_already_in_the_cache`.

With the rescan gone, the rate is nearly flat from 10K to 100K (222 to 198 blocks/s), so the rescan explains the large slowdown. The earlier dip at minutes 23 to 37 and the recovery were not separately explained. The earlier run also ran with swap at 6.9 of 8 GB, and the rerun showed the same swap level (6.96 GB), so swap alone does not account for the difference.

What remains is the plan's C2: a cold single-series query still fetches every block whole, 566 MB for 100,000 blocks, and takes 8.4 minutes. That is the case for range reads in Phase 4.

## Not measured

- Concurrent query load.

## C1 sustained ingest (metrics, 16 workers, 2,000 series, 30 min, `e2e_bench --rate`)

Oldest uncompacted age is `parqtel_compaction_oldest_uncompacted_seconds{signal="metrics"}`. The plan's limit is 900 s. All runs: 0 errors, delivered rate within 0.02% of target.

| Rate | Build | Max oldest age | Peak RSS | End L0 / L1 | Result |
|---|---|---|---|---|---|
| 50K/s | before compactor fix | 353 s | not recorded | 17 / 5 | under the limit |
| 100K/s | before compactor fix | 1,473 s and rising 1 s per s | 288 MB | 147 / 2 | stalled |
| 200K/s | before compactor fix | 1,638 s and rising | 373 MB | 312 / not recorded | stalled |
| 100K/s | after compactor fix | 553 s | 268 MB | 52 / 17 | under the limit |
| 200K/s | after compactor fix | 407 s | 366 MB | 75 / 37 | under the limit |

Stall cause (100K, before the fix): L0 blocks hold about 1M rows (10 s flush). Fan-in is 8, so a window's first L0→L1 merge produced 8M rows and the second 15M rows (both L1 files held exactly 15,000,000 rows). A third merge would reach 22M, over `compaction_max_rows_per_pass` (16M), and the group was skipped on every pass because a group over the budget was never admitted, even as the first of a pass. L1 stayed at 2 while L0 grew.

Fix (`stream_compactor.rs`): the first group of a pass is always admitted, and an L1 block at or above half the row budget is left out of later L0→L1 groups, so a window ends with several L1 files for the L1→L2 pass. A lone L0 block beside excluded L1 blocks absorbs the smallest one instead of being stranded. After the fix the age cycles between about 340 and 553 s and L1 grows every window.

Not shown: that 553 s is a steady state. The age oscillates with the 5-minute window cycle, but L0 still ended the run at 52 and the L1→L2 pass never ran in 30 minutes (L2 stayed 0, because L2 needs a completed 2-hour window).

200K/s after the fix (delivered 199,983 points/s, 0 errors): the age cycled between about 130 and 407 s and L1 grew to 37. The L1→L2 pass never ran, so the 2-hour tier is untested at this rate. L0 stayed between 27 and 81 blocks with no upward trend after the first 10 minutes.

RSS part of the Phase 1 gate: not checked. `performance-sizing.md` models RSS as 1.15 GiB plus 6.3 KiB per buffered point for a configured block duration, and its table stops at 5K points/s. These runs flushed by row count about every 10 s (about 1M rows per block), not by the 2-hour default duration, and measured 366 MB at 200K points/s. That is far below the formula's 1.15 GiB baseline, so the doc's model does not describe the current build at this rate. I did not compute a limit from it. The sizing doc needs its own measurement pass.

Serial merges: with the compactor fix, the oldest uncompacted age stayed under 900 s at 200K points/s for 30 minutes on 8 cores, without parallel window merges.

## Index region at 280,000 series

Measured by `a_large_series_table_keeps_the_footer_small` on one synthetic block
(one metric, 280,000 series, three distinct label values each), on the machine
used for the other runs.

| | Value |
|---|---|
| Footer key/values | 264 B (pointers only) |
| Index region on disk (zstd, format 2) | 1,574,186 B |
| Read and CRC the region | 0.2 ms |
| Decompress zstd (1.57 MB to 20.1 MB of JSON) | 15.5 ms |
| Parse the JSON into a table | 42 to 47 ms |
| Build the queryable index | 19 to 20 ms |
| Parsed index in memory | 36,560,100 B |

Release build (`cargo test --release`), three runs on the format-2 region, so there
is no base64 stage. Opening the block costs about 85 ms: 0.2 ms to read, about 62 ms
to decompress and parse the table (15.5 + 42 to 47), and about 20 ms to build the
queryable index. An earlier version of this table showed 528 ms to parse and 183 ms
to build. I did not record which build produced those; a debug build is the likely
cause, since the release build is about eight times faster, but I have not rerun a
debug build to confirm. I also once wrote "about 80 ms, parse 67 ms" and "44 of
87 ms"; those figures did not match this table, and this one replaces them.

The region moved the 2 MB index out of the footer, and the 36 MB parsed index is
unchanged. A block's index is read when it is first opened, because every metric scan
uses the series table at once. A lazy read would move that cost, not remove it.

What changed is where the 36 MB is held. Parsed indexes now live in their own
cache (`query.index_cache_bytes`, default 192 MiB) apart from footers
(`query.footer_cache_bytes`), so five such blocks no longer push every hot
footer out. An evicted index is rebuilt from the region without evicting the
footer.

A binary layout would replace the JSON parse (42 to 47 ms). It would not change the
36 MB in memory, and the 15.5 ms decompress stays unless the table is also stored
uncompressed. So it could save about half of the 85 ms open cost of a
280,000-series block, once per cache fill, and nothing on a cache hit. The 0.6 ms
base64 decode that the plan counted is already gone. Not built.

The region used to hold the table as base64 text, not as the zstd bytes
underneath: 2,098,916 B of text for 1,574,186 B of zstd on the 280,000-series
block, 25% more. Region format 2 now stores the zstd bytes directly. The reader
decodes by version (1 is the old text, 2 is raw zstd), and an unknown version is an
error, not index text. Its decode streams up to a 512 MiB cap, so a corrupt region
cannot reserve that much up front. On the 280,000-series block the region is
1,574,186 B (measured by the test `a_large_series_table_keeps_the_footer_small`),
so a block written before this change keeps its larger base64 region until
compaction rewrites it.

Across the 118 real blocks I estimate the saving at about 2.2 MB of the 22.7 MB
fixed open cost (8.78 MB of region, a quarter of it base64 overhead), taking it
from 13.3% to about 12.2% of the data. That figure is computed from the 3-in-4
ratio and is not measured on rewritten blocks: I deleted the rewritten set before
building this, and the 2.5 minutes to regenerate it were not spent. It does not
reach the 5% exit on its own.

## Plan items not built, and why

Three plan items were left out after review. Each reason rests on a measurement in
this document, and each can be reopened if its condition changes.

- **Binary series-table layout (Phase 3).** Region format 2 already removed the
  base64 step, so the 44 ms the layout was credited with includes 0.6 ms that no
  longer exists. What remains is 42 to 47 ms of JSON parse per cache fill on a
  280,000-series block (of about 85 ms to open it), once per fill and nothing on a
  cache hit. The parsed index
  is 36.56 MB either way, so the 192 MiB `query.index_cache_bytes` holds about five
  such blocks with either format; the separate index budget already fixed the
  problem the plan described (large indexes evicting footers). A binary layout would
  also add a fourth decoder and a format old binaries cannot read. Revisit it if
  cold opens over many high-cardinality blocks show up as a measured query cost.
- **Return-by-reference for `BlockIndex::query` (Phase 6).** Every caller takes the
  read lock, calls `query` inside a block and drops the guard before the scan,
  because the scanners take an owned `Vec<BlockMetadata>` and decode on the blocking
  pool; a reference would hold the lock for the whole scan and block flush and
  compaction. The whole-retention query costs 31 to 40 ms at 100,000 blocks, about
  0.35 µs per block, against 145 ms to 10 s for the scan that follows. Dashboard
  queries take the 18 µs narrow path. Extrapolated, an uncapped whole-retention
  query at 1,000,000 blocks would spend about 350 ms cloning. The change would touch
  about 27 signatures. I did not measure what share of the 31 to 40 ms is the clone
  itself.
- **Disk tier for the range cache (Phase 4).** The chunk cache gets a quarter of
  `object_store.cache_bytes`, capped at 256 MiB. The largest ranged read I measured
  was the cold 24 h dashboard, about 70 MB, and no measurement shows eviction.
  Blocks under 4 MiB already persist across a restart in the whole-object cache, and
  a restart costs one HEAD per ranged block plus the fixed cost (3.1 MB in 19 ms on
  the 116 MB block). On the Helm chart the reader cache is an `emptyDir`, so a
  rescheduled pod loses a disk tier too. One case is open: a query over every series
  reads 100% of a ranged block through memory only (146 GETs for the 152 MB block),
  and two such blocks overflow 256 MiB. A whole-block fill for wide scans would be a
  cheaper fix than a second cache: fall back to a whole-block fill once the planned
  ranges cover most of the block. That is an open risk, not a build item. I did not
  measure eviction under a mixed workload or how often readers restart.

## Conditional manifest reads (C5)

Measured by `scale_fixture catalog-probe` against MinIO on this machine: one
unconditional read of the manifest, then five reads carrying its ETag in
`If-None-Match`.

| Blocks | Manifest | Full read | Unchanged read | Bodies downloaded |
|---|---|---|---|---|
| 10,000 | 2.73 MB | 29 ms | under 1 ms (1, 0, 0, 0, 0) | 0 of 5 |
| 100,000 | 27.3 MB | 101 ms | under 1 ms (0, 0, 0, 0, 0) | 0 of 5 |

That removes the idle cost of a whole snapshot, but every flush and compactor
publish changed the manifest's ETag, so on a busy cluster most ticks still
downloaded and parsed all of it.

## Catalog deltas (C5)

The catalog is now a folded snapshot plus append-only delta objects. A flush adds
one small delta and never reads or rewrites the snapshot, and the compactor folds
deltas into the snapshot every sync tick. Measured by `scale_fixture
catalog-probe` against MinIO on this machine, at 100,000 blocks (27.3 MB
snapshot):

| Step | Time | Bodies downloaded |
|---|---|---|
| First read, snapshot plus no deltas | 109 ms | 1 (27.3 MB) |
| Five idle refreshes | 1, 0, 0, 0, 0 ms | 0, all five answered 304 |
| One flush, then a refresh | 33 ms | 1 (327 bytes) |

So an idle tick moves no bytes, and a tick after one flush downloads that one
delta, not the 27.3 MB snapshot. The cost now follows what changed.

### Concurrent writers (C5)

Measured by `scale_fixture catalog-sweep` against MinIO at 100,000 blocks. Each
writer has its own catalog handle and appends 50 blocks. A compactor handle folds
every 100 ms (past 16 waiting deltas or a minute of age), and each writer folds on
its own tick past 64 deltas. After each step a brand-new handle with no cached
view reads the catalog and every appended key is looked up. Three runs, each on
the build named, at the same four writer counts.

**Folds without a lock** (every folder that crossed its threshold downloaded the
27.3 MB snapshot):

| Writers | PUTs | Refused creates | Lost folds | Worst append | Keys missing |
|---|---|---|---|---|---|
| 2 | 100 | 0 | 2 | 6 ms | 0 |
| 4 | 200 | 0 | 11 | 64 ms | 0 |
| 8 | 400 | 0 | 25 | 94 ms | 0 |
| 16 | 800 | 0 | 51 | 615 ms | 0 |

Lost folds grew with writers: each one downloaded and rewrote the snapshot and
then found another folder had won, so fold traffic was O(writers x snapshot).

**Folds behind a create-only lock** (`_catalog/fold.lock`, 30 s TTL; a folder
that does not get the lock skips without downloading anything):

| Writers | PUTs | Refused creates | Lost folds | Folds that ran | Worst append | Keys missing |
|---|---|---|---|---|---|---|
| 2 | 100 | 0 | 0 | 0 | 5.8 ms | 0 |
| 4 | 200 | 0 | 0 | 1 | 78 ms | 0 |
| 8 | 400 | 0 | 0 | 1 | 74 ms | 0 |
| 16 | 800 | 0 | 0 | 2 | 79 ms | 0 |

**Folds off** (`BENCH_NO_FOLD=1`, appends only):

| Writers | PUTs | Refused creates | Worst append | Keys missing |
|---|---|---|---|---|
| 2 | 100 | 0 | 1.3 ms | 0 |
| 4 | 200 | 0 | 2.1 ms | 0 |
| 8 | 400 | 0 | 4.3 ms | 0 |
| 16 | 800 | 0 | 42.6 ms | 0 |

What these show:

- **Appends are flat:** one PUT each and no refused conditional create at any
  writer count, with or without folds, and no block lost.
- **Lost folds are now zero** at every writer count. The lock saves work only;
  the snapshot's compare-and-swap still decides correctness.
- **Append latency rises with folds, not with writers alone.** With folds off the
  worst append is 1 to 4 ms up to 8 writers and 43 ms at 16. With folds on it is
  74 to 79 ms from 4 writers up. So a fold's 27 MB transfer costs the concurrent
  appends tens of milliseconds on this machine, and 16 appending writers add a
  further tail on their own. I did not separate MinIO from the host.
- **The unlocked 615 ms** at 16 writers was 50 folds each moving the snapshot.

Not measured: a fold's own duration on MinIO at this size, and a cold reader's
listing time with many deltas waiting.

**Earlier gap in the first sweeps.** Runs before the unique-key fix showed up to
80 blocks missing. I believe those were keys a previous run's cleanup had retired,
which a fold filters until it clears the tombstone. That is inferred, not checked:
those runs' tombstones were cleared by later folds before I could diff them. The
rule is pinned by `a_reused_retired_key_is_ignored_until_tombstones_clear`, and
the runs with unique keys lost nothing.

## Range reads from the bucket (C2)

Measured by `scale_fixture` on MinIO, cold reader (empty chunk cache, no
whole-block cache), over each block's whole time span so no page is pruned by the
query window. Two synthetic L0 blocks:

- 20,945,608 bytes: 200 series of 20,000 rows (4 M rows).
- 152,141,964 bytes: 400 series of 50,000 rows (20 M rows). Its publish was the
  first real multipart upload to MinIO (it is above the 64 MiB threshold) and
  read back correctly.

| Block | Query | Bytes fetched | Share | GET requests |
|---|---|---|---|---|
| 21 MB | single series | 3,119,816 | 14.9% | 2 |
| 21 MB | `sum by (pod)`, every series | 20,945,608 | 100% | 20 |
| 152 MB | single series | 3,244,172 | 2.1% | 4 |
| 152 MB | `sum by (pod)`, every series | 152,141,964 | 100% | 146 |

Every answer equals a local read of the same block: 5,000 points (sum 49,990,000)
and 2,882 points for the 21 MB block, 9,999 points (sum 249,940,002) and 2,882
points for the 152 MB block.

The cost of a single-series read is nearly fixed at about 3 MiB, not a share of
the block: 3.12 MB at 21 MB and 3.24 MB at 152 MB. It is the 1 MiB-aligned chunks
around the footer and the selected pages. So the Phase 4 exit (under 5% of a cold
block's bytes) holds only for blocks above about 60 MB. It is met at 152 MB and
not at 21 MB. A smaller chunk would lower the floor; I have not tried one. A
query that needs every series reads every page, so it fetches the whole block, in
20 and 146 requests where a whole-object read takes one.

A block under 4 MiB, or one already whole in the cache, is read as a file as
before. Compaction still reads whole objects.

Not built or not checked:

- The disk cache keyed by `(block, aligned range)`. Chunks are held in memory
  only, so a restart or an evicted chunk is fetched again.
- The size comes from the index (`BlockMetadata.size_bytes`) and is not checked
  against the store. A stale value reads the footer at the wrong offset and the
  block fails to decode instead of being skipped.
- Only synthetic L0 blocks were measured, not a compacted L2 block.

## First dashboard from a new reader, on real blocks (Phase 4 exit)

The Phase 4 exit says a new reader serves its first 24 h dashboard without
whole-block downloads. This is that check, on blocks the server wrote rather than
fixture blocks: the 118 blocks of the 200K points/s ingest run (173.1 MB, ten
metrics, 2,000 hosts), published to MinIO, then read by a fresh process with an
empty cache through `measure-s3 sum-by`. These blocks are server-written but the
load is `e2e_bench`, where every series shares its timestamps, so their sizes (0.35
to 0.53 bytes per row) are flattered; see the L2 finding below. 86 blocks (36.5 MB) are under the 4 MiB
`RANGE_READ_MIN_BYTES` and are downloaded whole; 32 (136.5 MB, mean 4.27 MB) are
read by range.

| Query | Series | Requests | Bytes fetched | Of the 173.1 MB |
|---|---|---|---|---|
| One series, `bench_m0{host="h1"}` | 1 | 182 | 106.0 MB | 61% |
| A selector that matches nothing | 0 | 150 | 72.4 MB | 42% |

Splitting out the 32 ranged blocks (the whole-object fills are the same in both
rows): a ranged block costs 2 requests and 1.12 MB for the empty selector, 26% of
the block, and 3 requests and 2.17 MB for the one-series query, 51% of the block.

The exit is not met on this data, and for two reasons that no setting here fixes:

- **Most blocks are under the threshold.** 86 of 118 blocks are L0s and small L1s,
  about 350 KB to 4 MB, and a block that small is downloaded whole. They are 21% of
  the bytes but, once the 4 MiB threshold applies, they are always whole-object.
- **A ranged read of a 4 MB block is mostly fixed cost.** The footer is 198 KB (4.6%
  of one such block) and the index region and 1 MiB chunk alignment add to it, so a
  query that selects almost nothing still reads a quarter of the block. The 5%
  gate assumes blocks of 100 MB or more, where the fixed cost is under 5%; the
  152 MB block earlier measured 2.1%.

So the exit is a property of block size. It holds for the L2 blocks the plan
describes and does not hold for the L0 and L1 blocks a new reader meets first. A
24 h dashboard will touch mostly L0 and L1 until compaction produces L2 blocks for
that window. I have not tested a lower threshold or a smaller chunk size; either
trades more requests for fewer bytes, and which is right depends on object-store
request cost, which I have not measured.

Limits: one run per query, MinIO on the same machine, so request latency is near
zero and says nothing about a remote bucket. The data is the synthetic ingest load.

### Threshold and chunk size

`ObjectBlockStore::with_range_read` and the fixture's `BENCH_RANGE_MIN_BYTES` and
`BENCH_CHUNK_BYTES` set the two knobs; production keeps 4 MiB and 1 MiB. The same
cold one-series read (`bench_m0{host="h1"}`) on the same 118 blocks at six
settings. Every setting returned the same 30 points with sum 418,485. Requests are
GETs plus the one HEAD each ranged block sends the first time it is opened: 32
blocks at the 4 MiB threshold, all 118 at 256 KiB. "No match" is the same read for a
selector that matches nothing, which is the fixed cost of opening blocks.

| Threshold / chunk | Requests (GET + HEAD) | Bytes, one series | Bytes, no match | Cold on local MinIO | 20 ms per request, serial / 8 in flight | Request fee at $0.40 per million |
|---|---|---|---|---|---|---|
| 4 MiB / 1 MiB (today) | 182 + 32 = 214 | 106.0 MB (61%) | 72.4 MB (42%) | 1287 ms | 4.3 s / 0.54 s | $0.000086 |
| 256 KiB / 1 MiB | 183 + 118 = 301 | 103.9 MB (60%) | not run | 1210 ms | 6.0 s / 0.75 s | $0.000120 |
| 4 MiB / 256 KiB | 214 + 32 = 246 | 64.0 MB (37%) | not run | 1396 ms | 4.9 s / 0.61 s | $0.000098 |
| 4 MiB / 64 KiB | 246 + 32 = 278 | 53.7 MB (31%) | not run | 1314 ms | 5.6 s / 0.69 s | $0.000111 |
| 256 KiB / 256 KiB | 301 + 118 = 419 | 58.8 MB (34%) | 49.1 MB (28%) | 1142 ms | 8.4 s / 1.05 s | $0.000168 |
| 256 KiB / 64 KiB | 424 + 118 = 542 | 36.8 MB (21%) | 26.9 MB (16%) | 1155 ms | 10.8 s / 1.35 s | $0.000217 |

- **The threshold alone does almost nothing, and the block sizes explain it.** The 86
  blocks under 4 MiB are 81 L0 blocks of 352 KB (28.5 MB), 4 of 353 KB to 1 MiB and
  1 of 3 to 4 MiB (8.0 MB for those five together). With 1 MiB chunks a ranged read
  of a 352 KB block is one chunk, which is the whole block, plus a HEAD. So lowering
  the threshold turns 81 whole-object fills into 81 one-chunk reads of the same
  bytes and adds a HEAD each: requests rose from 246 to 301 while bytes moved 2%.
  Only the five larger blocks could save anything, and they are 8.0 MB of the 173.1
  MB.
- **The chunk size does the work.** 256 KiB chunks cut bytes from 61% to 37%, 40%
  fewer, for 32 more requests, 15% more (214 to 246). 64 KiB chunks reach 31% for 32
  more again (278), 13% more than 256 KiB.
- **Both together** reach 21% at 542 requests, 2.5 times today's 214. Lowering the
  threshold at 64 KiB chunks takes 278 requests to 542 (95% more) to move bytes from
  31% to 21%.
- **No setting meets the 5% exit, and chunk size cannot.** The best row fetches
  36.8 MB, 21% of the data. The same read for a selector that matches nothing still
  fetches 26.9 MB, 16% of the data and 73% of that best row's bytes. That is what
  opening 118 blocks costs before any data page is read, and a smaller chunk only
  shrinks it by 64 KiB steps: it was 72.4 MB (42%) at 4 MiB / 1 MiB and 49.1 MB
  (28%) at 256 KiB / 256 KiB. The fixed cost of opening the 118 blocks, summed from the Parquet metadata
(`fixed_open_cost_by_part`), is 22.7 MB, 13.1% of the data:

| Part | 81 L0 blocks | 37 L1 blocks | All 118 |
|---|---|---|---|
| File size | 28.5 MB | 144.5 MB | 173.1 MB |
| Footer | 7.42 MB | 7.10 MB | 14.53 MB |
| Column indexes | 0.99 MB | 3.41 MB | 4.40 MB |
| Offset indexes | 0.75 MB | 2.73 MB | 3.48 MB |
| Bloom filters | 0.08 MB | 0.26 MB | 0.34 MB |
| Index region | 0 | 0 | 0 |
| Fixed total | 9.24 MB (32.4% of the L0s) | 13.50 MB (9.3% of the L1s) | 22.74 MB (13.1%) |

The footer is the largest part: 92 KB per L0 block on average (26% of a 352 KB
block) and 192 KB per L1 block (4.9% of the 3.9 MB average). The index region is
zero because the release binary that wrote these blocks predates the region: all
118 carry the series table inline as footer text (9.0 MB of footer key/value
metadata). It is not that these blocks have no series table.

To see what the current writer does, I rewrote the 118 blocks through it
(`rewrite_with_index_region`, zstd level 3, same row groups, schema metadata
stripped so the table is not embedded twice) and summed again:

| | Inline (as written) | Region (current writer) |
|---|---|---|
| Footer | 14.53 MB | 5.72 MB |
| Index region | 0 | 8.78 MB |
| Column and offset indexes, bloom | 8.21 MB | 8.21 MB |
| Fixed total | 22.74 MB (13.1%) | 22.71 MB (13.3%) |
| Footer key/value bytes | 9.01 MB | 0.20 MB |

The table moves out of the footer and into the region, and the total does not change.
That is what the design predicts, since the region holds the same text, and it is why
the Phase 3 change made footers cheaper to cache but did not make a block cheaper to
open: a metric scan reads the series table. The 26.9 MB no-match read above is 4.2 MB
over this 22.7 MB, which is consistent with chunk alignment and the HEADs adding to
it; I have not measured that share separately. These are floors for what a reader
fetches before a data page, since a query reads only the column and offset indexes of
the columns it uses.

So the footer, series table and page indexes are 13% of these blocks, and a read
that fetches nothing but them already exceeds the 5% exit. The L0 blocks pay a third
of their size to be opened, and most of that is the series table. The fixes I can
name are fewer, larger compacted blocks, a smaller footer (the 100,000-row group is
today's default), and footers, series tables and page indexes cached on the reader
across queries. I have not tested any of them.

- The request-fee column is the S3 GET price (about $0.40 per million) and is
  negligible at these counts. The latency column is an assumed 20 ms first byte per
  request and is the real cost of more requests; cold time on local MinIO shows none
  of it, since a local request is under a millisecond. I did not measure a remote
  bucket, and I did not measure egress, which depends on where the reader runs.

So the choice is bytes against first-byte latency, and the table gives both sides.
A 256 KiB chunk is the knee: 40% fewer bytes for 15% more requests. 64 KiB takes
bytes from 37% to 31% for 13% more requests again, and lowering the threshold as well
takes them to 21% for 95% more. Whether either is worth it depends on the bucket's
latency and on whether the reader is in the bucket's region, which I cannot tell
from here. Neither gets the exit.

**Decision: keep 4 MiB / 1 MiB.** The defaults stay as shipped, chosen for fewer
requests. Two Phase 4 exit clauses are therefore not met at the defaults and are
accepted that way:

- A cold single-series query on a remote L2 under about 60 to 85 MB fetches more than
  5% of the block (21 MB: 14.9%). The three real L2 blocks (116 MB to 1.37 GB) pass.
- A first dashboard over L0 and L1 blocks still downloads the 86 blocks under 4 MiB
  whole (61% of the bytes on the 118-block set).

Getting those two clauses today means editing `RANGE_READ_MIN_BYTES` and
`CHUNK_BYTES` in `crates/parqtel-core/src/storage/block_source.rs` and rebuilding from
source; they are compile-time constants, not config. The measured alternative is
256 KiB / 64 KiB: 21% of the bytes for 2.5 times the latency on the 118-block set.
Making them config is a separate change I did not make.

## First dashboard on a real L2 block (Phase 4 exit)

The 118-block set above is all L0 and L1, so it does not represent a steady-state
dashboard, which reads mostly L2. I ran the compactor over those blocks
(`scale_fixture compaction /tmp/real200k`, 11 passes, 16 merges, 136 s). It produced
five `m_l2_` files, all starting at the same time, each also containing the previous
one. I kept the last, copied it to its own directory, published it to MinIO and read
it as a new reader with an empty cache (4 MiB threshold, 1 MiB chunks).

The query is the baseline one, `bench_m0{host="h1"}`, wrapped as
`sum by (pod) (bench_m0{host="h1"})`; the plain selector gives the same 23 points,
sum and bytes. It returns one series: this data has no `pod` label, so the grouping
collapses to a single group. The block covers about the first 23 minutes of the
30-minute run, and the query window is inside it, so this is one L2-sized block, not
a steady-state 24 h dashboard.

| Read | GETs | Bytes fetched | Share of the 1,374,005,851 B block | Time |
|---|---|---|---|---|
| Matching selector, ranged | 4 (+1 HEAD) | 12,954,203 | 0.94% | 108 ms |
| No-match selector, ranged (fixed cost only) | 3 (+1 HEAD) | 10,857,051 | 0.79% | 58 ms |
| Matching selector, whole object | 1 | 1,374,005,851 | 100% | 1,781 ms |

The ranged and whole-object reads return the same answer: 23 points, `sum=246668`.
Of the 12.95 MB fetched, 10.86 MB is fixed cost (footer, index region, offset
indexes) and about 2.1 MB is data pages. A query that matches all hosts reads 275 M
rows and stops at `query.max_raw_samples` (5 M), so I could not measure a wide
selector.

On this block the first clause of the Phase 4 exit (a cold single-series query on a
remote L2 block fetches under 5% of its bytes) holds. The plan's second clause, that
a new reader serves its first 24 h dashboard without whole-block downloads, is a
separate test: it does not hold on the L0/L1 set above (86 whole fills) and this
block does not test it. The run is one per setting on MinIO on the same machine, not
a remote bucket. Smaller L2 blocks are measured in the next sections.

This changes the earlier reading of the L0/L1 result: the miss was about block size,
not about the range reader. Blocks under the 4 MiB threshold (86 of the 118 before
compaction) are read whole by design, and compaction removes them.

### Second L2 block, 116 MB

The 1.37 GB block above is the last of five nested rewrites. I stopped the same
compaction at the first L2 (`BENCH_STOP_AT_FIRST_L2`: 7 passes, 12 merges, 20 s,
63,000,000 rows in 630 row groups, 116,346,203 B) and read it the same way.

| Read | GETs | Bytes fetched | Share of the 116,346,203 B block | Time |
|---|---|---|---|---|
| Matching selector, ranged | 3 | 4,148,571 | 3.57% | 21 ms |
| No-match selector, ranged (fixed cost only) | 2 | 3,099,995 | 2.66% | 19 ms |
| Matching selector, whole object | 1 | 116,346,203 | 100% | 101 ms |

Both ranged and whole-object reads return 6 points, `sum=14847`. This block is under
the 5% single-series gate. Of the 4.15 MB fetched, 3.10 MB is
fixed cost and about 1.05 MB is data pages.

The fixed cost follows the number of row groups, which I read from each footer, and
not the file size:

| Block | Rows | Row groups | Bytes per row | Fixed cost | Per row group |
|---|---|---|---|---|---|
| 116 MB | 63,000,000 | 630 | 1.85 | 3,099,995 B | 4.9 KB |
| 1.37 GB | 275,000,000 | 2,750 | 5.00 | 10,857,051 B | 3.9 KB |

That two-point estimate is superseded by the three-block fit in the next section. The window is 6 points
here and 23 in the larger block because the first L2 covers only the first 4 minutes
of the run.

### Third L2 block, 453 MB: the fixed cost against row groups

The 453 MB block is the second rewrite of the same chain, rebuilt from a fresh run
(`BENCH_C1_SECS=240`, 13 passes, 18 merges). It holds 115,000,000 rows in 1,150
row groups. Read the same way, cold, with the same three selectors:

| Read | GETs | Bytes fetched | Share of the 453,731,154 B block | Time |
|---|---|---|---|---|
| Matching selector, ranged | 5 | 7,037,778 | 1.55% | 47 ms |
| No-match selector, ranged (fixed cost only) | 3 | 4,940,626 | 1.09% | 30 ms |
| Matching selector, whole object | 1 | 453,731,154 | 100% | 630 ms |

The ranged and whole-object reads return the same answer: 10 points, `sum=45745`.

Fixed cost, measured on three L2 blocks (row groups read from each footer):

| Block | Row groups | Bytes per row | Fixed cost | Per row group | Fixed share of block |
|---|---|---|---|---|---|
| 116 MB | 630 | 1.85 | 3.10 MB | 4.9 KB | 2.66% |
| 453 MB | 1,150 | 3.95 | 4.94 MB | 4.3 KB | 1.09% |
| 1.37 GB | 2,750 | 5.00 | 10.86 MB | 4.0 KB | 0.79% |

A least-squares line through the three points is about 3.67 KB per row group plus a
0.76 MB floor. Its residuals are -0.9%, +0.8% and -0.1% at 630, 1,150 and 2,750 row
groups, so the linear model holds over this range; three points on one fixture still
do not prove it is linear. The size floor applies to L2 as well. The smallest real L2 I measured is 116 MB, which
fetched about 4.1 MB (3.57%). A single-series read costs 3.1 to 4.1 MB at that size, so
5% of the block needs about 60 to 85 MB. An L2 below that, which a low-ingest deployment
produces when a 2-hour window holds little data, fetches more than 5%; the 21 MB
synthetic block took 14.9%. A smaller chunk does lower the floor. The 21 MB block, cold, one series, same answer
(5,000 points, sum 49,990,000) at every setting, one run each:

| Threshold / chunk | GETs | Bytes fetched | Share of block |
|---|---|---|---|
| 4 MiB / 1 MiB (today) | 2 | 3,119,816 | 14.9% |
| 1 MiB / 256 KiB | 3 | 1,022,664 | 4.9% |
| 1 MiB / 64 KiB | 8 | 629,448 | 3.0% |

So at 256 KiB chunks the 21 MB block meets the 5% target, narrowly (4.9%), and 64 KiB
chunks leave margin. The same trade as in the 118-block tables applies: more, smaller
requests. The setting needs a real request price before it becomes a default. I also
reran the three real L2 blocks at the same settings (`sum by (pod)` with the matching
selector, cold, one run each; the 4 MiB / 1 MiB rows reproduce the earlier byte counts exactly):

| Block | 4 MiB / 1 MiB (today) | 1 MiB / 256 KiB | 1 MiB / 64 KiB |
|---|---|---|---|
| 116 MB | 3 GETs, 4,148,571 B (3.6%) | 5 GETs, 3,099,995 B (2.7%) | 8 GETs, 2,772,315 B (2.4%) |
| 453 MB | 5 GETs, 7,037,778 B (1.6%) | 6 GETs, 5,464,914 B (1.2%) | 8 GETs, 4,940,626 B (1.1%) |
| 1.37 GB | 4 GETs, 12,954,203 B (0.9%) | 5 GETs, 11,643,483 B (0.8%) | 8 GETs, 11,315,803 B (0.8%) |

Each setting returns the same answer as today (6, 10 and 23 points). On large L2 blocks
a smaller chunk saves 1.3 to 2.1 MB per query (11 to 25% of the bytes) for 1 to 5 more
GETs, so the request cost is small there: the block is read in a handful of ranges
either way. The request-count cost is large only on the many small L0 and L1 blocks.
The 152 MB block above is one synthetic L0 with 400 series,
so it shows the fixed floor and says nothing about how cost moves with L2 row-group
count; the bracket for a 200 MB L2 is the 116 MB and 453 MB real L2 blocks only.
The plan's problem statement uses a 200 MB L2 as its example size, but its exit
names no size, so I did not build a 200 MB block. For reference, a 200 MB
L2 holds about 1,080 row groups at 1.85 B/row and about 400 at 5 B/row, at 100,000
rows per group. The line then gives a fixed overhead of 2.2 to 4.7 MB, 1.1% to 2.4%
of 200 MB. That is the fixed footer-and-index overhead only, not the total bytes a
query fetches, and it is not shown to pass the exit. The 400-group case is outside
the 630 to 2,750 range the line was fitted on, so it is an extrapolation, and the
fit rests on one fixture with one run per block.

### First dashboard over a compacted set: one L2 and 40 L1 blocks

The plan's second exit clause, a new reader's first 24 h dashboard without
whole-block downloads, needs more than one block. I compacted the 118-block set to
quiescence in a copy (`BENCH_STOP_AT_FIRST_L2`, 7 passes, 12 merges) and reconciled
it, which leaves 41 live blocks: the 116 MB L2 and 40 L1 blocks, 267.9 MB in all
(the 81 L0 files left in the directory are superseded sources, not live blocks). I
published them and read the set cold with the 4 MiB threshold and 1 MiB chunks.

| Read | GETs | Bytes fetched | Share of the 267.9 MB set | Time |
|---|---|---|---|---|
| Matching selector, `bench_m0{host="h1"}`, ranged | 111 | 84,349,666 | 31.5% | 187 ms |
| No-match selector, ranged | 76 | 47,649,506 | 17.8% | 105 ms |
| Matching selector, threshold raised (whole fills) | 41 | 267,850,466 | 100% | 382 ms |

The ranged and whole-fill reads return the same answer: 30 points, `sum=418485`.

Where the bytes come from: 35 of the 41 blocks are at or over 4 MiB and are ranged,
and 6 blocks (6.5 MB, 2.4% of the set) are under it and are filled whole. So the
dashboard still makes 6 whole-block downloads, and the clause "without whole-block
downloads" is not met in a strict reading. Most of the fetched bytes are not whole
fills, though: the L1 blocks are about 4.25 MB, only just over the threshold, and a
ranged read of one costs about 1.1 MB even for a selector that matches nothing, a
quarter of the block, because the footer, index region and chunk alignment are most
of what a block that small holds. Across 34 L1 blocks that is most of the 41 MB of
no-match fetch beyond the L2 and the whole fills.

This does not measure a live system: it has no fresh L0 blocks (a real reader holds a
tail of 352 KB L0 blocks, each filled whole), the data is `e2e_bench` with series
sharing timestamps, and it is one series, one run, MinIO on the same machine. So the
share (31.5%) is for compacted data and would rise with an L0 tail.

#### Chunk size and threshold on the compacted set

The same 41 published blocks, read cold at four settings (one series, one run each,
`BENCH_RANGE_MIN_BYTES` and `BENCH_CHUNK_BYTES`). Each returns the same 30 points,
`sum=418485`. Requests are GETs plus one HEAD per ranged block, 41 at the lower
thresholds and 35 at 4 MiB. Time and fee use the assumptions in the L0/L1 table above
(20 ms per request, $0.40 per million GETs).

| Threshold / chunk | GET + HEAD | Bytes, one series | Bytes, no match | Serial / 8 in flight | Request fee |
|---|---|---|---|---|---|
| 4 MiB / 1 MiB (today) | 111 + 35 = 146 | 84.3 MB (31.5%) | 47.6 MB (17.8%) | 2.9 s / 0.36 s | $0.000058 |
| 1 MiB / 1 MiB | 112 + 41 = 153 | 84.3 MB (31.5%) | 46.6 MB (17.4%) | 3.1 s / 0.38 s | $0.000061 |
| 256 KiB / 256 KiB | 154 + 41 = 195 | 35.3 MB (13.2%) | 24.3 MB (9.1%) | 3.9 s / 0.49 s | $0.000078 |
| 256 KiB / 64 KiB | 213 + 41 = 254 | 22.6 MB (8.4%) | 17.5 MB (6.5%) | 5.1 s / 0.64 s | $0.000102 |

Moving the threshold from 4 MiB to 1 MiB changes nothing, because the L1 blocks are
about 3.8 to 4.3 MB and the L0 blocks, which that would catch, are not in this set.
The chunk size is what matters: 256 KiB chunks cut the bytes to 13.2% of the set,
and 64 KiB to 8.4%, for 1.3 and 1.7 times the requests. The no-match column shows
the fixed cost of opening blocks falling from 17.8% to 6.5% of the set.

No setting here reaches the 5% the single-series clause names, and that clause is
for one L2 block, not a mixed set. All of this is MinIO on the same machine, and the
time and fee columns are computed from the doc's assumptions, not measured against a
remote bucket. Whether 256 KiB chunks are worth 1.3 times the requests depends on a
real object-store request cost and latency, so I did not change either default.

**Whole-block downloads, checked per object.** The byte totals above cannot say
whether the ranged GETs together fetched a whole object. `scale_fixture` now wraps
its object store in a `RecordingStore` that records each ranged GET (set
`BENCH_COVERAGE=1`), and merges the ranges per object. The wrapper lives in the
fixture, so the production read path is unchanged, and the table below can be
regenerated. The ranges are snapshotted straight after the first (cold) run, so the
warm repeat cannot add to them; I reran all four rows after that fix and they are
unchanged. An earlier version of this table came from a hook in the range reader,
which I removed.

| Threshold / chunk | Objects ranged | Objects not ranged | Coverage of an object: max / median | Objects at 90% or more |
|---|---|---|---|---|
| 4 MiB / 1 MiB (today) | 35 | 6 | 51.0% / 50.8% | 0 |
| 1 MiB / 1 MiB | 36 | 5 | 100.0% / 50.8% | 1 |
| 256 KiB / 256 KiB | 41 | 0 | 49.6% / 20.2% | 0 |
| 256 KiB / 64 KiB | 41 | 0 | 30.7% / 12.5% | 0 |

"Not ranged" objects are the ones under the threshold, which the store downloads
whole. At 4 MiB six objects are whole fills. At 1 MiB five are whole fills (the
objects of about 1.0 MB) and one 1.39 MB object is ranged but covered 100%, so the
setting still downloads six objects in effect, which my earlier byte-total reading
could not show. At both 256 KiB settings every one of the 41 objects is ranged and
the most any object is covered is 49.6% and 30.7%, so on those two settings, on this
fixture, no object was downloaded whole. The 4 MiB setting's 35 ranged objects are
each covered about half (51.0%, of a 4.28 MB L1 block), which is not a whole-block
download but is most of what a block that small holds. The dashboard clause (no
whole-block downloads) therefore holds on the two 256 KiB settings on this set, which has
no L0 tail, and not on the 4 MiB or 1 MiB ones. With an L0 tail it does not hold at 256 KiB
chunks (next table). This is one series, one run each, no fresh L0 tail, `e2e_bench`
data.

A correction to earlier timings. Until this change `measure-s3` printed `query_ms`
and the request and byte counts after the warm repeat, not straight after the cold
run. The warm repeat sends no request and takes 0 to 4 ms, so the byte and request
counts it printed are unchanged, and the cold times in the tables above are too high
by at most a few milliseconds (a rerun of the 116 MB block reads 46 ms where the table
says 21 ms, which is run-to-run variation, not the warm repeat). `measure-s3` now takes
both straight after the cold run. The L0/L1 request-fee table's cold column predates
this and was not rerun.

#### The same coverage check on the 118-block set, with its L0 tail

The 41-object set above has no L0 blocks, and a live reader holds a tail of them. So
I ran the same coverage report on the published 118-block L0/L1 set (81 L0 blocks of
352 KB, 37 L1 blocks of 3.9 MB; `BENCH_PREFIX=real200k`, one series, one run each).

| Threshold / chunk | GETs | Bytes fetched | Objects ranged | Whole fills | Coverage max / median | Objects at 90% or more |
|---|---|---|---|---|---|---|
| 4 MiB / 1 MiB (today) | 182 | 105,969,418 (61%) | 32 | 86 | 51.0% / 50.9% | 0 |
| 256 KiB / 256 KiB | 301 | 58,783,498 (34%) | 118 | 0 | 100.0% / 100.0% | 81 |
| 256 KiB / 64 KiB | 424 | 36,828,938 (21%) | 118 | 0 | 62.9% / 62.8% | 0 |

The local source of this set (`/tmp/real200k`, blocks from an `e2e_bench` run) was
deleted after these measurements, so it cannot be republished. That directory held 178
`.parquet` files, and I did not record how the 81 L0 and 37 L1 blocks were selected from
them. To get a comparable set, run `e2e_bench` again, compact it until about 81 L0 and
37 L1 blocks remain, then publish. Expect byte and GET counts close to these but not
identical, since a new run writes different blocks.

All three return the same 30 points, `sum=418485`. At 256 KiB / 256 KiB, 81 objects
are covered 100%. The report does not break coverage down by level, but 81 is the
number of L0 blocks, and in the L1-only run above no object passed 49.6% at that
setting, so I read these 81 as the L0 blocks. A 352 KB block spans two 256 KiB chunks,
and the footer, index region and one page touch both. So on this set the 256 KiB
chunk setting does not avoid whole-block downloads: it turns the 81 whole fills into
81 ranged reads that together cover each block. At 256 KiB / 64 KiB no object reaches
90%, and the L0 blocks are covered about 63%, which is a partial read but most of a
block that small.

This replaces my earlier statement that the dashboard clause is met at 256 KiB. It
holds for that setting only on a compacted set, and on a set with an L0 tail it holds
at 64 KiB chunks and not at 256 KiB chunks. The 64 KiB setting costs 424 requests
against 182 today, 2.3 times, on this set.

### Finding: the L2 is 9 times larger per row than L1, because of the data

| Level | Rows | File bytes | Bytes per row | `timestamp_ns` per row | `value_float` per row |
|---|---|---|---|---|---|
| L0 | 1,000,000 | 352,239 | 0.352 | 0.019 | 0.196 |
| L1 | 8,000,000 | 4,251,974 | 0.531 | 0.065 | 0.396 |
| L2 | 275,000,000 | 1,374,005,851 | 4.996 | 2.648 | 2.285 |

Attribution on the current tree, by rewriting the first 8,000,000 rows of an L1 and
of the L2 through the production writer at zstd level 1
(`timestamp_encoding_by_group_size`, ignored test, bytes per row, `timestamp_ns` in
brackets):

| Row group size | L1, dictionary | L1, delta | L2, dictionary | L2, delta |
|---|---|---|---|---|
| 4,000 | 2.81 (0.73) | 3.04 (0.96) | 11.57 (7.94) | 6.48 (2.85) |
| 100,000 (today) | 0.54 (0.07) | 0.66 (0.19) | 4.98 (2.64) | 5.16 (2.81) |
| 4,000,000 | 0.47 (0.05) | 0.61 (0.19) | 3.53 (1.78) | 4.56 (2.81) |

"Delta" is `DELTA_BINARY_PACKED` with the dictionary off on `timestamp_ns`. The
rewrite reproduces both originals (L1 0.54 against 0.53, L2 4.98 against 5.00), so
the writer settings are not what differs, and neither group size nor delta encoding
closes the gap.

The data explains it (`timestamp_order`, same 8 M rows in each):

| | Series boundaries | Distinct timestamps | Forward step range |
|---|---|---|---|
| L1 | 19,999 | 4,000 | 92.8 to 108.0 ms |
| L2 | 581 | 13,750 | 13.1 to 535.1 ms |

In this ingest load (`e2e_bench`) every series in a request carries the same
timestamps, so series share timestamps exactly. An L1 row group of 100,000 rows holds
about 250 series that share about 400 timestamps, and the dictionary and zstd remove
the repeats. An L2 row group holds about 7 series of 13,750 rows each, with 13,750
distinct jittered nanosecond timestamps, so there is almost nothing to share. The
delta-encoded rewrite shows the real cost of those timestamps: about 2.8 B/row,
which is about what the jitter in the deltas needs. A merge keeps every row and
orders them series-then-time, the only valid order, so the L2's rows are the union
of the L1's rows and its size follows from them. I read this as the L2 being
ordinary, and I do not read it as a regression. I did not confirm that against the
original commit: a build of `17a61e5` ran zero merges on these blocks and I did not
find out why, so there is no earlier L2 to compare.

**The 0.35 to 0.53 B/row at L0 and L1 are flattered by this fixture**, and so are
the other L0/L1 sizes in this document. Real telemetry, whose series do not share
timestamps, would look more like the L2 than the L1. That affects the zstd, row-group
and Phase 4 sections below and above, each of which uses these blocks.

The rewrite chain is a separate cost: five successive rewrites of one window wrote
3.66 GB to produce a 1.37 GB result. A later, fuller run (`BENCH_C1_SECS=240`, 13
passes) wrote seven rewrites, 7.33 GB in total, for a 1.93 GB final block; that run
also folded the tail L1 blocks, so its shape differs from the first chain. The 1.37 GB
measurement stays valid as its own block, because each L1-to-L2 pass merges the whole
growing L2 again. The L2's `parqtel.compacted_sources` lists 275 L0 names, which is
exactly its 275 million rows at 1 million per L0, so the list is not inflated. I had
called it transitive and compared it with 141, the number of L0 files still on disk
after earlier compaction had deleted the rest. That was a wrong comparison.

I left the compactor and the writer defaults unchanged; changing a default is behind
the Phase 8 gate.

## Concurrent cold readers (Phase 7 condition)

Phase 7 is built only if cache misses dominate reader latency beyond about four
readers. This runs N fresh `measure-s3 sum-by` processes at once against the same
118 real blocks (`bench_m0{host="h1"}`, 24 h window), each with its own empty cache
directory. Each reader fetches the same 106.0 MB in 182 requests. "Warm" is the same
query repeated in the same process, which sends no request.

| Readers | Cold, mean | Warm, mean | Cold minus warm | Share of cold | Bytes fetched in total |
|---|---|---|---|---|---|
| 1 | 1.28 s | 0.46 s | 0.82 s | 64% | 106 MB |
| 2 | 2.24 s | 0.92 s | 1.32 s | 59% | 212 MB |
| 4 | 5.47 s | 2.10 s | 3.38 s | 62% | 424 MB |
| 8 | 12.76 s | 5.41 s | 7.35 s | 58% | 848 MB |
| 16 | 36.03 s | 16.81 s | 19.23 s | 53% | 1,696 MB |

Latency grows faster than linearly with readers, but the warm query, which touches
no object store, grows the same way (0.46 s to 16.8 s). All readers, and MinIO, run
on one 8-core machine, so this is mostly CPU contention between processes, not
cache misses. The part of the cold time that is not in the warm repeat stays
between 53% and 64% from 1 to 16 readers; it does not grow past four. That is not
evidence that misses dominate beyond four readers. It is also not evidence they do
not: a real deployment puts readers on separate hosts, and this cannot show that.

What the table does show is that total bytes fetched grow linearly with readers,
because every cold reader fetches the same blocks. A rendezvous-hash router would
send each query's blocks to one reader and remove that duplication. Whether it
matters depends on how often a real reader is cold, which this does not measure.
Phase 7 is therefore not built. Deciding it needs readers on separate hosts and a
warm-reader steady state.

The first attempt at this sweep hung for 280 s on the two-reader run. I did not find
out why; the rerun, with the same commands in a script, finished.

## Index query for a narrow window (C6)

Measured by `scale_fixture measure index`, which times `BlockIndex::query` for a
metric name over the newest hour (averaged over 200 calls) and over the whole
retention.

| Blocks | Whole retention | Newest hour, before | Newest hour, after |
|---|---|---|---|
| 10,000 | 2.8 ms | 33 µs | 18 µs |
| 100,000 | 31 to 40 ms | 726 µs | 18 to 19 µs |

Before, a narrow query took the `start <= end` prefix and checked every block's end
time in it, about 7 µs per 1,000 blocks, so the newest hour cost 726 µs at 100,000
blocks and about 7 ms at 1,000,000 (extrapolated, not measured).

`BlockIndex` now keeps the running maximum of the end times, which never decreases
even though end times are not ordered by start. A binary search on it finds the
first block that can reach the window, so a query visits only blocks between that
bound and the `start <= end` bound. The newest hour costs 18 µs at both 10,000 and
100,000 blocks, flat in the block count, because the same 96 blocks match. The
whole-retention query is unchanged, since it needs every block. The whole-retention
column moved from 47 ms to 31 to 40 ms between runs, which I attribute to machine
noise, not to this change.

`BlockIndex.blocks` is now a read-only view (`Blocks`, which derefs to a slice with
no mutable access). Every change goes through `add`, `remove`, `replace` or
`retain`, which re-sort and rebuild the running maximum. A first version kept the
vector public and detected a stale maximum by length; that cannot see "drop k blocks,
add k", which retention followed by a flush produces. The test
`query_matches_a_linear_scan_through_same_length_edits` pins `query` against a linear
scan through that case, including a wide old block among narrow later ones. A second
test, `query_matches_a_linear_scan_over_random_edits_and_edge_windows`, runs 300
random adds, removals, retains and replaces and checks `query` against a linear scan
over windows that start or end exactly on a block's edge. I confirmed it catches a
bound slip: changing the search to `max <= start_ns` makes it fail in the first
round.

Not done from the plan's wording for this item: `query` still returns clones of
every matching block, not references. That clone is why the whole-retention query
stays at 31 to 40 ms; the narrow query clones only the 96 blocks it matches.

The warm repeat of a single-series query on the 152 MB remote block sends no GET and
no HEAD (8 ms, against 29 ms cold), because the block's length is remembered per key.

## zstd levels (Phase 8)

Measured by the ignored test `zstd_levels_by_size_and_decode_time` in
`crates/parqtel-core/src/storage/block_file.rs`. It rewrites a block through the
production block writer (page statistics, bloom filters, plain body column,
series or log index) at each level, then decodes every row and times that. The
blocks are ones the 200K points/s ingest run wrote. That load is synthetic: every
series shares its timestamps, which flatters L0 and L1 sizes (see the L2 finding in
the Phase 4 section), so the ratios say little about real telemetry.

| Block | Rows | Level | Bytes | Write | Decode |
|---|---|---|---|---|---|
| L0 | 1,000,000 | 1 | 377,537 | 92 ms | 48 ms |
| L0 | 1,000,000 | 3 | 373,580 | 90 ms | 49 ms |
| L0 | 1,000,000 | 6 | 353,509 | 99 ms | 52 ms |
| L0 | 1,000,000 | 9 | 350,505 | 117 ms | 54 ms |
| L0 | 1,000,000 | 12 | 348,827 | 144 ms | 51 ms |
| L1 | 8,000,000 | 1 | 4,307,335 | 1,050 ms | 378 ms |
| L1 | 8,000,000 | 3 | 4,256,237 | 705 ms | 390 ms |
| L1 | 8,000,000 | 6 | 4,188,063 | 968 ms | 374 ms |
| L1 | 8,000,000 | 9 | 4,188,253 | 773 ms | 487 ms |
| L1 | 8,000,000 | 12 | 4,170,792 | 1,203 ms | 410 ms |

From level 1 to 6 the L1 block shrinks 2.8% and the L0 block 6.4%. Decode time
does not move with the level up to 6 (374 to 390 ms for L1; the 487 ms at level 9
looks like noise, since level 12 decodes in 410 ms). Write time is under 1.2 s at
every level for 8 M rows. Single runs on a loaded machine, so differences under
about 10% are not meaningful.

I did not change any default or add a per-level setting. A 3% saving on this data
does not justify one, and the plan's "level 3 to 6 for L1 and L2, level 1 for L0"
needs blocks from real telemetry. When it is added, the setting has to reach every
writer of merged output: the metric, log and trace stream merges in
`stream_compactor.rs`, the legacy merge in `compactor.rs`, and the rollup writer
in `rollup.rs`, and an explicit `compression_level` should win over the
compaction default.

A separate 152 MB fixture block written at levels 1, 3, 6 and 9 came out at
152,141,964, 152,095,964, 152,101,564 and 152,101,564 bytes, in 4.4, 3.2, 3.4 and
3.9 s. The size moves by under 0.1% and levels 6 and 9 are byte-identical, so the
fixture's regular values cannot show what a level buys.

## Row group size (Phase 8)

Measured by the ignored test `row_group_size_by_footer_and_decode` in
`crates/parqtel-core/src/storage/block_file.rs`: the 8,000,000-row L1 block from
the 200K points/s ingest, rewritten through the production writer at zstd level 3
with no series index, so the footer is Parquet metadata only. Decode is a full
scan of every row, not a selective read. Single runs. The block's series share their
timestamps exactly, which flatters its size and favours small row groups (see the L2
finding in the Phase 4 section); real telemetry would compress less.

| Row group size | Row groups | File | Footer | Full decode |
|---|---|---|---|---|
| 10,000 | 800 | 11,086,121 B | 1,300,496 B | 567 ms |
| 50,000 | 160 | 5,226,985 B | 343,960 B | 472 ms |
| 100,000 (today) | 80 | 4,256,237 B | 223,161 B | 434 ms |
| 250,000 | 32 | 4,023,384 B | 150,009 B | 425 ms |
| 1,000,000 | 8 | 3,804,394 B | 112,915 B | 425 ms |

Smaller groups cost a lot: at 10,000 rows the file is 2.6x the size at 100,000 and
the footer is 5.8x larger. The footer is the fixed cost of every cold range read,
so 223 KB at the current size is already about a fifth of the 1 MiB chunk a ranged
read fetches. Going from 100,000 to 250,000 saves 6% of the file and a third of the
footer. What it costs is selectivity: a single-series read decodes whole row
groups, and these numbers do not measure that, because the block holds no real
series structure. I changed no default. A per-signal default needs a selective
query measured over real data at each size.

### Selective read by row group size

The test above says nothing about selectivity, so I wrote one block per size with
`scale_fixture` (`BENCH_ROW_GROUP`): 400 series x 50,000 rows, zstd level 3, with
the series index. Local reads are `measure single` (one series, 9,999 points, the
same result at every size) and remote reads are a cold `measure-s3 single` against
MinIO.

| Row group size | File | Footer | Local read | Cold GETs | Cold bytes fetched | Cold read |
|---|---|---|---|---|---|---|
| 10,000 | 223.4 MB | 3.04 MB | 34 ms | 4 | 5.34 MB (2.4%) | 46 ms |
| 50,000 | 226.2 MB | 619 KB | 17 ms | 3 | 3.89 MB (1.7%) | 39 ms |
| 100,000 (today) | 152.1 MB | 312 KB | 13 ms | 4 | 3.20 MB (2.1%) | 24 ms |
| 250,000 | 107.3 MB | 125 KB | 12 ms | 4 | 3.50 MB (3.3%) | 23 ms |
| 1,000,000 | 85.0 MB | 33 KB | 12 ms | 7 | 6.39 MB (7.5%) | 27 ms |

Local reads were three runs each and identical within 1 ms. Cold reads are one run.

What this shows for this data (each series is contiguous, so a series falls in one
or two row groups at every size):

- **Where the size goes.** Summing each column's compressed bytes across row
  groups (`bloom_filter_bytes_by_column`) puts the growth in `timestamp_ns`: 44.9
  MB at 1,000,000 rows per group, 103.6 MB at 100,000 and 165.2 MB at 10,000, which
  is 74% of the 10,000-row file. The two bloom filters are not the cause: 1.9 KB,
  18.8 KB and 188 KB in total at the three sizes. Nor is the footer, which differs
  by 3 MB across a 70 MB gap. I have not found why timestamps compress worse in
  short row groups; the encoding or the dictionary fallback is the place to look.
  **This does not carry over to real blocks.** A server-written L1 block from the
  200K/s ingest run (8 M rows, 80 row groups, 4.28 MB) spends 519 KB on
  `timestamp_ns` (12%) and 3.2 MB on `value_float` (75%). So the size column above
  describes the fixture's timestamp layout, not production data, and the row group
  sizes below were not compared on real data. The cold-read bytes depend on the
  selected row group's size and are less sensitive to this.
  Here the footer is only the fixed cost a cold read pays up front.
- Row groups of 10,000 and 50,000 are worse on both counts: the file is 47% to
  49% larger and the local read is slower, because each series spans many groups.
- Between 100,000 and 250,000 there is no measurable difference in time. 250,000
  gives a 30% smaller file and a 60% smaller footer.
- At 1,000,000 a cold read fetches twice the bytes (6.39 MB against 3.20 MB) and
  makes 7 requests, since a selected row group is now 1 M rows. This is where the
  selectivity cost appears, and it is 7.5% of the block, over the plan's 5% gate.

So 100,000 is a reasonable metrics default and 250,000 is a defensible alternative
that shrinks the file and footer; I did not change it, because it comes from one
synthetic shape of data with contiguous series. The sweep does not cover logs or
traces, whose row-group pruning works on time and `trace_id`, not on series.


### Row group size on a real block

The sweep above is on fixture data. This one rewrites a server-written L1 block from
the 200K points/s ingest run (8,000,000 rows, 80 row groups of 100,000, written at
zstd level 3) through the production writer at each group size, using the ignored
test `row_group_size_by_footer_and_decode`. It reads the block back to time a full
decode.

| Rows per group | Row groups | File | Footer | `value_float` | `timestamp_ns` | Full decode |
|---|---|---|---|---|---|---|
| 10,000 | 800 | 11.09 MB | 1.30 MB | 6.72 MB | 1.92 MB | 517 ms |
| 50,000 | 160 | 5.23 MB | 344 KB | 3.75 MB | 651 KB | 409 ms |
| 100,000 (today) | 80 | 4.26 MB | 223 KB | 3.20 MB | 470 KB | 381 ms |
| 250,000 | 32 | 4.02 MB | 150 KB | 3.11 MB | 416 KB | 379 ms |
| 1,000,000 | 8 | 3.80 MB | 113 KB | 3.01 MB | 370 KB | 368 ms |

The fixture's finding carries over, and the explanation I could not give for it
changes. On this block the growth is in `value_float` (3.0 to 6.7 MB) as well as
`timestamp_ns` (0.37 to 1.9 MB), and the footer grows with the group count too (113
KB to 1.3 MB). Smaller groups give each column less data to compress over, and each
group repeats its own page headers, statistics and bloom filters. I have not
separated those effects. Against today's 100,000, a 250,000 group makes the block
5.5% smaller with a 33% smaller footer and no change in decode time. A 10,000 group
makes it 2.6 times larger. This is still one block from one synthetic load, and it
does not say how many bytes a selective read fetches at each size; the fixture sweep
above is the only data on that.

## `label_names` in the catalog (C5)

Sized by serialising one catalog entry with 0, 2, 40 and 200 label names of about
24 bytes each: 308, 352, 1,256 and 5,196 bytes. At the fixture's two label names the
field is 12% of an entry. At 40 names it is 75%, and at 200 it is 94%. So the
saving depends on how many label names a block carries, which the fixture does not
vary.

The plan says the field's consumers read only the last 3 to 5 blocks. That is wrong
for all three consumers on a reader. A reader builds its index from
`CatalogBlock::to_metadata`, which sets `label_values` to empty and copies
`label_names` from the catalog:

- `list_labels` (`/api/v1/labels`, Grafana SimpleJSON) and the storage index snapshot
  call `BlockIndex::all_labels`, which unions `label_names` over every block. With
  the field gone, a reader lists only its buffered and local labels.
- `list_label_values` falls back to scanning the last five blocks whose
  `label_names` contains the label. Adopted blocks have no `label_values`, so this
  filter is the only way a reader finds remote values. With the field gone it
  selects nothing and `/api/v1/label/<name>/values` returns nothing for remote data.
- `get_log_fields` samples `label_names` from the last three log blocks. With the
  field gone a reader's common-field list is empty.

So the field is not removed. Removing it needs three things, none built: a
replacement for `all_labels` (a per-signal label-name set in the catalog, which has
to shrink when retention retires the last block carrying a label, for instance by a
per-label block count), a `list_label_values` fallback that treats an empty
`label_names` as "may contain", and a reader-side test that builds an index only from
`CatalogBlock::to_metadata` and checks all three consumers. Republishing unchanged
blocks must also still write no delta, so what `from_metadata` emits has to match the
view block exactly.

Measured share of a serialised index entry, from two real shapes:

| Index | Blocks | `label_names` | `metric_names` | `services` |
|---|---|---|---|---|
| Fixture, 100K blocks (2 label names) | 100,000 | 11.3% | 13.7% | none |
| Server-written, 200K/s ingest (6 label names) | 118 | 15.0% | 21.5% | 9.0% |

A per-signal set would save about the `label_names` share. On the fixture that is
3.3 MB of the 29.1 MB sidecar, the same fraction as the catalog. It is not the
dominant cost: `metric_names` is larger, and the plan keeps it. The snapshot is read
in full only at fold time and on a reader's first adoption, so I have not shown the
saving matters at 1 M blocks. This stays open for you to decide.

## Trace by id over retention (Phase 2 exit)

Measured by the ignored test `trace_by_id_over_retention`
(`crates/parqtel-core/src/storage/tests/traces.rs`). One block per hour, 100,000
spans each in 10,000-row groups, written zstd level 3 and sorted by
`(service, trace_id, start_time)` like a compacted block. Trace ids are hashed, so
each row group's min/max covers most of the id space and statistics alone cannot
reject it. One trace of five spans sits in the newest hour. The query is always the
newest 24 hours and goes through `BlockIndex::query`; only the retained data grows
between rows. The test asserts all five spans come back.

| Retained | Blocks retained | Blocks queried | Row groups | Kept by statistics alone | Kept by statistics and bloom | Index query | Scan |
|---|---|---|---|---|---|---|---|
| 1 day | 25 | 25 | 250 | 149 | 1 | 22 us | 3 ms |
| 3 days | 73 | 25 | 250 | 149 | 1 | 1 us | 2 ms |
| 7 days | 168 | 25 | 250 | 149 | 1 | 1 us | 4 ms |

Both halves of the exit hold. Latency stays flat as retention grows from 1 to 7
days, because the index narrows the query to the same 25 blocks. The bloom filter
does the row-group pruning: statistics keep about 60% of the row groups and the
filter cuts that to one.

An earlier version of this section widened the query window with the retention and
reported latency rising from 4 to 12 ms. That measured a larger query, not a larger
store, and its conclusion that latency was not flat was wrong.

What this does not show: a query whose window grows with retention (a 7-day trace
search) still opens every block in the window, at about 0.05 ms per block here.
Local files with a warm page cache, so no object-store latency. Single runs.

## Not done, by decision

- **Phase 7, reader locality routing: not built.** The plan builds it only if cache
  misses dominate reader latency beyond about 4 readers. A single-host sweep to 16
  readers cannot separate cache misses from CPU contention, so the condition is neither
  shown nor refuted. Revisit with readers on separate hosts.
- **Phase 8, sizing and codec levels: no default changed.** Per-signal row group and
  page sizes, and zstd levels for L0/L1/L2, need real telemetry blocks: every L0/L1
  size here comes from `e2e_bench`, where all series share timestamps, and the two L2
  blocks differ (1.85 and 5.00 B/row). The plan also requires the pending UAT checks in
  `docs/development/memory-backlog.md` (items 3, 12, 13) first; they need the uat-oman
  environment. Measured so far: L1 shrinks 2.7% from zstd level 1 to 6 on synthetic
  ingest blocks.
