# 1.0 qualification report

**Verdict: not qualified for 1.0.** The 10 B log and 10 B metric point latency
gates have not been measured. The [latency](#latency) results, the recovery
rehearsal and the [fixed-load run](#fixed-load-while-blocks-compact) below ran
on commit `64ff08e` (the `v0.7.0` release), release build,
on one Apple M1 (8 cores, 8 GB, local disk) on 2027-01-01, with load averages of
10 to 75 around the runs. Every other result is from earlier commits on
2026-12-31 and has not been repeated on `64ff08e`.

All 11 CI checks passed on `64ff08e`.

## Gates

| Gate | State | Evidence |
|---|---|---|
| Interactive logs, 10 B | **not measured** | passes at 10 M only |
| Interactive metrics, 10 B points | **not measured** | at reduced scale the 24-hour dashboard passes under [mixed ingest](#the-dashboard-without-pre-aggregation) only with `preaggregated=true` |
| Correlation drill-down under 1 s | passes with 10 M logs and spans | `exemplar_to_logs`: worst p95 468 ms idle, 553 ms under load |
| Correctness | no unexplained differences in the checks below | one known rollback difference |
| Ingestion | partly | 200,000 items/s held for 21 minutes while blocks compact; the stable maximum per signal comes from short runs ([ingest rates](#ingest-rates)) |
| Elasticity | partly | scale, reader, paused-compactor and racing-compactor checks pass; see [not tested](#not-tested) |
| Migration and rollback | partly | single node and a sharded rollback to 0.6.3 checked; upgrade to the 1.0 candidate not yet run |
| Storage contracts | partly | emulators and a one-node Ceph; GCS in part, no live cloud provider |
| SearchBench parity | not started | a competitive target that does not block release |

## Other checks

The function parity matrix check, with the arguments CI uses, and `helm lint`
over every file in `deploy/helm/parqtel/ci/` passed.

## Latency

`scripts/bench/qualify.py`, gates and method from
`scripts/bench/qualification.json`. Both runs are reduced scale, so the runner
reports `not a qualification`. The loaded columns repeat the warm passes while
`otlp_load ... mixed` sends 200,000 items a second over OTLP/gRPC; both loads
held that rate with no refused batch. The query gates show the worst p95 of
three warm runs at concurrency 8:

| Gate | 10 M, idle | 10 M, loaded | One day, idle | One day, loaded | Limit |
|---|---:|---:|---:|---:|---:|
| trace lookup | 20 ms | 164 ms | — | — | 1 s |
| newest 100 filtered logs | 129 ms | 218 ms | — | — | 1 s |
| selective text | 60 ms | 71 ms | — | — | 1 s |
| indexed count | 223 ms | 288 ms | — | — | 1 s |
| exact metric selector | 4 ms | 9 ms | 2 ms | 3 ms | 1 s |
| one-hour rate over 100 series | 14 ms | 26 ms | 22 ms | 26 ms | 1 s |
| 24-hour dashboard, `preaggregated=true` | 105 ms | 247 ms | 318 ms | 387 ms | 1 s |
| trace to logs, from a known trace id | 343 ms | 591 ms | — | — | 1 s |
| exemplar to logs | 468 ms | 553 ms | — | — | 1 s |

Delay until searchable is a separate probe, run once per condition: for 30
seconds it writes a marked log record and searches for it, while writing 500 log
records every 0.1 s. It writes logs even on the metrics-only day, so its day
columns measure log search on that node, not metrics:

| Probe | 10 M, idle | 10 M, loaded | One day, idle | One day, loaded | Limit |
|---|---:|---:|---:|---:|---:|
| delay until searchable, p95 | 9 ms | 19 ms | 10 ms | 16 ms | 2 s |

10 M means 10 M logs, 10 M spans and 10 M metric points; one day means 57.6 M
points. Both used 10,000 series against a frozen target of 100,000. The 10 M
metric data spans about 4 h, so only the day columns test a full day.

The slowest query under load was trace to logs, at 591 ms. The machine's load
average was 75 when the 10 M run started and 10 to 21 after it. Each figure is
from one run of the runner, on a busy machine, so a difference from an earlier
report is not evidence that the code changed speed.

## Scope for 1.0

Decided by the maintainer on 2027-01-01. None of these relaxes a release gate in
the project brief; each says how a requirement outside the gates, or a condition
on one, is reported.

| Item | Decision for 1.0 |
|---|---|
| 24-hour metrics dashboard gate | Passes on the `preaggregated=true` result. The report states that condition; the raw path is measured and reported separately (below) |
| Cost-based plan choice | A [known limit](#known-limits). It is a brief requirement (section 07), not a listed release gate |
| Tenant and dataset keys | 1.0 is single-tenant. Storage has no tenant keys, so tenant leaks are not tested and the correctness gate is claimed for one tenant only; see [known limits](#known-limits) |
| PromQL issues #119 to #129 | #119 and #125 were already fixed and are closed with HTTP evidence. #128 (a `sum`/`avg` group mixing floats and native histograms returned the float total) is fixed in #224. #120 to #124, #126, #127 and #129 stay open as known limits, listed in `compat/KNOWN_DEVIATIONS.md` or their issues |

## The dashboard without pre-aggregation

Measured on `27392fb`, not repeated: without `preaggregated=true` the 24-hour
dashboard **does not pass under the mixed load**. Three loaded passes took 439,
547 and 2,047 ms at 10 M, and 1,113, 872 and 1,105 ms on the full day. Profiling
found CPU saturation (0.33 to 0.38 CPU seconds a query, on four performance and
four efficiency cores) and no single defect. Sharing decoded blocks between
concurrent scans, other encodings and lower `query.max_concurrent_scans` did not
bring it under 1 s.

`preaggregated=true` moves the range onto 5-minute boundaries and answers from
the newest sample of each series in each step. Values equal the raw answer at the
times they are labelled with.

## Correctness and recovery

| Check | Result |
|---|---|
| `scripts/checks/crash_recovery.py` | every acknowledged log, span and point returned once over 6 cycles of `kill -9` and clean stops |
| `scripts/checks/selector_semantics.py` | 27 label matchers match a brute-force reference |
| `scripts/checks/ranked_equivalence.py` | same totals and scores with word index, filters and scan |
| `scripts/checks/collector_roundtrip.py` | 24 of 24 checks through an OpenTelemetry Collector |
| `scripts/demo/correlation_workflows.py` | all three investigations give the known answer |
| `scripts/checks/scale_cycle.py` (MinIO) | 1 to 3 to 1 readers, a writer removed and a writer killed: no record lost or repeated |
| `scripts/checks/live_reader.py` (MinIO) | 0 wrong answers in 8,250 queries during ingest |
| `scripts/checks/backfill_interrupted.py` | 5 of 5 SIGKILLs part way through rebuilding 40 log index files; every search total unchanged, all 40 rebuilt, no `.tmp` left |
| `scripts/checks/paused_compactor.py` (MinIO) | a compactor stopped with SIGSTOP while a second took the lease and committed a merge. The first was then resumed with the second also paused, inside its lease, and with unmerged blocks in a closed window: it reported the lease lost and failed `/ready`, and for two renewal intervals the lease head and the listed blocks did not change. A third compactor beside a live one exited with "another live process". The reader returned all 30,000 records once at every step |
| `scripts/checks/replay_after_merge.py` | a SIGKILL with 3,000 unflushed log records after a merge, in two layouts; the check restarts the server cleanly once before the merge, because the last block holds exactly `max_rows_per_block` rows and stays open until the next batch overflows it or `block_duration_secs` (1,800 s for logs) passes; a clean stop flushes it. Contiguous: the 9,000-row merge kept its WAL range, 3,000 records replayed, no warning. Gapped (window A, then B, then A): the 6,000-row merge of A has no WAL range and the restart warns "no WAL range", yet it replayed only the 3,000 unflushed records. Both returned 12,000 of 12,000 records once. The script asserts the merge's range, the replay count, the warning and the block it names from the log of the post-kill start only. For this layout the warning was a false alarm. It stays, because a block with no range can also be legacy or copied-in data the server cannot check. Other volumes, including the demo's three `l1` blocks with no range, were not checked |

`backfill_interrupted.py`, `paused_compactor.py` and `scripts/checks/sharded_rollback.py`
ran a release build of `b65f851`, whose code `main` holds unchanged at `545192b`;
`replay_after_merge.py` ran the same binary (log compaction is unchanged since). The
other rows were measured on earlier commits and not repeated.

## Upgrade and rollback

Measured on an earlier commit, not repeated:
`scripts/bench/harness.py --from-bin <0.6.3 binary> --count 200000`: every
answer matched after upgrading (the baseline was built from the `v0.6.3` tag).
After rolling back to 0.6.3, with a tenth more
written by the new version, one query differed: the non-ASCII term returned 0 of
221, which is the 0.6.3 bug fixed here. The command exits 1 for that reason.
Order of work: [upgrading from 0.6.3](../operations/upgrading-to-1.0.md).

`scripts/checks/sharded_rollback.py` on MinIO, against the published 0.6.3
binary (checksum verified): two writers, a compactor and a reader on the new
build took 16,000 log records, including a merged block. Every node was stopped
and the same nodes started on 0.6.3. The 0.6.3 reader returned all 16,000 once;
0.6.3 writers then took 6,000 more, and the reader returned all 22,000 once the
writers had stopped. It does not read while 0.6.3 writers still hold unflushed
rows, which 0.6.3 readers are known to miss.

A recovery rehearsal also ran on `64ff08e`:
`harness.py --from-bin <published v0.7.0 binary> --count 200000`. The published
binary and the build under test both come from `64ff08e`, so this checks that a
second build can take over and hand back a data directory; it does not test an
upgrade. Neither phase had a failed query. The upgrade and rollback check must
run against the 1.0 candidate.

## Storage backends

`cargo test -p parqtel-core --test object_store_contract`. A real service runs
only when `PARQTEL_CONTRACT_PROVIDER` is set; without it that test skips and
reports success. All results are local emulators or a local Ceph, none a live cloud provider.

| Backend | Result |
|---|---|
| In memory, filesystem, injected faults | pass |
| MinIO (S3) | pass |
| Azurite (Azure), generated account | pass |
| `fake-gcs-server` (GCS), earlier commit | ignores create preconditions: reads, writes and the startup refusal only |
| `fsouza/fake-gcs-server` 1.56.0, on `64ff08e` | rejects the client's uploads (`invalid uploadType`), so conditional writes to GCS remain untested |
| Ceph RGW 19.2.9, one in-memory OSD | pass, and `scripts/checks/scale_cycle.py` passes on it |

`scripts/bench/live_s3.py` runs a capped test against a real bucket. It has not
been run against a live provider.

## Alert evaluation

Alert reads use their own scan slots (half the query budget, at most four).
`cargo test --release -p parqtel-query --test alert_cost -- --ignored --nocapture`,
168 hourly blocks of 100 series, median of 5:

| Rule, beside 8 dashboard clients | Through the query pool | Own slots |
|---|---:|---:|
| 5-minute threshold | 2 ms | 1 ms |
| 1-day anomaly | 239 ms | 238 ms |
| 7-day anomaly | 2,468 ms | 3,314 ms |

A week-long anomaly rule is 34% slower than it was through the query pool, and
on an idle node it is faster, 661 ms against 889 ms. No rule has a deadline.

## Ingest rates

Measured on `27392fb`, not repeated.
`crates/parqtel-server/examples/otlp_load.rs`, OTLP/gRPC, batches of 1,000, 8
connections, load generator on the same machine. These 20 to 45 second runs do
not show that a rate holds while blocks compact.

| Signal | Accepted per second | Batch p99 | Peak memory | Refused batches |
|---|---:|---:|---:|---:|
| logs | 1,175,000 | 104 ms | 570 MB | 0 |
| metric points | 1,980,000 | 10 ms | 508 MB | 0 |
| spans | 765,000 | 34 ms | 1,530 MB | 773 |
| all three in turn | 1,314,000 | 48 ms | 1,527 MB | 2 |
| all three at 300,000/s, 45 s | 300,000 | 16 ms | 967 MB | 0 |

Refused batches get `UNAVAILABLE`, which OTLP clients retry.

### Fixed load while blocks compact

`scripts/checks/sustained_ingest.py --rate 200000 --minutes 20` on `64ff08e`:
`otlp_load ... mixed` at 200,000 items a second for 21 minutes on a fresh
server, with compaction every 60 seconds instead of the default 300 for metrics
and 3,600 for logs, so merges ran during the test.

| Result | Value |
|---|---:|
| accepted, whole run and slowest minute | 200,000 items/s |
| refused batches, rejected requests, dropped buffer rows | 0 |
| delay until searchable, 1,183 probes | p50 8 ms, p95 18 ms, max 33 ms |
| peak memory (RSS) | 1,236 MB |
| unmerged metric blocks | rose to 76–99, then fell to 12–28 at each merge |
| buffered rows | 0.4 M to 2.2 M |

The unmerged metric block count rose and fell in a cycle of about 4.5 minutes
and did not climb from one cycle to the next. 21 minutes does not show that
this holds for hours, and the rate is the one the latency runs used, not a
measured maximum.

## Not tested

- 100 M, 1 B and 10 B records. The two 10 B runs need about 610 GB and 210 GB
  of disk with compaction headroom (see [the machine](#the-machine)); this
  machine has about 13 GB free.
- A rolling upgrade from 0.6.3 was tested once on MinIO, for log records only
  ([upgrading](../operations/upgrading-to-1.0.md)); the sharded rollback above
  covers log records only too.
- Conditional writes on GCS: no local emulator both accepts the client's uploads
  and honours create preconditions, and no live bucket was used.
- Metrics and duplicate spans in the live reader check, and several readers.

## Known limits

- A reader reports, rather than prevents, an answer that may be missing a
  writer's unflushed rows (`x-parqtel-incomplete`,
  [troubleshooting](../operations/troubleshooting.md)).
- Rows that overflow the query buffer are missing until their block is
  published. Answers say so (`x-parqtel-incomplete`) but cannot return them.
- Records with equal timestamps are chosen differently before and after a
  flush. Reproduced on `64ff08e`: five log records with one timestamp, asked
  for the newest two, return the first two to arrive while unflushed and the
  last two once flushed. Unflushed rows break ties by arrival order, block scans
  by their reverse.
- Severity, trace ID and span ID have no postings, by choice: block counts and
  columns cover severity, and trace ID lists cost about 3.2 bytes a record. Dense
  bitmaps are built in memory, not stored.
- The per-principal byte budget counts records decoded from blocks only, not
  unflushed or remote rows, aggregation state or the response.
- The query planner follows a fixed order; it does not choose a plan from
  measured cost, except that scans choose how to read a remote block
  ([measurements](query-planner-design.md)). The project brief requires this
  across the query paths, so it is met only in part.
- Disk has no tier for range-read chunks, and unfinished multipart uploads need a
  bucket lifecycle rule.
- Storage has no tenant, dataset or partition keys, so 1.0 is single-tenant:
  auth scopes datasets by token, but every dataset shares one store.
- Open PromQL differences: no warning or info annotations (#121),
  exponential-schema native histograms and their counter-reset hint (#120,
  #122), start timestamps (#123, #127), the default ParQL endpoint rejecting a
  selector with only `__name__` (#126), and no explanation for an empty `_bucket`
  answer when classic series are off (#129). #124 is a compatibility-harness
  artefact, not a product difference.

## To finish qualification

### The machine

The two runs are separate and can use one machine in turn. Sizes come from two
runs of the same harness data, 2 M and 20 M of each record, on a release build
of `b65f851` on an 8-core M1:

| Bytes in blocks and indexes (WAL excluded) | 2 M | 20 M |
|---|---:|---:|
| a log | 17.5 | 16.5 |
| a span | 12.8 | 12.5 |
| a metric point | 10.3 | 10.3 |
| WAL on disk at the end, all signals | 0.57 GB | 0.59 GB |

Bytes per record held or fell slightly as the count grew. The WAL kept only the
newest segments, up to its commit point, at both sizes, so it does not grow with
the data. Seeding ran at 322,000 log-and-span items a second and 516,000 points
a second at 20 M. Nothing at 100 M or above has been measured, so the sizes
below scale the larger of the two figures linearly, and the runs themselves are
the check.

| | Logs run (10 B logs + 10 B spans) | Metrics run (10 B points, 100,000 series) |
|---|---|---|
| Blocks and indexes, measured rate scaled | about 300 GB | about 100 GB |
| With 2x for compaction | about 610 GB | about 210 GB |
| Seeding at 300,000 items/s | about 19 h | about 9 h |

| Resource | Minimum | Why |
|---|---|---|
| Disk | 1 TB free on one local NVMe volume: about 610 GB measured-and-scaled for the logs run with compaction headroom, the WAL (about 0.6 GB), and a provisioning margin of about 60% for growth the 20 M run cannot show (not a measured size) | compaction writes a merged block before it deletes its sources |
| CPU | 16 cores | 8 query workers at concurrency 8, plus seeding, compaction and the loaded pass's `otlp_load` on the same host |
| Memory | 32 GB | peak RSS was 1.2 to 2.3 GB at 10 M; caches, the query buffer and compaction grow with the data, and the page cache holds warm blocks |
| OS | Linux x86_64 or arm64 with Rust 1.88 or newer and Python 3; the release build directory took 3.6 GB here | `cargo build --release` and the runner |
| Network | none for the runs | the client runs on the same host, which meets "same-region" |
| Time | about 2 days for both runs in turn | seeding, then 3 warm runs, a cold pass and a loaded pass per run |

A cloud instance with local NVMe fits. For example, AWS lists `i4i.4xlarge` at
16 vCPU, 128 GiB and one 3,750 GB Nitro SSD, which fits both runs with room to
spare; `m6id.4xlarge` (16 vCPU, 64 GiB, one 950 GB NVMe SSD) holds both runs'
measured-and-scaled sizes but only part of the 1 TB margin
([AWS storage optimized](https://aws.amazon.com/ec2/instance-types/storage-optimized/),
[AWS M6i](https://aws.amazon.com/ec2/instance-types/m6i/), read 2027-01-01).
Network-attached volumes change the cold-read numbers, so the report must name
the disk type.

Then:

```bash
cargo build --release -p parqtel-server --bin parqtel
python3 scripts/bench/qualify.py --bin target/release/parqtel --points 0 --data-dir /big/disk/logs
python3 scripts/bench/qualify.py --bin target/release/parqtel --logs 0 --data-dir /big/disk/metrics
```
