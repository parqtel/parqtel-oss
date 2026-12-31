# 1.0 qualification report

**Verdict: not qualified for 1.0.** The 10 B log and 10 B metric point latency
gates have not been measured. Results below ran on commit `2dae367`, release
build, on one Apple M1 (8 cores, 8 GB, local disk) on 2026-12-31, unless a
section names an earlier commit. The machine was also in use: load averages of 9
to 16 and about 4 GB of swap around the runs.

All 11 CI checks passed on `028d53c`, the commit of the 10 M latency columns.

## Gates

| Gate | State | Evidence |
|---|---|---|
| Interactive logs, 10 B | **not measured** | passes at 10 M only |
| Interactive metrics, 10 B points | **not measured** | at reduced scale the 24-hour dashboard passes under [mixed ingest](#the-dashboard-without-pre-aggregation) only with `preaggregated=true` |
| Correlation drill-down under 1 s | passes with 10 M logs and spans | `exemplar_to_logs`: worst p95 499 ms idle, 980 ms under load |
| Correctness | no unexplained differences in the checks below | one known rollback difference |
| Ingestion | short runs only | see [ingest rates](#ingest-rates) |
| Elasticity | partly | scale and reader checks pass; see [not tested](#not-tested) |
| Migration and rollback | partly | single node checked; sharded rollback not tested |
| Storage contracts | partly | emulators and a one-node Ceph; GCS in part, no live cloud provider |
| SearchBench parity | not started | a competitive target that does not block release |

## Other checks

The function parity matrix check, with the arguments CI uses, and `helm lint`
over every file in `deploy/helm/parqtel/ci/` passed.

## Latency

`scripts/bench/qualify.py`, gates and method from
`scripts/bench/qualification.json` (three runs, concurrency 1 and 8). Both runs
are reduced scale, so the runner reports `not a qualification`. The loaded
columns repeat the warm passes while `otlp_load ... mixed` sends 200,000 items a
second over OTLP/gRPC; both loads held that rate with no refused batch. The 10 M
columns ran on `028d53c` (the higher of an idle-only and a loaded run), the one
day columns on `2dae367`. Both are commits of pull request #201,
whose code reached `main` as a rebased pull request. Worst warm p95:

| Gate | 10 M, idle | 10 M, loaded | One day, idle | One day, loaded | Limit |
|---|---:|---:|---:|---:|---:|
| trace lookup | 20 ms | 167 ms | — | — | 1 s |
| newest 100 filtered logs | 147 ms | 298 ms | — | — | 1 s |
| selective text | 42 ms | 135 ms | — | — | 1 s |
| indexed count | 211 ms | 509 ms | — | — | 1 s |
| exact metric selector | 4 ms | 10 ms | 2 ms | 5 ms | 1 s |
| one-hour rate over 100 series | 18 ms | 108 ms | 14 ms | 21 ms | 1 s |
| 24-hour dashboard, `preaggregated=true` | 118 ms | 409 ms | 302 ms | 421 ms | 1 s |
| trace to logs, from a known trace id | 380 ms | 776 ms | — | — | 1 s |
| exemplar to logs | 499 ms | 980 ms | — | — | 1 s |
| delay until searchable | 7 ms | 24 ms | 17 ms | 15 ms | 2 s |

10 M means 10 M logs, 10 M spans and 10 M metric points; one day means 57.6 M
points. Both used 10,000 series against a frozen target of 100,000. The 10 M
metric data spans about 4 h, so only the day columns test a full day.

The machine's load average was 10 to 13 during the `028d53c` runs, and those
figures are higher than the earlier ones. To separate the code from the machine,
the loaded 10 M run was then repeated alternately on the two commits:

| Loaded worst p95 | `2dae367` | `028d53c` | `2dae367` |
|---|---:|---:|---:|
| newest 100 filtered logs | 297 ms | 260 ms | 220 ms |
| indexed count | 367 ms | 398 ms | 378 ms |
| 24-hour dashboard | 353 ms | 281 ms | 298 ms |
| exemplar to logs | 870 ms | 798 ms | 839 ms |

No gate differs beyond the spread of the two runs of the same build by more than
a few tens of milliseconds. Exemplar to logs came within 20 ms of its 1 s limit
in one run (980 ms).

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

## Upgrade and rollback

`scripts/bench/harness.py --from-bin <0.6.3 binary> --count 200000`: every
answer matched after upgrading (the baseline was built from the `v0.6.3` tag).
After rolling back to 0.6.3, with a tenth more
written by the new version, one query differed: the non-ASCII term returned 0 of
221, which is the 0.6.3 bug fixed here. The command exits 1 for that reason.
Order of work: [upgrading from 0.6.3](../operations/upgrading-to-1.0.md).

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

## Not tested

- 100 M, 1 B and 10 B records. `qualify.py --plan` estimates 360 GB of data,
  720 GB with compaction headroom and 83 hours of ingest for 10 B of each
  signal; this machine has about 10 GB free.
- Rollback of a sharded deployment. A rolling upgrade from 0.6.3 was tested once
  on MinIO, for log records only
  ([upgrading](../operations/upgrading-to-1.0.md)).
- A backfill killed part way. Unit tests cover missing, damaged and stale filter
  files, and each file is written to a temporary name and renamed.
- A paused old leader and racing compactors as separate processes.
- Metrics and duplicate spans in the live reader check, and several readers.

## Known limits

- A reader reports, rather than prevents, an answer that may be missing a
  writer's unflushed rows (`x-parqtel-incomplete`,
  [troubleshooting](../operations/troubleshooting.md)).
- The buffer overflow report covers readers asking writers. A single node whose
  query buffer overflows still answers without those rows until their block is
  published, and only counts them in `parqtel_buffer_dropped_total`.
- Records with equal timestamps can be chosen differently before and after a
  flush.
- An invalid regular expression matches nothing without an error.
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
- Storage has no tenant, dataset or partition keys.

The items on equal timestamps, single-node buffer overflow and regular expressions come from reading the code and have no reproducing test.

## To finish qualification

A machine with at least 720 GB of free disk, then:

```bash
cargo build --release -p parqtel-server --bin parqtel
python3 scripts/bench/qualify.py --bin target/release/parqtel --points 0 --data-dir /big/disk/logs
python3 scripts/bench/qualify.py --bin target/release/parqtel --logs 0 --data-dir /big/disk/metrics
```
