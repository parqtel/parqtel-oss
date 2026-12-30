# 1.0 qualification report

**Verdict: not qualified for 1.0.** The 10 B log and 10 B metric point latency
gates have not been measured. Everything below ran on commit `27392fb`, release
build, on one Apple M1 (8 cores, 8 GB, local disk) on 2026-12-30.

The last CI run that built the code was on `c4292bf`; `27392fb` added only a
script and a changelog line. Its test, doc test, lint, minimum supported Rust,
build without SQL, dependency audit, docs and container smoke jobs passed
([run 52656493819](https://github.com/parqtel/parqtel-oss/actions/runs/52656493819)).
The release metadata job failed there on a stale changelog block, fixed by
`27392fb`. CI skipped the parity matrix and Helm lint; see
[other checks](#other-checks).

## Gates

| Gate | State | Evidence |
|---|---|---|
| Interactive logs, 10 B | **not measured** | passes at 10 M only |
| Interactive metrics, 10 B points | **not measured** | at reduced scale the 24-hour dashboard passes under [mixed ingest](#with-pre-aggregated-samples) only with `preaggregated=true` |
| Correlation drill-down under 1 s | passes with 10 M logs and spans | `exemplar_to_logs`: worst p95 374 ms, see [correlation](#correlation) |
| Correctness | no unexplained differences in the checks below | one known rollback difference |
| Ingestion | short runs only | see [ingest rates](#ingest-rates) |
| Elasticity | partly | scale and reader checks pass; see [not tested](#not-tested) |
| Migration and rollback | partly | single node checked; sharded rollback not tested |
| Storage contracts | partly | GCS not tested |
| SearchBench parity | not started | a competitive target that does not block release |

## Other checks

Run on `27392fb`: the function parity matrix check and `helm lint` over every
file in `deploy/helm/parqtel/ci/` passed.

## Latency

`scripts/bench/qualify.py`, gates and method from
`scripts/bench/qualification.json` (three runs, concurrency 1 and 8). Both runs
are reduced scale, so the runner reports `not a qualification`. Worst warm p95:

| Gate | 10 M logs, spans and points | 57.6 M points, one day | Limit |
|---|---:|---:|---:|
| trace lookup | 27 ms | — | 1 s |
| newest 100 filtered logs | 78 ms | — | 1 s |
| selective text | 44 ms | — | 1 s |
| indexed count | 100 ms | — | 1 s |
| exact metric selector | 3 ms | 3 ms | 1 s |
| one-hour rate over 100 series | 14 ms | 19 ms | 1 s |
| 24-hour dashboard | 339 ms | 690 ms | 1 s |
| trace to logs, from a known trace id | 259 ms | — | 1 s |
| delay until searchable | 10 ms | 13 ms | 2 s |

Both used 10,000 series; the frozen target is 100,000. The 10 M point data spans
about 4 h, so only the second column tests a day. That column is one run on a
quiet machine: earlier runs of the same gate under added load reached 1,042 ms,
so it is not guaranteed
([details](../performance/harness.md#the-qualification-gates-at-10-m)).

## Under mixed ingest load

`qualify.py --load-rate 200000` repeats the three warm passes with eight clients
while `otlp_load ... mixed` sends logs, metric points and spans over OTLP/gRPC.
Run unthrottled for 60 s, three times, the same machine accepted 645,000 to
741,000 items a second and refused some batches, so 200,000 is about 30% of
that. Both runs held 200,000 a second with no refused batch (180 s and 120 s of
load) and every answer was correct. Server code is unchanged from `27392fb`.
Worst warm p95:

| Gate | 10 M, idle | 10 M, loaded | One day, idle | One day, loaded | Limit |
|---|---:|---:|---:|---:|---:|
| trace lookup | 20 ms | 98 ms | — | — | 1 s |
| newest 100 filtered logs | 78 ms | 121 ms | — | — | 1 s |
| selective text | 36 ms | 72 ms | — | — | 1 s |
| indexed count | 110 ms | 192 ms | — | — | 1 s |
| exact metric selector | 3 ms | 5 ms | 3 ms | 4 ms | 1 s |
| one-hour rate over 100 series | 24 ms | 22 ms | 18 ms | 25 ms | 1 s |
| 24-hour dashboard | 386 ms | **2,047 ms** | 764 ms | **1,113 ms** | 1 s |
| trace to logs | 439 ms | 407 ms | — | — | 1 s |
| exemplar to logs | 401 ms | 562 ms | — | — | 1 s |
| delay until searchable | 10 ms | 13 ms | 8 ms | 14 ms | 2 s |

**Without pre-aggregation the 24-hour dashboard does not pass under this load.** The three loaded passes
took 439, 547 and 2,047 ms at 10 M, and 1,113, 872 and 1,105 ms on the full day.
Profiling the full day (57.6 M points) found CPU saturation and no single
defect:

- One query costs 0.33 to 0.38 CPU seconds, and the machine has four performance
  and four efficiency cores. Eight concurrent queries already use about 5.8
  cores when idle.
- Ingest at 200,000 items a second uses about 1.0 core of the server and 0.14 of
  the load generator.
- In a CPU sample, Parquet decoding was roughly a third of the active time, the
  scan's own loop a fifth and PromQL evaluation a fifth.
- The one profiled pass over 2 s (2,387 ms) coincided with swapping and with the
  server getting less CPU (4.7 cores against about 6). The machine has 8 GB and
  had 4 GB of swap in use.

Tried, not enough: sharing one decoded copy of each block between concurrent
scans of the same series (in-flight only, released when the last user finishes).
About 19% of block decodes were shared. Over twelve loaded passes each, taken in
alternating order, the median p95 of the 24-hour dashboard was 1,530 ms without
sharing and 1,390 ms with it; the worst pass of each of three rounds was 1,907 to
2,156 ms without and 1,522 to 1,721 ms with. Idle p95 and memory did not change
materially. It stays well over 1 s, so the prototype was not kept.

Also tried: `PLAIN`, `DELTA_BINARY_PACKED` and `BYTE_STREAM_SPLIT` for
timestamps and values (373 to 439 CPU ms a query against 379 for the current
dictionary encoding), and lowering `query.max_concurrent_scans` to 4 or 2, which
made latency worse. No engine code changed.

### With pre-aggregated samples

`query_range?preaggregated=true` moves the range onto 5-minute boundaries and
answers from the newest sample of each series in each 5-minute step, cached in
memory per block. Values equal the raw answer at the times they are labelled
with. The 24-hour dashboard gate now sends it, and passes in both runs under the
same 200,000 items/s load:

| 24-hour dashboard, worst warm p95 | Idle | Loaded | Cold |
|---|---:|---:|---:|
| 10 M logs, spans and points | 131 ms | 162 ms | 199 ms |
| 57.6 M points, one day | 348 ms | 424 ms | 705 ms |

The table above this one is the dashboard without the parameter, which still
exceeds 1 s under load. The cold column is the first pass after a restart, when
the cache is empty. On one client the full day costs 90 CPU ms a query against
300 without it.

## Correlation

`exemplar_to_logs` asks `/api/v1/query_exemplars` for one series around a random
point, checks every returned link against the generator, then follows one returned
trace id to its trace and logs.
It ran in the same kind of 10 M run as above (manifest version 2, server code
unchanged from `27392fb`): 10 M logs, 10 M spans, 100,000 exemplars (the
default `ingest.max_exemplars`) on four series, about 100 exemplars an answer.

| Concurrency | p95, three runs |
|---|---|
| 1 | 81, 86, 85 ms |
| 8 | 291, 374, 309 ms |

The cold pass, eight requests after a restart, had a p95 of 211 ms. No request
failed. Exemplars are kept on the node that ingested them, so this covers a
single node only.

## Correctness and recovery

| Check | Result |
|---|---|
| `scripts/checks/crash_recovery.py` | every acknowledged log, span and point returned once over 6 cycles of `kill -9` and clean stops |
| `scripts/checks/selector_semantics.py` | 27 label matchers match a brute-force reference |
| `scripts/checks/ranked_equivalence.py` | same totals and scores with word index, filters and scan |
| `scripts/checks/collector_roundtrip.py` | 24 of 24 checks through an OpenTelemetry Collector |
| `scripts/demo/correlation_workflows.py` | all three investigations give the known answer |
| `scripts/checks/scale_cycle.py` (MinIO) | 1 to 3 to 1 readers, a writer removed and a writer killed: no record lost or repeated |
| `scripts/checks/live_reader.py` (MinIO) | 0 wrong answers in 8,164 queries during ingest |

## Upgrade and rollback

`scripts/bench/harness.py --from-bin <0.6.3 binary> --count 200000`: every
answer matched after upgrading. After rolling back to 0.6.3, with a tenth more
written by the new version, one query differed: the non-ASCII term returned 0 of
221, which is the 0.6.3 bug fixed here. The command exits 1 for that reason.
Order of work: [upgrading from 0.6.3](../operations/upgrading-to-1.0.md).

## Storage backends

`cargo test -p parqtel-core --test object_store_contract`. A real service runs
only when `PARQTEL_CONTRACT_PROVIDER` is set; without it that test skips and
reports success. All results are emulators, none a live cloud provider.

| Backend | Result |
|---|---|
| In memory | pass |
| MinIO (S3) | pass |
| Azurite (Azure), custom account through `PARQTEL_CONTRACT_*` | pass |
| `fake-gcs-server` (GCS) | **not testable**: it rejects the client's upload request (`invalid uploadType`) |
| Ceph RGW | not run |

The opt-in live S3 runner described in the project brief has not been built.

## Ingest rates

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
  signal; this machine had 17 GB free.
- Mixed 0.6.3 and new nodes against one bucket, and rollback of a sharded
  deployment.
- A backfill killed part way. Unit tests cover missing, damaged and stale filter
  files, and each file is written to a temporary name and renamed.
- A paused old leader and racing compactors as separate processes.
- Metrics and duplicate spans in the live reader check, and several readers.

## Known limits

- A reader that takes longer than three catalog intervals to sync can miss a
  writer's newest rows.
- A block merged before a reader ever saw it can show its rows twice while the
  writer still holds them.
- Records with equal timestamps can be chosen differently before and after a
  flush.
- A reader takes at most 1,000,000 buffered rows from each writer.
- An invalid regular expression matches nothing without an error.
- Log search has no bitmaps, no BM25 upper bounds, postings for body words only
  and no grouping from indexes.
- Storage has no tenant, dataset or partition keys.

The items on equal timestamps, buffered rows and regular expressions, and the two on reader timing, come from reading the code and have no reproducing test.

## To finish qualification

A machine with at least 720 GB of free disk, then:

```bash
cargo build --release -p parqtel-server --bin parqtel
python3 scripts/bench/qualify.py --bin target/release/parqtel --points 0 --data-dir /big/disk/logs
python3 scripts/bench/qualify.py --bin target/release/parqtel --logs 0 --data-dir /big/disk/metrics
```
