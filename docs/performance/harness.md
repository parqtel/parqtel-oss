# Correctness and latency harness

`scripts/bench/harness.py` ingests seeded OTLP logs, spans and gauges, computes
every expected answer itself, and checks a running server against it, live and
again after `kill -9`. A wrong or partial answer fails the run.

```bash
cargo build --release -p parqtel-server --bin parqtel
python3 scripts/bench/harness.py --bin target/release/parqtel --scale smoke        # 20 K logs
python3 scripts/bench/harness.py --bin target/release/parqtel --scale regression   # 1 M logs
python3 scripts/bench/harness.py --bin target/release/parqtel --scale full         # 10 M logs
```

`--from-bin <older binary>` checks an upgrade and a rollback: the older server
ingests, `--bin` takes over its data directory after `kill -9` and ingests a tenth
more, then the older one takes it back and must answer for both.

Checked from 0.6.3 at 1 M records, and at 200 k with a tenth more written after
the upgrade: every answer matched after the upgrade. After rolling back, every
answer matched, the newer records included, except the non-ASCII term, which
0.6.3 cannot find. That is the bug fixed here, and the data is intact.

`--url` points it at a server that is already running (it writes data there), and
`--out` saves a JSON report. `scripts/checks/scale_cycle.py` covers writers,
readers and a compactor over one bucket; its header says how to run it.
`scripts/checks/crash_recovery.py --bin …` kills one node with `kill -9` while
it ingests and checks that every acknowledged log, span and point comes back
once; it finds the restart data loss in 0.6.3.
`scripts/checks/selector_semantics.py --bin …` compares PromQL label matchers,
with absent and empty labels and series that come and go, against a brute-force
reference, buffered, flushed and mixed.
`scripts/checks/collector_roundtrip.py --bin …` sends every metric type, logs
and spans through an OpenTelemetry Collector (Docker) over gzipped OTLP/gRPC
and OTLP/HTTP, and compares what reads back.

`scripts/demo/correlation_workflows.py` runs three cross-signal investigations
over data with a known answer: error logs to slow spans to service rate, a metric
exemplar to its trace to error logs, and a
slow service to nearby errors with no ids.

## Results at 1 M logs and 1 M spans

Apple M1, 8 cores, 8 GB, release builds. Query p95 in milliseconds at
concurrency 8 while the newest 200 K logs and all spans are still in memory;
mean of two alternating runs of 24 requests. "Before" is 0.6.3.

| Query | Before | After |
|---|---|---|
| newest 100 errors | 128 | 54 |
| one service, errors | 564 | 91 |
| term in every record | 780 | 262 |
| spans of one trace | 676 | 92 |
| logs of one trace | 142 | 22 |
| one series selector | 4 | 3 |
| `sum by` | 8 | 9 |

Once ingest has stopped, a search for a term that no record holds has a p50 of
74 ms before and 14 ms after at concurrency 8.

A non-ASCII search term is not listed: 0.6.3 returned no matches for it.

## Full-scale qualification

`scripts/bench/qualify.py` checks the gates frozen in
`scripts/bench/qualification.json` against 10 B logs and, separately, 10 B metric
points (100 K series). Expected answers come from the generator.

```bash
python3 scripts/bench/qualify.py --plan   # size and time estimate, no I/O
python3 scripts/bench/qualify.py --bin target/release/parqtel --points 0 --data-dir /big/disk/logs
python3 scripts/bench/qualify.py --bin target/release/parqtel --logs 0 --data-dir /big/disk/metrics
```

A smaller `--logs`/`--points` run checks the runner and reports
`reduced scale: not a qualification`. Each full run covers one signal, so read the
two reports together. The manifest lists the gates the runner does not cover.

## What still blocks the 10 B log gates

A query opens at most `query.max_scan_blocks` blocks (default 1024, about 205 M
rows before compaction) and reports `scan truncated` beyond that.

| Query | Past the limit |
|---|---|
| newest matches with `count=false` | exact: reading stops once older blocks cannot matter |
| counts by severity and service | exact when each block falls inside one of the 60 histogram buckets, because the block index holds the counts; a narrow range still opens blocks |
| counts or lookups by body text, attribute or trace id | blocks ruled out by their footer skip index do not count; exact while at most `max_scan_blocks` blocks may match and at most 64 times that are in range |

A term that many blocks may hold is still truncated. Over 10 B rows the footer
probe itself is about 50,000 footer reads for one query, which has not been
measured and is unlikely to meet 1 s when cold: that needs a block-level index
kept outside the footers.

On local disk, 3 M logs in 3,000 blocks of 1,000 rows: a term no block holds
took 135 ms (after a restart) to 344 ms (right after ingest) the first time and
43 ms after; a single record took about 50 ms, opening 121 blocks the filters
could not rule out. 10 B rows would be about 50,000 blocks.

Each log block now has a `.parquet.filter` file, checked before any footer is
read. On 1.5 M logs in 1,499 blocks (3 MB of filters), p50 with and without:

| Query | With | Without |
|---|---:|---:|
| term no block holds | 26 ms | 54 ms |
| one record by text | 29 ms | 55 ms |
| logs of one trace | 27 ms | 58 ms |

With a 64 KB footer cache the two are closer: 48 to 51 ms against 59 to 60 ms
for the first two. With object storage, a filter is uploaded beside its block and copied by nodes
that adopt it.

The per-block counts also grow the log block index: each block adds one entry per
(service, severity) pair, up to 256.

## Ranked search

`order=score` reads the whole range twice and has no index of its own. On
200,000 logs on the development machine (Apple silicon, local disk, warm, seven
runs each, limit 50), the p50 was:

| Word found in | Ten 20,000-row blocks | Still in the memory buffer | Newest first, ten blocks |
|---|---:|---:|---:|
| every record | 354 ms | 90 ms | 5 ms |
| 201 records | 131 ms | 34 ms | 6 ms |

Totals and scores were identical in the two layouts. The cost grows with the
range, so ranked search over billions of records needs a positional index.

A block whose filter shows it holds none of the query's words is no longer read:
only its record and word counts enter the corpus. On 100,000 logs in 99 blocks
the search for one exact record fell from 60 ms to 10 ms. Queries with a word
found in most blocks did not change.
`scripts/checks/ranked_equivalence.py --bin …` checks that totals and scores are
the same with and without the filters.

With `logs.term_index = true`, each log block also gets a `.parquet.terms` file
of its words and how often each row holds them. A ranked search of whole words
with no field clause is then answered from those files, reading only the rows
it returns. The same check, 100,000 logs in 99 blocks:

| Query | Word index | Filters only | Neither |
|---|---:|---:|---:|
| a word in every record | 27 ms | 175 ms | 209 ms |
| a word in 101 records | 44 ms | 56 ms | 67 ms |
| one record by two words | 30 ms | 55 ms | 79 ms |

The files took 4.0 bytes a record against 23 for the blocks; messages with more
distinct words take more. Each word's position is stored, so proximity
(`"a b"~N`) is answered from the files. A block with more than 16 million word
occurrences gets no index, which bounds the memory used while writing one. A quoted phrase matches as an exact
substring, spacing included, so the files narrow the rows and their bodies are
then read: a phrase in 90% of records took 79 ms against 187 ms for a scan,
one that no record can hold 2 ms against 67 ms. Wildcards still scan.

## Positional index: Tantivy against a minimal one

A scratch prototype outside the repository, 1 M log bodies of about ten words
each with a unique id, one thread, p50 of nine warm runs on the development
machine. Neither is part of Parqtel.

| | Tantivy 0.27 | Sorted terms with delta-coded postings |
|---|---:|---:|
| documents indexed per second | 340,000 | 516,000 |
| index size | 42 MB | 74 MB |
| peak memory while building | 0.3 GB | 0.7 GB |
| top 50 for a word in every record | 3.9 ms | 17 ms |
| top 50 for a word in 1,004 records | 0.01 ms | 0.02 ms |
| two-word phrase in every record | 43 ms | 53 ms |
| text inside a word | 274 ms | 4.8 ms |

Parqtel's search matches inside words, which favours a plain term dictionary
that can be scanned, so a future index should be that. Log blocks in the
measurements above take about 14 bytes a record, against 42 to 74 for either
index, so it should be optional.

### Exact postings and bitmaps

On 1,623,640 demo records in 18 blocks, warm, 8-core laptop:

| Query, newest 100 and total | Scan today | Prototype postings |
|---|---:|---:|
| `http.route:/search`, 270,640 matches | 215 ms | 0.3 ms |

The prototype held the row lists in memory and trusted them for the total, so it
is an upper bound on the gain: loading the lists and checking rows cost more.
Lists for every attribute pair and severity take 0.3 bytes a record compressed,
beside blocks of 28; trace IDs (405,890 distinct) take 3.2.

Intersecting two dense lists (255,648 rows) took 1.75 ms as sorted lists and
0.006 ms as bitmaps. Storing dense words as bitmaps in the `.terms` file did not
change its compressed size (347,986 B and 348,006 B), so bitmaps are a choice
for memory, not for disk.

Exact attribute postings are built (`.parquet.attrs` files). They list every
attribute and resource attribute value, `service.name` included.

Not listed, by these measurements: severity, which the block counts and its
column already answer in under 10 ms here, and trace and span IDs, where the
lists would add 3.2 bytes a record (about a tenth of block size) for trace IDs
alone to speed up a lookup that takes 5 ms.

## Ingest rate

`cargo run --release -p parqtel-server --example otlp_load` sends OTLP/gRPC in
batches of 1,000 (usage is in the file header). One node, local disk, eight
connections for 20 seconds, with the load generator on the same eight-core
machine, which was also busy with other work (load average above 30):

| Signal | Accepted per second | Batch p99 | Peak memory | Refused batches |
|---|---:|---:|---:|---:|
| logs | 1,039,000 | 91 ms | 901 MB | 0 |
| metric points | 1,538,000 | 20 ms | 653 MB | 0 |
| spans | 510,000 | 62 ms | 1,548 MB | 750 |
| all three in turn | 1,019,000 | 67 ms | 1,668 MB | 0 |

Spans are refused with `UNAVAILABLE` when the queue deriving request metrics
from them is full; the client retries. At a fixed 300,000 items per second of
all three for 45 seconds nothing was refused, and a marker log sent meanwhile
was searchable within 10 ms at p95 (60 samples). These are short runs: they do
not show that a rate is sustained while blocks compact.

## The qualification gates at 10 M

`qualify.py` with 10 M logs, 10 M spans and 10 M metric points in 10,000 series,
default settings, three runs of 200 requests per gate at concurrency 1 and 8, on
the eight-core development machine (commit `effab13`):

| Gate | Worst p95 |
|---|---:|
| trace lookup | 26 ms |
| newest 100 filtered logs | 85 ms |
| selective text | 46 ms |
| exact indexed count | 123 ms |
| exact metric selector | 4 ms |
| one-hour rate over 100 series | 33 ms |
| trace to logs, from a known trace id | 362 ms |
| delay until searchable | 8 ms |
| sum over all series, 4 h of data, 1 client | 165 ms |
| sum over all series, 4 h of data, 8 clients | 803 ms |

At 10 M points the metric data spans only about 4 h 10 m, so the dashboard rows
above do not test a day. A second run held a full day, 57.6 M points in 10,000
series (`--logs 0 --points 57600000 --series 10000`). Each run has three warm
passes with eight clients; the figure is the worst p95 of the three, on the
final code:

| Run | Worst p95 | Under 1 s | Load average after |
|---|---:|---|---:|
| 1 | 1,057 ms | no | 12 |
| 2 | 859 ms | yes | 6 |
| 3 | 935 ms | yes | 7 |

Five more runs, one change earlier (buffered series were joined through an extra
copy), gave 771, 813, 790, 900 and 861 ms. Seven of the eight runs passed; the
one that did not ran while the machine was busiest. That machine has 8 GB of
memory. A longer range or more series will miss the target, because every stored
sample is still read.

A freshly ingested server used to answer this query much more slowly than a
restarted one. It held 600,000 samples not yet flushed, and every query copied
all of them before grouping. They are now grouped in place and thinned to one a
step, like samples on disk.

The same full day was measured again after the planner changes, on the same
machine with little else running. Under eight clients the server spent most of
its CPU reading dictionary-encoded pages, and each query left more freed memory
in jemalloc's arenas: with its default of four arenas per CPU the process
reached 3.5 GB. The build now sets one arena per CPU, and the per-step volume
count no longer searches the timestamps. Worst warm p95 at eight clients, one
gate run per line:

| Run | Before | After |
|---|---:|---:|
| 1 | 927 ms | 609 ms |
| 2 | — | 597 ms |
| 3 | — | 661 ms |
| with four busy processes added | 1,015 ms (over the target) | 1,042 ms (over the target) |

The "before" figure with a quiet machine comes from a single run. Under added
load the two builds are close, and this one missed the target in one of its three
warm passes (the others were 949 and 965 ms). On the same data, peak memory
under eight clients fell from about 3.5 GB to 1.7 GB.

## Optional live S3 run

`scripts/bench/live_s3.py` measures ingest with compaction, then warm reads and
reads from an empty node, against a real bucket. It is opt-in: without `--live`
it prints the plan and sends nothing.

```sh
scripts/bench/live_s3.py --bucket my-test-bucket --region eu-west-1 \
  --prefix parqtel-perf --profile perf --max-requests 5000 --max-gb 2 \
  --max-minutes 20 --max-usd 1 --bin target/release/parqtel --live
```

Parqtel runs against a local proxy with dummy keys. The proxy holds the real
credentials, signs and counts every request, retries included, refuses any that
would pass a cap or reach outside the run's prefix, and afterwards deletes what
is under that prefix, which it first checked was empty. It holds requests back
for that cleanup, which the byte, duration and spend caps do not stop. The spend figure is an estimate from the
`--usd-per-*` prices, which default to S3 Standard list prices. A versioned
bucket keeps deleted objects as versions, which the caps do not count, so the
run needs `--allow-versioned`. `--expected-owner` pins the bucket to an account. The profile
needs list, read, write, delete and multipart access to the prefix, and the
script also asks for the bucket's versioning state.

It has been run against a local MinIO only. No live provider has been measured.

## What has not been measured

No run at 100 M, 1 B or 10 B records exists. The development machine has about
13 GB of free disk, while the runner estimates up to about 490 GB of data for
10 B logs and spans and 100 GB for 10 B points (from 2 M and 20 M records), so the 10 B
log and 10 B metric point latency targets are unverified, and nothing here
extrapolates to them. The machine they need is in
[the qualification report](../development/qualification-1.0.md#the-machine).
