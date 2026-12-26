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
ingests, `--bin` takes over its data directory after `kill -9`, then the older one
takes it back.

Checked at 1 M records from 0.6.3: every answer matched after the upgrade. After
rolling back, every answer matched except the non-ASCII term, which 0.6.3 cannot
find (0 of 1004); that is the bug fixed here, and the data is intact.

`--url` points it at a server that is already running (it writes data there), and
`--out` saves a JSON report. `scripts/checks/scale_cycle.py` covers writers,
readers and a compactor over one bucket; its header says how to run it.

`scripts/demo/correlation_workflows.py` runs two cross-signal investigations
over data with a known answer: error logs to slow spans to service rate, and a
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

## What has not been measured

No run at 10 M, 100 M, 1 B or 10 B records exists. The development machine has
about 20 GB of free disk, so the 10 B log and 10 B metric point latency targets
are unverified, and nothing here extrapolates to them.
