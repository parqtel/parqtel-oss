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

Apple M1, 8 cores, 8 GB, release build, 40 requests per query at concurrency 8,
before the process is restarted. One run per row, so treat differences under
about 30% as noise.

| Query, p95 | First harness run | Current |
|---|---|---|
| newest 100 errors | 123 ms | 44 ms |
| one service, errors | 676 ms | 69 ms |
| term in every record | 304 ms | 195 ms |
| one record by text | 187 ms | 177 ms |
| spans of one trace | 184 ms | 144 ms |

The first run already included the memory-buffer fix that stopped searches from
copying every matching buffered row.

## What has not been measured

No run at 10 M, 100 M, 1 B or 10 B records exists. The development machine has
about 20 GB of free disk, so the 10 B log and 10 B metric point latency targets
are unverified, and nothing here extrapolates to them.
