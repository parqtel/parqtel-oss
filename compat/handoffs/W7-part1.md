# W7 part 1 — Prometheus conformance harness

- **Wiring:** No xtask crate in workspace `Cargo.toml` or Makefile. `tests/compat` is a standalone Rust binary with its own `[workspace]`; root workspace is unchanged. Run `cargo run --manifest-path tests/compat/Cargo.toml --offline -- run [--parqtel http://host:port]`. `gen` regenerates the fixture without Docker.
- **Fixture path and format:** `compat/fixtures/metrics.om`, deterministic OpenMetrics text imported by `promtool tsdb create-blocks-from openmetrics` inside `prom/prometheus:v3.16.0`. This path supports counters with resets, gauges with NaN/+Inf/-Inf, sparse series with a 20-minute gap (longer than the 5-minute lookback), classic histogram buckets with `le`, label-rich series, quoted dotted and UTF-8 metric/label names and escaped label values. OpenMetrics import avoids remote-write receiver setup and protobuf dependencies; native histograms are omitted because this chosen text path does not import them. A gap is absence of samples, not a literal staleness marker.
- **Isolation:** `docker run` uses a random localhost port and a temporary, unnamed host data directory; the container and directory are removed on completion. No `deploy/compose` files, data or named volumes are touched. Retention is 10 years so the fixed 2026-01-01 fixture is not removed as old data.
- **Oracle run output summary:** pinned image `prom/prometheus:v3.16.0`; promtool imported one block with **8,360 samples, 70 series, 70 chunks** (2026-01-01 00:00:00 through 00:59:30 UTC); container `d7781e1f1ccb` ready in 0.3 seconds, removed afterward. Corpus: **44 oracle PASS, 0 FAIL** (instant and range); no Parqtel URL was provided, so **44 Parqtel comparisons SKIP**. Each query's oracle PASS/FAIL and Parqtel leg are in the gitignored run output `results.json`; raw HTTP API responses are in the gitignored run output `oracle.json`. With `--parqtel`, the same queries are compared using sorted labels, rel 1e-9 / abs 1e-12 floats, NaN==NaN, and preserving result-series order only for sort*. Parqtel must have equivalent fixture data loaded before comparison; this runner only loads the oracle.
- **`docker ps -a` after cleanup:** header only (`CONTAINER ID IMAGE COMMAND CREATED STATUS PORTS NAMES`), no containers.
- **Example oracle response** (`rate`, first vector element):

```json
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"code":"200","instance":"i-0","job":"api","method":"GET","path":"/a","region":"us"},"value":[1767227400,"0.33333333333333337"]}]}}
```

- **Package test result:** `cargo test --manifest-path tests/compat/Cargo.toml --offline` — 7 passed, 0 failed.
