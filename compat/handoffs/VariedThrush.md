# R3 semantics catalog: handoff (VariedThrush)

- **Status:** done.
- **Files touched:** `compat/research/semantics-catalog.md` (new), `compat/handoffs/VariedThrush.md` (this file). Nothing else in the repo changed.
- **Content:** 169 YAML items (165 executed cases + `JF1`-`JF4`), one block per item, all parse with PyYAML. Every expected value is labelled `SOURCE-DERIVED` with the producing Go function in `source.go`. Parqtel verdicts: 66 agrees, 84 disagrees, 15 untested (native histograms, stale markers).
- **Method:** the pinned v3.16.0 `promql.Engine` (production-default options) was run in-process from a scratch Go test in `/tmp/prom/scratch/`. Parqtel's AST evaluator and `aggregation::downsample_plan` were called as a library from a scratch crate in `/tmp/pq_harness` (build output in `/tmp/pq_target`). The case table is the scratch case file in the cat_build scratch directory. All of these are outside the repo and not committed. No parqtel server was started.
- **Commands run:** `go test ./scratch` in `/tmp/prom` (several batches); `cargo build --offline --release` in `/tmp/pq_harness`; `rustc` and `go run` one-off float-format checks; python scripts in `/tmp/cat_build` (`run.py`, `cmp.py`, `gen.py`). No repo tests, builds or full suites.
- **Biggest findings (parqtel vs Prometheus):**
  - `rate`/`increase`/`delta`: AST evaluator applies no extrapolation (`eval/range_fn.rs:229-249`, window passed as 0.0); legacy plan path uses a fixed 10% cap with no zero-point clamp or 110% rule (`aggregation.rs:403-427`).
  - Range queries skip the final step (`eval/mod.rs:142`, `while ts < end_ns`).
  - Selector and `label_replace` regexes are unanchored (`matcher.rs:40,61`, `calls.rs:330`); `${1}` is not expanded.
  - No duplicate-labelset, many-to-many or multiple-matches errors (`eval/binary.rs:238-271`); set operators ignore `on()`/`ignoring()`.
  - `deriv` uses endpoints, not regression; `idelta` applies a reset fix; `changes` counts NaN->NaN; `max`/`min`/`avg_over_time` with NaN differ; `timestamp()` returns eval time; instant lookback includes a sample exactly 5m old.
  - AST path strips `__name__` everywhere (`executor/series.rs:381`).
  - `holt_winters` and experimental functions are accepted.
- **Open items:** listed in the catalog's "Open items" section (O1-O9). Key ones: O1 server-level instant `rate()` path read from source only; O2 stale markers and native histograms untested on parqtel; O3-O5 flags and experimental selectors not covered; O7 HTTP-level behaviour is source-read.
