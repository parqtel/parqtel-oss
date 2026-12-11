# Parity harness handoff

Runs the same cases through Prometheus v3.16.0 (Go `promql.Engine`, production options) and the parqtel AST evaluator (`parqtel_query::eval::Evaluator`, plus `aggregation::downsample_plan` for `LG*`/`SAL*` cases). No server is started. Not a parity claim: it only records observed differences.

## Run

```
python3 compat/harness/cases/run.py      # builds, runs both engines, writes JSON
python3 compat/harness/cases/cmp.py      # per-case verdict table (stdout)
python3 compat/harness/cases/gen.py      # writes $HARNESS_OUT/body.md + open.json (catalog body); add --write-catalog to update compat/research/semantics-catalog.md
```

- `HARNESS_OUT`: output dir, default `<system temp>/parqtel-compat-harness`. All generated JSON goes there, nothing is written into the repo.
- `PROM_DIR`: Prometheus checkout. Default `$HARNESS_OUT/prometheus`, cloned at tag `v3.16.0` if missing. The commit must equal `e2e28adeee2c5883d000fc82aca6008cfbf7e96d` or `run.py` exits.
- `run.py` copies `compat/harness/prom/*.go` into `$PROM_DIR/scratch/` (a package inside the Prometheus module; untracked there).
- The Rust harness (`compat/harness/parqtel`) uses relative path dependencies (`../../../crates/...`) and builds into `$HARNESS_OUT/cargo-target`.
- Outputs: `prom_out.json` (production engine), `prom_out_exp.json` (same cases with `EnableExperimentalFunctions`, `PROM_MODE=experimental`), `pq_out.json`, plus inputs `prom_in.json`, `pq_in.json`.
- Cold run about 2.5 min (cargo build + Go compile); warm about 12 s.

## Differential evidence (HTTP)

The matrix (`compat/scripts/build_parity_matrix.py --results`) reads the HTTP differential run, not the in-process harness above. Run it in strict mode, because the default answers on the lenient ParQL endpoint:

```
cargo build --offline -p parqtel-server --bin parqtel
cd tests/compat
PARQTEL_COMPAT_LANG=promql cargo run --offline -- run --parqtel-bin "$PWD/../../target/debug/parqtel"
```

Copy the resulting `results.json` to `compat/evidence/differential-promql-<sha>.json` (the build's commit) and pass that path to the matrix. Without `PARQTEL_COMPAT_LANG=promql` the results score ParQL and must not be used as matrix evidence.

## Catalog

`gen.py --write-catalog` rewrites `compat/research/semantics-catalog.md`: the header, summary, `verify-fn` section (26 `VF_*` items with Prometheus and parqtel observed outputs, verdicts, repo-relative provenance and cites) and the O9 note are regenerated. The original sections (`rate-extrapolation` through `function-gating`, 165 items) are spliced in unchanged from the committed file. It refuses to write if the freshly run originals differ from the committed ones after ignoring series order, so a stale run cannot alter them. The Go side sorts series by metric (except `sort*` queries) so output no longer depends on Go's hash order. Series-order-only differences in `DS2`/`RM4` were why a fresh run first failed the guard.

Reproduce from scratch: `export HARNESS_OUT=$(mktemp -d); python3 compat/harness/cases/run.py && python3 compat/harness/cases/gen.py --write-catalog`. A second `--write-catalog` run is a no-op.

After a catalog change run `python3 compat/scripts/build_parity_matrix.py` (MatrixSynthesis owns it). `--check` was already failing before the catalog change for unrelated reasons (`defect.arity_panic` fragment gone, `docs/compat` wording); the VF cases now add catalog agree/disagree counts to the 26 VERIFY rows.

## Cases

191 total: the 165 original cases (unchanged ids and output) plus 26 `VF_<function>` cases in `cases/cases.py`, one per `status: VERIFY` row of `compat/promql-parity.yaml`: asinh, atan, cos, cosh, days_in_month, day_of_month, day_of_week, day_of_year, deg, exp, floor, hour, mad_over_time, min_over_time, minute, month, pi, present_over_time, rad, sin, sinh, stddev_over_time, stdvar_over_time, tan, tanh, year. Edges: NaN, +/-Inf, -0, overflow (`exp(710)`, `cosh(711)`), leap-day, century non-leap (2100), pre-1970 and pre-1900 timestamps, truncation of -0.5. 15 original cases (native histograms, stale markers) are Prometheus-only (`N/A`).

## Results (last run, `HARNESS_OUT=/tmp/parqtel-harness.cGwh3B`, `PROM_DIR` = existing v3.16.0 checkout)

Originals: 84 agree, 66 differ, 15 not run on parqtel (identical to the pre-change run).

VF cases: 9 agree, 17 differ.

- Agree: days_in_month, day_of_month, day_of_week, day_of_year, hour, minute, month, year, present_over_time. (The NaN-valued date rows give epoch-0 results on both. In Go that comes from `int64(NaN)`, which is platform-dependent: 0 on arm64, min-int64 on amd64, so those rows may differ on an x86 host.)
- Differ, parqtel drops series whose result is NaN (`range_fn.rs:198`, and instant math): asinh, atan, cos, cosh, deg, exp, floor, rad, sin, sinh, tan, tanh. Prometheus keeps the NaN sample (`NaN@t`). Non-NaN rows (including +/-Inf, -0, `exp(710)`, `cosh(711)`) match.
- Differ, `pi() * v` / `v * pi()` return an empty result on parqtel; `pi()` alone and `2 * v` work. Prometheus returns `Inf, NaN, 0, -pi`. Likely scalar-function times vector in the binary evaluator; not diagnosed.
- Differ, `min_over_time`: an all-NaN window returns `+Inf` on parqtel (fold from +Inf with `f64::min`), `NaN` on Prometheus.
- Differ, `stddev_over_time` / `stdvar_over_time`: the window containing `Inf` yields NaN in Prometheus and is dropped in parqtel. Finite window values equal up to 1 ulp (`1.138888888888889` vs `1.1388888888888888`; the 1e-9 tolerance accepts this).
- Differ, `mad_over_time`: Prometheus v3.16.0 rejects it as experimental (`function "mad_over_time" is not enabled`); parqtel accepts it. With experimental functions on, a window with a NaN sample gives NaN on Prometheus and `0` on parqtel (sort with `partial_cmp` fallback to Equal).

To list the differing rows: `python3 compat/harness/cases/cmp.py | grep -A3 '^VF_.* DIFF'`.

## Not done

- The clone path (`PROM_DIR` unset) was exercised once from scratch (fresh clone of `v3.16.0`, cold build); results matched the existing-checkout run except series order, now fixed by sorting.
- `compat/promql-parity.yaml` is generated by `compat/scripts/build_parity_matrix.py` and was not touched; the `cases:` lists of the VERIFY rows are not linked to the new `VF_*` ids.
- `cmp.py` verdict logic ignores `__name__` and uses rel 1e-9; it is a first-pass comparison.
