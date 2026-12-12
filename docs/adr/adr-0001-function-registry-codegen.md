# ADR-0001: Function registry and codegen mechanism

Status: proposed, for G2 review.

## Context

The brief (`local://paste-1.md` §5 Phase 3, ADR-1) requires one `functions.yaml` that generates the parser function table, the evaluator dispatch, the UI catalog JSON, the OpenAPI enum, the docs and the parity matrix (S4). Today the function list is hand-written in several places:

- Parser accepts any identifier as a call and defers the check (`crates/parqtel-query/src/parser.rs:798-819`).
- Evaluator dispatch is a string `match` with a fallback error `unknown function {other:?}` (`crates/parqtel-query/src/eval/calls.rs:304`) and range functions use a second match with `unsupported range function` (`crates/parqtel-query/src/eval/range_fn.rs:194`).
- Legacy shape matchers in `crates/parqtel-query/src/matcher.rs` (`strip_fn` branches) duplicate the list again.

There is no `build.rs` in `parqtel-query` and no `xtask` crate in the workspace. The only build script that generates code is `crates/parqtel-ingest/build.rs`, which compiles OTLP protobuf definitions from `proto/` with `prost`. Its precedent is a build-time codegen step that needs no external runner.

`compat/scripts/build_parity_matrix.py` and `compat/scripts/extract_prom_inventory.py` are Python and sit outside the build. The brief asks for xtask over Python in the build path.

## Decision

Generate from `functions.yaml` with an **xtask binary** (`cargo xtask gen-functions`), committed generated output checked by CI, not `build.rs`.

Reasons:

1. The registry feeds non-Rust outputs (UI JSON, OpenAPI enum, docs, parity matrix). A `build.rs` can write only into `OUT_DIR`, so those files would still need a separate step and a second way to run it.
2. A build script runs on every `cargo build` of `parqtel-query` and everything that depends on it. Generated code is then invisible in review. An xtask produces files that diffs show, and CI can run `--check` to fail on drift.
3. `parqtel-ingest/build.rs` already needs `protoc` and the vendored proto tree. Adding the registry there would couple unrelated crates.

Keep the generated Rust (dispatch enum, arity table) in `crates/parqtel-query/src/lang/generated.rs` (a new path under W1's `lang/**`, not yet present).

## Alternatives

| Option | Pros | Cons |
|---|---|---|
| A. `build.rs` in `parqtel-query` | Always in sync with `cargo build`; no extra command | Only writes `OUT_DIR`; non-Rust outputs need a second mechanism; slows every build of a hot crate; hides generated code |
| B. xtask + committed output + `--check` in CI (recommended) | One generator for all outputs; reviewable diffs; no build-time cost | Developers must run it; CI check is required to stop drift |
| C. Hand-maintained table with a test that cross-checks | No generator | Drift is caught only after a mismatch; violates S4 "single source of truth" |

## Consequences

- A new `xtask` member is added to the workspace. It needs `serde_yaml` and `serde_json` only, which are not in the runtime dependency graph for `parqtel-query` (it already has `serde_json`).
- The registry must carry: name, aliases, arg types, return type, mode availability (`promql|parql|both`), stability, experimental gate, histogram support, rollup capability, owner module. These fields come from `compat/promql-parity.yaml` rows (schema in brief Appendix B.2).
- `functions.yaml` itself is a shared file. Per the brief (§4.1), only W1 or a registration commit edits it.
- Until W1 lands, the existing matches stay as they are. The migration keeps behavior identical and is proven by a golden snapshot.

## Migration and risk

1. Land `functions.yaml` with the current function set, generate the dispatch enum, and compare generated arity and names against the current `match` arms. Zero behavior change.
2. Replace the three hand-written lists (`calls.rs`, `range_fn.rs`, `matcher.rs` shape matchers) with the generated table.
3. Add the `--check` job to CI.

Risk: the xtask output is committed, so a missed regeneration fails CI rather than building wrong code. That is the intended failure mode.

## Human review

- Confirm xtask over `build.rs`. This is a G2 decision.
- The `xtask` crate name is free in this workspace (confirmed: no `xtask` directory or member).

## Dispatch decision: owner field (recorded)

The evaluator routes calls by function name, through `eval_call` (`crates/parqtel-query/src/eval/calls.rs`) and the `range_fn` module. The generated `owner` field (`calls` or `range_fn`) is not read by any non-test code. It mirrors the routing: 66 entries are `calls` and 29 are `range_fn`, and a structural test checks that each owner agrees with its argument shape.

Decision: keep name-based dispatch as the routing source, and treat `owner` as registry metadata checked by that test. Reading `owner` for dispatch would add a second routing path with no behaviour change, so it is not done. This replaces the open question in the migration plan above, which named a generated table without deciding whether dispatch reads the owner field.
