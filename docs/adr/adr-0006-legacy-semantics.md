# ADR-0006: Legacy semantics switch and deprecation timeline

Status: proposed, for G2 review. Not implemented: the user chose not to build `query.legacy_semantics` in this program
and to leave the decision to the maintainers. The numeric changes shipped without it and are listed as breaking in
`CHANGELOG.md` (Unreleased). Ground Rule 6's kill-switch is therefore unmet; this is a recorded deviation, not a
decision against it.

## Context

Parqtel's evaluator differs from Prometheus v3.16.0 on numeric results. Brief Ground Rule 6 says the default becomes Prometheus-exact, with `query.legacy_semantics = true` as a global kill-switch for one release after the change ships (the switch is present in release N and N+1 and removed in N+2). It must be called out as breaking in `CHANGELOG.md`. Brief §7.4 and the harness set the bar for what counts as a numeric change.

The switch does not exist yet. `crates/parqtel-core/src/config/query.rs` has no `legacy_semantics` field. The repo's `legacy` references are the older plan path (`crates/parqtel-query/src/executor/metrics.rs:1,87`) and an old behavior note (`crates/parqtel-query/src/aggregation.rs:279`). Neither is a switch.

Current behavior that changes numerically, and where the change lives:

| Behavior | Current code | Prometheus-exact change | Source of divergence |
|---|---|---|---|
| `rate`, `increase`, `delta` without extrapolation | `eval/range_fn.rs` | extrapolate to window edges | brief A.2; `prom-semantics.md` |
| `idelta` drop handling | `eval/range_fn.rs` | plain last-two difference | brief A.2 |
| NaN dropped | `eval/range_fn.rs:198,330` | emit NaN samples | ADR-4 |
| `min_over_time` all-NaN window | `eval/range_fn.rs` | NaN, not `+Inf` | `compat/harness/HANDOFF.md` |
| `timestamp()` | `eval/calls.rs:162` | sample timestamp | ADR-4 |

The rollup path (`crates/parqtel-query/src/executor/rollup_plan.rs`, `storage/rollup.rs`) answers `rate`, `increase`, `delta` and `*_over_time` from 5m and 1h buckets (AGENTS.md, rollup tiers). Ground Rule 8 says a semantic change must be mirrored on the rollup path, or the path must fail loudly for the changed function.

## Options

| Option | Description | Cost |
|---|---|---|
| A. Global switch `query.legacy_semantics`, default `false`, present in N and N+1, removed in N+2 (recommended, per brief) | One flag restores every old numeric behavior; the switch lives for two releases, one of them the shipping release | Old behaviors kept in code for release N and N+1 |
| B. Per-function flags | Finer control | Many flags; config surface grows; the rollup path needs each one mirrored |
| C. No switch; document the change | Least code | Violates Ground Rule 6, which requires the switch |

## Decision

Option A. Behavior:

- `query.legacy_semantics = false` (default in the release that ships the change): Prometheus-exact results.
- `query.legacy_semantics = true`: the current numeric results, for every function that changed. The switch is read once per query and applies to both raw and rollup paths.
- The switch does not change parsing, modes or the API shape. It only affects numeric results and NaN output. Language modes are ADR-3; API shapes are ADR-5.
- Rollup paths: when a function changed and the rollup tier cannot produce the Prometheus-exact result, the path fails with a validation error for that function. It does not silently return the old value. This is the Ground Rule 8 fallback.

Timeline:

1. Release N: switch added, default `false`. CHANGELOG `Changed` and `Breaking` sections list each numeric change from the table above. Docs state the switch.
2. Release N+1: switch still present, default `false`. A startup warning is logged when `legacy_semantics = true`.
3. Release N+2: switch and legacy code removed. The window is exactly one release after the change ships: the switch exists in N and N+1 and is removed in N+2. Clean cutover per the brief; no shim kept.

Release numbers follow the repo's semver rule (`AGENTS.md`): breaking changes bump the minor while `0.x`. The current version is `0.5.1` (`Cargo.toml:15`), so Release N would be `0.6.0`. That choice is for the maintainer.

## Consequences

- Dashboards that alert on the old `rate` values change alert timing. The changelog must say so, and the release notes must name the switch as the rollback.
- Keeping the old code through N and N+1 means two numeric paths exist in both releases. The differential suite runs both paths.

## Migration and risk

- Risk: the legacy switch hides a bug in the new path for users who set it. Mitigation: the differential suite runs with the default only.
- Risk: the rollup path is not mirrored for a changed function. Mitigation: the fail-loudly rule above, tested by rollup-vs-raw equivalence (brief W3).

## Human review

- Confirm the release number for the change (`0.6.0` if the next release is minor).
- Confirm the window: the switch is present in N and N+1 and removed in N+2. The brief says one cycle, which this reads as one release after the shipping release.
- Confirm the rollup fallback is an error (not a warning). An error breaks dashboards on rollup-backed time ranges until the rollup path is fixed.
