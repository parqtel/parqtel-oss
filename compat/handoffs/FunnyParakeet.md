# R5 handoff

Status: complete. Wrote `compat/research/parql-spec-delta.md` and `compat/research/language-mode-prior-art.md`; no source code changed.

Commands run: source reads of PQL guide, parser/tests, matcher/eval/server routing, pinned `/tmp/prom` grammar/functions/feature flags; web reads of VictoriaMetrics MetricsQL, Grafana Mimir query engine, Thanos query engine; scratch Prometheus parser probe (default and experimental/UTF-8 modes) and scratch Parqtel parser/legacy-routing probe. The scratch Go module is `/tmp/pqlprobe`, Rust probe is `/tmp/parqprobe`, both outside the repo; the Rust probe reused the repo `target` cache. No test suite, lint or formatter ran.

Key results: Prometheus v3.16 accepts `[300]` and trailing `sum(x) by (l)`; those are **not** extensions. Parqtel's AST rejects `[300]` while legacy accepts it, and AST rejects in-paren `sum(x by (l))` while legacy accepts it. `label_del` and `holt_winters` fail as unknown functions in Prometheus even with experimental functions enabled; function-form `atan2` is rejected as an unexpected operator. Unquoted dotted names require the Prometheus UTF-8-names feature flag.

Open items: Objective §6.5 text was not found in the checkout, so translate-mode rewrites are an explicitly marked interpretation, not a quotation. No code changes requested or made; implementation of strict/translate modes and semantic parity remains out of scope.
