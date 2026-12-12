# ADR-0002: Parser strategy for strict PromQL and ParQL

Status: proposed, for G2 review.

## Context

Today a query takes one of two paths:

- The AST parser, `parse_expr` in `crates/parqtel-query/src/parser.rs`, is a hand-written lexer and recursive-descent parser. It is used by `needs_ast` (`crates/parqtel-query/src/matcher.rs:505`) and the metrics handler (`crates/parqtel-server/src/handlers/query/metrics.rs:145,350`).
- The legacy matcher, `parse_query` in `crates/parqtel-query/src/matcher.rs:196`, uses `strip_fn`-style shape matching. `needs_ast` returns `false` when the AST parse fails (`matcher.rs:510`), so every AST rejection falls through to the legacy path.

The brief requires strict PromQL fidelity for the pinned Prometheus v3.16.0 grammar, including UTF-8 names, `@`, `offset` and subqueries (ADR-2 criteria). It also requires that `promql` mode reject ParQL-only syntax with Prometheus-style errors and that `parql` mode accept a superset.

### Spike

Throwaway code in `/tmp/parqtel-parser-spike`, outside the repo. It is not committed.

- Corpus: 50 queries, listed with all verdicts in `compat/handoffs/architecture.md` Appendix A.
- Parqtel AST verdict: `parqtel_query::parser::parse_expr`, path dependency on `crates/parqtel-query`.
- Parqtel legacy verdict: `parqtel_query::matcher::parse_query`.
- Oracle: `parser.NewParser(parser.Options{}).ParseExpr` from `/tmp/prom` (v3.16.0, commit `e2e28adeee2c5883d000fc82aca6008cfbf7e96d`). The Go program is built against the local checkout with `GOTOOLCHAIN=go1.26.7` because the Prometheus `go.mod` requires Go 1.26.7.

Reproduce: `parser_spike < corpus50.txt` (Rust) and `promql_oracle < corpus50.txt` (Go), then compare the first column of each output.

Results against Prometheus accept/reject:

| Parser | Agree | Disagree | Parqtel accepts, Prometheus rejects | Parqtel rejects, Prometheus accepts |
|---|---|---|---|---|
| AST (`parse_expr`) | 30 / 50 | 20 | 9 | 11 |
| Legacy (`parse_query`) | 34 / 50 | 16 | 12 | 4 |

Measured divergences, by cause:

- Parqtel AST rejects valid PromQL it does not implement: `@` with a timestamp or `start()`/`end()` (`parser.rs:551`, "not supported yet"), negative `offset` (`rate(x[5m] offset -1h)`), bare-number ranges (`rate(x[300])`, `x[300]`), hex and exponent literals (`1e3 + 0x1F`), and `#` comments. Prometheus v3.16.0 accepts bare-number ranges: the spike oracle returns ACCEPT for `rate(x[300])`, `x[300]` and `x[5m] offset 300`, and the grammar admits them through `duration_expr` (`/tmp/prom/promql/parser/generated_parser.y:1322-1336`). This is a missing AST feature, not a ParQL extension, so strict mode must accept it. The AST also rejects `{__name__=~"a|b"}` and quoted-name matchers, which Prometheus accepts.
- Parqtel AST accepts what Prometheus rejects: `rate(x)` on an instant vector (no arity or type check at parse time), `up{job=}` (empty matcher value), `label_del`, `atan2(y, x)` function form, and `holt_winters`, `info` and `mad_over_time` (Prometheus rejects the last two because experimental functions are gated).
- Parqtel accepts `http_requests_total{service.name="api"}` and Prometheus rejects it under default options. This is the ParQL-only dotted-name extension (`docs/guides/pql-guide.md`).
- Legacy-only acceptances (AST rejects, legacy accepts): `sum(x by (job))`, `y atan2 x`, `sum(`, `foo bar`, and the quoted-name and `@` forms above. The legacy path also rejects `rate(x[5m] offset 1h)` and `rate(x[5m:1m])` that the AST accepts, so the two paths disagree in both directions.

Error shape: Parqtel messages are `Validation error: ...` (`crates/parqtel-core/src/error.rs:31`), not Prometheus `parse error: <pos>: ...`. Positions are not reported by the parqtel parser. This is a fidelity gap for `promql` mode error text.

I did not evaluate the third-party `promql-parser` crate (0.11.1, Apache-2.0 per `cargo info`). Its dependency fetch succeeded, but the compile was stopped at the lead's direction to bound the spike. Its accept/reject results are unmeasured.

## Options

| Option | Fidelity | Size and build | ParQL extensions | Maintenance |
|---|---|---|---|---|
| A. Adopt an external Rust PromQL crate | Unmeasured against the pinned tag | New dependency; compile time and binary size not measured | Must wrap or fork the grammar | Upstream release cadence sets the pace |
| B. Extend the in-repo parser (recommended) | Gaps are known and listed above; each is a bounded grammar change | No new dependency; parser already in the build | Native (one grammar, mode flag checks extensions) | In-house; owned by W1 |
| C. Two front-ends, shared AST | Strict front-end can be exact; ParQL front-end is the in-repo one | Two parsers to build and test | Clean separation | Doubles grammar maintenance; drift risk between them |

Size and compile-time tradeoffs were not measured. The project goal is a ~15 MB image. The parser is a small share of the binary, but that is an estimate, not a measurement.

## Decision

Option B: extend the in-repo parser, with one grammar and a mode check. The brief's S3 invariant (ParQL ⊇ PromQL) is easier to enforce on a single AST than across two front-ends.

Scope for the W1 change, in priority order:

1. Accept the Prometheus grammar that is currently rejected: `@` with numeric literal and `start()`/`end()`, negative `offset`, subqueries inside range functions, hex and exponent literals, `#` comments, `{__name__=~...}` and quoted-name matchers.
2. Move arity and argument-type checks into parse time so `rate(x)` fails like Prometheus does (`expected type range vector ... got instant vector`).
3. In `promql` mode, reject ParQL-only constructs with Prometheus-style errors. This is the strict gate in the brief's W1.
4. Remove the legacy fallback from the mainline path once the AST accepts a superset of the legacy grammar. `needs_ast` returns `false` on every parse error today, so the legacy parser is the only home for some rejections. The migration removes that silent fallback.

`promql` strict-mode error text should match Prometheus for the common errors. Positions (`1:7:`) need the lexer to track columns. The current lexer does not.

## Consequences

- The grammar stays in-repo, so the spike numbers become the regression corpus for W7 (`tests/compat`).
- Parser changes are in scope for W1 and need the differential corpus in CI.
- Error text in `promql` mode does not match Prometheus until the lexer tracks positions. Tests should compare `errorType` and a stable substring, per brief §7.2.

## Migration and risk

- Risk: silent acceptance. The legacy fallback can accept queries the AST rejects, so a query that works today can change route. Mitigation: the spike corpus runs in both paths before the legacy path is removed.
- Risk: `promql-parser` may still be the better choice if the in-repo grammar gaps are larger than they look. The spike did not measure that crate, so this is not ruled out.

## Human review

- G2: confirm option B over A, given that A was not measured.
- Confirm the Prometheus error-text target for `promql` mode. Matching `parse error: 1:7:` needs a lexer change.
