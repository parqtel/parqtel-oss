# ADR-0003: Query language modes and translate/lint tooling

Status: proposed, for G2 review.

## Context

Brief §6 requires two modes, `promql` (strict, Prometheus-exact) and `parql` (superset), selected at request, route, object, dataset and server level. Today there is no mode: `QueryLanguage` does not exist in the repo, and every query goes through one parser with ParQL extensions always on.

The parser already decides between two engines. `needs_ast` (`crates/parqtel-query/src/matcher.rs:505`) picks the AST evaluator or the legacy `parse_query` path, and the metrics handler applies that choice (`crates/parqtel-server/src/handlers/query/metrics.rs:145`). The spike in ADR-2 shows that the legacy and AST parsers accept different sets (34 and 30 of 50 agree with Prometheus). A mode check therefore has to run before engine selection, as `language-mode-prior-art.md` already notes.

## Options

| Option | Behavior | Cost |
|---|---|---|
| A. Mode as a flag on one parser (recommended) | `parse_expr(q, Lang)`; `promql` rejects ParQL-only nodes with Prometheus-style errors; `parql` is a superset | One grammar; ParQL-only nodes tagged in the AST |
| B. Two parsers | Strict parser and extended parser each produce an AST | Duplicate grammar; drift; violates the S3 superset property test |
| C. Post-parse validation only | Accept everything, then walk the AST and reject ParQL nodes in `promql` mode | Simple; but the error text names the node, and tokens that Prometheus would read differently (`x by (l)`) are already rewritten |

## Decision

Option A. Add `QueryLanguage::{PromQl, ParQl}` in `crates/parqtel-query/src/lang/` (new, owned by W1). The mode is a parse argument. ParQL-only constructs (`label_del`, legacy `sum(x by (l))`, unquoted dotted names, `holt_winters`, function-form `atan2`) are flagged at parse time. In `promql` mode they fail with `bad_data` and a message that names the construct, following the brief's example: "`label_del` is a ParQL extension; use `label_replace`". Bare-number ranges such as `[300]` are not ParQL-only: Prometheus v3.16.0 accepts them (`/tmp/prom/promql/parser/generated_parser.y:1322-1336`, `duration_expr` admits `number_duration_literal`), so `promql` mode must accept them. The AST parser lacks that feature today (ADR-0002); the legacy path already accepts it.

Default: `parql` for the release that introduces the selector, as the brief recommends (§6.2). Prometheus-compat routes default to `promql`. Flipping the global default to `promql` is a later, documented change.

### lint and translate

- `lint --lang promql <expr>` reports ParQL-only constructs and experimental functions. It reuses the same flags as the parser, so there is no second list.
- `translate --from parql --to promql` is a rewrite only where a lossless form exists. The spike shows the hard cases: `label_del` has no lossless PromQL form (`parql-spec-delta.md` classifies it as a keeper), and `holt_winters` is a sugar with a semantic hazard (the replacement is experimental). Translate returns a non-zero exit for those and writes no output.

## Consequences

- A query accepted in `promql` mode must parse to the same AST in `parql` mode (the brief's property test, ≥10k generated cases, W1).
- Routes `/promql/api/v1/...` and `/parql/api/v1/...` are thin aliases. The language is fixed before `needs_ast` runs, so the legacy path never sees a ParQL-only query in strict mode.
- The `X-Parqtel-Query-Language` response header is added. The Prometheus JSON envelope is unchanged.

## Migration and risk

- Risk: mode-tagged parsing changes the error text for every existing ParQL-only query. Mitigation: `parql` errors stay as they are today.
- Risk: the superset property fails for queries the legacy path handles and the AST does not (spike rows 31 and 39). Those must be fixed in ADR-2 before the property holds.

## Human review

- Confirm `parql` as the default for the selector release (brief §6.2, recommended default).
- Confirm that `translate` refuses rather than approximates `label_del` and `holt_winters`.
