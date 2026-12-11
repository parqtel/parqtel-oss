# Parqtel query capability (Prometheus v3.16.0)

Source inspection, not an executed differential suite. `OK` means the named construct is parsed and has an evaluator path, not complete Prometheus-equivalent semantics; `PARTIAL` identifies a demonstrated semantic gap, `MISSING` a rejected/unimplemented construct, and `EXT` Parqtel acceptance absent from the ordinary Prometheus grammar or function table. The machine-readable 53-row matrix and row-derived counts are in [parqtel-capability.json](parqtel-capability.json): **18 OK, 6 PARTIAL, 24 MISSING, 5 EXT, 0 VERIFY**. Evidence is from `crates/parqtel-query/src` without tests; Prometheus references are in `/tmp/prom`.

## Audit resolution

Exact negative search (no output):

```sh
grep -RnE '"(end|range|start|step|min_of|ts_of_first_over_time|ts_of_max_over_time|ts_of_min_over_time)"' crates/parqtel-query/src --include='*.rs' | grep -vE '/tests(/|\.rs:)|/conformance\.rs:' || true
```

This is only a quoted-name search, not proof by itself: arbitrary names parse as calls at `crates/parqtel-query/src/parser.rs:798-820`; a call with a range argument first enters `crates/parqtel-query/src/eval/range_fn.rs:12-17`, otherwise unknown names reach `crates/parqtel-query/src/eval/calls.rs:292`. All eight pending names are **MISSING**: `end`, `range`, `start`, `step`, `min_of` → `calls.rs:292`; `ts_of_first_over_time`, `ts_of_max_over_time`, `ts_of_min_over_time` → `range_fn.rs:194` when supplied a range, or `calls.rs:292` without one. No special preprocessor case exists in Parqtel's identifier parser (`crates/parqtel-query/src/parser.rs:669-729`), unlike the oracle's keyword table (`/tmp/prom/promql/parser/lex.go:145-152`).

The seven previously confirmed missing names also remain **MISSING**. `first_over_time(x[5m])` and `ts_of_last_over_time(x[5m])` reach `crates/parqtel-query/src/eval/range_fn.rs:194`; `histogram_quantiles`, `info`, `integral`, `max_of`, `start_timestamp` reach `crates/parqtel-query/src/eval/calls.rs:292` for ordinary calls. A range argument changes the latter names' fallback to `range_fn.rs:194` because dispatch is shape-based (`crates/parqtel-query/src/eval/range_fn.rs:12-17; crates/parqtel-query/src/eval/calls.rs:53-57`). Neither fallback is a implementation.

## Operators and modifiers

| Category | Names and status | Evidence and limitation |
|---|---|---|
| Aggregation | `sum` OK; `avg` OK; `count` OK; `min` OK; `max` OK; `group` OK | Dispatch `crates/parqtel-query/src/parser.rs:914-930`; evaluation `crates/parqtel-query/src/eval/aggregation.rs:147-167`. |
| Aggregation | `stddev` OK; `stdvar` OK | `crates/parqtel-query/src/parser.rs:921-922; crates/parqtel-query/src/eval/aggregation.rs:168-180`. |
| Aggregation | `topk` PARTIAL; `bottomk` PARTIAL | Global sort/truncate ignores `by`/`without` grouping: `crates/parqtel-query/src/eval/aggregation.rs:196-213`. |
| Aggregation | `count_values` PARTIAL; `quantile` PARTIAL | Value-only counts / one global quantile ignore grouping: `crates/parqtel-query/src/eval/aggregation.rs:214-254`. |
| Aggregation | `limitk` MISSING; `limit_ratio` MISSING | Neither is an aggregation keyword (`crates/parqtel-query/src/parser.rs:914-930`); call fallback `crates/parqtel-query/src/eval/calls.rs:292`. |
| Binary | `and` OK; `or` OK; `unless` OK | Lexer `crates/parqtel-query/src/parser.rs:312-314`; vector set evaluation `crates/parqtel-query/src/eval/binary.rs:160-187`. |
| Binary | infix `atan2` MISSING | Not an infix precedence case (`crates/parqtel-query/src/parser.rs:382-402`); function form exists (`crates/parqtel-query/src/eval/calls.rs:71-78`). |
| Modifier | `offset` OK | Parsed `crates/parqtel-query/src/parser.rs:537-547,620-639`; shifted selector windows `crates/parqtel-query/src/eval/selectors.rs:77`. |
| Modifier | `@` MISSING; `anchored` MISSING; `smoothed` MISSING | `@` explicitly errors (`crates/parqtel-query/src/parser.rs:549-553`); postfix grammar recognizes neither other keyword (`crates/parqtel-query/src/parser.rs:522-556`) and rejects leftover tokens (`crates/parqtel-query/src/parser.rs:337-341`). |
| Modifier | `fill` MISSING; `fill_left` MISSING; `fill_right` MISSING | Binary modifier loop handles only `bool`, `on`/`ignoring`, `group_left`/`group_right` (`crates/parqtel-query/src/parser.rs:418-450`); trailing tokens are rejected (`crates/parqtel-query/src/parser.rs:337-341`). |
| Modifier | `bool` OK; `on` OK; `ignoring` OK | Parsed at `crates/parqtel-query/src/parser.rs:418-432`; comparison conversion and vector matching at `crates/parqtel-query/src/eval/binary.rs:92-105,193-210`. |
| Modifier | `group_left` PARTIAL; `group_right` PARTIAL | Parsed and evaluated, but the matching branches emit matches without Prometheus cardinality validation (`crates/parqtel-query/src/parser.rs:456-466; crates/parqtel-query/src/eval/binary.rs:250-283`). |
| Modifier | `by` OK; `without` OK | Parsed before/after aggregation (`crates/parqtel-query/src/parser.rs:674-685,882-908`) and used to derive groups (`crates/parqtel-query/src/eval/aggregation.rs:100-130`); see operator-specific partial rows above. |

These statuses describe the named feature, not proof of complete equivalence: for example the grouping caveat belongs on `topk`, `bottomk`, `count_values`, and `quantile`, rather than marking all `by`/`without` uses unsupported (`crates/parqtel-query/src/eval/aggregation.rs:100-130,196-254`).

## ParQL-only candidates checked against the oracle

| Status | Construct | Evidence and qualification |
|---|---|---|
| EXT | `label_del(v, label)` | Parqtel dispatch and label deletion `crates/parqtel-query/src/eval/calls.rs:187,381-402`; absent from the default Prometheus function table `/tmp/prom/promql/parser/functions.go:25-522`, whose unknown-function grammar errors at `/tmp/prom/promql/parser/generated_parser.y:460-476`. |
| EXT | `holt_winters(v[5m], sf, tf)` | Parqtel alias `crates/parqtel-query/src/eval/range_fn.rs:157-179`; absent from the default `/tmp/prom/promql/parser/functions.go:25-522`, with unknown calls rejected at `/tmp/prom/promql/parser/generated_parser.y:460-476`. |
| EXT | function-form `atan2(v, x)` | Parqtel `crates/parqtel-query/src/eval/calls.rs:71-78`; Prometheus tokenizes `atan2` as an infix operator (`/tmp/prom/promql/parser/lex.go:112`), while ordinary function calls require `IDENTIFIER` (`/tmp/prom/promql/parser/generated_parser.y:460-476`). |
| EXT (default Prometheus parser only) | unquoted dotted label `service.name` | Parqtel identifier lexer permits dots (`crates/parqtel-query/src/parser.rs:301-315`) and matcher passes names through (`crates/parqtel-query/src/matcher.rs:140-165`). Prometheus lexer permits dots **when `EnableUnquotedUTF8Names` is set**, not with default options (`/tmp/prom/promql/parser/parse.go:48-49,210; /tmp/prom/promql/parser/lex.go:1220-1222`). This is not an unconditional Prometheus rejection. |
| EXT (legacy path only) | `sum(x by (l))` | Legacy Parqtel parser accepts embedded grouping (`crates/parqtel-query/src/matcher.rs:415-436,769-785`); AST parser rejects it (`crates/parqtel-query/src/parser.rs:827-877,337-341`) and routes parse failures to the legacy path (`crates/parqtel-query/src/matcher.rs:496-503`). Prometheus requires grouping before or after the argument list (`/tmp/prom/promql/parser/generated_parser.y:258-283`). |
| **Not EXT** | unit-less `[300]` seconds | Parqtel accepts a bare number as seconds (`crates/parqtel-query/src/parser.rs:599-617`), **but Prometheus v3.16.0 also accepts numeric duration expressions**: `NUMBER` is a number-duration literal (`/tmp/prom/promql/parser/generated_parser.y:1130-1151`), `duration_expr` admits it (`/tmp/prom/promql/parser/generated_parser.y:1327-1336`), and matrix selectors accept positive duration expressions (`/tmp/prom/promql/parser/generated_parser.y:596-605,663-670`). The seed hypothesis that Prometheus rejects `[300]` is false. |

No query tests or builds were run; the optional filtered Cargo test was skipped because this task is source-based capability verification. Risk: `OK` is implementation-path evidence, not empirical result-by-result equivalence.
