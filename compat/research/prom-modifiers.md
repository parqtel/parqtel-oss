# PromQL modifiers, literals and operator annotations (Prometheus v3.16.0)

Oracle: `/tmp/prom` at Prometheus v3.16.0. Paths below are relative to `/tmp/prom`.
"Stable" means the syntax parses with no feature flag. "Experimental" means a
parser or engine gate rejects it unless a flag is set.

## 1. Modifiers and syntax

| Feature | Status | Gate and source | Minimal example |
|---|---|---|---|
| `offset` | Stable | Grammar `offset_expr`, `promql/parser/generated_parser.y:611-622`. Docs `docs/querying/basics.md:446-475`. | `rate(http_requests_total[5m] offset 1w)` |
| Duration expression in `offset` | Stable | Grammar `duration_expr`, `generated_parser.y:1327-1345`. `promql-duration-expr` is a no-op because it is permanently on, `cmd/prometheus/main.go:271-272`. | `foo offset (1h / 2)` |
| `@ <ts>` | Stable | `step_invariant_expr`, `generated_parser.y:640-655`; `setTimestamp`, `promql/parser/parse.go:1149`. Duration expressions are not allowed after `@`, `docs/querying/basics.md:222`. | `http_requests_total @ 1609746000` |
| `@ start()` / `@ end()` | Stable | `at_modifier_preprocessors`, `generated_parser.y:657`; `setAtModifierPreprocessor`, `parse.go:1168`. | `rate(http_requests_total[5m] @ end())` |
| `anchored` | Stable (on by default) | Grammar `anchored_expr`, `generated_parser.y:629-631`; `setAnchored`, `parse.go:1099-1120`. Engine check against `AnchoredSafeFunctions`, `promql/engine.go:2800-2802`, map at `promql/functions.go:3128`. `promql-extended-range-selectors` is a no-op, `cmd/prometheus/main.go:320-321`, `docs/feature_flags.md:328-331`. | `increase(http_requests_total[5m] anchored)` |
| `smoothed` | Stable (on by default) | Grammar `smoothed_expr`, `generated_parser.y:634-636`; `setSmoothed`, `parse.go:1122-1145`. Engine check against `SmoothedSafeFunctions`, `engine.go:2804-2806`, map at `functions.go:3139`. Also accepted on instant selectors, `engine.go:1497`, `docs/querying/basics.md:413`. | `rate(http_requests_total[step()] smoothed)` |
| `anchored` + `smoothed` together | Rejected | `parse.go:1103-1104`, `1126-1127`. | (error) `foo[5m] anchored smoothed` |
| `anchored` on subquery | Rejected | `parse.go:1116`. | (error) `rate(foo[5m:1m] anchored)` |
| `fill(v)` | Experimental, gate `promql-binop-fill-modifiers` | Grammar `generated_parser.y:358-366`; fill value `fill_value`, `generated_parser.y:441`; keyword only when followed by `(`, `promql/parser/lex.go:1147-1153`; gate error `parse.go:458-460`; flag `cmd/prometheus/main.go:322-324`; docs `docs/feature_flags.md:336-338`. | `foo + fill(0) bar` |
| `fill_left(v)` / `fill_right(v)` | Experimental, same gate | `generated_parser.y:367-396` (both orders allowed). | `foo + fill_left(1) fill_right(2) bar` |
| `bool` | Stable | `bool_modifier`, `generated_parser.y:316-327`. Scalar-scalar must use `bool`, `docs/querying/operators.md:164`. | `foo > bool 5` |
| `on(...)` / `ignoring(...)` | Stable | `on_or_ignoring`, `generated_parser.y:329-340`. | `a + ignoring(job) b` |
| `group_left` / `group_right` | Stable | `group_modifiers`, `generated_parser.y:342-357`. | `a * on(instance) group_left(team) b` |
| Subqueries `[range:step]` | Stable | `subquery_expr`, `generated_parser.y:694-736`. Anchored/smoothed not allowed, `docs/querying/basics.md:444`. | `max_over_time(rate(foo[5m])[30m:1m])` |
| Range with duration arithmetic `[2 * 5m]` | Stable | `matrix_selector` uses `positive_duration_expr`, `generated_parser.y:663`; arithmetic rules `generated_parser.y:1291-1345`; docs `docs/querying/basics.md:186-195`. | `rate(foo[(2 ^ 3) * 1m])` |
| `step()` / `range()` in durations | Stable | `duration_expr`, `generated_parser.y:1322-1327`; docs `basics.md:199-214`. | `rate(foo[range()])` |

## 2. Number literals

| Form | Status | Source | Example |
|---|---|---|---|
| Decimal, exponent | Stable | `promql/parser/lex.go:1036-1049` (`eE` pattern). | `3.4e-9` |
| Hex `0x` (no fraction) | Stable; disallowed in series descriptions | `lex.go:1029-1031`. Fractional hex rejected, `lex.go:1074-1075`. | `0x8f` |
| Underscores | Stable | `lex.go:1034`; docs `docs/querying/basics.md:136-142`. | `1_000_000`, `0x_53_AB_F3_82` |
| `Inf`, `NaN`, `+Inf`, `-Inf` (case-insensitive) | Stable | Key map `lex.go:219-220`; scanning `lex.go:648`, `683`. | `-Inf` |
| Duration literal `5m` | Stable | Duration grammar `generated_parser.y:1327`; `durationLiteralOutOfRange`, `parse.go:1220-1222`. | `foo offset 5m` |
| Suffixed Inf/NaN or hex | Rejected | `docs/querying/basics.md:163-165`. | (error) `+Infd`, `0xABm` |

## 3. Label names

| Form | Status | Source | Example |
|---|---|---|---|
| Quoted label name in matcher | Stable | `label_matcher`, `generated_parser.y:835-840`. | `{"http.requests.total", job="x"}` |
| Quoted label name in grouping | Stable; validated with UTF-8 rules | `grouping_label` STRING branch, `generated_parser.y:428-435`. | `sum by ("my.label") (foo)` |
| Unquoted UTF-8 / dotted names | Experimental, gate `promql-unquoted-utf8-names` | Flag `cmd/prometheus/main.go:261-263`; `isNameContinue` allows `.`, `lex.go:1217-1221`; grouping check `generated_parser.y:423`; `parse.go:48`. Docs `docs/querying/basics.md:349-378`. | `resource.k8s.namespace` (needs flag) |

## 4. Experimental functions and aggregators (for reference)

- `limitk`, `limit_ratio` are gated by `promql-experimental-functions`: `promql/parser/lex.go:71-75`, `parse.go:503-504`. The grammar gate is at `generated_parser.y:469-553`.

## 5. Operator histogram and annotation behaviour

Annotations are `annotations.Annotations`. Info and Warning values come from `util/annotations/annotations.go`.

### 5.1 Binary operators

The inventory `promql/parser` binary list has only `and`, `or`, `unless` and `atan2`. The arithmetic and comparison operators are missing there, so they are listed too.

Note: the inventory names the atan2 item `ATAN`, `prom-inventory.json` binary_operators. The parser constant is `ATAN2`, `promql/parser/lex.go:112`. Inventory check should use `ATAN2`.

| Operator | Histogram behaviour | Annotation | Source |
|---|---|---|---|
| `+`, `-` (hist+hist) | Sum or difference; SUB marks result as gauge. | Counter-reset collision Warning; NHCB bounds reconciled Info. `engine.go:4219-4247`. | `promql/engine.go:4219-4247` |
| `*`, `/`, `%`, `^` on hist/hist | Not defined. | `IncompatibleTypesInBinOpInfo`. | `engine.go:4252` |
| `*`, `/`, `trim_*` on hist/float (histogram on lhs) | Scales histogram. | none | `engine.go:4201-4210` (`case hlhs != nil && hrhs == nil`) |
| `+`, `-`, `^`, `%`, `==`, `!=`, `<`, `>`, `<=`, `>=`, `atan2` on hist/float | Not defined. | `IncompatibleTypesInBinOpInfo`. | `engine.go:4212` |
| `==`, `!=` on hist/hist | Compares histogram equality; no value result. | none | `engine.go:4245-4250` |
| Arithmetic / comparison on float/float | Plain float result. | none | `engine.go:4156-4188` |
| `and`, `or`, `unless` | Set ops on series identity; histogram samples are passed through unchanged. | none; these return `Vector` only and no annotation. | `engine.go:3107-3118`, `3772-3840` |
| Any binop error from `histogram.ErrHistogramsIncompatibleSchema` | Mapped to a warning. Other errors panic. | `IncompatibleBucketLayoutInBinOpWarning`. | `engine.go:5069-5084` |
| Vector-vector / vector-scalar errors | Collected into `lastErr`; `info` is attached per element. | `engine.go:3910-3926`, `4074-4117`, `4017`. | |

Notes:
- The `bool` modifier clears the histogram value, so the result is a 0/1 float. `engine.go:3928-3931`.

### 5.2 Aggregation operators

Source ranges: `aggregation` at `promql/engine.go:4286-4655`, `aggregationK` at `4656-4800`, `aggregationCountValues` at `4876-4900`.

| Aggregator | Histogram behaviour | Annotation | Source |
|---|---|---|---|
| `sum` | Histograms summed (Kahan); NHCB reconciliation. Mixed float and histogram is not summed. | Mixed float/histogram Warning (`MixedFloatsHistogramsAggWarning`); NHCB mismatch Info; counter-reset collision Warning. | `engine.go:4391`, `4570`, `4615`, `4640` |
| `avg` | Mean of histograms. Mixed float and histogram is not averaged. | Mixed float/histogram Warning; NHCB mismatch Info. | `engine.go:4453`, `4477`, `4570` |
| `count` | Counts histogram samples as series. | none | `engine.go:4530`, `4600` |
| `group` | Outputs 1 for each group; no histogram arithmetic. | none | `engine.go:4346`, `4509` |
| `min`, `max` | Histograms ignored. | `HistogramIgnoredInAggregationInfo` `min` / `max`. | `engine.go:4352`, `4354`, `4514`, `4523` |
| `stddev`, `stdvar` | Histograms ignored. | `HistogramIgnoredInAggregationInfo` `stddev` / `stdvar`. | `engine.go:4330`, `4332`, `4541`, `4543` |
| `quantile` | Histograms ignored. | `HistogramIgnoredInAggregationInfo` `quantile`; invalid quantile Warning for out-of-range φ. | `engine.go:4342`, `4549`, `2226-2232` |
| `topk`, `bottomk` | Histogram samples are skipped. | `HistogramIgnoredInAggregationInfo` `topk` / `bottomk`. | `engine.go:4736`, `4747`, `4761`, `4777` |
| `limitk` (experimental) | No histogram-specific branch in the code I read. [INFERENCE] histogram samples are kept as-is, so output may include histograms. | none seen | `engine.go:4788-4800` |
| `limit_ratio` (experimental) | No histogram-specific branch in the code I read. [INFERENCE] same as `limitk`. | Invalid ratio Warning when r is outside [-1, 1]. | `engine.go:2217-2220` |
| `count_values` | Histogram value is turned into a label string via `s.H.String()`. | none | `engine.go:4891` |

Grep check: `annotations.New` calls in `promql/engine.go` and `promql/functions.go` are listed in the sections above. `promql/functions.go` has 54 `annotations.New` calls. Most are `NewHistogramIgnoredInMixedRangeInfo` on range functions, for example `promql/functions.go:1211`, `1656`, `2362`. Those are function behaviour, not operator behaviour, and are outside this report.

## 6. Gaps

- `limitk`/`limit_ratio` histogram handling is inferred from the absence of a branch. I did not trace the output path into the Matrix.
- The `bool`-modifier and scalar-scalar annotation paths were read from `engine.go:3928-3931` and `docs/querying/operators.md:164`. The scalar-scalar branch (`engine.go:3107-3113` scalar case) has no annotation.
- Not checked: the full `and`, `or`, `unless` set-ops histogram path beyond the signatures at `engine.go:3772-3840`.

Shortcut and risk: this covers parse-time gates and the annotation sites I found by grep. Runtime histogram edge cases (NHCB bounds, counter-reset details) are summarised from the call sites only.
