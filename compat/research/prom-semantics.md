# Prometheus v3.16.0 function stability and feature gates

Source: `prometheus/prometheus@v3.16.0` (commit e2e28adeee2c5883d000fc82aca6008cfbf7e96d), checked at `/tmp/prom`. Function list from `compat/research/prom-inventory.json` (91 functions, 18 experimental).

Stability is the `Experimental` field of each `Function` entry in `promql/parser/functions.go`. Prometheus has no other stability tier for functions. A function is `stable` when the field is false, and `experimental` when it is true.

Gate: experimental functions are rejected at parse time unless `parser.Options.EnableExperimentalFunctions` is set (`promql/parser/parse.go:46`). The check is in `promql/parser/generated_parser.y.go` (lines 1533, 1555, 1577, 1599, 1621). Each one runs `fn.Experimental && !options.EnableExperimentalFunctions` and emits `function %q is not enabled`. `promql/parser/features.go:51` registers the same gate for feature reporting. Stable functions have no gate.

Source column: `functions.go:S-E` is the map entry, where S is the `"name": {` line and E is the closing `}` line. The `Experimental: true` line sits inside that range for experimental functions.

| Function | Stability | Feature gate | Source |
|---|---|---|---|
| `abs` | stable | none | functions.go:28-32 |
| `absent` | stable | none | functions.go:33-37 |
| `absent_over_time` | stable | none | functions.go:38-42 |
| `acos` | stable | none | functions.go:43-47 |
| `acosh` | stable | none | functions.go:48-52 |
| `asin` | stable | none | functions.go:53-57 |
| `asinh` | stable | none | functions.go:58-62 |
| `atan` | stable | none | functions.go:63-67 |
| `atanh` | stable | none | functions.go:68-72 |
| `avg_over_time` | stable | none | functions.go:73-77 |
| `ceil` | stable | none | functions.go:78-82 |
| `changes` | stable | none | functions.go:83-87 |
| `clamp` | stable | none | functions.go:88-92 |
| `clamp_max` | stable | none | functions.go:93-97 |
| `clamp_min` | stable | none | functions.go:98-102 |
| `cos` | stable | none | functions.go:103-107 |
| `cosh` | stable | none | functions.go:108-112 |
| `count_over_time` | stable | none | functions.go:113-117 |
| `days_in_month` | stable | none | functions.go:118-123 |
| `day_of_month` | stable | none | functions.go:124-129 |
| `day_of_week` | stable | none | functions.go:130-135 |
| `day_of_year` | stable | none | functions.go:136-141 |
| `deg` | stable | none | functions.go:142-146 |
| `end` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:147-152 |
| `delta` | stable | none | functions.go:153-157 |
| `deriv` | stable | none | functions.go:158-162 |
| `exp` | stable | none | functions.go:163-167 |
| `first_over_time` | stable | none | functions.go:168-172 |
| `floor` | stable | none | functions.go:173-177 |
| `histogram_avg` | stable | none | functions.go:178-182 |
| `histogram_count` | stable | none | functions.go:183-187 |
| `histogram_sum` | stable | none | functions.go:188-192 |
| `histogram_stddev` | stable | none | functions.go:193-197 |
| `histogram_stdvar` | stable | none | functions.go:198-202 |
| `histogram_fraction` | stable | none | functions.go:203-207 |
| `histogram_quantile` | stable | none | functions.go:208-212 |
| `histogram_quantiles` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:213-219 |
| `double_exponential_smoothing` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:220-225 |
| `hour` | stable | none | functions.go:226-231 |
| `idelta` | stable | none | functions.go:232-236 |
| `increase` | stable | none | functions.go:237-241 |
| `info` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:242-248 |
| `integral` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:249-255 |
| `irate` | stable | none | functions.go:256-260 |
| `label_replace` | stable | none | functions.go:261-265 |
| `label_join` | stable | none | functions.go:266-271 |
| `max_of` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:272-277 |
| `last_over_time` | stable | none | functions.go:278-282 |
| `min_of` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:283-288 |
| `ln` | stable | none | functions.go:289-293 |
| `log10` | stable | none | functions.go:294-298 |
| `log2` | stable | none | functions.go:299-303 |
| `mad_over_time` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:304-309 |
| `max_over_time` | stable | none | functions.go:310-314 |
| `min_over_time` | stable | none | functions.go:315-319 |
| `ts_of_first_over_time` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:320-325 |
| `ts_of_max_over_time` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:326-331 |
| `ts_of_min_over_time` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:332-337 |
| `ts_of_last_over_time` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:338-343 |
| `minute` | stable | none | functions.go:344-349 |
| `month` | stable | none | functions.go:350-355 |
| `pi` | stable | none | functions.go:356-360 |
| `predict_linear` | stable | none | functions.go:361-365 |
| `present_over_time` | stable | none | functions.go:366-370 |
| `quantile_over_time` | stable | none | functions.go:371-375 |
| `rad` | stable | none | functions.go:376-380 |
| `range` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:381-386 |
| `rate` | stable | none | functions.go:387-391 |
| `resets` | stable | none | functions.go:392-396 |
| `round` | stable | none | functions.go:397-402 |
| `scalar` | stable | none | functions.go:403-407 |
| `sgn` | stable | none | functions.go:408-412 |
| `sin` | stable | none | functions.go:413-417 |
| `sinh` | stable | none | functions.go:418-422 |
| `sort` | stable | none | functions.go:423-427 |
| `sort_desc` | stable | none | functions.go:428-432 |
| `sort_by_label` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:433-439 |
| `sort_by_label_desc` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:440-446 |
| `sqrt` | stable | none | functions.go:447-451 |
| `start` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:452-457 |
| `start_timestamp` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:458-463 |
| `step` | experimental | `EnableExperimentalFunctions` (parse.go:46); enforced at generated_parser.y.go:1533, :1555, :1577, :1599, :1621; also features.go:51 | functions.go:464-469 |
| `stddev_over_time` | stable | none | functions.go:470-474 |
| `stdvar_over_time` | stable | none | functions.go:475-479 |
| `sum_over_time` | stable | none | functions.go:480-484 |
| `tan` | stable | none | functions.go:485-489 |
| `tanh` | stable | none | functions.go:490-494 |
| `time` | stable | none | functions.go:495-499 |
| `timestamp` | stable | none | functions.go:500-504 |
| `vector` | stable | none | functions.go:505-509 |
| `year` | stable | none | functions.go:510-515 |

## Modifiers and selector syntax

Oracle: Prometheus v3.16.0, `/tmp/prom`. Stability is marked from the feature flag or parser gate that enables each item. Docs references are `docs/...`, code references are `promql/...`.

### Time modifiers

| Item | Stability | Semantics | Source |
|---|---|---|---|
| `offset <dur>` | stable | Shifts the selector back in time. Must directly follow the selector. Negative offsets look forward. | docs/querying/basics.md:446-475 |
| `@ <unix_ts>` | stable | Pins evaluation to an absolute timestamp. Must directly follow the selector. Accepts a float literal. | docs/querying/basics.md:477-500 |
| `@ start()` / `@ end()` | stable | Resolve to range query start/end, or to evaluation time for instant queries. Constant across steps. | docs/querying/basics.md:515-522 (duration ranges at 209-216) |
| `offset` and `@` together | stable | Either order allowed. Offset is applied relative to `@`. | docs/querying/basics.md:503-511 |
| Subquery `<expr>[range:res] @ ts offset d` | stable | Result is a range vector. Resolution is optional and defaults to the global evaluation interval. | docs/querying/basics.md:524-530 |

### Extended range selectors

Gating: `anchored` and `smoothed` are on by default. `--enable-feature=promql-extended-range-selectors` is a no-op. Source: docs/feature_flags.md:328-332.

| Item | Stability | Semantics | Source |
|---|---|---|---|
| `anchored` (range selector) | stable | Uses the boundary sample inside lookback delta, otherwise first sample in range. No extrapolation. Works with `resets`, `changes`, `rate`, `increase`, `delta`. Integer results for `increase` on floats. | docs/querying/basics.md:415-424; parser promql/parser/parse.go:1094-1118 |
| `smoothed` (range selector) | stable | Linearly interpolates at range boundaries. Needs samples after the evaluation time. Works with `rate`, `increase`, `delta`. | docs/querying/basics.md:426-442; parse.go:1120-1141 |
| `smoothed` (instant selector) | stable | Interpolates at the evaluation timestamp. | docs/querying/basics.md:431-433; parse.go:1120-1141 |
| `anchored` + `smoothed` together | stable | Parse error. | parse.go:1103-1113, 1126-1137 |
| `anchored` / `smoothed` on subquery | stable | Parse error. | parse.go:1116, 1139 |

Smoothed in rules: it under-estimates unless the rule group sets `query_offset`. Source: docs/querying/basics.md:438-440.

### Literals

| Item | Stability | Semantics | Source |
|---|---|---|---|
| Float literal | stable | `[-+]?` then decimal with optional exponent, `0x` hex, `nan`, `inf`, all case-insensitive. Underscores allowed between digits. | docs/querying/basics.md:109-137 |
| `+Inf`, `-Inf`, `NaN` | stable | Valid float literals. Cannot take a duration suffix. | docs/querying/basics.md:127-128, 163-165 |
| Duration units | stable | `ms`, `s`, `m`, `h`, `d`, `w`, `y`. `d` is 24h, `y` is 365d. | docs/querying/basics.md:141-150 |
| Duration arithmetic | stable | `+ - * / % ^` inside `[...]` and `offset (...)`. Offset expression must be wrapped in parentheses. | docs/querying/basics.md:177-195 |
| `range()`, `step()`, `min_of()`, `max_of()`, `start()`, `end()` (usable as durations) | experimental (`Experimental: true`) | Documented under duration expressions. Parser entries are flagged experimental; the gate that rejects them when the flag is off was not traced. | docs/querying/basics.md:198-234; promql/parser/functions.go (entries `range`, `step`, `min_of`, `max_of`, `start`, `end`) |
| String literals | stable | Single, double, or backtick quotes. Escapes `\n`, `\r`, `\t`, `\v`, `\\`, octal, `\xnn`, `\unnnn`, `\Unnnnnnnn`. Raw strings use backticks. | docs/querying/basics.md:91-107; promql/parser/lex.go:875-902 |

Parser note: the documented `duration` grammar is the only numeric suffix. `0xABm` and `+Infd` are rejected (docs/querying/basics.md:161-166).

### Names and selectors

| Item | Stability | Semantics | Source |
|---|---|---|---|
| Quoted metric name | stable | `{"metric.name", label="x"}` quoted name goes inside braces. Same series as unquoted name. | docs/querying/basics.md:340-347 |
| Quoted label name | stable | Label names may be quoted in the matcher list. | docs/querying/basics.md:340-347 |
| Unquoted UTF-8 names | experimental, `--enable-feature=promql-unquoted-utf8-names` | Allows Unicode letters and non-leading dots. | docs/feature_flags.md:56-72; docs/querying/basics.md:349-389; promql/parser/parse.go:48-49; lex.go:1217-1221 |
| Keywords as metric names | stable | `bool`, `on`, `ignoring`, `group_left`, `group_right` are reserved. Workaround is `{__name__="on"}`. | docs/querying/basics.md:332-338 |
| `fill`, `fill_left`, `fill_right` as names | stable | Only keywords when followed by `(`. | promql/parser/lex.go:1147-1149 |
| Regex matchers | stable | `=~`, `!~` are always fully anchored. | docs/querying/basics.md:277, 552 |

### Binary operator modifiers

| Item | Stability | Semantics | Source |
|---|---|---|---|
| `bool` | stable | Comparison returns 0 or 1 instead of filtering. Required between two scalars. Drops metric name. | docs/querying/operators.md:148-206 |
| `on(...)` / `ignoring(...)` | stable | Vector matching label set. `on` drops the metric name. | docs/querying/operators.md:231-263, 265-298 |
| `group_left(...)` / `group_right(...)` | stable | Many-to-one or one-to-many. `group_right` keeps the right metric name. | docs/querying/operators.md:248-263, 300-330 |
| `fill`, `fill_left`, `fill_right` | experimental, `--enable-feature=promql-binop-fill-modifiers` | Fill missing matches with a float literal. Histogram values unsupported. Must be last modifier. Not valid for `and`, `or`, `unless`. | docs/querying/operators.md:331-382; promql/parser/parse.go:458-459, 833-844 |
| `atan2` | stable | Trig binary operator. Float only. | docs/querying/operators.md:116-127; engine.go:4147 |
| `</`, `>/` (histogram trim) | stable, no parser gate found | Histogram-only trim on native histograms. | docs/querying/operators.md:129-146; engine.go:4185-4209 |

### Subqueries and resolution

Subquery syntax: `<instant_query> '[' <range> ':' [<resolution>] ']' [ @ <float_literal> ] [ offset <float_literal> ]`. Source: docs/querying/basics.md:528.

### Aggregation and binary histogram behaviour

Engine source is `promql/engine.go`. Histogram aggregation annotations are of two kinds: `info` (ignore notices) and `warn` (mixed or conflicting inputs).

| Operator | Histogram handling | Annotation | Source |
|---|---|---|---|
| `sum` | Histograms are summed. Mixed with float in one group drops the group. | warn `MixedFloatsHistogramsAggWarning`; warn `HistogramCounterResetCollisionWarning`; info `MismatchedCustomBucketsHistogramsInfo` | engine.go:4375-4391, 4612-4641; docs/querying/operators.md:424-451 |
| `avg` | Histograms are averaged. Mixed with float drops the group. | warn `MixedFloatsHistogramsAggWarning`; warn counter-reset collision; info custom bucket mismatch | engine.go:4402-4480, 4567-4570; operators.md:453-461 |
| `count` | Histograms count as one sample. | none | engine.go:4530, 4600-4601; operators.md:533-538 |
| `group` | Histograms count as a value. | none | engine.go:4509; operators.md:527-531 |
| `min` | Histograms ignored. | info `HistogramIgnoredInAggregationInfo("min")` | engine.go:4352-4354, 4521-4523; operators.md:463-470 |
| `max` | Histograms ignored. | info `HistogramIgnoredInAggregationInfo("max")` | engine.go:4348-4354, 4512-4514; operators.md:463-470 |
| `stddev` | Histograms ignored. | info `HistogramIgnoredInAggregationInfo("stddev")` | engine.go:4324-4332, 4541-4543; operators.md:556-562 |
| `stdvar` | Histograms ignored. | info `HistogramIgnoredInAggregationInfo("stdvar")` | engine.go:4324-4332, 4533-4541; operators.md:564-570 |
| `quantile` | Histograms ignored, float only. | info `HistogramIgnoredInAggregationInfo("quantile")`; warn `InvalidQuantileWarning` for `q` out of [0,1] | engine.go:4339-4342, 4547-4549, 2224-2232; operators.md:572-578 |
| `count_values` | Histogram value turned into a compact string label. | none | engine.go:2683-2693; operators.md:540-549 |
| `topk` / `bottomk` | Histograms dropped from output. | info `HistogramIgnoredInAggregationInfo("topk"|"bottomk")` | engine.go:4736-4777; operators.md:472-495 |
| `limitk` / `limit_ratio` | Both float and histogram. Experimental. | none | engine.go:4685-4723; operators.md:497-524 (experimental gate parse.go:503-505) |

Binary operators:

| Operator | Histogram handling | Annotation | Source |
|---|---|---|---|
| `+`, `-` on histogram pairs | Valid. Counter + counter is counter, others gauge. | warn `HistogramCounterResetCollisionWarning` (add or sub); info `MismatchedCustomBucketsHistogramsInfo` | engine.go:4220-4252; operators.md:97-107 |
| `*`, `/` with scalar or float on one side | Valid. `/` needs histogram on the left. | none | operators.md:57-79, 91-95 |
| Float-histogram invalid op (e.g. `hist * hist`, `float / hist`) | Result removed. | info `IncompatibleTypesInBinOpInfo` | engine.go:4186-4212, 4252 |
| Bucket layout mismatch | Result removed. | warn `IncompatibleBucketLayoutInBinOpWarning` | engine.go:5074-5080 |
| Comparison with histogram | Float only. Histogram pairs support `==`, `!=`. | info `IncompatibleTypesInBinOpInfo` | operators.md:166-188 |
| Set operators `and`, `or`, `unless` | No histogram arithmetic. | none | operators.md:207-229 |
| `atan2`, trim operators | Histograms removed from output for `atan2`; trim is native-histogram only. | info for `atan2` | operators.md:116-146 |

Notes for parqtel:
- The annotation text is built from the constructors in `util/annotations/annotations.go` (e.g. `New()` at 36, `NewIncompatibleTypesInBinOpInfo` at 393, `NewHistogramIgnoredInAggregationInfo` at 402, `NewHistogramIgnoredInMixedRangeInfo` at 411).
- `prom-inventory.json` was not edited.
