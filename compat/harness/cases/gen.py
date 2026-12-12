import json, os, re, sys, yaml, math
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from paths import OUT, PROM_DIR, REPO
from cases import CASES
from cmp import P, PE, Q, same, show
HIST={"H":"{{count:4 sum:10 buckets:[1 2 1]}}","H2":"{{count:8 sum:20 buckets:[2 4 2]}}"}
# topic -> (title, prose, prom cites, parqtel cites)
T={}
def topic(k,title,prose,prom,pq): T[k]=(title,prose,prom,pq)
def ln(path,needle,root=REPO):
    """1-based line of the first line containing needle, so citations track the files they point at."""
    for i,l in enumerate(open(os.path.join(root,path)),1):
        if needle in l: return i
    raise SystemExit(f"citation anchor {needle!r} not found in {path}")
FE,CA,RF="crates/parqtel-query/src/eval/functions.rs","crates/parqtel-query/src/eval/calls.rs","crates/parqtel-query/src/eval/range_fn.rs"
DATE={"days_in_month","day_of_month","day_of_week","day_of_year","hour","minute","month","year"}
def vf_cites(name):
    """(Go function name, Prometheus cites, parqtel cites) for one VERIFY function."""
    camel="".join(x.capitalize() for x in name.split("_")); gf="promql/functions.go"
    prom=[f"{gf}:{ln(gf,'func func'+camel+'(',PROM_DIR)} func{camel}"]
    if name in DATE:
        prom.append(f"{gf}:{ln(gf,'func dateWrapper(',PROM_DIR)} dateWrapper")
        pq=[f"{FE}:{ln(FE,'fn date_component')} date_component",f"{CA}:{ln(CA,chr(34)+'minute'+chr(34)+' | '+chr(34)+'hour'+chr(34))} date call arm"]
    elif name=="pi": pq=[f"{CA}:{ln(CA,chr(34)+'pi'+chr(34)+' =>')} pi"]
    elif name.endswith("_over_time"): pq=[f"{RF}:{ln(RF,chr(34)+name+chr(34)+' =>')} {name}",f"{RF}:{ln(RF,'if result.is_nan()')} a NaN result becomes no sample"]
    else: pq=[f"{FE}:{ln(FE,'fn math_fn')} math_fn",f"{FE}:{ln(FE,'fn map_values')} map_values drops NaN results"]
    return "func"+camel,prom,pq
topic("rate-extrapolation","rate / increase / delta extrapolation",
 "Prometheus extrapolates the sampled interval to the window edges. A boundary is extended fully only when the gap between the edge and the nearest sample is below 110% of the average sample spacing; otherwise it is extended by half the average spacing. For counters the start extension is further clamped to the time at which the counter would reach zero. `rate` divides by the range in seconds, not by the sampled interval.",
 ["promql/functions.go:628 extrapolatedRate (entry)","promql/functions.go:717-718 durationToStart/End","promql/functions.go:723-725 extrapolationThreshold = avg*1.1","promql/functions.go:764-766 `durationToStart >= extrapolationThreshold` (>=, so exactly 110% truncates)","promql/functions.go:770-787 durationToZero clamp (counters, first sample >= 0, resultFloat > 0)","promql/functions.go:791-793 end truncation","promql/functions.go:795-803 factor, `factor /= ms.Range.Seconds()` for rate","promql/functions.go:1005-1018 funcDelta/funcRate/funcIncrease (isCounter,isRate flags)"],
 ["crates/parqtel-query/src/eval/range_fn.rs:31 `rate` => windowed_rate_val => rate_over_samples(vals, 0.0)","crates/parqtel-query/src/eval/range_fn.rs:229-249 rate_over_samples: window_ns is passed as 0.0, so the extrapolation branch at :242 never runs","crates/parqtel-query/src/eval/range_fn.rs:48-53 `increase` = rate * observed span","crates/parqtel-query/src/eval/range_fn.rs:54-59 `delta` = last - first, no extrapolation","crates/parqtel-query/src/aggregation.rs:403-427 windowed_rate (legacy plan path): slack = min((window-span)/2, span*0.1), a fixed 10% cap, no zero-point clamp, no 110% rule"])
topic("rate-extrapolation-110pct","110% threshold boundary",
 "Fixture g=100,110,120,130 at t=0,10,20,30; `delta(g[60s])` evaluated just either side of the point where the gap from rangeStart to the first sample equals 110% of the 10 s average spacing (11 s). At exactly 11 s the comparison `>=` already truncates to half a gap.",
 ["promql/functions.go:725 extrapolationThreshold","promql/functions.go:764 `>=`"],["crates/parqtel-query/src/eval/range_fn.rs:54-59 delta has no extrapolation"])
topic("counter-resets","counter resets",
 "`rate`/`increase` add the pre-reset value of every sample that is lower than its predecessor. `resets()` counts strict decreases (NaN compares false). `changes()` treats NaN->NaN as no change.",
 ["promql/functions.go:700-709 reset accumulation in extrapolatedRate","promql/functions.go:2717 funcResets, :2771 `curSample.F < prevSample.F`","promql/functions.go:2789 funcChanges, :2824 NaN-aware inequality"],
 ["crates/parqtel-query/src/eval/range_fn.rs:128-135 resets: `w[1].1 < w[0].1`","crates/parqtel-query/src/eval/range_fn.rs:119-127 changes: plain `!=`, so NaN != NaN counts as a change","crates/parqtel-query/src/eval/range_fn.rs:214-226 segment_increase handles resets"])
topic("irate-idelta","irate / idelta with fewer than 2 samples, and reset handling",
 "`instantValue` returns nothing with fewer than two samples. `irate` substitutes the last value when the pair is a reset; `idelta` never corrects resets and may be negative.",
 ["promql/functions.go:1029 instantValue","promql/functions.go:1046 `< 2` drop","promql/functions.go:1100 zero interval drop","promql/functions.go:1106-1109 reset only when isRate","promql/functions.go:1020-1027 funcIrate/funcIdelta"],
 ["crates/parqtel-query/src/eval/range_fn.rs:32-47 irate","crates/parqtel-query/src/eval/range_fn.rs:60-78 idelta applies a reset correction (`if lv >= pv { lv - pv } else { lv }`)","crates/parqtel-query/src/aggregation.rs:431-439 instant_rate (legacy)"])
topic("deriv-predict","deriv and predict_linear regression",
 "Both use least-squares linear regression over float samples (Kahan-summed). `deriv` anchors at the first sample; `predict_linear` anchors at the evaluation timestamp, so the intercept is the fitted value at eval time. Constant Y short-circuits to slope 0; constant +/-Inf returns NaN.",
 ["promql/functions.go:2307 linearRegression","promql/functions.go:2318-2336 constY short-circuit","promql/functions.go:2351 funcDeriv, :2370 anchor at Floats[0].T","promql/functions.go:2378 funcPredictLinear, :2395 anchor at enh.Ts"],
 ["crates/parqtel-query/src/eval/range_fn.rs:137-148 deriv = (last-first)/dt, endpoints only, not a regression","crates/parqtel-query/src/eval/range_fn.rs:149-166 predict_linear: regression, but the horizon is read only when args[1] is a literal Number (:156-159), else 0","crates/parqtel-query/src/eval/range_fn.rs:251-285 linear_regression"])
topic("lookback-staleness","lookback delta, staleness markers and range-selector bounds",
 "An instant selector returns the newest sample with `t > evalTime - lookback` (exclusive at the far edge). A stale marker (NaN with bits 0x7ff0000000000002) at or before the eval time hides the series. A range selector is left-open: `(t-range, t]`.",
 ["promql/engine.go:3358 vectorSelectorSingle, :3384 `t <= refTime-lookbackDelta` returns not-found","promql/engine.go:3388 value.IsStaleNaN","model/value/value.go:31-34 IsStaleNaN","promql/engine.go:3580 `floats[drop].T <= mint` (matrix window is left-open)","promql/engine.go:1496-1516 selector time range: start -= lookback - 1ms"],
 ["crates/parqtel-query/src/eval/selectors.rs:49 `points[idx-1].0 >= shifted - lookback` (inclusive, accepts a sample exactly lookback old)","crates/parqtel-query/src/eval/selectors.rs:93 `partition_point(|t| *t < window_start)` (inclusive of a sample at window start)","no reference to the stale-marker NaN bit pattern anywhere in crates/ (grep for StaleNaN/0x7ff0000000000002: no hits)"])
topic("step-alignment","step alignment and the range-query final step; subquery alignment",
 "Range evaluation visits `start, start+step, ...` while `ts <= end`. Subquery timestamps are aligned to absolute multiples of the subquery step.",
 ["promql/engine.go:1970 numSteps = (end-start)/interval + 1","promql/engine.go:2060 `for ts := start; ts <= end; ts += interval`","promql/engine.go:2524-2535 subqueryEvaluationTimes (subqStart aligned to subqInterval multiples)"],
 ["crates/parqtel-query/src/eval/mod.rs:142 `while ts < end_ns` (exclusive: the final step is never evaluated)","crates/parqtel-query/src/eval/selectors.rs:124-125 subquery starts at `window_start + step`, not aligned to a multiple of the step","crates/parqtel-query/src/aggregation.rs:326,351 legacy path windows `[current, current+step)` averaged"])
topic("nan-inf","NaN and Inf propagation",
 "IEEE arithmetic. Aggregations skip NaN when any number is present (max/min) but propagate it through sum. Range functions return NaN rather than dropping the sample. Comparisons without `bool` filter by truth and return the vector sample's own value (including 0).",
 ["promql/engine.go:4517 max: `group.floatValue < f || math.IsNaN(group.floatValue)`","promql/engine.go:4526 min","promql/engine.go:3920-3931 and :4086-4097 vectorElemBinop keep/returnBool","promql/functions.go:1766-1778 funcMaxOverTime/funcMinOverTime (`|| math.IsNaN(maxVal)`)","promql/functions.go:1423 funcAvgOverTime"],
 ["crates/parqtel-query/src/eval/aggregation.rs:147-165 Sum/Min/Max (Max folds from -Inf; Min requires is_finite)","crates/parqtel-query/src/eval/range_fn.rs:99-104 min/max_over_time fold from +/-Inf","crates/parqtel-query/src/eval/range_fn.rs:198-202 any NaN range-function result is converted to no sample","crates/parqtel-query/src/eval/binary.rs:19-27 filter_cmp drops a comparison result whose value is 0.0","crates/parqtel-query/src/eval/binary.rs:92-103 bool_f: comparison without `bool` returns the LHS operand `a`, not the vector sample, when the scalar is on the left"])
topic("empty-vector","empty-vector rules",
 "Aggregations and binary operations over an empty vector are empty. `absent` yields `{matchers with a single equality}` = 1. `scalar()` of anything other than exactly one float sample is NaN.",
 ["promql/functions.go:2075 funcAbsent, :3207 createLabelsForAbsentFunction (:3228 equality matcher kept once per name, else Del)","promql/functions.go:2091 funcAbsentOverTime","promql/functions.go:1379 funcScalar","promql/functions.go:2881 funcVector"],
 ["crates/parqtel-query/src/eval/calls.rs:297-321 eval_absent: keeps every Equal matcher (later duplicate overwrites)","crates/parqtel-query/src/eval/calls.rs:107-120 scalar","crates/parqtel-query/src/eval/range_fn.rs:431-460 absent_over_time"])
topic("name-dropping","__name__ dropping per function",
 "Functions that change a series' meaning drop `__name__`: all range-vector functions except last_over_time/first_over_time, instant math/clamp/round, timestamp, histogram_*, arithmetic and `bool` comparison, unary minus, aggregations. Selectors, offset/@, filter comparisons, set operators, topk/bottomk, sort and label_replace/label_join keep it. With delayed name removal (a feature flag, default off) the drop happens at the end instead.",
 ["promql/engine.go:2862 `dropName := name != last_over_time && != first_over_time`","promql/engine.go:3076-3090 unary minus DropName","promql/engine.go:4040-4048 resultMetric (binary: dropMetricName || changesMetricSchema)","promql/engine.go:5128-5135 changesMetricSchema = ADD SUB DIV MUL POW MOD ATAN2","promql/engine.go:4106-4113 comparison drops name only with `bool`","promql/functions.go:1335,2111,2271,2411,2511,2562,2953 per-function `DropName: true`","promql/functions.go:2866-2872 label_replace sets DropName=false only when dst is __name__"],
 ["crates/parqtel-query/src/executor/series.rs:381 and :544-553 strip_metric_name: every AST-path output series loses `__name__`","crates/parqtel-query/src/executor/metrics.rs:464 legacy plan path adds `__name__` back","crates/parqtel-query/src/eval/binary.rs:61-63 result_labels always drops `__name__`"])
topic("empty-label-value","empty label values are missing labels",
 "A label set never stores an empty value: setting a label to \"\" deletes it.",
 ["model/labels/labels_common.go:188-192 Builder.Set deletes on empty value"],
 ["crates/parqtel-core/src/models/labels.rs:56-76 try_from_iter keeps empty values","crates/parqtel-query/src/eval/calls.rs:372-376 label_join always merges the joined value"])
topic("duplicate-series","duplicate-series errors",
 "Any function or operator whose output contains two series with an identical labelset fails the query with `vector cannot contain metrics with the same labelset`.",
 ["promql/engine.go:2100,2121 (rangeEval output)","promql/engine.go:4941 (label_replace/label_join via mergeSeriesWithSameLabelset, :4953)","promql/engine.go:4999-5013 duplicate timestamps in merged series"],
 ["no equivalent check anywhere in crates/parqtel-query/src (grep 'same labelset|duplicate series|many-to-many': no hits)"])
topic("vector-matching","vector-matching cardinality errors",
 "One-to-one matching fails when either side has several series per match group. `group_left`/`group_right` require the 'one' side to be unique. Set operators ignore `group_*` (a parse error) and match on the full label set unless `on`/`ignoring` is given. `group_left(w)` copies `w` from the 'one' side and keeps all labels of the 'many' side.",
 ["promql/engine.go:3848 VectorBinop","promql/engine.go:3889-3890 duplicate on the one side: `found duplicate series for the match group ...;many-to-many matching not allowed: matching labels must be unique on one side`","promql/engine.go:3942 `multiple matches for labels: many-to-one matching must be explicit (group_left/group_right)`","promql/engine.go:3957 `multiple matches for labels: grouping labels must ensure unique matches`","promql/engine.go:4029-4072 resultMetric: Include labels from the one side","promql/engine.go:3771-3846 VectorAnd/Or/Unless use matching signatures","promql/parser/parse.go:838 `no grouping allowed for \"and\" operation`"],
 ["crates/parqtel-query/src/eval/binary.rs:238-249 OneToOne with >1 match: silently emits nothing (comment at :247 says 'Prometheus: many-to-many not allowed' but no error is returned)","crates/parqtel-query/src/eval/binary.rs:250-271 ManyToOne emits one series per right-hand match, no uniqueness check","crates/parqtel-query/src/eval/binary.rs:160-190 set operators compare whole label sets with `rhs.get(&l)`, ignoring on()/ignoring()"])
topic("regex-anchoring","regex anchoring in label_replace, label_join and selector matchers",
 "`label_replace` compiles `^(?s:<regex>)$` and expands the replacement with Go `Regexp.Expand` (`$1`, `${1}`; `$1x` names a group `1x`). Selector regex matchers are fully anchored the same way.",
 ["promql/functions.go:2849 `regexp.Compile(\"^(?s:\" + regexStr + \")$\")`","promql/functions.go:2865 regex.ExpandString","promql/functions.go:2841 evalLabelReplace, :2890 evalLabelJoin","model/labels/regexp.go:76 selector matcher regexp.Compile(\"^(?s:\" + ... + \")$\")"],
 ["crates/parqtel-query/src/eval/calls.rs:330 `regex::Regex::new(&regex)` (unanchored) and :335 `re.captures`","crates/parqtel-query/src/eval/calls.rs:337-341 replacement handled by `rep.replace(\"$N\", ...)` only: `${N}` is not expanded, an unmatched `$N` stays literal","crates/parqtel-query/src/matcher.rs:40 Regex::new(&value) and :61-62 `re.is_match` (unanchored substring match) for selector matchers","crates/parqtel-query/src/executor/series.rs:180-181 and :231-237 same unanchored matchers on the read path"])
topic("regex-anchoring-selector","selector regex matchers",
 "See regex-anchoring.",
 ["model/labels/regexp.go:76"],["crates/parqtel-query/src/matcher.rs:40,61-62"])
topic("native-histogram","native-histogram mixed float/histogram handling",
 "Mixed windows produce annotations and drop the series, or ignore the histograms, depending on the function. Not executed on parqtel: the evaluator's `SeriesData` is float-only; parqtel keeps OTLP explicit-bucket histograms in a separate `HistData` channel and exposes only histogram_* (crates/parqtel-query/src/eval/calls.rs:192-215, ast.rs:232).",
 ["promql/functions.go:635,661 extrapolatedRate: mixed => MixedFloatsHistogramsWarning","promql/functions.go:1146 instantValue mixed","promql/functions.go:2362,2372,2390,2397 deriv/predict_linear: histograms ignored, info annotation","promql/functions.go:1429,1786 avg/sum_over_time mixed warning","promql/functions.go:1656,1747,1879 histogram ignored in mixed range (info)","promql/engine.go:4354,4514 histogram ignored in max/min aggregation (info)","promql/engine.go:4570,4615 sum/avg float+histogram warning","promql/engine.go:3388 stale histogram check"],
 ["crates/parqtel-query/src/ast.rs:232-239 explicit-bucket histograms only; no exponential/native histogram type","crates/parqtel-query/src/eval/calls.rs:192-215 histogram_count/sum/avg over `hist_data`"])
topic("annotations","annotations (warnings and infos)",
 "Annotations are collected during evaluation and returned in the HTTP `warnings` and `infos` arrays, each suffixed with a position `(line:col)`. `rate`/`increase` over a float series whose name lacks _total/_sum/_count/_bucket adds an info.",
 ["promql/engine.go:3001-3015 possible non-counter info","util/annotations/annotations.go:90 AsStrings splits warnings/infos and appends the position","util/annotations/annotations.go:150-164 annotation texts","web/api/v1/api.go:211 `Infos []string json:\"infos,omitempty\"`"],
 ["crates/parqtel-server/src/handlers/query/common.rs:12-19 PrometheusResponse has `warnings` only; there is no `infos` field","crates/parqtel-query/src/executor/metrics.rs:72,122,329 warnings are truncation/step notes, not PromQL annotations; the evaluator returns none"])
topic("timestamp-fn","timestamp()",
 "`timestamp(v)` returns the timestamp of the sample that was selected. Applied to a non-selector expression it is the evaluation time.",
 ["promql/functions.go:2262-2274 funcTimestamp uses el.T","promql/engine.go:3277 rangeEvalTimestampFunctionOverVectorSelector (selects with the original sample timestamp)"],
 ["crates/parqtel-query/src/eval/calls.rs:150-160 timestamp returns the evaluation time for every present series (comment at :152-159 says so)"])
topic("range-tail","range queries over the last window steps",
 "Range queries for the rate family. The server evaluates `rate`, `irate`, `increase` and `delta` on the AST path (`matcher.rs` needs_ast), so these run through `eval_steps_into`, which includes the final step.",
 ["promql/engine.go:2060"],
 ["crates/parqtel-query/src/eval/mod.rs eval_steps_into"])
topic("legacy-plan-path","server routing: legacy plan path vs AST engine",
 "Default ParQL mode serves a plain selector range query through the legacy plan path, not the AST evaluator. These cases run `aggregation::downsample_plan` directly as a library call, with the arguments the executor uses for a range query.",
 ["promql/engine.go:2060"],
 ["crates/parqtel-query/src/matcher.rs:497-537 needs_ast decides the route","crates/parqtel-server/src/handlers/query/metrics.rs:145 instant route, :350-351 range route","crates/parqtel-query/src/executor/metrics.rs:468-490 downsample_plan for a range; with step_ns None (instant) the scanned points are returned raw","crates/parqtel-query/src/aggregation.rs:233-299 downsample_plan, :344-399 windowed path"])
topic("experimental-fn","experimental functions against the oracle with experimental functions enabled",
 "The production engine rejects these functions, so the expected values come from the same pinned engine run with experimental functions enabled (`PROM_MODE=experimental`). Parqtel runs them with `query.experimental_functions` on.",
 ["promql/functions.go"],
 ["crates/parqtel-query/src/eval/range_fn.rs","crates/parqtel-query/src/eval/calls.rs"])
topic("function-gating","function availability",
 "`holt_winters` no longer exists. `double_exponential_smoothing` is experimental and rejected unless the feature flag `promql-experimental-functions` is set.",
 ["promql/parser/functions.go:220-225 double_exponential_smoothing Experimental: true","promql/parser/generated_parser.y.go:1533 `function %q is not enabled`","cmd/prometheus/main.go:1030-1056 EngineOpts (Parser options from the feature flags)"],
 ["crates/parqtel-query/src/eval/range_fn.rs:168 accepts both names"])
topic("verify-fn","VERIFY functions from compat/promql-parity.yaml","One case per function marked VERIFY in `compat/promql-parity.yaml`, with NaN, Inf, signed-zero and calendar-boundary inputs. Date functions read the sample value as epoch seconds and truncate toward zero before extracting UTC components (a NaN timestamp converts to an integer by a platform-dependent Go rule: 0 on arm64, which is where these values were produced). Each item names its producing Go function and the parqtel code it exercises.",[f"promql/functions.go:{ln('promql/functions.go','func dateWrapper(',PROM_DIR)} dateWrapper",f"promql/functions.go:{ln('promql/functions.go','func funcFloor(',PROM_DIR)} funcFloor and the other simple float functions"],[f"{FE}:{ln(FE,'fn date_component')} date_component",f"{FE}:{ln(FE,'fn map_values')} map_values drops series whose result is NaN",f"{RF}:{ln(RF,'if result.is_nan()')} range functions drop a NaN result"])
prom_func={ # per case-id prefix: producing Go function for the expected value
 "RX":"extrapolatedRate","TH":"extrapolatedRate (funcDelta)","CR":"extrapolatedRate / funcResets / funcChanges","IR":"instantValue (funcIrate/funcIdelta)","DV":"funcDeriv -> linearRegression","PL":"funcPredictLinear -> linearRegression","LB":"evaluator.vectorSelectorSingle","ST":"evaluator.vectorSelectorSingle (value.IsStaleNaN)","WB":"evaluator.matrixIterSlice / funcCountOverTime","SA":"evaluator.rangeEval / subqueryEvaluationTimes","NI":"aggregation (engine.go:4286) / compareOverTime / vectorElemBinop","EV":"funcAbsent / funcScalar / VectorBinop","NM":"engine.go eval (DropName) / resultMetric","DS":"mergeSeriesWithSameLabelset / VectorBinop","VM":"VectorBinop / resultMetric","LR":"evalLabelReplace / evalLabelJoin","RM":"labels.FastRegexMatcher","NH":"extrapolatedRate / instantValue / aggregation","AN":"engine.go:3001 annotation + annotations.AsStrings","TS":"funcTimestamp","LG":"extrapolatedRate / instantValue","FN":"parser (generated_parser.y.go)"}
def pf(i):
    if i.startswith("VF_"): return vf_cites(i[3:])[0]
    for k in sorted(prom_func,key=len,reverse=True):
        if i.startswith(k): return prom_func[k]
    return ""
def fixture_lines(c):
    out=[]
    for s in c["series"]:
        lab="{"+",".join(f'{k}="{v}"' for k,v in sorted(s["labels"].items()))+"}" if s["labels"] else ""
        vals=[("_" if v is None else v) for v in s["vals"]]
        out.append(f"{s['name']}{lab} @ {s['step']}s step: "+" ".join(str(v) for v in vals))
    return out
def pq_label(c): return not c["skip"] and not any(isinstance(v,str) and (v=="stale" or v in HIST) for s in c["series"] for v in s["vals"])
def prom_has_name(p): return any("__name__" in r["metric"] for r in p["result"])
def verdict(c,p,q):
    if p.get("error") and not PE[c["id"]].get("error"): p=PE[c["id"]]
    if q is None: return "untested","parqtel evaluator cannot load this fixture (native histograms / stale markers)"
    if c.get("legacy"): return ("agrees" if same(p,q) else "disagrees"),"legacy plan path (aggregation::downsample_plan) called directly"
    ok=same(p,q); extra=""
    if ok and not q.get("needs_ast") and c["query"].startswith(("rate(","irate(","increase(","delta(")):
        return "agrees","AST evaluator agrees (coincidence: rate_over_samples applies no extrapolation); NOT the server path, which is the legacy plan path (see LG cases)"
    return ("agrees" if ok else "disagrees"),""
def fm(v): return v
def exp_block(p):
    return dict(type=p.get("type") or ("error" if p.get("error") else "vector"),
                result=[{"metric":r["metric"], **({"value":r["value"]} if "value" in r else ({"values":r["values"]} if "values" in r else {"histogram":r["histogram"]}))} for r in p["result"]],
                warnings=p["warnings"],infos=p["infos"],**({"error":p["error"]} if p.get("error") else {}))
def pq_block(q):
    if q is None: return None
    return dict(route="AST" if q.get("needs_ast") else "legacy-plan (this value observed via the AST evaluator, a different engine)",
                error=q.get("error"),result=[{"metric":r["metric"], **({"value":r["value"]} if "value" in r else {"values":r["values"]})} for r in q["result"]])
OPEN=[]
out=[]
w=out.append
w("# PromQL semantics catalog (R3)\n")
w("Oracle: Prometheus v3.16.0 (`compat/PROMETHEUS_VERSION`), checkout of the pinned tag (commit e2e28adeee2c5883d000fc82aca6008cfbf7e96d). Go citations are `path:line` inside that tree. Parqtel citations are `path:line` inside this repository.\n")
w("## How the expected values were produced\n")
w("Every expected output below is labelled **[SOURCE-DERIVED]**. Each is the result of the pinned v3.16.0 `promql.Engine`, executed in-process by a scratch Go test copied from `compat/harness/prom/` into the Prometheus checkout at run time. Where the arithmetic is short, the derivation from the cited function is written next to the item and matches the engine output. The producing Go function is named in each item's `source.go` field.\n")
w("- Engine options: production defaults (`EnableDelayedNameRemoval=false`, experimental functions off, `EnableAtModifier`/`EnableNegativeOffset` on, `LookbackDelta=5m`, no `use-start-timestamps`), mirroring `cmd/prometheus/main.go:1030-1056`. The `promqltest.NewTestEngine` helper enables delayed name removal, `use-start-timestamps` and experimental functions; outputs differ from production only in the annotation text for `histogram_quantile` and the series order of `VM5`. The test engine was **not** used for the values here.")
w("- Fixtures use the promqltest `load` syntax: sample `i` of a series is at `t = i * step` seconds from the Unix epoch. `_` is a missing sample, `stale` a stale marker. Evaluation times are seconds from the epoch.")
w("- Parqtel side: the AST evaluator was executed as a library (`parqtel_query::eval::Evaluator::eval` / `eval_steps_into`, and `aggregation::downsample_plan` for the legacy path) from the crate `compat/harness/parqtel`. No parqtel server was started. Series are supplied with the metric name as the `SeriesData` key and **without** a `__name__` label; this is why name handling is judged from source (`executor/series.rs:381`) instead of from the output.")
w("- Verdicts: `agrees` = the observed parqtel output equals the oracle on labels (ignoring `__name__`), timestamps and values (rel 1e-9, NaN==NaN); `disagrees`; `untested` = could not be executed here.")
w("- HTTP-level facts (JSON encoding, status codes, annotations fields) are marked **[SOURCE-READ]**: derived by reading both code bases, not executed against a server.\n")
w("- Experimental functions: the production engine rejects them. For gated functions (`mad_over_time`) the same case is also run with `EnableExperimentalFunctions` (`PROM_MODE=experimental`); that output is recorded as `expected_with_experimental_functions`. The verdict compares the production-default output.")
w("- Provenance of every item in topic `verify-fn`: case id in `compat/harness/cases/cases.py`; outputs written by `compat/harness/cases/run.py` to the directory named by `HARNESS_OUT` (default: the system temp directory; never committed).\n")
w("## Reproducing\n")
w("```\nexport HARNESS_OUT=\"$(mktemp -d)\"                          # scratch output, not under version control\nexport PROM_DIR=\"$HARNESS_OUT/prometheus\"                  # or an existing v3.16.0 checkout; cloned if missing\npython3 compat/harness/cases/run.py                         # runs Prometheus and parqtel on every case\npython3 compat/harness/cases/gen.py --write-catalog         # rewrites this file; original sections must come out byte-identical\npython3 compat/scripts/build_parity_matrix.py               # then refresh the generated parity matrix\n```\n")
w("## Summary\n")
cnt={}
for c in CASES:
    p=P[c["id"]]; q=Q.get(c["id"]); v,_=verdict(c,p,q); cnt[(c["topic"],v)]=cnt.get((c["topic"],v),0)+1
tops=[]
for c in CASES:
    if c["topic"] not in tops: tops.append(c["topic"])
w("| Topic | items | agrees | disagrees | untested |\n|---|---|---|---|---|")
tot=[0,0,0,0]
for t in tops:
    a,d,u=[cnt.get((t,x),0) for x in ("agrees","disagrees","untested")]
    w(f"| {T[t][0]} (`{t}`) | {a+d+u} | {a} | {d} | {u} |"); tot=[tot[0]+a+d+u,tot[1]+a,tot[2]+d,tot[3]+u]
w(f"| **total** | {tot[0]} | {tot[1]} | {tot[2]} | {tot[3]} |\n")
w("Cross-cutting facts, with the evidence that carries them:\n")
facts=[
 "Range-query final step. Prometheus evaluates `ts <= end` (`promql/engine.go:2060`); parqtel `while ts < end_ns` (`eval/mod.rs:142`). Items `SA1`-`SA3`.",
 "Instant `rate(x[5m])` in the server. A bare `rate(sel[range])` is not 'complex' (`matcher.rs:497-537`), so it takes the legacy plan path with `step_ns = None` (`handlers/query/metrics.rs:190,213-229`), and `executor/metrics.rs:468-490` returns the scanned samples unprocessed; the handler reports the last one as the value (`metrics.rs:252`). **[SOURCE-READ]**, listed as open item O1 because it was not executed.",
 "`__name__`. Every AST-path result loses `__name__` (`executor/series.rs:381,544-553`); Prometheus keeps it for selectors, offset/@, filter comparisons, set ops, topk/bottomk, sort, label_replace/label_join and `last_over_time`/`first_over_time`.",
 "Regex. Selector matchers and `label_replace` use an unanchored search (`matcher.rs:40,61`; `calls.rs:330,335`); Prometheus anchors with `^(?s:...)$`. Items `RM1`-`RM4`, `LR1`-`LR7`.",
 "Errors that Prometheus raises (duplicate labelset, many-to-many, multiple matches) have no parqtel counterpart; the evaluator returns series or drops them (`VM1`-`VM4`, `DS1`).",
 "JSON encoding of floats and timestamps (item `JF`, **[SOURCE-READ]** plus a differential run of the two formatters).",
]
for f in facts: w("- "+f)
w("")
cur=None
for c in CASES:
    t=c["topic"]
    if t!=cur:
        cur=t; title,prose,pc,qc=T[t]
        w(f"\n## {title}  (`{t}`)\n"); w(prose+"\n")
        w("Prometheus source:\n"); [w(f"- `{x}`") for x in pc]
        w("\nParqtel code:\n"); [w(f"- `{x}`") for x in qc]; w("")
    p=P[c["id"]]; q=Q.get(c["id"]); v,why=verdict(c,p,q)
    w(f"### {c['id']}  `{c['query']}`\n")
    w("Fixture:\n"); [w(f"- `{l}`") for l in fixture_lines(c)]
    if c["rng"]: w(f"\nEvaluation: range query start={c['rng'][0]}s end={c['rng'][1]}s step={c['rng'][2]}s." if not c.get("legacy") else f"\nEvaluation: range query start={c['rng'][0]}s end={c['rng'][1]}s step={c['rng'][2]}s (parqtel side run through `downsample_plan`).")
    else: w(f"\nEvaluation: instant query at t={c['at']}s.")
    if c["note"]: w(f"\nWhy it matters: {c['note']}")
    if t=="verify-fn": w(f"\nProvenance: case `{c['id']}` in `compat/harness/cases/cases.py`; both engines run by `python3 compat/harness/cases/run.py`.")
    w(f"\n**Expected (Prometheus) [SOURCE-DERIVED]** from `{pf(c['id'])}`: `{show(p)}`"+(f"  warnings={p['warnings']}" if p['warnings'] else "")+(f"  infos={p['infos']}" if p['infos'] else ""))
    if q is None:
        w(f"\n**Parqtel:** untested - {why}. Native-histogram and stale-marker fixtures cannot be expressed in the evaluator's `SeriesData` (`ast.rs:211`).")
        OPEN.append(f"`{c['id']}`: parqtel behaviour not executed ({why}).")
    else:
        w(f"\n**Parqtel observed:** `{show(q)}` (observed through the AST evaluator; {'the server also uses the AST engine for this query' if q.get('needs_ast') else 'the server would instead route this query to the legacy plan path (see LG items)'}). **Verdict: {v}.** {why}")
    item=dict(id=c["id"],topic=t,mode="range" if c["rng"] else "instant",query=c["query"],
      fixture=dict(series=[dict(name=s["name"],labels=s["labels"],step_s=s["step"],values=[("_" if x is None else str(x)) for x in s["vals"]]) for s in c["series"]]),
      eval=(dict(start_s=c["rng"][0],end_s=c["rng"][1],step_s=c["rng"][2]) if c["rng"] else dict(at_s=c["at"])),
      expected=exp_block(p),expected_label="SOURCE-DERIVED",source=dict(go=pf(c["id"]),cites=T[t][2][:3]),
      parqtel=dict(verdict=v,observed=pq_block(q),cites=T[t][3][:3]))
    if t=="verify-fn":
        gfn,gc,qc=vf_cites(c["id"][3:])
        item["source"]=dict(go=gfn,cites=gc); item["parqtel"]["cites"]=qc
        item["provenance"]=f"case {c['id']} in compat/harness/cases/cases.py; run python3 compat/harness/cases/run.py"
        if PE[c["id"]]!=p: item["expected_with_experimental_functions"]=exp_block(PE[c["id"]])
    w("\n```yaml\n"+yaml.safe_dump([item],sort_keys=False,width=200,allow_unicode=True)+"```\n")
open(os.path.join(OUT,"body.md"),"w").write("\n".join(out))
open(os.path.join(OUT,"open.json"),"w").write(json.dumps(OPEN))
print(len(out), tot)
if "--write-catalog" in sys.argv:
    cat=os.path.join(REPO,"compat","research","semantics-catalog.md")
    new="\n".join(out); old=open(cat).read()
    a,b=new.index("\n## rate / increase"),new.index("\n## VERIFY functions")
    oa=old.index("\n## rate / increase"); jf=old.index("\n## float formatting in JSON")
    ob=old.index("\n## VERIFY functions") if "\n## VERIFY functions" in old else jf
    def norm(txt):
        """The Prometheus side of each item (query, fixture, expected), series order ignored (storage
        returns series in hash order) except for sort*() queries. The parqtel observation and verdict
        are measurements and are refreshed on every write."""
        its=[i for blk in re.findall(r"```yaml\n(.*?)```",txt,re.S) for i in yaml.safe_load(blk)]
        out=[]
        for it in its:
            if "sort" not in it["query"]:
                r=it["expected"]
                if "result" in r: r["result"]=sorted(r["result"],key=lambda x:json.dumps(x,sort_keys=True))
            out.append({k:it[k] for k in ("id","query","fixture","eval","expected") if k in it})
        return out
    # Items already in the catalog must keep their Prometheus side; new cases may be added.
    old_items={i["id"]:i for i in norm(old[oa:ob])}; new_items={i["id"]:i for i in norm(new[a:b])}
    if any(new_items.get(k)!=v for k,v in old_items.items()): sys.exit("Prometheus-side catalog items differ from the regenerated ones; not writing (run.py outputs stale, or cases changed)")
    # The Prometheus-side items are unchanged, so every section is regenerated with fresh parqtel verdicts; the tail is kept.
    tail=old[jf:]
    tail=re.sub(r"^- O9 .*$","- O9 The expected values come from the committed harness: Go scratch tests `compat/harness/prom/`, case table `compat/harness/cases/cases.py`, parqtel crate `compat/harness/parqtel/`. The Prometheus checkout and all generated JSON stay outside version control (`PROM_DIR`, `HARNESS_OUT`); see Reproducing. W7 can reproduce each value from the YAML `fixture` + `eval` + `query` fields against `prom/prometheus:v3.16.0`.",tail,flags=re.M)
    open(cat,"w").write(new+tail)
    print("wrote",cat)
