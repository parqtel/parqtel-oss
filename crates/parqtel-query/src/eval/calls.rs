//! Function-call evaluation, including the label and histogram families.

use super::functions::{date_component, map_values, math_fn, quantile_from_buckets};
use super::range_fn::range_fn_args;
use super::Evaluator;
use crate::ast::*;
use parqtel_core::{Error, LabelSet, Result};
use std::collections::BTreeMap;

impl<'a> Evaluator<'a> {
    /// Latest histogram sample for each series of `name` at ctx.ts_ns
    /// (same lookback rule as instant selectors).
    /// Native histogram names a selector selects: its literal name, or, when the name is a regex
    /// on `__name__`, every name in `hist` that satisfies those matchers.
    pub(super) fn hist_names(&self, sel: &SelectorExpr) -> Vec<String> {
        let Some(hist) = self.hist_data else {
            return Vec::new();
        };
        // The executor creates a (possibly empty) entry for every loaded metric, so a key alone
        // does not mean the metric has native histogram samples.
        let has_samples = |n: &str| hist.get(n).is_some_and(|series| !series.is_empty());
        if let Some(name) = &sel.metric_name {
            return if has_samples(name) {
                vec![name.clone()]
            } else {
                Vec::new()
            };
        }
        let name_matchers: Vec<&crate::matcher::LabelMatcher> = sel
            .matchers
            .iter()
            .filter(|m| m.name == "__name__")
            .collect();
        if name_matchers.is_empty() {
            return Vec::new();
        }
        hist.keys()
            .filter(|n| has_samples(n) && name_matchers.iter().all(|m| m.matches(Some(n.as_str()))))
            .cloned()
            .collect()
    }

    /// The histogram-valued argument of a `histogram_*` function; float-only input yields no
    /// series (upstream ignores float samples there).
    fn hist_arg(
        &self,
        arg: Option<&Expr>,
        ctx: EvalContext,
    ) -> Result<Vec<(crate::ast::SharedLabels, crate::ast::HistSample)>> {
        match arg {
            Some(e) => Ok(self.eval_hist_expr(e, ctx)?.unwrap_or_default()),
            None => Ok(Vec::new()),
        }
    }

    pub(super) fn hist_selector_windows(
        &self,
        sel: &SelectorExpr,
        ctx: EvalContext,
    ) -> Result<Vec<(crate::ast::SharedLabels, crate::ast::HistSample)>> {
        Ok(self
            .hist_selector_windows_named(sel, ctx)?
            .into_iter()
            .map(|(_, l, h)| (l, h))
            .collect())
    }

    /// As [`Self::hist_selector_windows`], with the metric each series was read from. A histogram's stored labels
    /// carry no `__name__`, so a caller that needs the full label set (a hash, say) stamps it from this name.
    pub(super) fn hist_selector_windows_named(
        &self,
        sel: &SelectorExpr,
        ctx: EvalContext,
    ) -> Result<Vec<(String, crate::ast::SharedLabels, crate::ast::HistSample)>> {
        let ctx = ctx.at(self.resolve_at(sel.at_ns, ctx.ts_ns));
        let mut out = Vec::new();
        let Some(hist) = self.hist_data else {
            return Ok(out);
        };
        for name in self.hist_names(sel) {
            let Some(series) = hist.get(&name) else {
                continue;
            };
            let lookback = ctx.range_ns.max(self.lookback_ns);
            let mut found = Vec::new();
            let shifted = ctx.ts_ns
                - ctx.offset_ns
                - sel
                    .offset_ns
                    .as_ref()
                    .map(Dur::ns)
                    .transpose()?
                    .unwrap_or(0);
            let kept = self.kept_series(sel, &name);
            for (labels, samples) in series {
                if !Self::selects(sel, kept, labels, &name) {
                    continue;
                }
                let idx = samples.partition_point(|s| s.timestamp_ns <= shifted);
                if idx == 0 {
                    continue;
                }
                let s = &samples[idx - 1];
                // Left-open lookback: a sample exactly one lookback old is stale (engine.go).
                if s.timestamp_ns <= shifted - lookback {
                    continue;
                }
                // `smoothed` (engine.go smoothSeries): interpolate toward the next sample within one
                // lookback, as a counter; with no next sample the previous one carries forward.
                if sel.modifier == Some(RangeModifier::Smoothed) && s.timestamp_ns != shifted {
                    if let Some(next) = samples
                        .get(idx)
                        .filter(|n| n.timestamp_ns <= shifted + self.lookback_ns)
                    {
                        if let Some(h) = s.interpolate(next, shifted, true) {
                            found.push((name.clone(), std::sync::Arc::clone(labels), h));
                            continue;
                        }
                    }
                }
                // `labels` is shared across every step; cloning the Arc is a
                // refcount bump where cloning the LabelSet was one allocation per
                // label per step.
                found.push((name.clone(), std::sync::Arc::clone(labels), s.clone()));
            }
            out.extend(found);
        }
        Ok(out)
    }

    pub(super) fn eval_call(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        crate::parser::check_arity(&call.name, call.args.len())?;
        // Range functions take a RangeExpr arg.
        if let Some((fn_range, fn_name)) = range_fn_args(call) {
            // The `@` pins the range argument only. The scalar parameter (quantile's φ) is
            // evaluated at the step time, as in Prometheus.
            let step_ctx = ctx;
            let ctx = ctx.at(self.resolve_at(fn_range.at_ns, ctx.ts_ns));
            let ctx = EvalContext {
                offset_ns: ctx.offset_ns + fn_range.offset_ns.ns()?,
                ..ctx
            };
            if fn_name == "resets" || fn_name == "changes" {
                if let Some(v) = self.hist_transitions(fn_range, ctx, fn_name == "changes")? {
                    return Ok(v);
                }
            }
            return self.eval_range_fn(&fn_name, fn_range, call, ctx, step_ctx);
        }
        match call.name.as_str() {
            // Instant transforms applied per-series.
            "abs" | "ceil" | "floor" | "sqrt" | "exp" | "ln" | "log2" | "log10" | "sgn" | "sin"
            | "cos" | "tan" | "asin" | "acos" | "atan" | "sinh" | "cosh" | "tanh" | "asinh"
            | "acosh" | "atanh" | "deg" | "rad" => {
                let v = self.eval(&call.args[0], ctx)?;
                Ok(map_values(v, |x| math_fn(&call.name, x)))
            }
            // shortcut: OTLP number points carry StartTimeUnixNano, but Parqtel does not store sample
            // start times (no per-sample start column). This returns the empty result Prometheus gives
            // with use-start-timestamps off. The argument is evaluated, so a string argument errors.
            // Upgrade when start times are stored.
            "start_timestamp" => {
                self.eval(&call.args[0], ctx)?;
                Ok(InstantVector { series: Vec::new() })
            }
            // max_of/min_of(a, b) (functions.go:2144-2151): Go's math.Max/Min return NaN when either
            // input is NaN, unlike f64::max/min, so NaN propagates explicitly.
            "max_of" | "min_of" => {
                let a = self.eval_scalar(&call.args[0], ctx)?;
                let b = self.eval_scalar(&call.args[1], ctx)?;
                let r = if a.is_nan() || b.is_nan() {
                    f64::NAN
                } else if call.name == "max_of" {
                    a.max(b)
                } else {
                    a.min(b)
                };
                Ok(InstantVector {
                    series: vec![(crate::ast::shared_labels(LabelSet::default()), r)],
                })
            }
            "pi" => Ok(InstantVector {
                series: vec![(
                    crate::ast::shared_labels(LabelSet::default()),
                    std::f64::consts::PI,
                )],
            }),
            "atan2" => {
                // atan2(y, x): y is the vector, x a scalar (PromQL flips the
                // usual argument order: atan2(v, s) = atan2(v_i, s)).
                let v = self.eval(&call.args[0], ctx)?;
                let x = self.eval_scalar(&call.args[1], ctx)?;
                Ok(map_values(v, |y| y.atan2(x)))
            }
            "round" => {
                let v = self.eval(&call.args[0], ctx)?;
                let to = call
                    .args
                    .get(1)
                    .map(|a| self.eval_scalar(a, ctx))
                    .transpose()?
                    .unwrap_or(1.0);
                // Prometheus: ties round up, with the inverse multiply it uses for accuracy.
                let inv = 1.0 / to;
                Ok(map_values(v, |x| (x * inv + 0.5).floor() / inv))
            }
            "clamp" => {
                let v = self.eval(&call.args[0], ctx)?;
                let min = self.eval_scalar(&call.args[1], ctx)?;
                let max = self.eval_scalar(&call.args[2], ctx)?;
                // Prometheus: min > max yields no samples. `f64::clamp` would
                // panic there and on NaN bounds.
                if max < min {
                    return Ok(InstantVector::default());
                }
                Ok(map_values(v, |x| {
                    if min.is_nan() || max.is_nan() {
                        f64::NAN
                    } else {
                        x.clamp(min, max)
                    }
                }))
            }
            "clamp_min" | "clamp_max" => {
                let v = self.eval(&call.args[0], ctx)?;
                let bound = self.eval_scalar(&call.args[1], ctx)?;
                // Go clamp: math.Max/math.Min return NaN for a NaN operand, so a NaN sample stays NaN.
                Ok(map_values(v, |x| {
                    if x.is_nan() || bound.is_nan() {
                        f64::NAN
                    } else if call.name == "clamp_min" {
                        x.max(bound)
                    } else {
                        x.min(bound)
                    }
                }))
            }
            "label_replace" => self.eval_label_replace(call, ctx),
            "label_join" => self.eval_label_join(call, ctx),
            "scalar" => {
                let v = self.eval(&call.args[0], ctx)?;
                if v.series.len() == 1 {
                    Ok(InstantVector {
                        series: vec![(
                            crate::ast::shared_labels(LabelSet::default()),
                            v.series[0].1,
                        )],
                    })
                } else {
                    Ok(InstantVector {
                        series: vec![(crate::ast::shared_labels(LabelSet::default()), f64::NAN)],
                    })
                }
            }
            "vector" => {
                let s = self.eval_scalar(&call.args[0], ctx)?;
                Ok(InstantVector {
                    series: vec![(crate::ast::shared_labels(LabelSet::default()), s)],
                })
            }
            "time" => Ok(InstantVector {
                series: vec![(
                    crate::ast::shared_labels(LabelSet::default()),
                    ctx.ts_ns as f64 / 1e9,
                )],
            }),
            // Query-context scalars (Prometheus foldQueryContextFunctions). On the instant
            // path start = end = the evaluation time and step = 0.
            "start" | "end" | "range" | "step" => {
                let (start, end, step) = self.window.unwrap_or((ctx.ts_ns, ctx.ts_ns, 0));
                let val = match call.name.as_str() {
                    "start" => start as f64 / 1e9,
                    "end" => end as f64 / 1e9,
                    "range" => (end - start) as f64 / 1e9,
                    _ => {
                        if start == end {
                            0.0
                        } else {
                            step as f64 / 1e9
                        }
                    }
                };
                Ok(InstantVector {
                    series: vec![(crate::ast::shared_labels(LabelSet::default()), val)],
                })
            }
            "absent" => self.eval_absent(call, ctx),
            // Date helpers: operate on the evaluation timestamp.
            "minute" | "hour" | "day_of_week" | "day_of_month" | "day_of_month_iso"
            | "day_of_year" | "days_in_month" | "month" | "year" => {
                // No-arg form uses the evaluation timestamp; with a vector
                // arg the fn applies per series over that vector's values.
                if call.args.is_empty() {
                    let v = date_component(&call.name, ctx.ts_ns as f64 / 1e9);
                    Ok(InstantVector {
                        series: vec![(crate::ast::shared_labels(LabelSet::default()), v)],
                    })
                } else {
                    let v = self.eval(&call.args[0], ctx)?;
                    Ok(map_values(v, |x| date_component(&call.name, x)))
                }
            }
            "timestamp" => {
                // A bare selector (parentheses unwrapped) reports each series' own sample time;
                // any other argument reports the evaluation time, as Prometheus does.
                let mut arg = &call.args[0];
                while let Expr::Paren(inner) = arg {
                    arg = inner;
                }
                if let Expr::Selector(sel) = arg {
                    let (v, times) = self.eval_selector_timed(sel, ctx)?;
                    let series = v
                        .series
                        .into_iter()
                        .zip(times)
                        .map(|((labels, _), t)| (labels, t as f64 / 1e9))
                        .collect();
                    return Ok(InstantVector { series });
                }
                let mut v = self.eval(arg, ctx)?;
                // Histogram-valued results have a timestamp too (funcTimestamp reads every sample).
                if let Some(h) = self.eval_hist_expr(arg, ctx)? {
                    v.series.extend(h.into_iter().map(|(l, _)| (l, 0.0)));
                }
                let ts_secs = ctx.ts_ns as f64 / 1e9;
                Ok(map_values(v, |_| ts_secs))
            }
            "info" => self.eval_info(call, ctx),
            "sort" | "sort_desc" => {
                let mut v = self.eval(&call.args[0], ctx)?;
                let desc = call.name == "sort_desc";
                v.series
                    .sort_by(|a, b| super::functions::cmp_nan_last(a.1, b.1, desc));
                Ok(v)
            }
            "sort_by_label" | "sort_by_label_desc" => {
                // Experimental in Prometheus (functions.go funcSortByLabel): the named labels compare in
                // natural order, then the full label set breaks ties (labels.Compare).
                let mut v = self.eval(&call.args[0], ctx)?;
                // Variadic (registry min_args 2): every label after the vector is a sort key, in order.
                let labels: Vec<String> = call.args[1..]
                    .iter()
                    .map(|a| self.eval_string(a, ctx))
                    .collect::<Result<_>>()?;
                let desc = call.name == "sort_by_label_desc";
                v.series.sort_by(|(a, _), (b, _)| {
                    let mut ord = std::cmp::Ordering::Equal;
                    for label in &labels {
                        let (va, vb) = (a.get(label).unwrap_or(""), b.get(label).unwrap_or(""));
                        if va == vb {
                            continue;
                        }
                        ord = natural_cmp(va, vb);
                        if ord != std::cmp::Ordering::Equal {
                            break;
                        }
                    }
                    if ord == std::cmp::Ordering::Equal {
                        ord = a.iter().cmp(b.iter());
                    }
                    if desc {
                        ord.reverse()
                    } else {
                        ord
                    }
                });
                Ok(v)
            }
            "label_del" => self.eval_label_del(call, ctx),
            // ── Native-histogram family ───────────────────────────────
            // These take a plain (instant) histogram selector; OTLP
            // explicit-bucket histograms map to Prometheus classic-bucket
            // semantics directly.
            "histogram_count" | "histogram_sum" | "histogram_avg" => {
                let wins = self.hist_arg(call.args.first(), ctx)?;
                let out: Vec<(crate::ast::SharedLabels, f64)> = wins
                    .into_iter()
                    .map(|(labels, h)| {
                        let v = match call.name.as_str() {
                            "histogram_count" => h.count,
                            "histogram_sum" => h.sum,
                            _ => {
                                if h.count > 0.0 {
                                    h.sum / h.count
                                } else {
                                    f64::NAN
                                }
                            }
                        };
                        (labels, v)
                    })
                    .collect();
                Ok(InstantVector { series: out })
            }
            "histogram_stddev" | "histogram_stdvar" => {
                let wins = self.hist_arg(call.args.first(), ctx)?;
                let out: Vec<(crate::ast::SharedLabels, f64)> = wins
                    .into_iter()
                    .map(|(labels, h)| {
                        let v = if call.name == "histogram_stddev" {
                            h.variance().sqrt()
                        } else {
                            h.variance()
                        };
                        (labels, v)
                    })
                    .collect();
                Ok(InstantVector { series: out })
            }
            "histogram_fraction" => {
                // histogram_fraction(lower, upper, selector)
                let lower = self.eval_scalar(&call.args[0], ctx)?;
                let upper = self.eval_scalar(&call.args[1], ctx)?;
                let wins = self.hist_arg(call.args.get(2), ctx)?;
                let out: Vec<(crate::ast::SharedLabels, f64)> = wins
                    .into_iter()
                    .map(|(labels, h)| (labels, h.fraction(lower, upper)))
                    .collect();
                Ok(InstantVector { series: out })
            }
            "histogram_quantiles" => self.eval_histogram_quantiles(call, ctx),
            "histogram_quantile" => {
                let q = self.eval_scalar(&call.args[0], ctx)?;
                self.quantile_native_or_classic(q, &call.args[1], ctx, None)
            }
            other => Err(Error::Validation(format!(
                "unknown function {other:?} (only the documented subset is supported)"
            ))),
        }
    }

    fn eval_absent(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        // If the arg vector is empty, emit 1 with the selector's equality
        // matchers as labels (Prometheus behaviour).
        let v = self.eval(&call.args[0], ctx)?;
        // Histogram samples are present samples too; the float vector does not carry them.
        let has_hist = match self.eval_hist_expr(&call.args[0], ctx)? {
            Some(h) => !h.is_empty(),
            None => false,
        };
        if v.series.is_empty() && !has_hist {
            if let Expr::Selector(sel) = &call.args[0] {
                let labels = absent_labels(&sel.matchers);
                return Ok(InstantVector {
                    series: vec![(crate::ast::shared_labels(labels), 1.0)],
                });
            }
            return Ok(InstantVector {
                series: vec![(crate::ast::shared_labels(LabelSet::default()), 1.0)],
            });
        }
        Ok(InstantVector::default())
    }

    fn eval_label_replace(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        // Prometheus clears DropName when the destination is __name__ (functions.go evalLabelReplace).
        let mut out = self.eval_label_replace_inner(call, ctx)?;
        if self.label_dst_is_name(call) {
            for (labels, _) in &mut out.series {
                *labels = crate::ast::shared_labels(
                    labels.filtered(|k, _| k != crate::eval::DROP_NAME_LABEL),
                );
            }
        }
        Ok(out)
    }

    fn label_dst_is_name(&self, call: &CallExpr) -> bool {
        matches!(call.args.get(1), Some(Expr::Str(d)) if d == "__name__")
    }

    fn eval_label_replace_inner(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        // label_replace(v, dst, replacement, src, regex)
        let v = self.eval(&call.args[0], ctx)?;
        let dst = self.eval_string(&call.args[1], ctx)?;
        let replacement = self.eval_string(&call.args[2], ctx)?;
        let src = self.eval_string(&call.args[3], ctx)?;
        let regex = self.eval_string(&call.args[4], ctx)?;
        // Anchored over the whole source value (Prometheus: ^(?s:...)$).
        let re = regex::Regex::new(&format!("^(?s:{regex})$"))
            .map_err(|e| Error::Validation(format!("label_replace regex: {e}")))?;
        if !valid_label_name(&dst) {
            return Err(Error::Validation(format!(
                "invalid destination label name in label_replace(): {dst}"
            )));
        }
        let mut out = Vec::with_capacity(v.series.len());
        for (labels, val) in v.series {
            let src_val = labels.get(&src).map(|s| s.to_string()).unwrap_or_default();
            if let Some(caps) = re.captures(&src_val) {
                // Expand `$1` / `${1}` as Go's ExpandString does.
                let mut rep = String::new();
                caps.expand(&replacement, &mut rep);
                // label_replace genuinely changes the labels, so this is a new
                // series identity and must get a fresh Arc. An empty value is an absent label.
                let mut new_labels = (*labels).clone();
                if rep.is_empty() {
                    new_labels = new_labels.filtered(|k, _| k != dst.as_str());
                } else {
                    new_labels = new_labels.merge(
                        &LabelSet::try_from_iter(vec![(dst.clone(), rep)]).unwrap_or_default(),
                    );
                }
                out.push((crate::ast::shared_labels(new_labels), val));
            } else {
                out.push((labels, val));
            }
        }
        reject_same_labelset(&out)?;
        Ok(InstantVector { series: out })
    }

    /// `info(v, selector)` (Prometheus info.go). Each base series takes the data labels of the
    /// info series that share its `instance` and `job` at this step. The info series come from
    /// the selector's `__name__` matcher (default `target_info`). The other matchers of that
    /// selector restrict which data labels are copied, and a base series that already has a
    /// label keeps its own value.
    fn eval_info(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        let base = self.eval(&call.args[0], ctx)?;
        // info() reads info samples at the base's shared selector reference (info.go
        // infoSeriesSelectTimestampAndOffset), else at the evaluation time.
        let info_ts = match self.info_reference(&call.args[0], ctx.ts_ns) {
            Some((at, offset)) => at.unwrap_or(ctx.ts_ns) - offset,
            None => ctx.ts_ns,
        };
        // Second argument: __name__ matchers select info metrics; the rest filter data labels.
        let (name_matchers, data_matchers): (
            Vec<crate::matcher::LabelMatcher>,
            Vec<crate::matcher::LabelMatcher>,
        ) = match call.args.get(1) {
            Some(Expr::Selector(sel)) => sel
                .matchers
                .iter()
                .cloned()
                .partition(|m| m.name == "__name__"),
            _ => (Vec::new(), Vec::new()),
        };
        // effectiveInfoNameMatchers (info.go): no __name__ matcher means target_info; only negative
        // matchers get a synthetic .+_info prepended, so an ordinary metric cannot become an info series.
        let has_positive = name_matchers.iter().any(|m| {
            matches!(
                m.op,
                crate::matcher::MatchOp::Equal | crate::matcher::MatchOp::RegexMatch
            )
        });
        let name_matchers = if name_matchers.is_empty() {
            vec![crate::matcher::LabelMatcher::equal(
                "__name__",
                "target_info",
            )]
        } else if has_positive {
            name_matchers
        } else {
            let info_suffix = crate::matcher::LabelMatcher::new(
                "__name__".to_string(),
                crate::matcher::MatchOp::RegexMatch,
                ".+_info".to_string(),
            )?;
            std::iter::once(info_suffix).chain(name_matchers).collect()
        };
        // Newest info sample at or before this step, per (info metric name, instance, job).
        type IdentKey = (String, Option<String>, Option<String>);
        let mut info_by_key: BTreeMap<IdentKey, (LabelSet, i64)> = BTreeMap::new();
        // An info series must have float samples (engine.go:2470 "this should be an info metric,
        // with float samples").
        if let Some(hist) = self.hist_data {
            for (info_name, series) in hist.iter().filter(|(_, s)| !s.is_empty()) {
                let name_ok = name_matchers.iter().all(|m| {
                    crate::matcher::evaluate_matchers(
                        std::slice::from_ref(m),
                        &LabelSet::default(),
                        info_name,
                    )
                });
                if name_ok
                    && series.iter().any(|(_, pts)| {
                        pts.iter().any(|p| {
                            p.timestamp_ns <= info_ts && p.timestamp_ns > info_ts - self.lookback_ns
                        })
                    })
                {
                    return Err(Error::Validation(format!(
                        "this should be an info metric, with float samples: {info_name}"
                    )));
                }
            }
        }
        for (info_name, info_series) in self.data.iter() {
            let name_ok = name_matchers.iter().all(|m| {
                crate::matcher::evaluate_matchers(
                    std::slice::from_ref(m),
                    &LabelSet::default(),
                    info_name,
                )
            });
            if !name_ok {
                continue;
            }
            for (labels, points) in info_series {
                let Some(&(t, v)) = points
                    .iter()
                    .rev()
                    .find(|(t, _)| *t <= info_ts && *t > info_ts - self.lookback_ns)
                else {
                    continue;
                };
                // A stale marker ends the series at its timestamp, so it is not an info match.
                if super::selectors::is_stale(v) {
                    continue;
                }
                // A series failing the data matchers is not an info series (fetchInfoSeries).
                if !data_matchers.iter().all(|m| {
                    crate::matcher::evaluate_matchers(std::slice::from_ref(m), labels, info_name)
                }) {
                    continue;
                }
                // A series with neither instance nor job is never an info match.
                if labels.get("instance").is_none() && labels.get("job").is_none() {
                    continue;
                }
                let key: IdentKey = (
                    info_name.clone(),
                    labels.get("instance").map(str::to_string),
                    labels.get("job").map(str::to_string),
                );
                if info_by_key.get(&key).is_none_or(|(_, prev)| t > *prev) {
                    info_by_key.insert(key, ((**labels).clone(), t));
                }
            }
        }
        let mut out = Vec::with_capacity(base.series.len());
        for (labels, value) in base.series {
            // An info metric as the base is returned unchanged (info.test:79). A named selector has no
            // __name__ label on its series, so the name comes from the selector's static metric name.
            let base_name: Option<&str> = match &call.args[0] {
                Expr::Selector(sel) if sel.metric_name.is_some() => sel.metric_name.as_deref(),
                _ => labels.get("__name__"),
            };
            let base_is_info = base_name.is_some_and(|n| {
                name_matchers.iter().all(|m| {
                    crate::matcher::evaluate_matchers(
                        std::slice::from_ref(m),
                        &LabelSet::default(),
                        n,
                    )
                })
            });
            if base_is_info || (labels.get("instance").is_none() && labels.get("job").is_none()) {
                out.push((labels, value));
                continue;
            }
            let ident_instance = labels.get("instance").map(str::to_string);
            let ident_job = labels.get("job").map(str::to_string);
            let matches: Vec<&(LabelSet, i64)> = info_by_key
                .iter()
                .filter(|((_, i, j), _)| *i == ident_instance && *j == ident_job)
                .map(|(_, v)| v)
                .collect();
            if matches.is_empty() {
                // No info match: drop the base series when a data matcher rejects the empty value.
                if data_matchers.iter().any(|m| !m.matches(None)) {
                    continue;
                }
                out.push((labels, value));
                continue;
            }
            // Merge data labels from every matched info metric; a label set by two metrics must agree.
            let mut merged = (*labels).clone();
            let mut seen: BTreeMap<String, String> = BTreeMap::new();
            for (info_labels, _) in matches {
                for (k, v) in info_labels.iter() {
                    if matches!(k, "__name__" | "instance" | "job") || labels.get(k).is_some() {
                        continue;
                    }
                    if !data_matchers.is_empty() && !data_matchers.iter().any(|m| m.name == k) {
                        continue;
                    }
                    let named: Vec<_> = data_matchers.iter().filter(|m| m.name == k).collect();
                    if !named.iter().all(|m| {
                        crate::matcher::evaluate_matchers(
                            std::slice::from_ref(*m),
                            &LabelSet::try_from_iter(vec![(k.to_string(), v.to_string())])
                                .unwrap_or_default(),
                            "",
                        )
                    }) {
                        continue;
                    }
                    if let Some(prev) = seen.get(k) {
                        if prev != v {
                            return Err(Error::Validation(format!("conflicting label: {k}")));
                        }
                        continue;
                    }
                    seen.insert(k.to_string(), v.to_string());
                    merged = merged.with(k, v);
                }
            }
            out.push((crate::ast::shared_labels(merged), value));
        }
        Ok(InstantVector { series: out })
    }

    /// Port of info.go `infoSeriesSelectTimestampAndOffset`: the `@` time and offset shared by every
    /// selector under an info() base, or None when the paths disagree or one has no selector
    /// (the lookup then uses the evaluation time).
    fn info_reference(&self, expr: &Expr, ts: i64) -> Option<(Option<i64>, i64)> {
        let mut walk = InfoWalk::default();
        self.info_inspect(expr, &mut Vec::new(), ts, &mut walk);
        match walk.first {
            Some(first) if !walk.mixed && !walk.reference_free => Some(first),
            _ => None,
        }
    }

    /// Records one selector's reference; enclosing subqueries add their offsets until an `@` anchors it.
    fn info_note(
        &self,
        mut at: Option<i64>,
        mut off: i64,
        path: &[(Option<i64>, i64)],
        walk: &mut InfoWalk,
    ) {
        for &(sq_at, sq_off) in path.iter().rev() {
            if at.is_some() {
                break;
            }
            off += sq_off;
            at = sq_at;
        }
        match walk.first {
            None => walk.first = Some((at, off)),
            Some(f) => {
                let same = match (f.0, at) {
                    (Some(a), Some(b)) => a - f.1 == b - off,
                    (None, None) => f.1 == off,
                    _ => false,
                };
                walk.mixed |= !same;
            }
        }
    }

    /// Returns whether `expr` produced a vector with a selector under it.
    fn info_inspect(
        &self,
        expr: &Expr,
        path: &mut Vec<(Option<i64>, i64)>,
        ts: i64,
        walk: &mut InfoWalk,
    ) -> bool {
        if !info_value_is_vector(expr) {
            return false;
        }
        let children: Vec<&Expr> = match expr {
            Expr::Selector(s) => {
                let off = s.offset_ns.as_ref().map_or(0, |d| d.ns_or(0));
                self.info_note(self.resolve_at(s.at_ns, ts), off, path, walk);
                return true;
            }
            Expr::Range(r) if r.step_ns.is_none() => {
                if let Expr::Selector(s) = &*r.expr {
                    let off = r.offset_ns.ns_or(0) + s.offset_ns.as_ref().map_or(0, |d| d.ns_or(0));
                    self.info_note(self.resolve_at(r.at_ns.or(s.at_ns), ts), off, path, walk);
                    return true;
                }
                vec![&*r.expr]
            }
            Expr::Range(r) => {
                path.push((self.resolve_at(r.at_ns, ts), r.offset_ns.ns_or(0)));
                vec![&*r.expr]
            }
            // The second argument is selector syntax, not an evaluated vector.
            Expr::Call(c) if c.name == "info" => {
                return self.info_inspect(&c.args[0], path, ts, walk)
            }
            Expr::Call(c) => c.args.iter().collect(),
            Expr::Aggregation(a) => a
                .param
                .iter()
                .map(|p| &**p)
                .chain(std::iter::once(&*a.expr))
                .collect(),
            Expr::Binary(b) => vec![&*b.lhs, &*b.rhs],
            Expr::Paren(e) | Expr::Unary(_, e) => vec![&**e],
            Expr::Number(_) | Expr::Str(_) => return false,
        };
        let is_subquery = matches!(expr, Expr::Range(r) if r.step_ns.is_some());
        let mut has_selector = false;
        for child in children {
            has_selector |= self.info_inspect(child, path, ts, walk);
        }
        if is_subquery {
            path.pop();
        }
        if !has_selector {
            // A selector-free vector uses the evaluator time, which another path's reference cannot replace.
            walk.reference_free = true;
        }
        has_selector
    }

    fn eval_label_join(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        // Prometheus clears DropName when the destination is __name__ (functions.go evalLabelJoin).
        let mut out = self.eval_label_join_inner(call, ctx)?;
        if matches!(call.args.get(1), Some(Expr::Str(d)) if d == "__name__") {
            for (labels, _) in &mut out.series {
                *labels = crate::ast::shared_labels(
                    labels.filtered(|k, _| k != crate::eval::DROP_NAME_LABEL),
                );
            }
        }
        Ok(out)
    }

    fn eval_label_join_inner(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        // label_join(v, dst, sep, src1, src2, ...)
        let v = self.eval(&call.args[0], ctx)?;
        let dst = self.eval_string(&call.args[1], ctx)?;
        let sep = self.eval_string(&call.args[2], ctx)?;
        let srcs: Vec<String> = call.args[3..]
            .iter()
            .map(|a| self.eval_string(a, ctx))
            .collect::<Result<_>>()?;
        let mut out = Vec::with_capacity(v.series.len());
        for (labels, val) in v.series {
            let joined: Vec<String> = srcs
                .iter()
                .map(|s| labels.get(s).map(|x| x.to_string()).unwrap_or_default())
                .collect();
            // labels.Builder.Set with an empty value deletes the label (evalLabelJoin).
            let value = joined.join(&sep);
            let new_labels = if value.is_empty() {
                labels.filtered(|k, _| k != dst.as_str())
            } else {
                (*labels)
                    .clone()
                    .merge(&LabelSet::try_from_iter(vec![(dst.clone(), value)]).unwrap_or_default())
            };
            out.push((crate::ast::shared_labels(new_labels), val));
        }
        reject_same_labelset(&out)?;
        Ok(InstantVector { series: out })
    }

    fn eval_label_del(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        // label_del(v, label1, label2, ...): removes the named labels.
        let v = self.eval(&call.args[0], ctx)?;
        let dels: Vec<String> = call.args[1..]
            .iter()
            .map(|a| self.eval_string(a, ctx))
            .collect::<Result<_>>()?;
        let mut out = Vec::with_capacity(v.series.len());
        for (labels, val) in v.series {
            let kept = labels
                .iter()
                .filter(|(k, _)| !dels.contains(&k.to_string()))
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>();
            out.push((
                crate::ast::shared_labels(LabelSet::try_from_iter(kept).unwrap_or_default()),
                val,
            ));
        }
        Ok(InstantVector { series: out })
    }

    /// `histogram_quantiles(v, label, φ…)` (functions.go:2600-2674): the classic-bucket quantile for
    /// each φ, one output series per (group, φ), with `label` set to the formatted φ.
    fn eval_histogram_quantiles(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
        let label = match &call.args[1] {
            Expr::Str(s) => s.clone(),
            _ => {
                return Err(Error::Validation(
                    "histogram_quantiles label must be a string".into(),
                ))
            }
        };
        let mut out = Vec::new();
        for phi in &call.args[2..] {
            let q = self.eval_scalar(phi, ctx)?;
            out.extend(
                self.quantile_native_or_classic(q, &call.args[0], ctx, Some((&label, q)))?
                    .series,
            );
        }
        Ok(InstantVector { series: out })
    }

    /// The quantile of a histogram vector: native OTLP histograms first (when the selector has
    /// native samples), otherwise the classic `le`-bucket path. With `extra`, each result also gets
    /// `label=<formatted φ>` (histogram_quantiles).
    fn quantile_native_or_classic(
        &self,
        q: f64,
        vector: &Expr,
        ctx: EvalContext,
        extra: Option<(&str, f64)>,
    ) -> Result<InstantVector> {
        // Native histograms first (a selector, or rate/increase/sum over one); otherwise the
        // classic le-bucket path. Upstream keeps a NaN quantile (empty histogram) as a sample.
        if let Some(wins) = self.eval_hist_expr(vector, ctx)? {
            let out: Vec<(crate::ast::SharedLabels, f64)> = wins
                .into_iter()
                .map(|(labels, h)| {
                    let labels = match extra {
                        Some((name, phi)) => crate::ast::shared_labels(
                            labels.with(name, &format_openmetrics_float(phi)),
                        ),
                        None => labels,
                    };
                    (labels, h.quantile(q))
                })
                .collect();
            // The `extra` label can overwrite an input label, so two results may share a labelset.
            reject_same_labelset(&out)?;
            return Ok(InstantVector { series: out });
        }
        let v = self.eval(vector, ctx)?;
        let out = classic_quantile(v, q, extra);
        reject_same_labelset(&out.series)?;
        Ok(out)
    }
}

/// Classic `le`-bucket quantile per label group (grouped by all labels except `le`). With `extra`,
/// each output also gets `label=<formatted φ>` (Prometheus FormatOpenMetricsFloat).
fn classic_quantile(v: InstantVector, q: f64, extra: Option<(&str, f64)>) -> InstantVector {
    // Group series by all labels except le; collect (le, value).
    let mut hists: BTreeMap<LabelSet, Vec<(f64, f64)>> = BTreeMap::new();
    for (labels, val) in v.series {
        // engine.go:1891: a series whose `le` is missing, not a float or NaN is skipped.
        let Some(le) = labels
            .get("le")
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|le| !le.is_nan())
        else {
            continue;
        };
        // Drop the `le` bucket label in one pass; the previous
        // merge-per-label loop was O(L² log L) per series per step.
        let rest = labels.filtered(|k, _| k != "le");
        hists.entry(rest).or_default().push((le, val));
    }
    let mut out = Vec::new();
    for (labels, mut buckets) in hists {
        buckets.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        // Upstream coalesceBuckets (quantile.go:637): buckets with the same upper bound add their counts.
        buckets.dedup_by(|later, kept| {
            if later.0 == kept.0 {
                kept.1 += later.1;
                true
            } else {
                false
            }
        });
        if let Some(qv) = quantile_from_buckets(q, &buckets) {
            // Prometheus clears the metric name for histogram_quantile results, which
            // `filtered` does in one pass.
            let mut clean = labels.filtered(|k, _| k != "__name__");
            if let Some((name, phi)) = extra {
                clean = clean.with(name, &format_openmetrics_float(phi));
            }
            out.push((crate::ast::shared_labels(clean), qv));
        }
    }
    InstantVector { series: out }
}

/// Prometheus `labels.FormatOpenMetricsFloat` (model/labels/float.go:35): NaN, +Inf and -Inf by name,
/// the shortest float form otherwise, and `.0` appended when there is neither a `.` nor an `e`.
pub(super) fn format_openmetrics_float(f: f64) -> String {
    let mut s = go_g(f);
    if f.is_finite() && !s.contains('.') && !s.contains('e') {
        s.push_str(".0");
    }
    s
}

/// Go `%g` / `strconv.FormatFloat(f, 'g', -1, 64)`: shortest digits, exponent form when the
/// exponent is below -4 or at least 6 (checked against Go: 1e+06, 123456, 1e-05, 0.0001).
pub(super) fn go_g(f: f64) -> String {
    if f.is_nan() {
        return "NaN".into();
    }
    if f == f64::INFINITY {
        return "+Inf".into();
    }
    if f == f64::NEG_INFINITY {
        return "-Inf".into();
    }
    // Go's strconv 'g' with shortest digits (precision -1): exponent form when exp < -4 or exp >= 6
    // (eprec = 6 for shortest output; 21 is the JSON MarshalFloat threshold, not this one). Checked
    // against Go: 1000000 -> 1e+06, 123456 -> 123456. Rust's `{:e}` gives the shortest exponent.
    let sci = format!("{f:e}");
    let (mant, exp) = sci.split_once('e').unwrap_or((sci.as_str(), "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    if !(-4..6).contains(&exp) {
        let sign = if exp < 0 { '-' } else { '+' };
        format!("{mant}e{sign}{:02}", exp.abs())
    } else {
        format!("{f}")
    }
}

/// A destination label name must be non-empty. Rust strings are always valid UTF-8, so
/// the Prometheus UTF-8 rule reduces to this check for names reaching here as `str`.
/// Go createLabelsForAbsentFunction (functions.go:3221), shared by `absent` and `absent_over_time`: a label
/// is set by its first equality matcher. Any later matcher on that label, equal or not, removes it, and
/// metadata labels never become output labels.
pub(super) fn absent_labels(matchers: &[crate::matcher::LabelMatcher]) -> LabelSet {
    let mut seen: std::collections::BTreeMap<&str, bool> = std::collections::BTreeMap::new();
    let mut eq: std::collections::BTreeMap<&str, &str> = std::collections::BTreeMap::new();
    for m in matchers {
        let k = m.name.as_str();
        if matches!(k, "__name__" | "__type__" | "__unit__") {
            continue;
        }
        let has = seen.get(k).copied().unwrap_or(false);
        if m.op == crate::matcher::MatchOp::Equal && !has {
            eq.insert(k, m.value.as_str());
        } else {
            eq.remove(k);
        }
        seen.insert(k, true);
    }
    LabelSet::try_from_iter(eq.into_iter().map(|(k, v)| (k.to_string(), v.to_string())))
        .unwrap_or_default()
}

fn valid_label_name(name: &str) -> bool {
    !name.is_empty()
}

/// Two output series with one labelset at the same step is the error Prometheus raises
/// for label_replace / label_join results.
fn reject_same_labelset(out: &[(crate::ast::SharedLabels, f64)]) -> Result<()> {
    // Compare the labels themselves, not a hash: a fingerprint collision must not
    // reject two distinct labelsets.
    let mut seen: std::collections::HashSet<Vec<(String, String)>> =
        std::collections::HashSet::with_capacity(out.len());
    for (labels, _) in out {
        let mut key: Vec<(String, String)> = labels
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        key.sort();
        if !seen.insert(key) {
            return Err(Error::Validation(
                "vector cannot contain metrics with the same labelset".into(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod same_labelset_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::reject_same_labelset;
    use parqtel_core::LabelSet;

    fn ls(pairs: &[(&str, &str)]) -> crate::ast::SharedLabels {
        let v: Vec<(String, String)> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        crate::ast::shared_labels(LabelSet::try_from_iter(v).unwrap())
    }

    #[test]
    fn distinct_labelsets_are_accepted() {
        let out = vec![(ls(&[("a", "1")]), 1.0), (ls(&[("a", "2")]), 2.0)];
        assert!(reject_same_labelset(&out).is_ok());
    }

    #[test]
    fn identical_labelsets_in_one_step_are_rejected() {
        let out = vec![
            (ls(&[("a", "1"), ("b", "x")]), 1.0),
            (ls(&[("b", "x"), ("a", "1")]), 2.0),
        ];
        assert!(reject_same_labelset(&out).is_err());
    }
}

/// State of one `info()` reference walk (see `Evaluator::info_reference`).
#[derive(Default)]
struct InfoWalk {
    /// The first selector's `(@ time, offset)`.
    first: Option<(Option<i64>, i64)>,
    /// Two selectors disagree on their reference.
    mixed: bool,
    /// A vector path has no selector under it.
    reference_free: bool,
}

/// Whether `expr` yields a vector or matrix, as opposed to a scalar or string. Go's walk ignores the rest.
fn info_value_is_vector(expr: &Expr) -> bool {
    !crate::parser::is_scalar(expr) && !matches!(expr, Expr::Str(_))
}

/// Go `natsort.Compare` (github.com/facette/natsort) as a total order. Each string splits into digit and
/// non-digit runs. Digit runs compare by value without parsing (leading zeros trimmed, then length, then
/// bytes), so arbitrary length cannot overflow. Text runs compare bytewise. A tie on every run falls back
/// to the full strings, which keeps the order antisymmetric and total.
fn natural_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    fn runs(s: &str) -> Vec<(bool, &str)> {
        let mut out = Vec::new();
        let mut start = 0;
        let mut prev: Option<bool> = None;
        for (i, c) in s.char_indices() {
            let d = c.is_ascii_digit();
            if let Some(p) = prev {
                if p != d {
                    out.push((p, &s[start..i]));
                    start = i;
                }
            }
            prev = Some(d);
        }
        if let Some(p) = prev {
            out.push((p, &s[start..]));
        }
        out
    }
    let (ra, rb) = (runs(a), runs(b));
    for ((da, xa), (db, xb)) in ra.iter().zip(rb.iter()) {
        let ord = match (*da, *db) {
            (true, true) => {
                let (ta, tb) = (xa.trim_start_matches('0'), xb.trim_start_matches('0'));
                ta.len().cmp(&tb.len()).then_with(|| ta.cmp(tb))
            }
            _ => xa.cmp(xb),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    ra.len().cmp(&rb.len()).then_with(|| a.cmp(b))
}

#[cfg(test)]
mod natural_cmp_tests {
    use super::natural_cmp;
    use std::cmp::Ordering;

    /// The comparator is a total order: antisymmetric on every pair, including empty strings and
    /// zero-padded digits, so `sort_by` never sees a contract violation.
    #[test]
    fn natural_order_is_antisymmetric_and_total() {
        let values = [
            "",
            "0",
            "00",
            "02",
            "2",
            "10",
            "010",
            "a",
            "a2",
            "a10",
            "1a",
            "99999999999999999999999",
        ];
        for a in values {
            for b in values {
                let ab = natural_cmp(a, b);
                let ba = natural_cmp(b, a);
                assert_eq!(ab, ba.reverse(), "antisymmetry failed for {a:?} vs {b:?}");
            }
        }
        assert_eq!(natural_cmp("", "2"), Ordering::Less);
        assert_eq!(natural_cmp("2", ""), Ordering::Greater);
        assert_eq!(natural_cmp("02", "2"), Ordering::Less);
        assert_eq!(natural_cmp("2", "10"), Ordering::Less);
        assert_eq!(
            natural_cmp("99999999999999999999999", "100000000000000000000000"),
            Ordering::Less
        );
    }
}
