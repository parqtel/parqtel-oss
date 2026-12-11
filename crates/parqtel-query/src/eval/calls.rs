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
    fn hist_selector_windows(
        &self,
        sel: &SelectorExpr,
        ctx: EvalContext,
    ) -> Result<Vec<(crate::ast::SharedLabels, crate::ast::HistSample)>> {
        let ctx = ctx.at(self.resolve_at(sel.at_ns, ctx.ts_ns));
        let out = Vec::new();
        let Some(name) = &sel.metric_name else {
            return Ok(out);
        };
        let Some(hist) = self.hist_data else {
            return Ok(out);
        };
        let Some(series) = hist.get(name) else {
            return Ok(out);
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
        let kept = self.kept_series(sel, name);
        for (labels, samples) in series {
            if !Self::selects(sel, kept, labels, name) {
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
            // `labels` is shared across every step; cloning the Arc is a
            // refcount bump where cloning the LabelSet was one allocation per
            // label per step.
            found.push((std::sync::Arc::clone(labels), s.clone()));
        }
        Ok(found)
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
                Ok(map_values(v, |x| {
                    if call.name == "clamp_min" {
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
                let v = self.eval(arg, ctx)?;
                let ts_secs = ctx.ts_ns as f64 / 1e9;
                Ok(map_values(v, |_| ts_secs))
            }
            "info" => self.eval_info(call, ctx),
            "sort" | "sort_desc" => {
                let mut v = self.eval(&call.args[0], ctx)?;
                if call.name == "sort" {
                    v.series
                        .sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
                } else {
                    v.series
                        .sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
                }
                Ok(v)
            }
            "sort_by_label" | "sort_by_label_desc" => {
                // Experimental in Prometheus; sorts by label values
                // (string order), remaining labels as tiebreakers.
                let mut v = self.eval(&call.args[0], ctx)?;
                let label = self.eval_string(&call.args[1], ctx)?;
                let key = |ls: &LabelSet| ls.get(&label).map(|s| s.to_string()).unwrap_or_default();
                if call.name == "sort_by_label" {
                    v.series.sort_by_key(|(ls, _)| key(ls));
                } else {
                    v.series.sort_by_key(|(ls, _)| std::cmp::Reverse(key(ls)));
                }
                Ok(v)
            }
            "label_del" => self.eval_label_del(call, ctx),
            // ── Native-histogram family ───────────────────────────────
            // These take a plain (instant) histogram selector; OTLP
            // explicit-bucket histograms map to Prometheus classic-bucket
            // semantics directly.
            "histogram_count" | "histogram_sum" | "histogram_avg" => {
                let Some(Expr::Selector(sel)) = call.args.first() else {
                    return Err(Error::Validation(format!(
                        "{}() requires a histogram selector argument",
                        call.name
                    )));
                };
                let wins = self.hist_selector_windows(sel, ctx)?;
                let out: Vec<(crate::ast::SharedLabels, f64)> = wins
                    .into_iter()
                    .map(|(labels, h)| {
                        let v = match call.name.as_str() {
                            "histogram_count" => h.count as f64,
                            "histogram_sum" => h.sum,
                            _ => {
                                if h.count > 0 {
                                    h.sum / h.count as f64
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
                let Some(Expr::Selector(sel)) = call.args.first() else {
                    return Err(Error::Validation(format!(
                        "{}() requires a histogram selector argument",
                        call.name
                    )));
                };
                let wins = self.hist_selector_windows(sel, ctx)?;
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
                let Some(Expr::Selector(sel)) = call.args.get(2) else {
                    return Err(Error::Validation(
                        "histogram_fraction() requires a histogram selector".into(),
                    ));
                };
                let wins = self.hist_selector_windows(sel, ctx)?;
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
        if v.series.is_empty() {
            if let Expr::Selector(sel) = &call.args[0] {
                // Equality matchers become labels; a name matched with two different
                // values (`job="a",job="b"`) is contradictory and gets no label.
                let mut eq: std::collections::BTreeMap<&str, Option<&str>> =
                    std::collections::BTreeMap::new();
                for m in sel
                    .matchers
                    .iter()
                    .filter(|m| m.op == crate::matcher::MatchOp::Equal)
                {
                    eq.entry(m.name.as_str())
                        .and_modify(|v| {
                            if *v != Some(m.value.as_str()) {
                                *v = None;
                            }
                        })
                        .or_insert(Some(m.value.as_str()));
                }
                let labels = LabelSet::try_from_iter(
                    eq.into_iter()
                        .filter_map(|(k, v)| v.map(|v| (k.to_string(), v.to_string()))),
                )
                .unwrap_or_default();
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
        // Data-label matchers: every matcher of arg 1 except __name__ (those select the info metric).
        let (info_name, data_matchers): (String, Vec<crate::matcher::LabelMatcher>) =
            match call.args.get(1) {
                Some(Expr::Selector(sel)) => {
                    let name = sel
                        .matchers
                        .iter()
                        .find(|m| m.name == "__name__" && m.op == crate::matcher::MatchOp::Equal)
                        .map(|m| m.value.clone())
                        .unwrap_or_else(|| "target_info".to_string());
                    let data = sel
                        .matchers
                        .iter()
                        .filter(|m| m.name != "__name__")
                        .cloned()
                        .collect();
                    (name, data)
                }
                _ => ("target_info".to_string(), Vec::new()),
            };
        // Info series: the newest sample at or before this step, per (instance, job).
        type IdentKey = (Option<String>, Option<String>);
        let mut info_by_ident: std::collections::HashMap<IdentKey, (LabelSet, i64)> =
            std::collections::HashMap::new();
        if let Some(info_series) = self.data.get(&info_name) {
            for (labels, points) in info_series {
                let Some(&(t, _)) = points
                    .iter()
                    .rev()
                    .find(|(t, _)| *t <= ctx.ts_ns && *t > ctx.ts_ns - self.lookback_ns)
                else {
                    continue;
                };
                // A series that fails the selector's data matchers is not an info series (fetchInfoSeries).
                let passes = data_matchers.iter().all(|m| {
                    crate::matcher::evaluate_matchers(std::slice::from_ref(m), labels, &info_name)
                });
                if !passes {
                    continue;
                }
                // Identifying labels: a series with neither instance nor job is never an info match.
                if labels.get("instance").is_none() && labels.get("job").is_none() {
                    continue;
                }
                let key: IdentKey = (
                    labels.get("instance").map(str::to_string),
                    labels.get("job").map(str::to_string),
                );
                let keep = info_by_ident.get(&key).is_none_or(|(_, prev)| t > *prev);
                if keep {
                    info_by_ident.insert(key, ((**labels).clone(), t));
                }
            }
        }
        let data_accepts = |k: &str, v: &str| -> bool {
            let named: Vec<_> = data_matchers
                .iter()
                .filter(|m| m.name == k)
                .cloned()
                .collect();
            named.is_empty()
                || named.iter().all(|m| {
                    crate::matcher::evaluate_matchers(
                        std::slice::from_ref(m),
                        &LabelSet::try_from_iter(vec![(k.to_string(), v.to_string())])
                            .unwrap_or_default(),
                        &info_name,
                    )
                })
        };
        let mut out = Vec::with_capacity(base.series.len());
        for (labels, value) in base.series {
            // A base series with neither instance nor job is not enriched (infoIdentifyingMatcherSets).
            if labels.get("instance").is_none() && labels.get("job").is_none() {
                out.push((labels, value));
                continue;
            }
            let key: IdentKey = (
                labels.get("instance").map(str::to_string),
                labels.get("job").map(str::to_string),
            );
            let Some((info_labels, _)) = info_by_ident.get(&key) else {
                // No info match: drop the base series when a data matcher rejects the empty value.
                let rejects_empty = data_matchers.iter().any(|m| !m.matches(None));
                if rejects_empty {
                    continue;
                }
                out.push((labels, value));
                continue;
            };
            let mut merged = (*labels).clone();
            for (k, v) in info_labels.iter() {
                if matches!(k, "__name__" | "instance" | "job") || labels.get(k).is_some() {
                    continue;
                }
                if !data_matchers.is_empty() && !data_matchers.iter().any(|m| m.name == k) {
                    continue;
                }
                if !data_accepts(k, v) {
                    continue;
                }
                merged = merged.with(k, v);
            }
            out.push((crate::ast::shared_labels(merged), value));
        }
        Ok(InstantVector { series: out })
    }

    fn eval_label_join(&self, call: &CallExpr, ctx: EvalContext) -> Result<InstantVector> {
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
            // Genuinely new labels: clone the existing set, then insert.
            let mut new_labels = (*labels).clone();
            new_labels = new_labels.merge(
                &LabelSet::try_from_iter(vec![(dst.clone(), joined.join(&sep))])
                    .unwrap_or_default(),
            );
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
        if let (Some(hist), Expr::Selector(sel)) = (self.hist_data, vector) {
            // If the referenced name has native histogram samples, prefer them; otherwise fall
            // through to the classic le-bucket path.
            let has_native = sel
                .metric_name
                .as_ref()
                .map(|n| hist.contains_key(n))
                .unwrap_or(false);
            if has_native {
                let wins = self.hist_selector_windows(sel, ctx)?;
                let out: Vec<(crate::ast::SharedLabels, f64)> = wins
                    .into_iter()
                    .filter_map(|(labels, h)| {
                        let v = h.quantile(q);
                        if v.is_nan() {
                            None
                        } else {
                            let labels = match extra {
                                Some((name, phi)) => crate::ast::shared_labels(
                                    labels.with(name, &format_openmetrics_float(phi)),
                                ),
                                None => labels,
                            };
                            Some((labels, v))
                        }
                    })
                    .collect();
                return Ok(InstantVector { series: out });
            }
        }
        let v = self.eval(vector, ctx)?;
        Ok(classic_quantile(v, q, extra))
    }
}

/// Classic `le`-bucket quantile per label group (grouped by all labels except `le`). With `extra`,
/// each output also gets `label=<formatted φ>` (Prometheus FormatOpenMetricsFloat).
fn classic_quantile(v: InstantVector, q: f64, extra: Option<(&str, f64)>) -> InstantVector {
    // Group series by all labels except le; collect (le, value).
    let mut hists: BTreeMap<LabelSet, Vec<(f64, f64)>> = BTreeMap::new();
    for (labels, val) in v.series {
        let le = labels
            .get("le")
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(f64::INFINITY);
        // Drop the `le` bucket label in one pass; the previous
        // merge-per-label loop was O(L² log L) per series per step.
        let rest = labels.filtered(|k, _| k != "le");
        hists.entry(rest).or_default().push((le, val));
    }
    let mut out = Vec::new();
    for (labels, mut buckets) in hists {
        buckets.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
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
    let mut s = if !(-4..6).contains(&exp) {
        let sign = if exp < 0 { '-' } else { '+' };
        format!("{mant}e{sign}{:02}", exp.abs())
    } else {
        format!("{f}")
    };
    if !s.contains('.') && !s.contains('e') {
        s.push_str(".0");
    }
    s
}

/// A destination label name must be non-empty. Rust strings are always valid UTF-8, so
/// the Prometheus UTF-8 rule reduces to this check for names reaching here as `str`.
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
