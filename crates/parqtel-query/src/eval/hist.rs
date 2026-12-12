//! Histogram-valued evaluation for native (custom-bucket) histograms.
//!
//! `InstantVector` carries floats only. The `histogram_*` functions and `histogram_quantile` read
//! their argument through [`Evaluator::eval_hist_expr`], which returns per-series histograms for a
//! selector, `rate`/`increase`/`delta` over a histogram range, and `sum`/`avg` of those. Formulas
//! follow upstream `extrapolatedRate`/`histogramRate` (promql/functions.go) and
//! `FloatHistogram.DetectReset` (model/histogram/float_histogram.go).

use super::Evaluator;
use crate::ast::*;
use parqtel_core::{LabelSet, Result};
use std::collections::BTreeMap;

/// Per-series native histogram points inside one range window.
type HistWindows = Vec<(SharedLabels, Vec<HistSample>)>;
/// `sum`/`avg` groups: group key to the group's labels and member histograms.
type HistGroups = BTreeMap<Vec<(String, String)>, (LabelSet, Vec<HistSample>)>;

impl HistSample {
    /// Upstream `DetectReset` for custom buckets: a lower count, or any bucket that fell.
    fn is_reset_after(&self, prev: &HistSample) -> bool {
        self.count < prev.count
            || self.boundaries != prev.boundaries
            || self.counts.iter().zip(&prev.counts).any(|(c, p)| c < p)
    }

    /// `self + other` bucket by bucket; `None` when the custom bounds differ.
    fn add(&self, other: &HistSample) -> Option<HistSample> {
        if self.boundaries != other.boundaries || self.counts.len() != other.counts.len() {
            return None;
        }
        Some(HistSample {
            timestamp_ns: self.timestamp_ns,
            count: self.count + other.count,
            sum: self.sum + other.sum,
            boundaries: self.boundaries.clone(),
            counts: self.counts.iter().zip(&other.counts).map(|(a, b)| a + b).collect(),
        })
    }

    /// `self - other` bucket by bucket; `None` when the custom bounds differ.
    fn sub(&self, other: &HistSample) -> Option<HistSample> {
        if self.boundaries != other.boundaries || self.counts.len() != other.counts.len() {
            return None;
        }
        Some(HistSample {
            timestamp_ns: self.timestamp_ns,
            count: self.count - other.count,
            sum: self.sum - other.sum,
            boundaries: self.boundaries.clone(),
            counts: self.counts.iter().zip(&other.counts).map(|(a, b)| a - b).collect(),
        })
    }

    fn mul(&self, f: f64) -> HistSample {
        HistSample {
            timestamp_ns: self.timestamp_ns,
            count: self.count * f,
            sum: self.sum * f,
            boundaries: self.boundaries.clone(),
            counts: self.counts.iter().map(|c| c * f).collect(),
        }
    }

    /// Linear interpolation from `self` (at t1) to `next` (at t2) at `t`; a reset restarts from zero.
    fn interpolate(&self, next: &HistSample, t: i64, counter: bool) -> Option<HistSample> {
        let base = if counter && next.is_reset_after(self) { self.mul(0.0) } else { self.clone() };
        let span = (next.timestamp_ns - self.timestamp_ns) as f64;
        let frac = if span > 0.0 { (t - self.timestamp_ns) as f64 / span } else { 0.0 };
        let mut out = base.add(&next.sub(&base)?.mul(frac))?;
        out.timestamp_ns = t;
        Some(out)
    }
}

/// Counter increase across `points`: last - first, plus the pre-reset value at every reset.
fn counter_change(points: &[HistSample], counter: bool) -> Option<HistSample> {
    let first = points.first()?;
    let last = points.last()?;
    // A reset between the first two samples drops the first one (histogramRate): the baseline
    // becomes an empty histogram with the second sample's bounds.
    let mut prev = match points.get(1) {
        Some(second) if counter && second.is_reset_after(first) => second.mul(0.0),
        _ => first.clone(),
    };
    let mut change = last.sub(&prev)?;
    if counter {
        for curr in &points[1..] {
            if curr.is_reset_after(&prev) {
                change = change.add(&prev)?;
            }
            prev = curr.clone();
        }
    }
    Some(change)
}

/// Upstream `extrapolatedRate` for histograms over the window `(start, end]`.
fn extrapolated_hist(points: &[HistSample], start: i64, end: i64, counter: bool, rate: bool) -> Option<HistSample> {
    if points.len() < 2 {
        return None;
    }
    let change = counter_change(points, counter)?;
    let first_t = points[0].timestamp_ns;
    let last_t = points[points.len() - 1].timestamp_ns;
    let sampled = (last_t - first_t) as f64 / 1e9;
    let average = sampled / (points.len() - 1) as f64;
    let threshold = average * 1.1;
    let mut to_start = (first_t - start) as f64 / 1e9;
    let mut to_end = (end - last_t) as f64 / 1e9;
    if to_start >= threshold {
        to_start = average / 2.0;
    }
    if counter && change.count > 0.0 && points[0].count >= 0.0 {
        to_start = to_start.min(sampled * (points[0].count / change.count));
    }
    if to_end >= threshold {
        to_end = average / 2.0;
    }
    let mut factor = if sampled != 0.0 { (sampled + to_start + to_end) / sampled } else { 1.0 };
    if rate {
        factor /= (end - start) as f64 / 1e9;
    }
    Some(change.mul(factor))
}

/// `smoothed`: interpolate both window edges, then sum the in-window changes (no extrapolation).
fn smoothed_hist(points: &[HistSample], start: i64, end: i64, counter: bool, rate: bool) -> Option<HistSample> {
    let after_start = points.iter().position(|p| p.timestamp_ns > start)?;
    let last_in = points.iter().rposition(|p| p.timestamp_ns <= end)?;
    if last_in < after_start {
        return None;
    }
    let left = match after_start.checked_sub(1) {
        Some(b) if points[b].timestamp_ns != start => points[b].interpolate(&points[after_start], start, counter)?,
        Some(b) => points[b].clone(),
        None => {
            let mut p = points[after_start].clone();
            p.timestamp_ns = start;
            p
        }
    };
    let right = match points.get(last_in + 1) {
        Some(next) if points[last_in].timestamp_ns != end => points[last_in].interpolate(next, end, counter)?,
        _ => {
            let mut p = points[last_in].clone();
            p.timestamp_ns = end;
            p
        }
    };
    let mut seq = vec![left];
    seq.extend(points[after_start..=last_in].iter().filter(|p| p.timestamp_ns < end).cloned());
    seq.push(right);
    let change = counter_change(&seq, counter)?;
    Some(if rate { change.mul(1e9 / (end - start) as f64) } else { change })
}

impl<'a> Evaluator<'a> {
    /// Histogram-valued result of `expr`, or `None` when `expr` has no histogram form (the caller
    /// then uses the float path). Each entry is one series.
    pub(super) fn eval_hist_expr(
        &self,
        expr: &Expr,
        ctx: EvalContext,
    ) -> Result<Option<Vec<(SharedLabels, HistSample)>>> {
        match expr {
            Expr::Paren(e) => self.eval_hist_expr(e, ctx),
            Expr::Selector(sel) => {
                if self.hist_names(sel).is_empty() {
                    return Ok(None);
                }
                Ok(Some(self.hist_selector_windows(sel, ctx)?))
            }
            Expr::Call(c) if matches!(c.name.as_str(), "rate" | "increase" | "delta") => {
                let Some(Expr::Range(r)) = c.args.first() else { return Ok(None) };
                let Some(windows) = self.hist_range_windows(r, ctx)? else { return Ok(None) };
                let ctx = ctx.at(self.resolve_at(r.at_ns, ctx.ts_ns));
                let end = ctx.ts_ns - ctx.offset_ns - r.offset_ns.ns()?;
                let start = end - r.range_ns.ns()?;
                let counter = c.name != "delta";
                let rate = c.name == "rate";
                let smoothed = r.modifier == Some(RangeModifier::Smoothed);
                Ok(Some(
                    windows
                        .into_iter()
                        .filter_map(|(labels, points)| {
                            let h = if smoothed {
                                smoothed_hist(&points, start, end, counter, rate)
                            } else {
                                let inside: Vec<HistSample> =
                                    points.into_iter().filter(|p| p.timestamp_ns > start && p.timestamp_ns <= end).collect();
                                extrapolated_hist(&inside, start, end, counter, rate)
                            }?;
                            // Prometheus drops the metric name from rate/increase/delta results.
                            Some((shared_labels(labels.filtered(|k, _| k != "__name__")), h))
                        })
                        .collect(),
                ))
            }
            Expr::Aggregation(a) if matches!(a.op, AggregationOp::Sum | AggregationOp::Avg) => {
                let Some(inner) = self.eval_hist_expr(&a.expr, ctx)? else { return Ok(None) };
                let mut groups: HistGroups = BTreeMap::new();
                for (labels, h) in inner {
                    let key_labels = group_labels(&labels, &a.grouping);
                    let key: Vec<(String, String)> =
                        key_labels.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
                    groups.entry(key).or_insert_with(|| (key_labels, Vec::new())).1.push(h);
                }
                let mut out = Vec::new();
                for (_, (labels, members)) in groups {
                    let mut iter = members.iter();
                    let Some(first) = iter.next() else { continue };
                    // Histograms with different custom bounds cannot be summed; upstream drops them.
                    let Some(total) = iter.try_fold(first.clone(), |acc, h| acc.add(h)) else { continue };
                    let total = if a.op == AggregationOp::Avg { total.mul(1.0 / members.len() as f64) } else { total };
                    out.push((shared_labels(labels), total));
                }
                Ok(Some(out))
            }
            _ => Ok(None),
        }
    }

    /// Native histogram points per series inside a range selector's window, or `None` when the
    /// range does not select native histograms.
    pub(super) fn hist_range_windows(
        &self,
        r: &RangeExpr,
        ctx: EvalContext,
    ) -> Result<Option<HistWindows>> {
        let Expr::Selector(sel) = &*r.expr else { return Ok(None) };
        if r.step_ns.is_some() || self.hist_names(sel).is_empty() {
            return Ok(None);
        }
        let Some(hist) = self.hist_data else { return Ok(None) };
        let ctx = ctx.at(self.resolve_at(r.at_ns, ctx.ts_ns));
        let end = ctx.ts_ns - ctx.offset_ns - r.offset_ns.ns()?;
        // `smoothed` reads one lookback either side so both edges can be interpolated.
        let (back, fwd) = if r.modifier == Some(RangeModifier::Smoothed) {
            (self.lookback_ns, self.lookback_ns)
        } else {
            (0, 0)
        };
        let start = end - r.range_ns.ns()? - back;
        let end = end + fwd;
        let mut out = Vec::new();
        for name in self.hist_names(sel) {
            let Some(series) = hist.get(&name) else { continue };
            let kept = self.kept_series(sel, &name);
            for (labels, samples) in series {
                if !Self::selects(sel, kept, labels, &name) {
                    continue;
                }
                let lo = samples.partition_point(|s| s.timestamp_ns <= start);
                let hi = samples.partition_point(|s| s.timestamp_ns <= end);
                if lo < hi {
                    let labels = shared_labels(labels.with("__name__", &name));
                    out.push((labels, samples[lo..hi].to_vec()));
                }
            }
        }
        Ok(Some(out))
    }

    /// `resets()` over a native histogram range: the number of counter resets in the window.
    pub(super) fn hist_resets(&self, r: &RangeExpr, ctx: EvalContext) -> Result<Option<InstantVector>> {
        let Some(windows) = self.hist_range_windows(r, ctx)? else { return Ok(None) };
        let series = windows
            .into_iter()
            .map(|(labels, points)| {
                let n = points.windows(2).filter(|w| w[1].is_reset_after(&w[0])).count() as f64;
                (shared_labels(labels.filtered(|k, _| k != "__name__")), n)
            })
            .collect();
        Ok(Some(InstantVector { series }))
    }
}

/// Group labels for `sum`/`avg`, matching the float aggregation: `by` keeps the listed labels,
/// `without` drops them and the metric name, no grouping keeps none.
fn group_labels(labels: &LabelSet, grouping: &Grouping) -> LabelSet {
    match grouping {
        Grouping::None => LabelSet::default(),
        Grouping::By(list) => LabelSet::try_from_iter(
            list.iter().filter_map(|l| labels.get(l).map(|v| (l.clone(), v.to_string()))),
        )
        .unwrap_or_default(),
        Grouping::Without(list) => labels.filtered(|k, _| k != "__name__" && !list.iter().any(|l| l == k)),
    }
}
