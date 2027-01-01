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
/// One series' samples for `resets`: timestamp, histogram (`None` for a float), float value.
type MixedPoints = Vec<(i64, Option<HistSample>, f64)>;

impl HistSample {
    /// Upstream `DetectReset`: a lower count, a switch between custom and exponential buckets, or
    /// any bucket that fell.
    fn is_reset_after(&self, prev: &HistSample) -> bool {
        if self.count < prev.count {
            return true;
        }
        match (&self.exp, &prev.exp) {
            (Some(curr), Some(prev)) => curr.is_reset_after(prev),
            (None, None) => {
                self.boundaries != prev.boundaries
                    || self.counts.iter().zip(&prev.counts).any(|(c, p)| c < p)
            }
            _ => true,
        }
    }

    /// Upstream `FloatHistogram.Equals` on compacted histograms: same count, sum, schema, zero
    /// bucket and populated buckets (bit-equal floats, so NaN equals NaN).
    pub(super) fn same_as(&self, other: &HistSample) -> bool {
        let bits = |a: f64, b: f64| a.to_bits() == b.to_bits();
        let side = |a: &std::collections::BTreeMap<i32, f64>,
                    b: &std::collections::BTreeMap<i32, f64>| {
            let pop = |m: &std::collections::BTreeMap<i32, f64>| -> Vec<(i32, u64)> {
                m.iter()
                    .filter(|(_, c)| **c != 0.0)
                    .map(|(i, c)| (*i, c.to_bits()))
                    .collect()
            };
            pop(a) == pop(b)
        };
        if !bits(self.count, other.count) || !bits(self.sum, other.sum) {
            return false;
        }
        match (&self.exp, &other.exp) {
            (Some(a), Some(b)) => {
                a.schema == b.schema
                    && bits(a.zero_threshold, b.zero_threshold)
                    && bits(a.zero_count, b.zero_count)
                    && side(&a.positive, &b.positive)
                    && side(&a.negative, &b.negative)
            }
            (None, None) => {
                self.boundaries == other.boundaries
                    && self.counts.len() == other.counts.len()
                    && self
                        .counts
                        .iter()
                        .zip(&other.counts)
                        .all(|(a, b)| bits(*a, *b))
            }
            _ => false,
        }
    }

    /// Upstream `FloatHistogram.String`, used as the `count_values` label: count and sum, then the
    /// populated buckets in ascending order, `[lo,hi):n` for negative, `[-zt,zt]:n` for the zero
    /// bucket, `(lo,hi]:n` for positive and custom buckets (the first custom one `[lo,hi]`).
    pub(super) fn display(&self) -> String {
        use super::calls::go_g;
        let mut out = format!("{{count:{}, sum:{}", go_g(self.count), go_g(self.sum));
        match &self.exp {
            Some(e) => {
                let b = |i: i32| crate::native_hist::bound(i, e.schema);
                for (&i, &c) in e.negative.iter().rev().filter(|(_, c)| **c != 0.0) {
                    out += &format!(", [{},{}):{}", go_g(-b(i)), go_g(-b(i - 1)), go_g(c));
                }
                if e.zero_count != 0.0 {
                    let zt = e.zero_threshold;
                    out += &format!(", [{},{}]:{}", go_g(-zt), go_g(zt), go_g(e.zero_count));
                }
                for (&i, &c) in e.positive.iter().filter(|(_, c)| **c != 0.0) {
                    out += &format!(", ({},{}]:{}", go_g(b(i - 1)), go_g(b(i)), go_g(c));
                }
            }
            None => {
                for (i, &c) in self.counts.iter().enumerate().filter(|(_, c)| **c != 0.0) {
                    let lo = if i == 0 {
                        f64::NEG_INFINITY
                    } else {
                        self.boundaries[i - 1]
                    };
                    let hi = self.boundaries.get(i).copied().unwrap_or(f64::INFINITY);
                    // Bucket.String: the first custom bucket is lower-inclusive (generic.go:241).
                    let open = if i == 0 { '[' } else { '(' };
                    out += &format!(", {open}{},{}]:{}", go_g(lo), go_g(hi), go_g(c));
                }
            }
        }
        out.push('}');
        out
    }

    /// `self </ rhs` (upper) or `self >/ rhs` (FloatHistogram.TrimBuckets).
    pub(super) fn trim(&self, rhs: f64, upper: bool) -> HistSample {
        let mut out = self.clone();
        let totals = match &self.exp {
            Some(e) => {
                let (trimmed, totals) = e.trim(rhs, upper);
                out.exp = Some(Box::new(trimmed));
                totals
            }
            None => {
                let (kept, totals) =
                    crate::native_hist::custom_trim(&self.boundaries, &self.counts, rhs, upper);
                out.counts = kept;
                totals
            }
        };
        if let Some((count, sum)) = totals {
            out.count = count;
            out.sum = sum;
        }
        out
    }

    /// Exponential `self ± other`; `None` when either side uses custom buckets (upstream drops the
    /// mix with an annotation).
    fn combine_exp(&self, other: &HistSample, negate: bool) -> Option<HistSample> {
        let (a, b) = (self.exp.as_ref()?, other.exp.as_ref()?);
        let sign = if negate { -1.0 } else { 1.0 };
        Some(HistSample {
            timestamp_ns: self.timestamp_ns,
            count: self.count + sign * other.count,
            sum: self.sum + sign * other.sum,
            boundaries: Vec::new(),
            counts: Vec::new(),
            exp: Some(Box::new(a.combine(b, negate))),
        })
    }

    /// `self + other` bucket by bucket; `None` when the custom bounds differ.
    fn add(&self, other: &HistSample) -> Option<HistSample> {
        if self.exp.is_some() || other.exp.is_some() {
            return self.combine_exp(other, false);
        }
        if self.boundaries != other.boundaries || self.counts.len() != other.counts.len() {
            return None;
        }
        Some(HistSample {
            timestamp_ns: self.timestamp_ns,
            count: self.count + other.count,
            sum: self.sum + other.sum,
            boundaries: self.boundaries.clone(),
            counts: self
                .counts
                .iter()
                .zip(&other.counts)
                .map(|(a, b)| a + b)
                .collect(),
            exp: None,
        })
    }

    /// `self - other` bucket by bucket; `None` when the custom bounds differ.
    fn sub(&self, other: &HistSample) -> Option<HistSample> {
        if self.exp.is_some() || other.exp.is_some() {
            return self.combine_exp(other, true);
        }
        if self.boundaries != other.boundaries || self.counts.len() != other.counts.len() {
            return None;
        }
        Some(HistSample {
            timestamp_ns: self.timestamp_ns,
            count: self.count - other.count,
            sum: self.sum - other.sum,
            boundaries: self.boundaries.clone(),
            counts: self
                .counts
                .iter()
                .zip(&other.counts)
                .map(|(a, b)| a - b)
                .collect(),
            exp: None,
        })
    }

    fn mul(&self, f: f64) -> HistSample {
        HistSample {
            timestamp_ns: self.timestamp_ns,
            count: self.count * f,
            sum: self.sum * f,
            boundaries: self.boundaries.clone(),
            counts: self.counts.iter().map(|c| c * f).collect(),
            exp: self.exp.as_ref().map(|e| Box::new(e.scale(f))),
        }
    }

    /// FloatHistogram.Div: every count and the sum divided by `d`; dividing by zero drops all
    /// buckets (the zero bucket, count and sum still divide).
    fn div(&self, d: f64) -> HistSample {
        let keep = |c: &f64| if d == 0.0 { 0.0 } else { c / d };
        let mut out = HistSample {
            timestamp_ns: self.timestamp_ns,
            count: self.count / d,
            sum: self.sum / d,
            boundaries: self.boundaries.clone(),
            counts: self.counts.iter().map(keep).collect(),
            exp: self.exp.clone(),
        };
        if let Some(e) = out.exp.as_mut() {
            e.zero_count /= d;
            if d == 0.0 {
                e.positive.clear();
                e.negative.clear();
            } else {
                e.positive.values_mut().for_each(|c| *c /= d);
                e.negative.values_mut().for_each(|c| *c /= d);
            }
        }
        out
    }

    /// Linear interpolation from `self` (at t1) to `next` (at t2) at `t`; a reset restarts from zero.
    pub(super) fn interpolate(
        &self,
        next: &HistSample,
        t: i64,
        counter: bool,
    ) -> Option<HistSample> {
        let base = if counter && next.is_reset_after(self) {
            self.mul(0.0)
        } else {
            self.clone()
        };
        let span = (next.timestamp_ns - self.timestamp_ns) as f64;
        let frac = if span > 0.0 {
            (t - self.timestamp_ns) as f64 / span
        } else {
            0.0
        };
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
fn extrapolated_hist(
    points: &[HistSample],
    start: i64,
    end: i64,
    counter: bool,
    rate: bool,
) -> Option<HistSample> {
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
    let mut factor = if sampled != 0.0 {
        (sampled + to_start + to_end) / sampled
    } else {
        1.0
    };
    if rate {
        factor /= (end - start) as f64 / 1e9;
    }
    Some(change.mul(factor))
}

/// `smoothed`: interpolate both window edges, then sum the in-window changes (no extrapolation).
fn smoothed_hist(
    points: &[HistSample],
    start: i64,
    end: i64,
    counter: bool,
    rate: bool,
) -> Option<HistSample> {
    let after_start = points.iter().position(|p| p.timestamp_ns > start)?;
    let last_in = points.iter().rposition(|p| p.timestamp_ns <= end)?;
    if last_in < after_start {
        return None;
    }
    let left = match after_start.checked_sub(1) {
        Some(b) if points[b].timestamp_ns != start => {
            points[b].interpolate(&points[after_start], start, counter)?
        }
        Some(b) => points[b].clone(),
        None => {
            let mut p = points[after_start].clone();
            p.timestamp_ns = start;
            p
        }
    };
    let right = match points.get(last_in + 1) {
        Some(next) if points[last_in].timestamp_ns != end => {
            points[last_in].interpolate(next, end, counter)?
        }
        _ => {
            let mut p = points[last_in].clone();
            p.timestamp_ns = end;
            p
        }
    };
    let mut seq = vec![left];
    seq.extend(
        points[after_start..=last_in]
            .iter()
            .filter(|p| p.timestamp_ns < end)
            .cloned(),
    );
    seq.push(right);
    let change = counter_change(&seq, counter)?;
    Some(if rate {
        change.mul(1e9 / (end - start) as f64)
    } else {
        change
    })
}

/// `anchored` (extendedHistogramRate without smoothing): the left edge is the newest sample at or
/// before the range start (the first sample when none is), the right edge the last sample at or
/// before the end; the change between them is corrected for resets, with no extrapolation.
fn anchored_hist(
    points: &[HistSample],
    start: i64,
    end: i64,
    counter: bool,
    rate: bool,
) -> Option<HistSample> {
    let last = points.iter().rposition(|p| p.timestamp_ns <= end)?;
    if points[last].timestamp_ns <= start {
        return None;
    }
    let first = points[..last]
        .iter()
        .rposition(|p| p.timestamp_ns <= start)
        .unwrap_or(0);
    let left = &points[first];
    let right = &points[last];
    let mut change = right.sub(left)?;
    if counter {
        // correctForCounterResetsHistogram: every reset adds the value before it.
        let mut prev = left;
        for p in &points[first + 1..=last] {
            if p.is_reset_after(prev) {
                change = change.add(prev)?;
            }
            prev = p;
        }
    }
    Some(if rate {
        change.mul(1e9 / (end - start) as f64)
    } else {
        change
    })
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
                // Prometheus carries `__name__` on a selected series; a histogram's stored labels do not, so stamp
                // the metric each was read from (a hash or a name-keyed match sees the same labels as for floats).
                Ok(Some(
                    self.hist_selector_windows_named(sel, ctx)?
                        .into_iter()
                        .map(|(name, labels, h)| {
                            let labels = if labels.get("__name__").is_none() {
                                shared_labels(labels.with("__name__", &name))
                            } else {
                                labels
                            };
                            (labels, h)
                        })
                        .collect(),
                ))
            }
            Expr::Call(c) if matches!(c.name.as_str(), "rate" | "increase" | "delta") => {
                let Some(Expr::Range(r)) = c.args.first() else {
                    return Ok(None);
                };
                let ctx = self.range_ctx(r, ctx)?;
                let Some(windows) = self.hist_range_windows(r, ctx)? else {
                    return Ok(None);
                };
                let end = ctx.ts_ns - ctx.offset_ns;
                let start = end - r.range_ns.ns()?;
                let counter = c.name != "delta";
                let rate = c.name == "rate";
                let smoothed = r.modifier == Some(RangeModifier::Smoothed);
                let anchored = r.modifier == Some(RangeModifier::Anchored);
                Ok(Some(
                    windows
                        .into_iter()
                        .filter_map(|(labels, points)| {
                            let h = if smoothed {
                                smoothed_hist(&points, start, end, counter, rate)
                            } else if anchored {
                                anchored_hist(&points, start, end, counter, rate)
                            } else {
                                let inside: Vec<HistSample> = points
                                    .into_iter()
                                    .filter(|p| p.timestamp_ns > start && p.timestamp_ns <= end)
                                    .collect();
                                extrapolated_hist(&inside, start, end, counter, rate)
                            }?;
                            // Prometheus drops the metric name from rate/increase/delta results.
                            Some((shared_labels(labels.filtered(|k, _| k != "__name__")), h))
                        })
                        .collect(),
                ))
            }
            // Histogram `_over_time` (functions.go funcLast/First/Sum/AvgOverTime): a series with only
            // histogram samples in the window yields a histogram. Floats in the same window make
            // sum/avg return nothing upstream; here the float channel is separate, so a series with
            // floats simply has no histogram window.
            Expr::Call(c)
                if matches!(
                    c.name.as_str(),
                    "last_over_time" | "first_over_time" | "sum_over_time" | "avg_over_time"
                ) =>
            {
                let Some(Expr::Range(r)) = c.args.first() else {
                    return Ok(None);
                };
                let ctx = self.range_ctx(r, ctx)?;
                let Some(windows) = self.hist_range_windows(r, ctx)? else {
                    return Ok(None);
                };
                let name = c.name.as_str();
                Ok(Some(
                    windows
                        .into_iter()
                        .filter_map(|(labels, points)| {
                            let h = match name {
                                "last_over_time" => points.last().cloned(),
                                "first_over_time" => points.first().cloned(),
                                _ => {
                                    let mut it = points.iter();
                                    let first = it.next()?.clone();
                                    let total = it.try_fold(first, |acc, h| acc.add(h))?;
                                    Some(if name == "avg_over_time" {
                                        total.mul(1.0 / points.len() as f64)
                                    } else {
                                        total
                                    })
                                }
                            }?;
                            // last/first keep the metric name; sum/avg drop it (functions.go).
                            let labels = if matches!(name, "last_over_time" | "first_over_time") {
                                labels
                            } else {
                                shared_labels(labels.filtered(|k, _| k != "__name__"))
                            };
                            Some((labels, h))
                        })
                        .collect(),
                ))
            }
            Expr::Aggregation(a) if matches!(a.op, AggregationOp::Sum | AggregationOp::Avg) => {
                let Some(inner) = self.eval_hist_expr(&a.expr, ctx)? else {
                    return Ok(None);
                };
                // A group that also holds a float sample is skipped on both sides (engine.go
                // aggregation: hasFloat && hasHistogram).
                let floats: std::collections::HashSet<Vec<(String, String)>> = self
                    .eval(&a.expr, ctx)?
                    .series
                    .iter()
                    .map(|(labels, _)| {
                        group_labels(labels, &a.grouping)
                            .iter()
                            .map(|(k, v)| (k.to_string(), v.to_string()))
                            .collect()
                    })
                    .collect();
                let mut groups: HistGroups = BTreeMap::new();
                for (labels, h) in inner {
                    let key_labels = group_labels(&labels, &a.grouping);
                    let key: Vec<(String, String)> = key_labels
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect();
                    groups
                        .entry(key)
                        .or_insert_with(|| (key_labels, Vec::new()))
                        .1
                        .push(h);
                }
                let mut out = Vec::new();
                for (key, (labels, members)) in groups {
                    if floats.contains(&key) {
                        continue;
                    }
                    let mut iter = members.iter();
                    let Some(first) = iter.next() else { continue };
                    // Histograms with different custom bounds cannot be summed; upstream drops them.
                    let Some(total) = iter.try_fold(first.clone(), |acc, h| acc.add(h)) else {
                        continue;
                    };
                    let total = if a.op == AggregationOp::Avg {
                        total.mul(1.0 / members.len() as f64)
                    } else {
                        total
                    };
                    out.push((shared_labels(labels), total));
                }
                Ok(Some(out))
            }
            // `a and b`, `a unless b`: the left histograms whose match key the right side has (or
            // lacks), floats or histograms on the right alike.
            Expr::Binary(b) if matches!(b.op, BinaryOp::And | BinaryOp::Unless) => {
                let Some(left) = self.eval_hist_expr(&b.lhs, ctx)? else {
                    return Ok(None);
                };
                let vm = b
                    .matching
                    .as_ref()
                    .map_or(VectorMatch::All, |(vm, _)| vm.clone());
                let mut keys: std::collections::HashSet<Vec<(String, String)>> = self
                    .eval(&b.rhs, ctx)?
                    .series
                    .iter()
                    .map(|(l, _)| super::binary::match_key(&vm, l))
                    .collect();
                if let Some(rh) = self.eval_hist_expr(&b.rhs, ctx)? {
                    keys.extend(rh.iter().map(|(l, _)| super::binary::match_key(&vm, l)));
                }
                let keep = b.op == BinaryOp::And;
                Ok(Some(
                    left.into_iter()
                        .filter(|(l, _)| keys.contains(&super::binary::match_key(&vm, l)) == keep)
                        .collect(),
                ))
            }
            // `a or b`: every left histogram, plus the right histograms whose match key the left side has
            // neither as a float nor as a histogram (engine.go VectorOr).
            Expr::Binary(b) if b.op == BinaryOp::Or => {
                let left = self.eval_hist_expr(&b.lhs, ctx)?.unwrap_or_default();
                let Some(right) = self.eval_hist_expr(&b.rhs, ctx)? else {
                    return Ok(if left.is_empty() { None } else { Some(left) });
                };
                let vm = b
                    .matching
                    .as_ref()
                    .map_or(VectorMatch::All, |(vm, _)| vm.clone());
                let mut keys: std::collections::HashSet<Vec<(String, String)>> = self
                    .eval(&b.lhs, ctx)?
                    .series
                    .iter()
                    .map(|(l, _)| super::binary::match_key(&vm, l))
                    .collect();
                keys.extend(left.iter().map(|(l, _)| super::binary::match_key(&vm, l)));
                let mut out = left;
                out.extend(
                    right
                        .into_iter()
                        .filter(|(l, _)| !keys.contains(&super::binary::match_key(&vm, l))),
                );
                Ok(Some(out))
            }
            // `a == b`, `a != b` between histograms: keep the left histogram when the matched right
            // one is (un)equal (engine.go vectorElemBinop EQLC/NEQ, Equals on compacted histograms).
            Expr::Binary(b) if matches!(b.op, BinaryOp::Eq | BinaryOp::Ne) && !b.return_bool => {
                let (Some(left), Some(right)) = (
                    self.eval_hist_expr(&b.lhs, ctx)?,
                    self.eval_hist_expr(&b.rhs, ctx)?,
                ) else {
                    return Ok(None);
                };
                let vm = b
                    .matching
                    .as_ref()
                    .map_or(VectorMatch::All, |(vm, _)| vm.clone());
                let by_key: std::collections::HashMap<_, _> = right
                    .iter()
                    .map(|(l, h)| (super::binary::match_key(&vm, l), h))
                    .collect();
                let want_equal = b.op == BinaryOp::Eq;
                Ok(Some(
                    left.into_iter()
                        .filter(|(l, h)| {
                            by_key
                                .get(&super::binary::match_key(&vm, l))
                                .is_some_and(|r| h.same_as(r) == want_equal)
                        })
                        // A comparison result keeps the left labels without the metric name.
                        .map(|(l, h)| (shared_labels(l.filtered(|k, _| k != "__name__")), h))
                        .collect(),
                ))
            }
            // `h * s`, `s * h`, `h / s` (engine.go vectorElemBinop: Mul/Div by a float). The result
            // changes the metric's schema, so the name goes.
            Expr::Binary(b)
                if matches!(b.op, BinaryOp::Mul | BinaryOp::Div) && b.matching.is_none() =>
            {
                let (hist_side, scalar_side, hist_left) = if super::binary::is_scalar(&b.rhs) {
                    (&b.lhs, &b.rhs, true)
                } else if b.op == BinaryOp::Mul && super::binary::is_scalar(&b.lhs) {
                    (&b.rhs, &b.lhs, false)
                } else {
                    return Ok(None);
                };
                let Some(inner) = self.eval_hist_expr(hist_side, ctx)? else {
                    return Ok(None);
                };
                let f = self.eval_scalar(scalar_side, ctx)?;
                let divide = b.op == BinaryOp::Div && hist_left;
                Ok(Some(
                    inner
                        .into_iter()
                        .map(|(l, h)| {
                            let h = if divide { h.div(f) } else { h.mul(f) };
                            (shared_labels(l.filtered(|k, _| k != "__name__")), h)
                        })
                        .collect(),
                ))
            }
            // `h </ x`, `h >/ x`: trim each histogram at the scalar (FloatHistogram.TrimBuckets).
            Expr::Binary(b) if matches!(b.op, BinaryOp::TrimUpper | BinaryOp::TrimLower) => {
                let Some(inner) = self.eval_hist_expr(&b.lhs, ctx)? else {
                    return Ok(None);
                };
                let rhs = self.eval_scalar(&b.rhs, ctx)?;
                let upper = b.op == BinaryOp::TrimUpper;
                Ok(Some(
                    inner
                        .into_iter()
                        .map(|(labels, h)| (labels, h.trim(rhs, upper)))
                        .collect(),
                ))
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
        if let Some(step) = &r.step_ns {
            return self.hist_subquery_windows(r, step.ns()?, ctx);
        }
        let Expr::Selector(sel) = &*r.expr else {
            return Ok(None);
        };
        if self.hist_names(sel).is_empty() {
            return Ok(None);
        }
        let Some(hist) = self.hist_data else {
            return Ok(None);
        };
        // Like eval_range_windows, `ctx` already carries the range's offset and `@` (the caller folds
        // them in, as eval_call does).
        let end = ctx.ts_ns - ctx.offset_ns;
        // `anchored` reads back one lookback; `smoothed` reads one lookback either side so both edges
        // can be interpolated (as `eval_range_windows`).
        let (back, fwd) = match r.modifier {
            Some(RangeModifier::Anchored) => (self.lookback_ns, 0),
            Some(RangeModifier::Smoothed) => (self.lookback_ns, self.lookback_ns),
            None => (0, 0),
        };
        let start = end - r.range_ns.ns()? - back;
        let end = end + fwd;
        let mut out = Vec::new();
        for name in self.hist_names(sel) {
            let Some(series) = hist.get(&name) else {
                continue;
            };
            for (labels, samples) in series {
                if !crate::matcher::evaluate_matchers(&sel.matchers, labels, &name) {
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

    /// `ctx` with a range argument's `@` and offset applied, as eval_call does for range functions.
    fn range_ctx(&self, r: &RangeExpr, ctx: EvalContext) -> Result<EvalContext> {
        let ctx = ctx.at(self.resolve_at(r.at_ns, ctx.ts_ns));
        Ok(EvalContext {
            offset_ns: ctx.offset_ns + r.offset_ns.ns()?,
            ..ctx
        })
    }

    /// A subquery over a histogram-valued expression: the inner expression's histograms at each
    /// sub-step, aligned to multiples of the step like the float subquery (eval_range_windows).
    fn hist_subquery_windows(
        &self,
        r: &RangeExpr,
        step: i64,
        ctx: EvalContext,
    ) -> Result<Option<HistWindows>> {
        let pinned = self.resolve_at(r.at_ns, ctx.ts_ns).unwrap_or(ctx.ts_ns);
        let window_end = pinned - ctx.offset_ns;
        let window_start = window_end - r.range_ns.ns()?;
        let mut sub_ctx = ctx;
        sub_ctx.subquery_step_ns = Some(step);
        sub_ctx.offset_ns = 0;
        let mut order: Vec<u64> = Vec::new();
        let mut by_fp: std::collections::HashMap<u64, (SharedLabels, Vec<HistSample>)> =
            std::collections::HashMap::new();
        let mut any = false;
        let mut ts = (window_start.div_euclid(step) + 1) * step;
        while ts <= window_end {
            sub_ctx.ts_ns = ts;
            if let Some(step_hists) = self.eval_hist_expr(&r.expr, sub_ctx)? {
                any = true;
                for (labels, mut h) in step_hists {
                    h.timestamp_ns = ts;
                    let fp = labels.fingerprint();
                    by_fp
                        .entry(fp)
                        .or_insert_with(|| {
                            order.push(fp);
                            (labels, Vec::new())
                        })
                        .1
                        .push(h);
                }
            }
            ts += step;
        }
        if !any {
            return Ok(None);
        }
        Ok(Some(
            order
                .into_iter()
                .filter_map(|fp| by_fp.remove(&fp))
                .collect(),
        ))
    }

    /// `resets()` or `changes()` when the range selects native histograms (upstream `funcResets`, `funcChanges`). A labelset can
    /// hold float and histogram samples, so per series both are walked in timestamp order: a float
    /// that falls, a histogram reset, or a switch between float and histogram each count once.
    /// `None` when the range has no native histograms; the float path then answers alone.
    /// `changes()` shares the walk (funcChanges): a float that changes value (NaN to NaN is no
    /// change), a histogram that differs from the previous one, or a switch of kind.
    pub(super) fn hist_transitions(
        &self,
        r: &RangeExpr,
        ctx: EvalContext,
        changes: bool,
    ) -> Result<Option<InstantVector>> {
        let Some(hists) = self.hist_range_windows(r, ctx)? else {
            return Ok(None);
        };
        let floats = self.eval_range_windows(r, ctx)?;
        let pinned = ctx.at(self.resolve_at(r.at_ns, ctx.ts_ns));
        let range_start = pinned.ts_ns - pinned.offset_ns - r.range_ns.ns()?;
        let anchored = r.modifier == Some(RangeModifier::Anchored);
        let key = |l: &SharedLabels| l.filtered(|k, _| k != "__name__").fingerprint();
        // Float and histogram samples of one series, merged by timestamp.
        let mut merged: BTreeMap<u64, (SharedLabels, MixedPoints)> = BTreeMap::new();
        for (labels, samples) in floats {
            let e = merged
                .entry(key(&labels))
                .or_insert_with(|| (labels.clone(), Vec::new()));
            e.1.extend(samples.iter().map(|s| (s.timestamp_ns, None, s.value)));
        }
        for (labels, samples) in hists {
            let e = merged
                .entry(key(&labels))
                .or_insert_with(|| (labels.clone(), Vec::new()));
            e.1.extend(samples.into_iter().map(|h| (h.timestamp_ns, Some(h), 0.0)));
        }
        let mut series = Vec::new();
        for (_, (labels, mut points)) in merged {
            points.sort_by_key(|p| p.0);
            if anchored {
                // pickFirstSampleIndices: start from the newest sample at or before the range start;
                // with nothing strictly after it there is no result.
                let boundary = points.partition_point(|p| p.0 <= range_start);
                if boundary == points.len() {
                    continue;
                }
                points.drain(..boundary.saturating_sub(1));
            }
            let n = points
                .windows(2)
                .filter(|w| match (&w[0].1, &w[1].1) {
                    (None, None) if changes => {
                        w[1].2 != w[0].2 && !(w[1].2.is_nan() && w[0].2.is_nan())
                    }
                    (None, None) => w[1].2 < w[0].2,
                    (Some(prev), Some(curr)) if changes => !curr.same_as(prev),
                    (Some(prev), Some(curr)) => curr.is_reset_after(prev),
                    _ => true,
                })
                .count() as f64;
            series.push((shared_labels(labels.filtered(|k, _| k != "__name__")), n));
        }
        Ok(Some(InstantVector { series }))
    }
}

/// Group labels for `sum`/`avg`, matching the float aggregation: `by` keeps the listed labels,
/// `without` drops them and the metric name, no grouping keeps none.
fn group_labels(labels: &LabelSet, grouping: &Grouping) -> LabelSet {
    match grouping {
        Grouping::None => LabelSet::default(),
        Grouping::By(list) => LabelSet::try_from_iter(
            list.iter()
                .filter_map(|l| labels.get(l).map(|v| (l.clone(), v.to_string()))),
        )
        .unwrap_or_default(),
        Grouping::Without(list) => {
            labels.filtered(|k, _| k != "__name__" && !list.iter().any(|l| l == k))
        }
    }
}
