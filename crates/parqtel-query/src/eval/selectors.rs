//! Instant and range selector evaluation.

use super::Evaluator;
use crate::ast::*;
use parqtel_core::{Error, Result};

#[cfg(test)]
thread_local! {
    static SELECTOR_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The newest sample a series' rollup buckets can show at or before `at`, with
/// the width of its bucket: a bucket keeps only its first and last sample.
/// Prometheus's stale marker (`model/value` `StaleNaN`): a NaN with this exact bit pattern ends a
/// series at its timestamp. Remote-write keeps these bits, so the lookback sees them unchanged.
pub(super) fn is_stale(v: f64) -> bool {
    v.to_bits() == 0x7ff0_0000_0000_0002
}

/// How many of `points` are at or before `at`, searching outwards from `hint`.
fn seek(points: &[(i64, f64)], hint: usize, at: i64) -> usize {
    let mut low = hint.min(points.len());
    if low > 0 && points[low - 1].0 > at {
        return points[..low].partition_point(|(t, _)| *t <= at);
    }
    let mut step = 1;
    while points.get(low + step - 1).is_some_and(|(t, _)| *t <= at) {
        low += step;
        step *= 2;
    }
    let high = points.len().min(low + step);
    low + points[low..high].partition_point(|(t, _)| *t <= at)
}

fn rolled_sample_at(buckets: &[RolledBucket], at: i64) -> Option<(i64, f64, i64)> {
    let mut idx = buckets.partition_point(|b| b.bucket.ts <= at);
    while idx > 0 {
        let b = &buckets[idx - 1];
        if b.bucket.first_ts <= at {
            return Some(if b.bucket.last_ts <= at {
                (b.bucket.last_ts, b.bucket.last, b.width_ns)
            } else {
                (b.bucket.first_ts, b.bucket.first, b.width_ns)
            });
        }
        idx -= 1;
    }
    None
}

impl<'a> Evaluator<'a> {
    /// The metric names a selector reads. A named selector reads its own name. A nameless one
    /// (`{__name__=~"a.*"}`, or `{env="1"}`) reads every stored metric its matchers accept,
    /// since the stored labels carry no name and `__name__` is matched against the key.
    pub(super) fn selector_metric_names(&self, sel: &SelectorExpr) -> Vec<String> {
        match &sel.metric_name {
            Some(name) => vec![name.clone()],
            None => {
                let mut names: Vec<String> = self
                    .data
                    .keys()
                    .filter(|n| {
                        // The metric name is chosen by its __name__ matchers; the other matchers
                        // apply per series in `selects`.
                        sel.matchers
                            .iter()
                            .filter(|m| m.name == "__name__")
                            .all(|m| m.matches(Some(n)))
                    })
                    .cloned()
                    .collect();
                names.sort();
                names
            }
        }
    }

    /// The stored series' labels with `__name__` set to `name`, built once per query per series. The
    /// caller holds the metric's cache map for the whole series loop, so there is one lock per metric.
    fn named_labels(
        cache: &mut ahash::AHashMap<usize, (crate::ast::SharedLabels, crate::ast::SharedLabels)>,
        labels: &crate::ast::SharedLabels,
        name: &str,
    ) -> crate::ast::SharedLabels {
        let key = std::sync::Arc::as_ptr(labels) as usize;
        std::sync::Arc::clone(
            &cache
                .entry(key)
                .or_insert_with(|| {
                    (
                        std::sync::Arc::clone(labels),
                        crate::ast::shared_labels(labels.with("__name__", name)),
                    )
                })
                .1,
        )
    }

    /// Float selector reads on this thread. Test hook for evaluation-cost checks.
    #[cfg(test)]
    pub(crate) fn selector_reads() -> u64 {
        SELECTOR_READS.with(std::cell::Cell::get)
    }

    pub(super) fn eval_selector(
        &self,
        sel: &SelectorExpr,
        ctx: EvalContext,
    ) -> Result<InstantVector> {
        Ok(self.eval_selector_timed(sel, ctx)?.0)
    }

    /// Like [`Self::eval_selector`], also returning each series' own sample time (ns), in the
    /// same order as the vector. `timestamp()` reads it.
    pub(super) fn eval_selector_timed(
        &self,
        sel: &SelectorExpr,
        ctx: EvalContext,
    ) -> Result<(InstantVector, Vec<i64>)> {
        #[cfg(test)]
        SELECTOR_READS.with(|n| n.set(n.get() + 1));
        let ctx = ctx.at(self.resolve_at(sel.at_ns, ctx.ts_ns));
        let mut times: Vec<i64> = Vec::new();
        let mut out = Vec::new();
        // A nameless selector reads every stored metric its matchers accept; each one's series
        // carry that metric's name, since stored labels do not.
        for name in self.selector_metric_names(sel) {
            let name = name.as_str();
            let Some(series) = self.data.get(name) else {
                continue;
            };
            let lookback = ctx.range_ns.max(self.lookback_ns);
            let rolled = self.rolled.and_then(|r| r.get(name));
            let mut cursors = self.cursors.lock().unwrap_or_else(|e| e.into_inner());
            let cursors = cursors.entry(name.to_owned()).or_default();
            cursors.resize(series.len(), Default::default());
            out.reserve(series.len());
            times.reserve(series.len());
            for (i, (labels, points)) in series.iter().enumerate() {
                if !crate::matcher::evaluate_matchers(&sel.matchers, labels, name) {
                    continue;
                }
                // Instant selector: last sample within lookback ending at ts.
                let shifted = ctx.ts_ns
                    - ctx.offset_ns
                    - sel
                        .offset_ns
                        .as_ref()
                        .map(Dur::ns)
                        .transpose()?
                        .unwrap_or(0);
                let (cursor, named) = &mut cursors[i];
                let idx = seek(points, *cursor, shifted);
                *cursor = idx;
                // A stale marker as the latest sample ends the series: no point until the next sample.
                let mut best = (idx > 0 && points[idx - 1].0 > shifted - lookback)
                    .then(|| points[idx - 1])
                    .filter(|&(_, v)| !is_stale(v));
                // Smoothed selectors interpolate linearly between the surrounding samples
                // at the evaluation time (Prometheus smoothed; experimental).
                if sel.modifier == Some(crate::ast::RangeModifier::Smoothed) {
                    // A stale next sample ends the series: no interpolation toward it.
                    let next = points.get(idx).filter(|&&(_, v)| !is_stale(v));
                    if let (Some(prev), Some(next)) = (best, next) {
                        if prev.0 != shifted {
                            let v = prev.1
                                + (next.1 - prev.1) * (shifted - prev.0) as f64
                                    / (next.0 - prev.0) as f64;
                            best = Some((shifted, v));
                        }
                    }
                }
                // Rolled history, consulted only before the seam: from there on raw
                // samples are the truth and a stale series stays stale. A bucket
                // keeps only its first and last sample, so before the seam the
                // staleness limit is widened to the bucket width.
                if let Some(r) = rolled.filter(|r| shifted < r.seam_ns) {
                    if let Some((t, v, width)) =
                        r.buckets.get(i).and_then(|b| rolled_sample_at(b, shifted))
                    {
                        if t > shifted - lookback.max(width) && best.is_none_or(|b| t > b.0) {
                            best = Some((t, v));
                        }
                    }
                }
                if let Some((t, v)) = best {
                    // Every selector's series carry the metric name they read (stored labels do not),
                    // so an aggregation can group on __name__ (sum by (__name__)).
                    let labels = std::sync::Arc::clone(named.get_or_insert_with(|| {
                        crate::ast::shared_labels(labels.with("__name__", name))
                    }));
                    out.push((labels, v));
                    times.push(t);
                }
            }
        }
        Ok((InstantVector { series: out }, times))
    }

    /// Range evaluation result: per-series windows (used by _over_time and
    /// binary ops over ranges).
    pub(super) fn eval_range_windows(
        &self,
        r: &RangeExpr,
        ctx: EvalContext,
    ) -> Result<RangeVector> {
        // `@` on a subquery pins its window to that time; otherwise the window ends at the step time.
        let pinned = self.resolve_at(r.at_ns, ctx.ts_ns).unwrap_or(ctx.ts_ns);
        let window_end = pinned - ctx.offset_ns;
        // `anchored` reads back one lookback delta further; `smoothed` also reads
        // forward one lookback so the right edge can be interpolated (Prometheus).
        let (back, fwd) = match r.modifier {
            Some(crate::ast::RangeModifier::Anchored) => (self.lookback_ns, 0),
            Some(crate::ast::RangeModifier::Smoothed) => (self.lookback_ns, self.lookback_ns),
            None => (0, 0),
        };
        let window_start = window_end - r.range_ns.ns()? - back;
        let window_end = window_end + fwd;
        let mut out = Vec::new();
        // A stepped range is a subquery: sample the inner expression at each step,
        // even when the inner expression is a plain selector.
        match &*r.expr {
            Expr::Selector(sel) if r.step_ns.is_none() => {
                // A nameless selector reads every stored metric its matchers accept; each
                // metric's series carry its name, since stored labels do not.
                for name in self.selector_metric_names(sel) {
                    let name = name.as_str();
                    let Some(series) = self.data.get(name) else {
                        continue;
                    };
                    let mut cache = self.named_cache.lock().unwrap_or_else(|e| e.into_inner());
                    let named = cache.entry(name.to_owned()).or_default();
                    for (labels, points) in series {
                        if !crate::matcher::evaluate_matchers(&sel.matchers, labels, name) {
                            continue;
                        }
                        let lo = points.partition_point(|(t, _)| *t <= window_start);
                        let hi = points.partition_point(|(t, _)| *t <= window_end);
                        // Stale markers never enter a window (Prometheus matrixIterSlice).
                        // filter() reports a zero lower size hint, so reserve the window up front.
                        let mut samples: Vec<crate::models::Sample> = Vec::with_capacity(hi - lo);
                        samples.extend(points[lo..hi].iter().filter(|(_, v)| !is_stale(*v)).map(
                            |(t, v)| crate::models::Sample {
                                timestamp_ns: *t,
                                value: *v,
                            },
                        ));
                        if !samples.is_empty() {
                            let labels = Self::named_labels(named, labels, name);
                            out.push((labels, samples));
                        }
                    }
                }
                Ok(out)
            }
            // Subqueries: evaluate the inner expression at every sub-step
            // and collect the per-step instant vectors as synthetic samples.
            inner => {
                let step = r
                    .step_ns
                    .as_ref()
                    .map(Dur::ns)
                    .transpose()?
                    .unwrap_or(60_000_000_000); // default 1m
                let mut sub_ctx = ctx;
                sub_ctx.subquery_step_ns = Some(step);
                // Inner steps are already shifted by this window's offset.
                sub_ctx.offset_ns = 0;
                // Cache of inner instant vectors per timestamp.
                // Keyed by fingerprint rather than by label set: an
                // `BTreeMap<LabelSet, _>` would compare whole label sets on
                // every lookup, and grouping by fingerprint keeps the first
                // occurrence's `Arc` so the window carries shared labels.
                let mut order: Vec<u64> = Vec::new();
                let mut series_windows: ahash::AHashMap<
                    u64,
                    (crate::ast::SharedLabels, Vec<crate::models::Sample>),
                > = ahash::AHashMap::new();
                // Prometheus aligns subquery steps to multiples of the step, not to the window start.
                let mut ts = (window_start.div_euclid(step) + 1) * step;
                while ts <= window_end {
                    sub_ctx.ts_ns = ts;
                    let iv = self.eval(inner, sub_ctx)?;
                    for (labels, v) in iv.series {
                        let fp = labels.fingerprint();
                        let slot = series_windows.entry(fp).or_insert_with(|| {
                            order.push(fp);
                            (labels, Vec::new())
                        });
                        slot.1.push(crate::models::Sample {
                            timestamp_ns: ts,
                            value: v,
                        });
                    }
                    ts += step;
                }
                for fp in order {
                    let (labels, samples) = series_windows.remove(&fp).unwrap_or_default();
                    if !samples.is_empty() {
                        out.push((labels, samples));
                    }
                }
                Ok(out)
            }
        }
    }

    /// A bare range at top level (e.g. `x[5m]`) is not an instant vector —
    /// Prometheus rejects it in instant queries. We support it inside
    /// functions only; at top level produce a clear error.
    pub(super) fn eval_range_top(
        &self,
        _r: &RangeExpr,
        _ctx: EvalContext,
    ) -> Result<InstantVector> {
        Err(Error::Validation(
            "range vector cannot be used directly; wrap in a function like rate() or avg_over_time()"
                .into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::seek;

    #[test]
    fn seek_finds_the_same_place_from_any_hint() {
        for len in 0..12 {
            let points: Vec<(i64, f64)> = (0..len).map(|i| (i64::from(i / 2) * 2, 0.0)).collect();
            for at in -1..14 {
                let want = points.partition_point(|(t, _)| *t <= at);
                for hint in 0..=points.len() + 1 {
                    assert_eq!(
                        seek(&points, hint, at),
                        want,
                        "{points:?} at {at} from {hint}"
                    );
                }
            }
        }
    }
}
