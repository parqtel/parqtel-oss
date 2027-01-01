//! Aggregation operators and grouping.

use super::functions::{fmt_num, quantile_of};
use super::range_fn::kahan_inc;
use super::Evaluator;
use crate::ast::*;
use parqtel_core::{Error, LabelSet, Result};
use std::collections::BTreeMap;

/// Per aggregation node, each input series' label set, group key and whether its name
/// was dropped, in input order. A step usually hands an aggregation the same
/// series in the same order as the step before, so these are not hashed again.
/// A group key depends only on the label set and the grouping; holding the set
/// keeps its address from being reused.
pub(super) type MemberMemo = Vec<(usize, Grouping, Vec<(crate::ast::SharedLabels, u64, bool)>)>;

/// An expression's float result and its histogram result (`None` when it has no histogram form).
pub(super) type BothChannels = (
    InstantVector,
    Option<Vec<(crate::ast::SharedLabels, crate::ast::HistSample)>>,
);

/// Canonical form of a grouping: the `By` label list sorted and deduplicated.
///
/// Sorting happens once per aggregation rather than once per series per step,
/// so that the per-series fingerprint can hash in a canonical order and
/// `by(a,b)` and `by(b,a)` agree without paying for a sort in the hot loop.
// The hot loop therefore requires a normalised grouping; callers get one from
/// here.
pub(super) fn normalize_grouping(grouping: &Grouping) -> Grouping {
    match grouping {
        Grouping::By(list) => {
            let mut sorted: Vec<String> = list.clone();
            sorted.sort();
            sorted.dedup();
            Grouping::By(sorted)
        }
        other => other.clone(),
    }
}

/// Allocation-free fingerprint of a series' grouping projection.
///
/// Recomputed for every series on every step, so this must not allocate. The
/// obvious key — a `Vec<(String, String)>` of the projected labels — costs two
/// allocations per label and is then cloned twice more for the two maps it
/// keys. Hashing the projected pairs straight into a hasher avoids all of that.
///
/// Only equality matters here, so a plain `DefaultHasher` is fine: a collision
/// would merge two groups, which the tests below check for.
pub(super) fn grouping_fingerprint(labels: &LabelSet, grouping: &Grouping) -> u64 {
    use std::hash::{Hash, Hasher};
    let mut h = std::collections::hash_map::DefaultHasher::new();
    match grouping {
        Grouping::None => {}
        Grouping::By(list) => {
            // Hash in the declared order so `by(a,b)` and `by(b,a)` agree.
            for l in list {
                if let Some(v) = labels.get(l) {
                    l.hash(&mut h);
                    v.hash(&mut h);
                } else {
                    // A missing label is part of the key: `by(a)` with and
                    // without `a` must not collapse into one group.
                    l.hash(&mut h);
                    0u8.hash(&mut h);
                }
            }
        }
        Grouping::Without(list) => {
            // `labels.iter()` is already sorted, so the order is canonical.
            for (k, v) in labels.iter() {
                if k == "__name__"
                    || k == "__type__"
                    || k == "__unit__"
                    || k == crate::eval::FILL_ORIGIN_LABEL
                    || k == crate::eval::DROP_NAME_LABEL
                    || list.iter().any(|l| l == k)
                {
                    continue;
                }
                k.hash(&mut h);
                v.hash(&mut h);
            }
        }
    }
    h.finish()
}

/// Prometheus's `stringlabels` size prefix: one byte below 255, else `0xFF` and three little-endian bytes.
fn push_label_len(b: &mut Vec<u8>, len: usize) {
    if len < 255 {
        b.push(len as u8);
    } else {
        b.extend_from_slice(&[0xff, len as u8, (len >> 8) as u8, (len >> 16) as u8]);
    }
}

/// HashRatioSampler.SampleOffset (engine.go): `xxh64` of the label set, divided by `u64::MAX`. The hashed bytes are
/// those of Prometheus's default (`stringlabels`) `Labels.Hash`: each label in name order as
/// `[len][name][len][value]`, so a given ratio keeps the same series as the oracle.
pub(super) fn ratio_offset(labels: &LabelSet) -> f64 {
    // Parqtel keeps `__name__` on a series whose name a function or operator drops, and marks it; Prometheus has
    // already removed it by then, so the marker and the name are not part of the hashed set.
    let name_dropped = labels.get(crate::eval::DROP_NAME_LABEL).is_some();
    let mut pairs: Vec<(&str, &str)> = labels
        .iter()
        .filter(|(k, _)| *k != crate::eval::DROP_NAME_LABEL && !(name_dropped && *k == "__name__"))
        .collect();
    pairs.sort_unstable_by(|a, b| a.0.cmp(b.0));
    let mut b: Vec<u8> = Vec::new();
    for (name, value) in pairs {
        push_label_len(&mut b, name.len());
        b.extend_from_slice(name.as_bytes());
        push_label_len(&mut b, value.len());
        b.extend_from_slice(value.as_bytes());
    }
    twox_hash::XxHash64::oneshot(0, &b) as f64 / u64::MAX as f64
}

impl<'a> Evaluator<'a> {
    /// Builds (and caches) the label set for one aggregation group.
    ///
    /// Single pass over the projected labels rather than a `merge` per label,
    /// which was O(L^2 log L). The result is cached by fingerprint for the whole
    /// query, because a group's labels are identical on every step even though its
    /// values are not.
    fn cache_group_labels(&self, key: u64, labels: &LabelSet, grouping: &Grouping) {
        let mut cache = self.group_cache.lock().unwrap_or_else(|e| e.into_inner());
        if cache.contains_key(&key) {
            return;
        }
        let built = match grouping {
            Grouping::None => LabelSet::default(),
            Grouping::By(list) => LabelSet::try_from_iter(
                list.iter()
                    .filter_map(|l| labels.get(l).map(|v| (l.clone(), v.to_string()))),
            )
            .unwrap_or_default(),
            Grouping::Without(list) => LabelSet::try_from_iter(
                labels
                    .iter()
                    .filter(|(k, _)| {
                        *k != "__name__"
                            && *k != "__type__"
                            && *k != "__unit__"
                            && *k != crate::eval::FILL_ORIGIN_LABEL
                            && *k != crate::eval::DROP_NAME_LABEL
                            && !list.iter().any(|l| l == k)
                    })
                    .map(|(k, v)| (k.to_string(), v.to_string())),
            )
            .unwrap_or_default(),
        };
        cache.insert(key, crate::ast::shared_labels(built));
    }

    /// topk, bottomk and quantile reduce each `by`/`without` group on its own.
    /// topk/bottomk keep the member series with their labels; quantile emits one
    /// series per group. Phi outside [0, 1] yields -Inf or +Inf, as in Prometheus.
    fn eval_ranked_aggregation(
        &self,
        agg: &AggregationExpr,
        v: InstantVector,
        ctx: EvalContext,
    ) -> Result<InstantVector> {
        let param = agg
            .param
            .as_ref()
            .map(|p| self.eval_scalar(p, ctx))
            .transpose()?;
        let grouping = normalize_grouping(&agg.grouping);
        let mut groups: BTreeMap<u64, Vec<(crate::ast::SharedLabels, f64)>> = BTreeMap::new();
        for (labels, val) in v.series {
            let key = grouping_fingerprint(&labels, &grouping);
            if agg.op == AggregationOp::Quantile && !groups.contains_key(&key) {
                self.cache_group_labels(key, &labels, &grouping);
            }
            groups.entry(key).or_default().push((labels, val));
        }

        let mut series = Vec::new();
        match agg.op {
            AggregationOp::Quantile => {
                let q = param.unwrap_or(0.5);
                let cache = self.group_cache.lock().unwrap_or_else(|e| e.into_inner());
                for (key, members) in groups {
                    let Some(labels) = cache.get(&key) else {
                        continue;
                    };
                    let mut vals: Vec<f64> = members.iter().map(|(_, v)| *v).collect();
                    // vectorByValueHeap order: NaN sorts as the smallest value.
                    vals.sort_by(|a, b| super::functions::cmp_nan_last(*b, *a, true));
                    let qv = if q.is_nan() {
                        f64::NAN
                    } else if q < 0.0 {
                        f64::NEG_INFINITY
                    } else if q > 1.0 {
                        f64::INFINITY
                    } else {
                        quantile_of(q, &vals)
                    };
                    series.push((crate::ast::SharedLabels::clone(labels), qv));
                }
            }
            AggregationOp::LimitK => {
                let k = param.unwrap_or(1.0);
                if k.is_nan() {
                    return Err(Error::Validation("Parameter value is NaN".into()));
                }
                // engine.go aggregationK: the first k series of each group in input order; k < 1 is empty.
                let n = if k < 1.0 { 0 } else { k as usize };
                for (_, mut members) in groups {
                    members.truncate(n);
                    series.extend(members);
                }
            }
            AggregationOp::LimitRatio => {
                let r = param.unwrap_or(1.0);
                if r.is_nan() {
                    return Err(Error::Validation("Ratio value is NaN".into()));
                }
                let r = r.clamp(-1.0, 1.0);
                for (_, members) in groups {
                    for (labels, v) in members {
                        let offset = ratio_offset(&labels);
                        let keep = if r >= 0.0 {
                            offset < r
                        } else {
                            offset >= 1.0 + r
                        };
                        if keep {
                            series.push((labels, v));
                        }
                    }
                }
            }
            _ => {
                let n = param.unwrap_or(1.0) as usize;
                for (_, mut members) in groups {
                    let desc = agg.op == AggregationOp::TopK;
                    members.sort_by(|a, b| super::functions::cmp_nan_last(a.1, b.1, desc));
                    members.truncate(n);
                    series.extend(members);
                }
            }
        }
        Ok(InstantVector { series })
    }

    pub(super) fn eval_aggregation(
        &self,
        agg: &AggregationExpr,
        ctx: EvalContext,
    ) -> Result<InstantVector> {
        if self.mixes_channels(agg) {
            return Ok(self.eval_sum_both(agg, ctx)?.0);
        }
        let v = self.eval(&agg.expr, ctx)?;
        self.aggregate(agg, v, &ahash::AHashSet::new(), ctx)
    }

    /// `sum` or `avg` with histogram data loaded: the float and histogram results each skip a
    /// group the other channel also holds, so both channels of the input are needed.
    pub(super) fn mixes_channels(&self, agg: &AggregationExpr) -> bool {
        matches!(agg.op, AggregationOp::Sum | AggregationOp::Avg) && self.hist_data.is_some()
    }

    /// The float and histogram results of `expr`, evaluating each channel of a nested
    /// `sum`/`avg` chain once. Evaluating them apart made every level run both channels of its
    /// input again, doubling the work per level.
    pub(super) fn eval_both(&self, expr: &Expr, ctx: EvalContext) -> Result<BothChannels> {
        match expr {
            Expr::Paren(inner) => self.eval_both(inner, ctx),
            Expr::Aggregation(agg) if matches!(agg.op, AggregationOp::Sum | AggregationOp::Avg) => {
                self.eval_sum_both(agg, ctx)
            }
            _ => Ok((self.eval(expr, ctx)?, self.eval_hist_expr(expr, ctx)?)),
        }
    }

    /// Both channels of a `sum`/`avg`: each skips a group the other channel also holds.
    pub(super) fn eval_sum_both(
        &self,
        agg: &AggregationExpr,
        ctx: EvalContext,
    ) -> Result<BothChannels> {
        let (v, hists) = self.eval_both(&agg.expr, ctx)?;
        let grouping = normalize_grouping(&agg.grouping);
        let mixed: ahash::AHashSet<u64> = hists
            .iter()
            .flatten()
            .map(|(labels, _)| grouping_fingerprint(labels, &grouping))
            .collect();
        let hist_out = hists.map(|hists| self.sum_histograms(agg, hists, &v));
        Ok((self.aggregate(agg, v, &mixed, ctx)?, hist_out))
    }

    /// Aggregates an evaluated input. `mixed` holds the grouping fingerprints that `sum` and
    /// `avg` skip because the group also has histogram samples.
    fn aggregate(
        &self,
        agg: &AggregationExpr,
        v: InstantVector,
        mixed: &ahash::AHashSet<u64>,
        ctx: EvalContext,
    ) -> Result<InstantVector> {
        // count and group read only sample presence, so a selector's native histogram samples
        // count as samples too (the float vector does not carry them).
        let v = match (&*agg.expr, agg.op) {
            (
                Expr::Selector(sel),
                AggregationOp::Count
                | AggregationOp::Group
                | AggregationOp::LimitK
                | AggregationOp::LimitRatio,
            ) => {
                let mut v = v;
                let seen: std::collections::HashSet<u64> =
                    v.series.iter().map(|(l, _)| l.fingerprint()).collect();
                for (name, labels, _) in self.hist_selector_windows_named(sel, ctx)? {
                    // A float series carries its metric name; a histogram's stored labels do not, so stamp it
                    // (the name is part of what `limit_ratio` hashes).
                    let labels = if labels.get("__name__").is_none() {
                        crate::ast::shared_labels(labels.with("__name__", &name))
                    } else {
                        labels
                    };
                    if !seen.contains(&labels.fingerprint()) {
                        v.series.push((labels, 1.0));
                    }
                }
                v
            }
            // `count(a and b)`, `a or b`, `a unless b`: the histogram series the set operator keeps count too.
            (
                Expr::Binary(b),
                AggregationOp::Count
                | AggregationOp::Group
                | AggregationOp::LimitK
                | AggregationOp::LimitRatio,
            ) if matches!(b.op, BinaryOp::And | BinaryOp::Or | BinaryOp::Unless) => {
                let mut v = v;
                if let Some(hists) = self.eval_hist_expr(&agg.expr, ctx)? {
                    let seen: std::collections::HashSet<u64> =
                        v.series.iter().map(|(l, _)| l.fingerprint()).collect();
                    for (labels, _) in hists {
                        if !seen.contains(&labels.fingerprint()) {
                            v.series.push((labels, 1.0));
                        }
                    }
                }
                v
            }
            _ => v,
        };
        if matches!(
            agg.op,
            AggregationOp::TopK
                | AggregationOp::BottomK
                | AggregationOp::Quantile
                | AggregationOp::LimitK
                | AggregationOp::LimitRatio
        ) {
            return self.eval_ranked_aggregation(agg, v, ctx);
        }
        // Go count_values (engine.go): the destination label is set on each sample before the
        // grouping key is computed, so it takes part in the grouping. Each stamped sample then counts
        // as 1 in its group, and the group's value is the number of samples with that label.
        let v = if agg.op == AggregationOp::CountValues {
            let label_param = agg
                .param
                .as_ref()
                .ok_or_else(|| Error::Validation("count_values requires a label".into()))?;
            let label_name = self.eval_string(label_param, ctx)?;
            // Histogram samples count too, labelled with FloatHistogram.String (engine.go
            // count_values formats h.String()).
            let hists = self.eval_hist_expr(&agg.expr, ctx)?.unwrap_or_default();
            let stamped = v
                .series
                .into_iter()
                .map(|(labels, val)| (labels, fmt_num(val)))
                .chain(hists.into_iter().map(|(labels, h)| (labels, h.display())))
                .map(|(labels, value)| {
                    (
                        crate::ast::shared_labels(labels.with(&label_name, &value)),
                        1.0,
                    )
                })
                .collect();
            InstantVector { series: stamped }
        } else {
            v
        };
        let agg = if agg.op == AggregationOp::CountValues {
            // Without a modifier the output keeps the destination label, so group by it.
            // The destination label is part of every output series, so it is always in the grouping:
            // added to an explicit `by`, and kept by `without` unless the modifier excludes it.
            let dest = agg
                .param
                .as_ref()
                .ok_or_else(|| Error::Validation("count_values requires a label".into()))
                .and_then(|p| self.eval_string(p, ctx))?;
            let grouping = match &agg.grouping {
                Grouping::None => Grouping::By(vec![dest]),
                Grouping::By(ls) => {
                    let mut ls = ls.clone();
                    if !ls.contains(&dest) {
                        ls.push(dest);
                    }
                    Grouping::By(ls)
                }
                Grouping::Without(ls) => Grouping::Without(ls.clone()),
            };
            &AggregationExpr {
                op: AggregationOp::Sum,
                grouping,
                ..agg.clone()
            }
        } else {
            agg
        };
        // Grouping is recomputed for every series on every step, so this loop
        // is the hottest part of an aggregation. It used to build a
        // `Vec<(String, String)>` key (two allocations per label), clone it
        // twice more, and rebuild the output `LabelSet` by merging one label
        // at a time — O(L^2 log L) per series per step.
        //
        // Now: an allocation-free fingerprint is the key, and the group's
        // label set is built once and cached for the whole query.
        // Normalised once per aggregation, not once per series: `by(a,b)` and
        // `by(b,a)` select the same pairs and must hash identically, and the
        // list has to be in a canonical order for that.
        let grouping = normalize_grouping(&agg.grouping);
        let mut groups: ahash::AHashMap<u64, Vec<f64>> = ahash::AHashMap::new();
        let mut group_order: Vec<u64> = Vec::new();
        // Groups with any member whose metric name a Drop node removed: their output keeps the marker.
        let mut drop_name_groups: ahash::AHashSet<u64> = ahash::AHashSet::new();
        let mut memos = self.member_memo.lock().unwrap_or_else(|e| e.into_inner());
        // One memo per aggregation node, so `sum(a) / sum(b)` does not overwrite
        // itself. A node's address can be reused (unary minus evaluates a copy),
        // so the grouping must match too; the label sets are checked below.
        // Past a few nodes the last memo is shared, which only costs hashing.
        const MAX_MEMOS: usize = 8;
        let node = std::ptr::from_ref(agg) as usize;
        let found = memos
            .iter()
            .position(|(n, g, _)| *n == node && *g == grouping);
        let at = match found {
            Some(at) => at,
            None if memos.len() < MAX_MEMOS => {
                memos.push((node, grouping.clone(), Vec::new()));
                memos.len() - 1
            }
            None => {
                memos[MAX_MEMOS - 1] = (node, grouping.clone(), Vec::new());
                MAX_MEMOS - 1
            }
        };
        let memo = &mut memos[at].2;
        for (i, (labels, val)) in v.series.iter().enumerate() {
            let (key, dropped) = match memo.get(i) {
                Some((seen, key, dropped)) if std::sync::Arc::ptr_eq(seen, labels) => {
                    (*key, *dropped)
                }
                _ => {
                    let key = grouping_fingerprint(labels, &grouping);
                    let dropped = labels.get(crate::eval::DROP_NAME_LABEL).is_some();
                    let member = (std::sync::Arc::clone(labels), key, dropped);
                    match memo.get_mut(i) {
                        Some(slot) => *slot = member,
                        None => memo.push(member),
                    }
                    (key, dropped)
                }
            };
            if dropped {
                drop_name_groups.insert(key);
            }
            match groups.get_mut(&key) {
                Some(vals) => vals.push(*val),
                None => {
                    group_order.push(key);
                    groups.insert(key, vec![*val]);
                    self.cache_group_labels(key, labels, &grouping);
                }
            }
        }
        drop(memos);
        // Deterministic output order: sorted by key, as the previous
        // BTreeMap<Vec<..>> was. Not first-appearance order, which would make
        // tie-breaks in any downstream sort unstable.
        group_order.sort_unstable();

        let cache = self.group_cache.lock().unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        for key in &group_order {
            let Some(vals) = groups.get(key) else {
                continue;
            };
            // `sum` and `avg` skip a group that mixes float and histogram samples (engine.go
            // aggregation: "encountered a mix of histograms and floats").
            if mixed.contains(key) {
                continue;
            }
            let labels = match cache.get(key) {
                Some(l) => crate::ast::SharedLabels::clone(l),
                None => continue,
            };
            let result: Option<f64> = match agg.op {
                AggregationOp::Sum => Some(kahan_sum(vals)),
                AggregationOp::Avg => Some(avg_of(vals)),
                AggregationOp::Min => {
                    if vals.is_empty() {
                        None
                    } else {
                        // Keeps -Inf: Prometheus returns the infinite minimum rather than dropping it.
                        vals.iter()
                            .copied()
                            .reduce(|acc, f| if acc > f || acc.is_nan() { f } else { acc })
                    }
                }
                AggregationOp::Max => {
                    if vals.is_empty() {
                        None
                    } else {
                        vals.iter()
                            .copied()
                            .reduce(|acc, f| if acc < f || acc.is_nan() { f } else { acc })
                    }
                }
                AggregationOp::Count => Some(vals.len() as f64),
                AggregationOp::Group => Some(1.0),
                AggregationOp::Stddev | AggregationOp::Stdvar => {
                    // engine.go:4533: Welford's update over the group, uncompensated.
                    let (mut count, mut mean, mut aux) = (0.0, 0.0, 0.0);
                    for &f in vals.iter() {
                        count += 1.0;
                        let delta = f - mean;
                        mean += delta / count;
                        aux += delta * (f - mean);
                    }
                    let var = aux / count;
                    Some(if agg.op == AggregationOp::Stddev {
                        var.sqrt()
                    } else {
                        var
                    })
                }
                AggregationOp::CountValues => None, // param-label based; rare, not yet supported
                AggregationOp::TopK
                | AggregationOp::BottomK
                | AggregationOp::Quantile
                | AggregationOp::LimitK
                | AggregationOp::LimitRatio => None, // dispatched above
            };
            if let Some(r) = result {
                let labels = if drop_name_groups.contains(key) {
                    crate::ast::shared_labels(labels.with(crate::eval::DROP_NAME_LABEL, "1"))
                } else {
                    labels
                };
                out.push((labels, r));
            }
        }

        // count_values("label", expr): counts the series of each group per distinct value, exposing
        // each (group labels, value) pair as a series with the param-named value label (engine.go
        // count_values keys its counts by the grouping of the metric with the value label set).
        if agg.op == AggregationOp::CountValues {
            let label_param = agg
                .param
                .as_ref()
                .ok_or_else(|| Error::Validation("count_values requires a label".into()))?;
            let label_name = self.eval_string(label_param, ctx)?;
            let mut count_out = Vec::new();
            for key in &group_order {
                let (Some(vals), Some(labels)) = (groups.get(key), cache.get(key)) else {
                    continue;
                };
                let mut counts: BTreeMap<String, usize> = BTreeMap::new();
                for v in vals {
                    *counts.entry(fmt_num(*v)).or_insert(0) += 1;
                }
                for (val, n) in counts {
                    let merged = labels.with(&label_name, &val);
                    count_out.push((crate::ast::shared_labels(merged), n as f64));
                }
            }
            return Ok(InstantVector { series: count_out });
        }

        Ok(InstantVector { series: out })
    }
}

/// Prometheus `avg` (engine.go): a Kahan sum while it stays finite; the first value that would
/// overflow the sum switches to an incremental mean, so a huge magnitude does not reach `inf`.
pub(super) fn avg_of(vals: &[f64]) -> f64 {
    let (mut sum, mut c) = (0.0f64, 0.0f64);
    let mut count = 0.0f64;
    let mut incremental = false;
    let (mut mean, mut mean_c) = (0.0f64, 0.0f64);
    for &f in vals {
        count += 1.0;
        if !incremental {
            let (t, nc) = kahan_inc(f, sum, c);
            // Go switches only when a finite value overflows the sum. An infinite input keeps the
            // plain sum (it is not an overflow), so Inf and -Inf stay as Prometheus reports them.
            if !t.is_infinite() || f.is_infinite() {
                sum = t;
                c = nc;
                continue;
            }
            // The sum would overflow: continue from the mean of what was summed.
            incremental = true;
            mean = sum / (count - 1.0);
            mean_c = c / (count - 1.0);
        }
        let q = (count - 1.0) / count;
        let (t, nc) = kahan_inc(f / count, q * mean, q * mean_c);
        mean = t;
        mean_c = nc;
    }
    if incremental {
        mean + mean_c
    } else {
        sum / count + c / count
    }
}

/// Neumaier-compensated sum, matching Prometheus `kahansum`: the compensation term is added back
/// so a huge value does not absorb the small ones.
fn kahan_sum(vals: &[f64]) -> f64 {
    let (mut sum, mut c) = (0.0, 0.0);
    for &v in vals {
        let (t, nc) = kahan_inc(v, sum, c);
        sum = t;
        c = nc;
    }
    sum + c
}
