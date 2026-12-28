//! Turning scanned points into series, and the helpers shared by the metric queries.

use crate::models::TimeSeries;
use parqtel_core::{LabelSet, MetricValue, Result};
use std::sync::Arc;

/// One metric's scanned points, grouped into series and ready to evaluate.
pub(super) struct BuiltSeries {
    pub(super) numeric: Vec<(crate::ast::SharedLabels, Vec<(i64, f64)>)>,
    pub(super) histograms: Vec<(crate::ast::SharedLabels, Vec<crate::ast::HistSample>)>,
    /// Series that matched, counted before any truncation.
    pub(super) total_series: usize,
    /// Points per volume bucket, over every matched series.
    pub(super) volume: [u64; 60],
}

/// Groups `raw` by series and applies the result limits.
///
/// Series come out in fingerprint order, so series ids are deterministic across
/// runs. Matchers were already applied by the scan.
#[cfg(test)]
pub(super) fn build_series_data(
    raw: Vec<parqtel_core::DataPoint>,
    start_ns: i64,
    window_ns: i64,
    max_series: usize,
) -> BuiltSeries {
    build_series_data_with_summary(raw, start_ns, window_ns, max_series, None)
}

/// Builds the already-selected series without recounting dropped fingerprints
/// or volume rows from the scan.
pub(super) fn build_limited_series_data(
    raw: Vec<parqtel_core::DataPoint>,
    total_series: usize,
    volume: [u64; 60],
) -> BuiltSeries {
    build_series_data_with_summary(raw, 0, 0, usize::MAX, Some((total_series, volume)))
}

fn build_series_data_with_summary(
    raw: Vec<parqtel_core::DataPoint>,
    start_ns: i64,
    window_ns: i64,
    max_series: usize,
    summary: Option<(usize, [u64; 60])>,
) -> BuiltSeries {
    use ahash::AHashMap;
    let started = std::time::Instant::now();
    let scanned_points = raw.len();

    // Points of one series share a label set, and every point of a block's
    // series shares the same handle, so the handle's address finds the series
    // without hashing its labels. A handle not seen before falls back to the
    // fingerprint, which also merges the same series coming from other blocks.
    struct Group {
        fp: u64,
        labels: parqtel_core::LabelSet,
        points: Vec<(i64, MetricValue)>,
    }
    let mut groups: Vec<Group> = Vec::new();
    let mut by_addr: AHashMap<usize, usize> = AHashMap::new();
    let mut by_fp: AHashMap<u64, usize> = AHashMap::new();
    // Scans return a series' points together, so most repeat the last one.
    let mut last = None;
    for dp in raw {
        let addr = dp.labels.addr();
        let known = match last {
            Some((seen, i)) if seen == addr => Some(i),
            _ => by_addr.get(&addr).copied(),
        };
        let idx = match known {
            Some(i) => i,
            None => {
                let fp = dp.labels.fingerprint();
                let i = *by_fp.entry(fp).or_insert_with(|| {
                    groups.push(Group {
                        fp,
                        labels: dp.labels.clone(),
                        points: Vec::new(),
                    });
                    groups.len() - 1
                });
                by_addr.insert(addr, i);
                i
            }
        };
        last = Some((addr, idx));
        groups[idx].points.push((dp.timestamp_ns, dp.value));
    }
    groups.sort_by_key(|g| g.fp);

    let mut out = BuiltSeries {
        numeric: Vec::new(),
        histograms: Vec::new(),
        total_series: summary.as_ref().map_or(0, |(total, _)| *total),
        volume: summary.as_ref().map_or([0; 60], |(_, volume)| *volume),
    };
    // Series kept so far; a series counts once whether numeric or histogram.
    let mut kept = 0usize;
    let mut retained_points = 0usize;
    for group in groups {
        // Counted as a matched series regardless of truncation, and before it,
        // so `total_series_count` reports what matched rather than what
        // survived.
        if summary.is_none() {
            out.total_series += 1;
        }
        // Count into the volume histogram regardless of series truncation.
        // Lookback samples timestamped before `start_ns` feed range-selector
        // windows, not the visible timeline, so they are excluded.
        if summary.is_none() && window_ns > 0 {
            for (ts, _) in &group.points {
                if *ts >= start_ns {
                    let bucket = ((*ts - start_ns) / window_ns).clamp(0, 59) as usize;
                    out.volume[bucket] += 1;
                }
            }
        }
        // The same result limits the plan path applies, so the two engines
        // cannot disagree about `total_series_count` or escape the configured
        // memory bound.
        if kept >= max_series {
            continue;
        }
        kept += 1;
        let mut pts = group.points;
        // Samples were appended in scan order (blocks, then buffer appends).
        pts.sort_by_key(|(t, _)| *t);
        retained_points += pts.len();
        // Split histogram-valued samples into the structured channel; numeric
        // series keep the plain path.
        let mut hist_pts: Vec<crate::ast::HistSample> = Vec::new();
        let mut num_pts: Vec<(i64, f64)> = Vec::with_capacity(pts.len());
        for (t, v) in pts {
            match v {
                MetricValue::Histogram(h) => {
                    let h = *h;
                    hist_pts.push(crate::ast::HistSample {
                        timestamp_ns: t,
                        count: h.count as f64,
                        sum: h.sum,
                        boundaries: h.boundaries,
                        counts: h.counts.into_iter().map(|c| c as f64).collect(),
                        exp: None,
                    })
                }
                MetricValue::NativeHistogram(h) => hist_pts.push(crate::ast::HistSample {
                    timestamp_ns: t,
                    count: h.count,
                    sum: h.sum,
                    boundaries: Vec::new(),
                    counts: Vec::new(),
                    exp: Some(Box::new(crate::native_hist::ExpBuckets::from_value(&h))),
                }),
                other
                @ (MetricValue::Double(_) | MetricValue::Int(_) | MetricValue::Summary(_)) => {
                    num_pts.push((t, v_to_f64(&other)))
                }
            }
        }
        // One Arc per series, shared by every step that evaluates it: cloning it
        // per step is a refcount bump, where cloning the LabelSet was one
        // allocation per label.
        let labels = crate::ast::shared_labels(group.labels);
        if !hist_pts.is_empty() {
            out.histograms
                .push((std::sync::Arc::clone(&labels), hist_pts));
        }
        if !num_pts.is_empty() {
            out.numeric.push((labels, num_pts));
        }
    }
    tracing::debug!(
        scanned_points,
        matched_series = out.total_series,
        retained_series = kept,
        retained_points,
        grouping_ms = started.elapsed().as_millis(),
        "metric series grouping complete"
    );
    out
}

/// Series filter for a metric's label matchers, or `None` when there are none.
///
/// Evaluated once per distinct series inside the scan (see
/// [`Scanner::scan_filtered`]), so rows of series that cannot match are never
/// turned into points.
pub(super) fn series_filter(
    matchers: &[crate::matcher::LabelMatcher],
    metric: &str,
) -> Option<parqtel_core::storage::scanner::SeriesFilter> {
    if matchers.is_empty() {
        return None;
    }
    let matchers = matchers.to_vec();
    let metric = metric.to_string();
    Some(Arc::new(move |labels: &parqtel_core::LabelSet| {
        crate::matcher::evaluate_matchers(&matchers, labels, &metric)
    }))
}

/// A filter that accepts what any of `filters` accepts. A selector with no
/// filter accepts every series, so one of those makes the union accept them all.
pub(super) fn union_series_filter(
    filters: &[Option<parqtel_core::storage::scanner::SeriesFilter>],
) -> Option<parqtel_core::storage::scanner::SeriesFilter> {
    if let [only] = filters {
        return only.clone();
    }
    if filters.iter().any(Option::is_none) {
        return None;
    }
    let filters: Vec<_> = filters.iter().flatten().cloned().collect();
    Some(Arc::new(move |labels: &parqtel_core::LabelSet| {
        filters.iter().any(|filter| filter(labels))
    }))
}

/// What a block's series table can use to find a selector's series without
/// reading rows: the equalities and positive regexes of the matchers.
///
/// Only conditions an *absent* label can never satisfy are handed over - an
/// empty-value equality or a regex that accepts "" would match series that lack
/// the label, which the table's postings cannot express. They are narrowing
/// hints only: the full matcher (`series_filter`) still decides every series.
pub(super) fn series_selector(
    matchers: &[crate::matcher::LabelMatcher],
    metric: &str,
) -> parqtel_core::storage::SeriesSelector {
    use crate::matcher::MatchOp;
    use parqtel_core::storage::{SeriesSelector, ValueTest};
    let mut selector = SeriesSelector::all().with_filter(series_filter(matchers, metric));
    // An empty `service.name` matches series that have none, so it cannot be a
    // posting lookup; it still prunes row groups in blocks without a table.
    selector.service = service_of(matchers).map(|s| s.to_string());
    if let Some(svc) = selector.service.clone().filter(|s| !s.is_empty()) {
        selector.equals.push(("service.name".to_string(), svc));
    }
    for m in matchers {
        // `__name__` is the metric, not a label of any series.
        if m.name == "__name__" {
            continue;
        }
        match (m.op, &m.regex) {
            (MatchOp::Equal, _) if !m.value.is_empty() && m.name != "service.name" => {
                selector.equals.push((m.name.clone(), m.value.clone()));
            }
            (MatchOp::RegexMatch, Some(re)) if !re.is_match("") => {
                let re = re.clone();
                selector.value_tests.push((
                    m.name.clone(),
                    Arc::new(move |v: &str| re.is_match(v)) as ValueTest,
                ));
            }
            _ => {}
        }
    }
    selector
}

pub(super) fn v_to_f64(v: &MetricValue) -> f64 {
    match v {
        MetricValue::Double(f) => *f,
        MetricValue::Int(i) => *i as f64,
        MetricValue::Histogram(h) => h.sum,
        MetricValue::Summary(s) => s.sum,
        MetricValue::NativeHistogram(h) => h.sum,
    }
}

/// Applies grouping (by/without), topk/bottomk ranking, and label_replace
/// to the per-series result set produced by the executor.
pub(super) fn apply_post_processing(
    mut series: Vec<crate::models::TimeSeries>,
    plan: &crate::plan::QueryPlan,
) -> Vec<crate::models::TimeSeries> {
    // ── by / without grouping ──────────────────────────────────────────────
    if !plan.group_by.is_empty() || !plan.group_without.is_empty() {
        // Ordered, so a result cut to `query.max_series` keeps the same groups
        // every time.
        let mut grouped =
            std::collections::BTreeMap::<Vec<(String, String)>, crate::models::TimeSeries>::new();
        for ts in series {
            let key: Vec<(String, String)> = if !plan.group_by.is_empty() {
                plan.group_by
                    .iter()
                    .filter_map(|l| ts.labels.get(l).map(|v| (l.clone(), v.to_string())))
                    .collect()
            } else {
                ts.labels
                    .iter()
                    .filter(|(k, _)| !plan.group_without.contains(&k.to_string()))
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect()
            };
            let entry = grouped.entry(key.clone()).or_insert_with(|| {
                let new_labels = LabelSet::try_from_iter(key).unwrap_or_default();
                crate::models::TimeSeries {
                    labels: new_labels,
                    samples: Vec::new(),
                }
            });
            for s in ts.samples {
                if let Some(existing) = entry
                    .samples
                    .iter_mut()
                    .find(|e| e.timestamp_ns == s.timestamp_ns)
                {
                    existing.value += s.value;
                } else {
                    entry.samples.push(s);
                }
            }
        }
        series = grouped.into_values().collect();
        for ts in &mut series {
            ts.samples.sort_by_key(|s| s.timestamp_ns);
        }
    }

    // ── label_replace ──────────────────────────────────────────────────────
    if let Some((dst, repl, src, regex)) = &plan.label_replace {
        if let Ok(re) = regex::Regex::new(regex) {
            for ts in &mut series {
                let src_val = ts.labels.get(src).unwrap_or("").to_string();
                let new_val = re.replace(&src_val, repl.as_str()).to_string();
                let patch =
                    LabelSet::try_from_iter(std::iter::once((dst.as_str(), new_val.as_str())));
                if let Ok(patch) = patch {
                    ts.labels = ts.labels.merge(&patch);
                }
            }
        }
    }

    // ── topk / bottomk ────────────────────────────────────────────────────
    if let Some(n) = plan.topk_n {
        let last_val =
            |ts: &crate::models::TimeSeries| ts.samples.last().map(|s| s.value).unwrap_or(0.0);
        match plan.aggregation {
            Some(crate::plan::AggregationOp::TopK) => {
                series.sort_by(|a, b| {
                    last_val(b)
                        .partial_cmp(&last_val(a))
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
                series.truncate(n);
            }
            Some(crate::plan::AggregationOp::BottomK) => {
                series.sort_by(|a, b| {
                    last_val(a)
                        .partial_cmp(&last_val(b))
                        .unwrap_or(std::cmp::Ordering::Equal)
                });
                series.truncate(n);
            }
            _ => {}
        }
    }

    series
}

/// Evaluates a parsed AST across every step and folds the per-step results
/// into output series.
///
/// Pure CPU: no filesystem, no locks, no await points. Called through
/// `spawn_blocking` so it cannot park an async worker — a wide range query is
/// tens to hundreds of milliseconds of per-step aggregation, and inline that
/// blocks every other request sharing the worker for the whole duration.
pub(super) fn evaluate_steps_to_series(
    expr: &crate::ast::Expr,
    data: &crate::ast::SeriesData,
    hist_data: &crate::ast::HistData,
    rolled: &crate::ast::RollupData,
    lookback_ns: i64,
    max_series: usize,
    (start_ns, end_ns, step, requested_step): (i64, i64, i64, i64),
) -> Result<(Vec<TimeSeries>, usize)> {
    let eval = crate::eval::Evaluator::with_lookback(data, lookback_ns)
        .with_hist_data(hist_data)
        .with_rolled(rolled)
        .with_window(start_ns, end_ns, requested_step);

    // Fold each step into the result as it is produced. Collecting every step
    // first kept one instant vector per step live until the last step
    // finished — 960 of them for a 4-hour panel at a 15 s step, ~160 MB for
    // 1 000 series, on top of the output itself. Streaming makes peak memory
    // one step's vector, so O(series) rather than O(steps x series).
    use std::collections::BTreeMap;
    let rule = name_rule(expr);
    let sorted = is_sort(expr);
    let mut out_series: BTreeMap<u64, TimeSeries> = BTreeMap::new();
    // First-appearance order of each series; only `sort*` output reads it.
    let mut order: Vec<u64> = Vec::new();
    // Every output series seen, kept or not, for the warning.
    let mut seen = std::collections::HashSet::new();
    eval.eval_steps_into(expr, start_ns, end_ns, step, |ts, iv| {
        parqtel_core::storage::scanner::check_cancelled()?;
        // Two output series with one labelset at one step is an error (Prometheus). Output
        // labels drop __name__ first, so series that differ only by name collide here.
        let mut step_labels: std::collections::HashSet<Vec<(String, String)>> =
            std::collections::HashSet::with_capacity(iv.series.len());
        for (labels, _) in &iv.series {
            let stripped = output_labels(labels, rule);
            let mut key: Vec<(String, String)> = stripped
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            key.sort();
            if !step_labels.insert(key) {
                return Err(parqtel_core::Error::Validation(
                    "vector cannot contain metrics with the same labelset".into(),
                ));
            }
        }
        for (labels, value) in &iv.series {
            // Hashed from the label *contents*, not cached by Arc address: the
            // step's vector is dropped at the end of this call, so a freed Arc's
            // address can be reused by the next step's allocation and a
            // pointer-keyed cache would return a stale fingerprint and merge
            // two distinct series.
            // Key on the output labels: two series that differ only by a name the rule drops are one
            // output series (engine.go keys the merged result on its output labelset).
            let out_labels = output_labels(labels, rule);
            let fp = out_labels.fingerprint();
            seen.insert(fp);
            // Only the series the result will hold collect samples, so memory is
            // `max_series` times the steps however many the query matches: the
            // first to appear under `sort*`, else the smallest fingerprints.
            if out_series.len() >= max_series && !out_series.contains_key(&fp) {
                let largest = out_series.last_key_value().map(|(k, _)| *k);
                if sorted || largest.is_none_or(|largest| fp > largest) {
                    continue;
                }
                out_series.pop_last();
            }
            let ts_entry = out_series.entry(fp).or_insert_with(|| {
                if sorted {
                    order.push(fp);
                }
                TimeSeries {
                    labels: out_labels,
                    samples: Vec::new(),
                }
            });
            ts_entry.samples.push(crate::models::Sample {
                timestamp_ns: ts,
                value: *value,
            });
        }
        // `iv` is dropped here, freeing this step's vector before the next
        // step is evaluated.
        Ok(())
    })?;
    let series = if sorted {
        order
            .into_iter()
            .filter_map(|fp| out_series.remove(&fp))
            .collect()
    } else {
        out_series.into_values().collect()
    };
    Ok((series, seen.len()))
}

/// What the result of an expression does to the metric name of each series.
#[derive(Clone, Copy)]
pub(crate) enum NameRule<'a> {
    /// Drop `__name__` (arithmetic, most functions and aggregations).
    Drop,
    /// Set `__name__` to this metric name, unless the series already names one.
    Stamp(&'a str),
    /// Keep the `__name__` the evaluator stamped on the series (a nameless selector).
    KeepExisting,
}

/// How `expr` treats the metric name of its series. Stored series carry no `__name__`
/// label (the metric name is the series key), so a named selector re-attaches its name, and a
/// nameless selector keeps the name the evaluator stamped on it. Prometheus keeps names through
/// selectors, `label_replace`, `label_join`, `sort*`, `topk`/`bottomk`, filtering comparisons
/// and `first_over_time`/`last_over_time`; every other function, aggregation or operator drops it.
pub(crate) fn name_rule(expr: &crate::ast::Expr) -> NameRule<'_> {
    use crate::ast::{AggregationOp, Expr};
    match expr {
        Expr::Selector(s) => match s.metric_name.as_deref() {
            Some(n) => NameRule::Stamp(n),
            None => NameRule::KeepExisting,
        },
        Expr::Paren(e) => name_rule(e),
        // engine.go sets DropName only for SUB, so `+x` keeps its name.
        Expr::Unary(crate::ast::UnaryOp::Pos, e) => name_rule(e),
        // engine.go UnaryExpr sets DropName for SUB, so `-x` drops __name__ before the same-labelset check.
        Expr::Unary(crate::ast::UnaryOp::Neg, _) => NameRule::Drop,
        // evalLabelReplace / evalLabelJoin (functions.go): a destination of __name__ sets DropName false.
        Expr::Call(c)
            if matches!(c.name.as_str(), "label_replace" | "label_join")
                && matches!(c.args.get(1), Some(Expr::Str(d)) if d == "__name__") =>
        {
            NameRule::KeepExisting
        }
        Expr::Call(c)
            if matches!(
                c.name.as_str(),
                "label_replace"
                    | "label_join"
                    | "info"
                    | "sort"
                    | "sort_desc"
                    | "sort_by_label"
                    | "sort_by_label_desc"
            ) =>
        {
            c.args.first().map_or(NameRule::Drop, name_rule)
        }
        // The four selecting aggregations return input series unchanged, so they keep the inner name.
        Expr::Aggregation(a)
            if matches!(
                a.op,
                AggregationOp::TopK
                    | AggregationOp::BottomK
                    | AggregationOp::LimitK
                    | AggregationOp::LimitRatio
            ) =>
        {
            name_rule(&a.expr)
        }
        // `sum by (__name__)` keeps the grouped name, so the output takes the inner expression's rule.
        // `a or b` inside it drops the name when either operand drops it (name_label_dropping.test:119).
        Expr::Aggregation(a)
            if matches!(&a.grouping, crate::ast::Grouping::By(list) if list.iter().any(|l| l == "__name__"))
                && matches!(&*a.expr, Expr::Binary(b) if b.op == crate::ast::BinaryOp::Or) =>
        {
            // The `or` output carries per-series drop markers; the name decision is per series.
            NameRule::KeepExisting
        }
        Expr::Aggregation(a)
            if matches!(&a.grouping, crate::ast::Grouping::By(list) if list.iter().any(|l| l == "__name__"))
                && !matches!(&*a.expr, Expr::Binary(b) if matches!(b.op, crate::ast::BinaryOp::And | crate::ast::BinaryOp::Unless)) =>
        {
            name_rule(&a.expr)
        }
        // Filtering comparisons and set operators keep the left-hand name; arithmetic
        // and `bool` comparisons drop it (Prometheus shouldDropMetricName).
        Expr::Binary(b)
            if !b.return_bool
                && matches!(
                    b.op,
                    crate::ast::BinaryOp::Eq
                        | crate::ast::BinaryOp::Ne
                        | crate::ast::BinaryOp::Gt
                        | crate::ast::BinaryOp::Lt
                        | crate::ast::BinaryOp::Ge
                        | crate::ast::BinaryOp::Le
                        | crate::ast::BinaryOp::And
                        | crate::ast::BinaryOp::Unless
                ) =>
        {
            name_rule(&b.lhs)
        }
        // `or` keeps each operand's own names; the per-series drop markers decide them.
        Expr::Binary(b) if b.op == crate::ast::BinaryOp::Or => NameRule::KeepExisting,
        // `first_over_time` / `last_over_time` keep the name of the range they read. Every other range
        // function, `ts_of_*_over_time` included, drops it (engine.go:2862 dropName).
        Expr::Call(c) if matches!(c.name.as_str(), "first_over_time" | "last_over_time") => c
            .args
            .iter()
            .find_map(|a| match a {
                Expr::Range(r) => Some(name_rule(&r.expr)),
                _ => None,
            })
            .unwrap_or(NameRule::Drop),
        _ => NameRule::Drop,
    }
}

/// Whether `expr` ends in a `sort*` call, whose result order is part of the answer.
fn is_sort(expr: &crate::ast::Expr) -> bool {
    match expr {
        crate::ast::Expr::Paren(e) => is_sort(e),
        crate::ast::Expr::Call(c) => matches!(
            c.name.as_str(),
            "sort" | "sort_desc" | "sort_by_label" | "sort_by_label_desc"
        ),
        // engine.go:2250: an instant topk/bottomk keeps its ranked order (range output is sorted
        // by labels downstream, as Prometheus sorts matrices).
        crate::ast::Expr::Aggregation(a) => matches!(
            a.op,
            crate::ast::AggregationOp::TopK | crate::ast::AggregationOp::BottomK
        ),
        _ => false,
    }
}

/// Result labels under `rule`: a stamped name unless the series already names one, the
/// evaluator's own name kept as-is, or the name dropped. A fill-only series is always nameless.
fn output_labels(labels: &LabelSet, rule: NameRule<'_>) -> LabelSet {
    if labels.get(crate::eval::DROP_NAME_LABEL).is_some() {
        return strip_drop_name(labels);
    }
    // A fill-only series of a filtering comparison has no metric name: keep it nameless.
    if labels.get(crate::eval::FILL_ORIGIN_LABEL).is_some() {
        return strip_fill_origin(labels);
    }
    match rule {
        NameRule::Stamp(n) if labels.get("__name__").is_none() => labels.with("__name__", n),
        NameRule::Stamp(_) | NameRule::KeepExisting => labels.clone(),
        NameRule::Drop => strip_metric_name(labels),
    }
}

/// The labels without the drop-name marker and without a metric name.
fn strip_drop_name(labels: &LabelSet) -> LabelSet {
    let mut out = LabelSet::default();
    for (k, v) in labels.iter() {
        if k == crate::eval::DROP_NAME_LABEL
            || k == crate::eval::FILL_ORIGIN_LABEL
            || k == "__name__"
        {
            continue;
        }
        out = out.merge(
            &LabelSet::try_from_iter(vec![(k.to_string(), v.to_string())]).unwrap_or_default(),
        );
    }
    out
}

/// The labels without the fill-origin marker (and without a metric name).
fn strip_fill_origin(labels: &LabelSet) -> LabelSet {
    let mut out = LabelSet::default();
    for (k, v) in labels.iter() {
        if k == crate::eval::FILL_ORIGIN_LABEL
            || k == crate::eval::DROP_NAME_LABEL
            || k == "__name__"
        {
            continue;
        }
        out = out.merge(
            &LabelSet::try_from_iter(vec![(k.to_string(), v.to_string())]).unwrap_or_default(),
        );
    }
    out
}

/// The value of a `service.name` equality selector, when the query has one.
///
/// Passed to the scanner so it can prune row groups on service. Rows are
/// written grouped by (metric, resource), so `service_name` statistics are exact
/// per row group — and on a multi-tenant cluster the service is usually the
/// *selective* dimension, not the metric name.
///
/// Only an exact equality matcher on the real `service.name` label is used.
///
/// * `!=` and `=~` are ignored: they exclude some rows rather than identifying
///   one group, so there is nothing safe to prune from.
/// * The underscored `service_name` spelling is deliberately **not** an alias.
///   No series ever carries that label — the resource attribute is stored under
///   the dotted OTLP key — so such a matcher matches nothing at row level, and
///   honouring it here would prune the block on a value no row can hold.
fn service_of(matchers: &[crate::matcher::LabelMatcher]) -> Option<&str> {
    matchers
        .iter()
        .find(|m| m.op == crate::matcher::MatchOp::Equal && m.name == "service.name")
        .map(|m| m.value.as_str())
}

/// Collects (metric_name, matchers) for every selector in the tree.
pub(super) fn collect_metric_refs(
    expr: &crate::ast::Expr,
    out: &mut Vec<(String, Vec<crate::matcher::LabelMatcher>)>,
) {
    use crate::ast::Expr;
    match expr {
        Expr::Selector(s) => {
            if let Some(name) = &s.metric_name {
                out.push((name.clone(), s.matchers.clone()));
            }
        }
        Expr::Paren(e) | Expr::Unary(_, e) | Expr::Range(crate::ast::RangeExpr { expr: e, .. }) => {
            collect_metric_refs(e, out)
        }
        Expr::Call(c) => {
            for a in &c.args {
                collect_metric_refs(a, out);
            }
            // info() reads its info series, which the query text does not name. Load the
            // metric it selects: the __name__ matcher of arg 1, or target_info by default.
            if c.name == "info" {
                let matchers = match c.args.get(1) {
                    Some(Expr::Selector(sel)) => sel.matchers.clone(),
                    _ => Vec::new(),
                };
                let name = match c.args.get(1) {
                    Some(Expr::Selector(sel)) => sel
                        .matchers
                        .iter()
                        .find(|m| m.name == "__name__" && m.op == crate::matcher::MatchOp::Equal)
                        .map(|m| m.value.clone()),
                    _ => None,
                };
                out.push((name.unwrap_or_else(|| "target_info".to_string()), matchers));
            }
        }
        Expr::Aggregation(a) => {
            if let Some(p) = &a.param {
                collect_metric_refs(p, out);
            }
            collect_metric_refs(&a.expr, out);
        }
        Expr::Binary(b) => {
            collect_metric_refs(&b.lhs, out);
            collect_metric_refs(&b.rhs, out);
        }
        Expr::Number(_) | Expr::Str(_) => {}
    }
}

/// How far the tree's `offset` modifiers reach back (positive) and forward
/// (negative offsets) from the evaluation time. Over-wide is safe; it only
/// pads the scan window.
pub(super) fn offset_reach(expr: &crate::ast::Expr) -> (i64, i64) {
    use crate::ast::Expr;
    let widen = |a: (i64, i64), b: (i64, i64)| (a.0.max(b.0), a.1.max(b.1));
    let step = |o: i64| (o.max(0), o.saturating_neg().max(0));
    match expr {
        // Planner padding: runs after `resolve_durations`, so a `Pending` here under-pads only.
        Expr::Selector(s) => step(s.offset_ns.as_ref().map_or(0, |d| d.ns_or(0))),
        Expr::Range(r) => {
            let (b, f) = offset_reach(&r.expr);
            let (ob, of) = step(r.offset_ns.ns_or(0));
            (b.saturating_add(ob), f.saturating_add(of))
        }
        Expr::Paren(e) | Expr::Unary(_, e) => offset_reach(e),
        Expr::Call(c) => c.args.iter().map(offset_reach).fold((0, 0), widen),
        Expr::Aggregation(a) => {
            let p = a.param.as_ref().map_or((0, 0), |p| offset_reach(p));
            widen(p, offset_reach(&a.expr))
        }
        Expr::Binary(b) => widen(offset_reach(&b.lhs), offset_reach(&b.rhs)),
        Expr::Number(_) | Expr::Str(_) => (0, 0),
    }
}

/// Earliest and latest `@` time in the tree, if any. The scan must cover them
/// even when they lie outside the query's own time range.
pub(super) fn at_bounds(expr: &crate::ast::Expr) -> Option<(i64, i64)> {
    use crate::ast::Expr;
    let merge = |a: Option<(i64, i64)>, b: Option<(i64, i64)>| match (a, b) {
        (Some(a), Some(b)) => Some((a.0.min(b.0), a.1.max(b.1))),
        (a, b) => a.or(b),
    };
    // `@ start()` and `@ end()` sit inside the query window, which the scan already covers.
    let own = |t: Option<crate::ast::AtTime>| match t {
        Some(crate::ast::AtTime::Fixed(t)) => Some((t, t)),
        _ => None,
    };
    match expr {
        Expr::Selector(s) => own(s.at_ns),
        Expr::Range(r) => merge(own(r.at_ns), at_bounds(&r.expr)),
        Expr::Paren(e) | Expr::Unary(_, e) => at_bounds(e),
        Expr::Call(c) => c.args.iter().fold(None, |acc, a| merge(acc, at_bounds(a))),
        Expr::Aggregation(a) => merge(a.param.as_deref().and_then(at_bounds), at_bounds(&a.expr)),
        Expr::Binary(b) => merge(at_bounds(&b.lhs), at_bounds(&b.rhs)),
        Expr::Number(_) | Expr::Str(_) => None,
    }
}

/// Whether any range in the tree has one of the given modifiers. `anchored` reads one
/// lookback before the window, `smoothed` one lookback before and after it.
pub(super) fn range_modifier_in(
    expr: &crate::ast::Expr,
    want: &[crate::ast::RangeModifier],
) -> bool {
    use crate::ast::Expr;
    match expr {
        Expr::Range(r) => {
            r.modifier.as_ref().is_some_and(|m| want.contains(m))
                || range_modifier_in(&r.expr, want)
        }
        Expr::Paren(e) | Expr::Unary(_, e) => range_modifier_in(e, want),
        Expr::Call(c) => c.args.iter().any(|a| range_modifier_in(a, want)),
        Expr::Aggregation(a) => {
            a.param
                .as_deref()
                .is_some_and(|p| range_modifier_in(p, want))
                || range_modifier_in(&a.expr, want)
        }
        Expr::Binary(b) => range_modifier_in(&b.lhs, want) || range_modifier_in(&b.rhs, want),
        // A bare selector's own `anchored` / `smoothed` modifier widens its scan like a range's.
        Expr::Selector(s) => s.modifier.is_some_and(|m| want.contains(&m)),
        Expr::Number(_) | Expr::Str(_) => false,
    }
}

/// Largest [range] duration in the tree (scan lookback padding).
pub(super) fn max_range_ns(expr: &crate::ast::Expr) -> i64 {
    use crate::ast::Expr;
    match expr {
        // Planner padding: runs after `resolve_durations` (see `offset_reach`).
        Expr::Range(r) => r.range_ns.ns_or(0).max(max_range_ns(&r.expr)),
        Expr::Paren(e) | Expr::Unary(_, e) => max_range_ns(e),
        Expr::Call(c) => c.args.iter().map(max_range_ns).max().unwrap_or(0),
        Expr::Aggregation(a) => {
            let from_param = a.param.as_ref().map(|p| max_range_ns(p)).unwrap_or(0);
            from_param.max(max_range_ns(&a.expr))
        }
        Expr::Binary(b) => max_range_ns(&b.lhs).max(max_range_ns(&b.rhs)),
        Expr::Number(_) | Expr::Str(_) | Expr::Selector(_) => 0,
    }
}

/// How an expression reads one metric, which decides whether rollup buckets can
/// stand in for raw samples that have expired.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Usage {
    /// Read some way a bucket cannot answer exactly: a subquery, a function over
    /// the samples themselves (quantile, stddev, changes, ...) or a native histogram.
    pub raw_only: bool,
    /// Narrowest range window applied directly to the metric (0 = none).
    pub min_range_ns: i64,
}

/// Per-metric [`Usage`] of an expression.
pub(super) fn metric_usage(expr: &crate::ast::Expr) -> std::collections::HashMap<String, Usage> {
    let mut out = std::collections::HashMap::new();
    collect_usage(expr, false, &mut out);
    out
}

fn collect_usage(
    expr: &crate::ast::Expr,
    inside_subquery: bool,
    out: &mut std::collections::HashMap<String, Usage>,
) {
    use crate::ast::Expr;
    match expr {
        Expr::Selector(s) => {
            if let Some(name) = &s.metric_name {
                let u = out.entry(name.clone()).or_default();
                u.raw_only |= inside_subquery;
            }
        }
        Expr::Paren(e) | Expr::Unary(_, e) => collect_usage(e, inside_subquery, out),
        Expr::Call(c) => {
            for a in &c.args {
                match a {
                    // A range selector straight under a function a bucket can answer.
                    Expr::Range(r) if r.step_ns.is_none() => {
                        if let Expr::Selector(s) = &*r.expr {
                            if let Some(name) = &s.metric_name {
                                let u = out.entry(name.clone()).or_default();
                                if crate::lang::is_rollup(&c.name) && !inside_subquery {
                                    // Planner input: runs after `resolve_durations`.
                                    let range = r.range_ns.ns_or(0);
                                    u.min_range_ns = if u.min_range_ns == 0 {
                                        range
                                    } else {
                                        u.min_range_ns.min(range)
                                    };
                                } else {
                                    u.raw_only = true;
                                }
                                continue;
                            }
                        }
                        collect_usage(a, inside_subquery, out);
                    }
                    _ => collect_usage(a, inside_subquery, out),
                }
            }
        }
        Expr::Aggregation(a) => {
            if let Some(p) = &a.param {
                collect_usage(p, inside_subquery, out);
            }
            collect_usage(&a.expr, inside_subquery, out);
        }
        Expr::Binary(b) => {
            collect_usage(&b.lhs, inside_subquery, out);
            collect_usage(&b.rhs, inside_subquery, out);
        }
        // A bare range or a subquery reads the samples themselves.
        Expr::Range(r) => collect_usage(&r.expr, true, out),
        Expr::Number(_) | Expr::Str(_) => {}
    }
}

/// Drops the __name__ label (computed results are nameless, PromQL-style).
fn strip_metric_name(labels: &parqtel_core::LabelSet) -> parqtel_core::LabelSet {
    let mut out = parqtel_core::LabelSet::default();
    for (k, v) in labels.iter() {
        if k == "__name__" {
            continue;
        }
        out = out.merge(
            &parqtel_core::LabelSet::try_from_iter(vec![(k.to_string(), v.to_string())])
                .unwrap_or_default(),
        );
    }
    out
}
