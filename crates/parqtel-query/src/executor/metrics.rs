//! Metric queries: PromQL ASTs and the legacy query plan.

use super::series::{
    apply_post_processing, at_bounds, build_limited_series_data, collect_metric_refs,
    evaluate_steps_to_series, max_range_ns, metric_usage, offset_reach, range_modifier_in,
    series_filter, series_selector, union_series_filter, v_to_f64,
};
use super::QueryExecutor;
use crate::ast::RangeModifier;
use crate::matcher::selector_key;
use crate::models::{QueryResult, Sample, TimeSeries};
use crate::plan::{bounded_step, QueryPlan};
use parqtel_core::{LabelSet, MetricValue, Result, Scanner};
use std::collections::BTreeMap;
use std::time::Instant;

/// Whether each series `expr` reads becomes at most one series of its result,
/// so that cutting the input cuts the result and changes nothing else.
fn one_series_out_per_series_in(expr: &crate::ast::Expr) -> bool {
    use crate::ast::Expr;
    match expr {
        Expr::Selector(s) => s.metric_name.is_some(),
        Expr::Paren(e) | Expr::Range(crate::ast::RangeExpr { expr: e, .. }) => {
            one_series_out_per_series_in(e)
        }
        Expr::Call(c) => {
            let name = c.name.as_str();
            // `absent_over_time` folds its input; `quantile_over_time` takes two
            // arguments.
            let per_series = name.ends_with("_over_time") && name != "absent_over_time"
                || matches!(
                    name,
                    "rate"
                        | "irate"
                        | "increase"
                        | "delta"
                        | "idelta"
                        | "deriv"
                        | "changes"
                        | "resets"
                );
            per_series && matches!(&c.args[..], [only] if one_series_out_per_series_in(only))
        }
        _ => false,
    }
}

/// Whether `expr` reads every series through a plain instant selector: no range
/// or subquery, and no `offset`, `@` or modifier that moves what is read.
fn instant_selectors_only(expr: &crate::ast::Expr) -> bool {
    use crate::ast::Expr;
    match expr {
        Expr::Selector(s) => s.offset_ns.is_none() && s.at_ns.is_none() && s.modifier.is_none(),
        Expr::Number(_) | Expr::Str(_) => true,
        Expr::Paren(e) | Expr::Unary(_, e) => instant_selectors_only(e),
        Expr::Call(c) => c.args.iter().all(instant_selectors_only),
        Expr::Aggregation(a) => {
            instant_selectors_only(&a.expr) && a.param.as_deref().is_none_or(instant_selectors_only)
        }
        Expr::Binary(b) => instant_selectors_only(&b.lhs) && instant_selectors_only(&b.rhs),
        Expr::Range(_) => false,
    }
}

/// Cuts a result to `query.max_series` series and says so. `cut` is the number of
/// series matched when the scan already applied the limit.
fn cap_series(
    series: &mut Vec<TimeSeries>,
    max_series: usize,
    cut: Option<usize>,
    warnings: &mut Vec<String>,
) {
    let total = cut.or_else(|| (series.len() > max_series).then_some(series.len()));
    series.truncate(max_series);
    if let Some(total) = total {
        warnings.push(format!(
            "showing {} of {total} series (query.max_series)",
            series.len()
        ));
    }
}

impl QueryExecutor {
    /// Executes a [QueryPlan] for metrics and returns a [QueryResult].
    /// Executes a parsed AST query. Loads every metric
    /// referenced in the tree once, then evaluates per step.
    pub async fn execute_ast(
        &self,
        expr: &crate::ast::Expr,
        start_ns: i64,
        end_ns: i64,
        step_ns: Option<i64>,
    ) -> Result<QueryResult> {
        self.execute_ast_requested(expr, start_ns, end_ns, step_ns, step_ns)
            .await
    }

    /// Like [`Self::execute_ast`], with the step the caller requested. `step()` reports
    /// `requested_step`, while evaluation uses the (capped, widened) `step_ns`.
    pub async fn execute_ast_requested(
        &self,
        expr: &crate::ast::Expr,
        start_ns: i64,
        end_ns: i64,
        step_ns: Option<i64>,
        requested_step: Option<i64>,
    ) -> Result<QueryResult> {
        let start_time = Instant::now();
        // Window-dependent durations (`step()`, `range()`) resolve against the requested window
        // before planning, so the planner and evaluator only see resolved values.
        let resolved = expr.resolve_durations(crate::ast::duration_window(
            start_ns,
            end_ns,
            requested_step,
        ))?;
        let expr = &resolved;
        // Whatever the caller asked for, a range never evaluates more than
        // `max_samples_per_series` timestamps.
        let step_ns = match step_ns {
            // An inclusive range evaluates `end` as well, so `max_samples_per_series`
            // evaluations need `max_samples_per_series - 1` intervals.
            Some(step) if end_ns > start_ns => {
                let capped = bounded_step(
                    start_ns,
                    end_ns,
                    step,
                    self.max_samples_per_series.saturating_sub(1).max(1),
                )?;
                // A step longer than the range evaluates `start` only: keep it past the
                // inclusive end. Otherwise the capped step is used unchanged.
                let span = end_ns - start_ns;
                Some(if step > span { span + 1 } else { capped })
            }
            other => other,
        };

        // Collect referenced metric names + their selectors' matchers.
        let mut refs: Vec<(String, Vec<crate::matcher::LabelMatcher>)> = Vec::new();
        collect_metric_refs(expr, &mut refs);
        // A nameless selector reads every stored metric its matchers accept, so each such
        // metric is loaded (the eval side iterates the same names).
        if has_nameless_selector(expr) {
            let catalog = self.list_metrics().await;
            collect_nameless_refs(expr, &catalog, &mut refs);
        }
        // A selector written twice reads the same series once. Loading it per
        // leaf would append its series to the metric's slot again, and every
        // selector over that metric would then see each series twice.
        let mut seen_selectors = std::collections::HashSet::new();
        // Series are cut before evaluation only where each input series is one
        // output series. Anything that combines series must read them all, or its
        // answer is silently wrong.
        let scan_cap = if one_series_out_per_series_in(expr) {
            self.max_series
        } else {
            usize::MAX
        };
        refs.retain(|(name, matchers)| seen_selectors.insert(selector_key(name, matchers)));
        // The distinct selectors of one metric share a physical read. Metrics keep
        // the order they first appear in.
        let mut groups: Vec<(String, Vec<Vec<crate::matcher::LabelMatcher>>)> = Vec::new();
        for (name, matchers) in std::mem::take(&mut refs) {
            match groups.iter_mut().find(|(n, _)| *n == name) {
                Some((_, selectors)) => selectors.push(matchers),
                None => groups.push((name, vec![matchers])),
            }
        }
        // Selector-free expressions (time(), pi(), vector(1), minute(), …)
        // are still valid instant queries — evaluate them against an empty
        // SeriesData instead of short-circuiting to an empty result.
        let mut data: crate::ast::SeriesData = Default::default();
        // Native-histogram channel: OTLP explicit-bucket samples kept in
        // structured form for the histogram_* function family.
        let mut hist_data: crate::ast::HistData = Default::default();
        // History older than the raw blocks, served from rollup tiers.
        let mut rolled: crate::ast::RollupData = Default::default();
        let mut warnings: Vec<String> = Vec::new();
        let usages = metric_usage(expr);
        // Widest rollup bucket any metric needed; a finer step is widened to it.
        let mut min_step = 0i64;
        let mut points_scanned: u64 = 0;
        let mut total_series = 0usize;
        let mut scanned_blocks = 0usize;
        let mut truncated_blocks = 0usize;
        // Raw samples read so far, across every metric the expression names.
        let mut raw_read = 0usize;

        // Volume histogram: 60 buckets over the visible timeline
        // [start_ns, end_ns], counting EVERY matched point — not just the
        // samples that survive series truncation — so the UI volume bars
        // show complete event counts for any timeline, exactly like the
        // legacy plan path does.
        let window_ns = (end_ns - start_ns) / 60;
        let mut volume_summary = vec![0u64; 60];
        // A query of instant selectors alone sees one sample a series at each
        // evaluation time, so the scan can leave the others out.
        let grid = (!groups.is_empty() && instant_selectors_only(expr)).then(|| {
            parqtel_core::storage::scanner::StepGrid {
                start_ns,
                // An instant query has one evaluation time.
                step_ns: step_ns.unwrap_or(i64::MAX),
            }
        });
        if !groups.is_empty() {
            // Extend the scan range so range selectors reaching before `start`
            // still see samples (window lookback).
            let max_range = max_range_ns(expr);
            // An offset moves the data an evaluation reads, so the scan follows it:
            // back for positive offsets, past `end_ns` for negative ones.
            let (reach_back, reach_fwd) = offset_reach(expr);
            let mut pad = max_range
                .saturating_add(self.lookback_ns)
                .max(60_000_000_000);
            if reach_back > 0 {
                pad = pad.max(self.lookback_ns).saturating_add(reach_back);
            }
            // `anchored` / `smoothed` read the sample one lookback before the window.
            if range_modifier_in(expr, &[RangeModifier::Anchored, RangeModifier::Smoothed]) {
                pad = pad.saturating_add(self.lookback_ns);
            }
            let (at_lo, at_hi) = at_bounds(expr).unwrap_or((start_ns, end_ns));
            let scan_start = start_ns.min(at_lo).saturating_sub(pad);
            // `smoothed` interpolates the right edge from one lookback forward.
            let fwd_lookback = if range_modifier_in(expr, &[RangeModifier::Smoothed]) {
                self.lookback_ns
            } else {
                0
            };
            let scan_end = end_ns
                .max(at_hi)
                .saturating_add(reach_fwd)
                .saturating_add(fwd_lookback);
            for (name, selector_matchers) in &groups {
                // One read serves every selector of this metric. Buffered and remote
                // rows are narrowed by what any of them accepts; each selector's own
                // matchers still decide what it sees when it is evaluated.
                let filters: Vec<_> = selector_matchers
                    .iter()
                    .map(|matchers| series_filter(matchers, name))
                    .collect();
                let filter = union_series_filter(&filters);
                let selectors: Vec<_> = selector_matchers
                    .iter()
                    .map(|matchers| series_selector(matchers, name))
                    .collect();
                // Time before the oldest raw block comes from rollups, if any.
                let plan = self
                    .plan_rollup(
                        name,
                        usages.get(name).copied().unwrap_or_default(),
                        filter.clone(),
                        scan_start,
                        scan_end,
                        self.max_raw_samples.saturating_sub(raw_read),
                    )
                    .await?;
                if let Some(plan) = &plan {
                    min_step = min_step.max(plan.max_width_ns);
                    raw_read += plan.rows;
                    warnings.push(format!(
                        "{name}: history before {} is served from {} rollups; range functions \
                         use whole buckets selected by midpoint and may differ at window edges",
                        plan.frontier / 1_000_000_000,
                        plan.tiers.join("+")
                    ));
                }
                // A block planned and then retired or replaced (a compaction landing
                // mid-query) fails the scan with `SourceChanged`. The block list, the
                // buffer and the remote rows are read again and the scan repeated
                // once: the merged block is in the new list, and its rows may have
                // left the buffer.
                let mut attempt = 0;
                let scan = loop {
                    let blocks = {
                        let idx = self.index.read().await;
                        idx.query(scan_start, scan_end, Some(name))
                    };
                    let (mut buffered, mut buffered_rows) = self
                        .buffer
                        .scan_metrics_filtered(name, scan_start, scan_end, filter.as_ref())
                        .await;
                    // Reader tier: the writers still hold the unflushed seconds.
                    let remote = self
                        .remote_points_for(name, scan_start, scan_end, filter.as_ref())
                        .await;
                    let added = Self::merge_remote_points(&mut buffered, remote);
                    buffered_rows += added as u64;
                    // A rollup may widen the step after an earlier metric was read.
                    let on_grid = plan.is_none() && (groups.len() == 1 || self.rollups.is_none());
                    match Scanner::scan_selectors_stepped(
                        blocks,
                        name.clone(),
                        scan_start,
                        scan_end,
                        selectors.clone(),
                        scan_cap,
                        start_ns,
                        window_ns,
                        buffered,
                        buffered_rows,
                        self.max_raw_samples.saturating_sub(raw_read),
                        grid.filter(|_| on_grid),
                    )
                    .await
                    {
                        Err(parqtel_core::Error::SourceChanged(why)) if attempt == 0 => {
                            tracing::debug!("{name}: {why}; scanning the current blocks");
                            attempt += 1;
                        }
                        other => break other?,
                    }
                };
                raw_read += scan.points.len();
                points_scanned += scan.rows_considered;
                scanned_blocks += scan.scanned_blocks;
                truncated_blocks += scan.truncated_blocks;

                // Grouping and value conversion run on the blocking pool.
                let (total, volume) = (scan.total_series, scan.volume);
                let mut fingerprints = scan.matched_fingerprints;
                let built = tokio::task::spawn_blocking(move || {
                    build_limited_series_data(scan.points, total, volume)
                })
                .await
                .map_err(|e| {
                    parqtel_core::Error::Internal(format!("series grouping task panicked: {e}"))
                })?;
                let mut numeric = built.numeric;
                let mut metric_total = built.total_series;
                let mut buckets: Option<(i64, Vec<Vec<crate::ast::RolledBucket>>)> = None;
                if let Some(plan) = plan {
                    // Rolled series join each selector's own matches, and the series
                    // limit applies to raw and rolled together by the same
                    // ascending-fingerprint rule the scan uses.
                    fingerprints.extend(plan.series.iter().map(|(l, _)| l.fingerprint()));
                    fingerprints.sort_unstable();
                    fingerprints.dedup();
                    metric_total = fingerprints.len();
                    let keep: std::collections::HashSet<u64> =
                        fingerprints.iter().take(scan_cap).copied().collect();
                    numeric.retain(|(l, _)| keep.contains(&l.fingerprint()));
                    let mut by_fp: std::collections::HashMap<u64, Vec<crate::ast::RolledBucket>> =
                        Default::default();
                    for (labels, series_buckets) in plan.series {
                        let fp = labels.fingerprint();
                        if !keep.contains(&fp) {
                            continue;
                        }
                        if !numeric.iter().any(|(l, _)| l.fingerprint() == fp) {
                            numeric.push((crate::ast::shared_labels(labels), Vec::new()));
                        }
                        by_fp.insert(fp, series_buckets);
                    }
                    numeric.sort_by_key(|(l, _)| l.fingerprint());
                    let mut aligned = Vec::with_capacity(numeric.len());
                    for (labels, points) in numeric.iter_mut() {
                        let series_buckets =
                            by_fp.remove(&labels.fingerprint()).unwrap_or_default();
                        let in_bucket = |ts: i64| {
                            let i = series_buckets.partition_point(|b| b.bucket.ts <= ts);
                            i > 0
                                && ts
                                    < series_buckets[i - 1].bucket.ts
                                        + series_buckets[i - 1].width_ns
                        };
                        // Raw samples from the frontier up to the seam are duplicates of a
                        // rollup bucket built from the same data: drop them. Earlier samples
                        // inside a bucket are late arrivals the bucket cannot hold: reject.
                        if points
                            .iter()
                            .any(|(ts, _)| *ts < plan.frontier && in_bucket(*ts))
                        {
                            return Err(parqtel_core::Error::Validation(format!(
                                "{name}: raw samples overlap a rollup bucket; cannot combine them without risking lost or duplicated samples"
                            )));
                        }
                        points.retain(|(ts, _)| *ts < plan.frontier || !in_bucket(*ts));
                        aligned.push(series_buckets);
                    }
                    buckets = Some((plan.seam, aligned));
                }
                for (acc, b) in volume_summary.iter_mut().zip(built.volume) {
                    *acc += b;
                }
                total_series += metric_total;
                if let Some((seam, aligned)) = buckets {
                    let r = rolled.entry(name.clone()).or_default();
                    r.seam_ns = seam;
                    r.buckets = aligned;
                }
                data.insert(name.clone(), numeric);
                hist_data.insert(name.clone(), built.histograms);
            }
        } // refs non-empty

        // Keep every rolled metric's buckets parallel to its series.
        for (name, r) in rolled.iter_mut() {
            r.buckets
                .resize(data.get(name).map_or(0, Vec::len), Vec::new());
        }

        // Evaluate per step, on the blocking pool. Everything above this line
        // is I/O (block scan, buffer scan); everything in
        // `evaluate_steps_to_series` is pure CPU with no await point, so
        // running it inline parks a tokio worker for its whole duration and
        // stalls every other request multiplexed onto it.
        let step = match step_ns {
            Some(requested) if requested < min_step => {
                warnings.push(format!(
                    "step widened from {}s to {}s: history before the raw data is only available \
                     at that resolution",
                    requested / 1_000_000_000,
                    min_step / 1_000_000_000
                ));
                min_step
            }
            Some(requested) => requested,
            None => (end_ns - start_ns).max(1),
        };
        // The AST is cloned so the closure can be 'static. An expression is a
        // few dozen nodes, against a CPU cost orders of magnitude larger.
        let eval_expr = expr.clone();
        let lookback_ns = self.lookback_ns;
        // What a result of `max_series` full series holds.
        let max_points = self.max_series.saturating_mul(self.max_samples_per_series);
        let mut series_vec = tokio::task::spawn_blocking(move || {
            evaluate_steps_to_series(
                &eval_expr,
                &data,
                &hist_data,
                &rolled,
                lookback_ns,
                max_points,
                // An instant request (no requested step) is a single point: start == end, so
                // range() is 0 and step() is 0, as in Prometheus.
                match requested_step {
                    Some(requested) => (start_ns, end_ns, step, requested),
                    None => (start_ns, start_ns, step, 0),
                },
            )
        })
        .await
        .map_err(|e| {
            parqtel_core::Error::Internal(format!("query evaluation task panicked: {e}"))
        })??;

        let cut = (scan_cap != usize::MAX && total_series > scan_cap).then_some(total_series);
        cap_series(&mut series_vec, self.max_series, cut, &mut warnings);

        tracing::debug!(
            metric = %format!("{:?}", expr),
            series = total_series,
            points_scanned,
            duration_ms = start_time.elapsed().as_millis(),
            "execute_ast query complete"
        );
        Ok(QueryResult {
            series: series_vec,
            execution_time: start_time.elapsed(),
            points_scanned,
            total_series_count: total_series,
            volume_summary,
            scanned_blocks,
            truncated_blocks,
            warnings,
        })
    }

    pub async fn execute(&self, mut plan: QueryPlan) -> Result<QueryResult> {
        let start_time = Instant::now();
        // Same bound as `execute_ast`; a no-op for an already bounded step.
        if let Some(step) = plan.step_ns {
            plan.step_ns = Some(bounded_step(
                plan.start_ns,
                plan.end_ns,
                step,
                plan.max_samples_per_series,
            )?);
        }

        let filter = series_filter(&plan.matchers, &plan.metric_name);
        let window_ns = (plan.end_ns - plan.start_ns) / 60;
        // A block planned and then retired or replaced fails the scan with
        // `SourceChanged`; the block list and the buffered rows are read again and
        // the scan repeated once.
        let mut attempt = 0;
        let mut blocks_count;
        let one_to_one = plan.group_by.is_empty()
            && plan.group_without.is_empty()
            && plan.topk_n.is_none()
            && plan.label_replace.is_none();
        let scan_cap = if one_to_one {
            plan.max_series
        } else {
            usize::MAX
        };
        let scan = loop {
            let blocks = {
                let idx = self.index.read().await;
                idx.query(plan.start_ns, plan.end_ns, Some(&plan.metric_name))
            };
            blocks_count = blocks.len();
            let (mut buffered, mut buffered_rows) = self
                .buffer
                .scan_metrics_filtered(
                    &plan.metric_name,
                    plan.start_ns,
                    plan.end_ns,
                    filter.as_ref(),
                )
                .await;
            let remote = self
                .remote_points_for(
                    &plan.metric_name,
                    plan.start_ns,
                    plan.end_ns,
                    filter.as_ref(),
                )
                .await;
            let added = Self::merge_remote_points(&mut buffered, remote);
            buffered_rows += added as u64;
            match Scanner::scan_filtered_limited(
                blocks,
                plan.metric_name.clone(),
                plan.start_ns,
                plan.end_ns,
                series_selector(&plan.matchers, &plan.metric_name),
                scan_cap,
                plan.start_ns,
                window_ns,
                buffered,
                buffered_rows,
                self.max_raw_samples,
            )
            .await
            {
                Err(parqtel_core::Error::SourceChanged(why)) if attempt == 0 => {
                    tracing::debug!("{}: {why}; scanning the current blocks", plan.metric_name);
                    attempt += 1;
                }
                other => break other?,
            }
        };
        let points_scanned = scan.rows_considered;
        let total_series_count = scan.total_series;
        let volume_summary = scan.volume.to_vec();
        let scanned_blocks = scan.scanned_blocks;
        let truncated_blocks = scan.truncated_blocks;
        let mut series_map: BTreeMap<u64, (LabelSet, Vec<(i64, MetricValue)>)> = BTreeMap::new();
        for dp in scan.points {
            let fp = dp.labels.fingerprint();
            let entry = series_map
                .entry(fp)
                .or_insert_with(|| (dp.labels.clone(), Vec::new()));
            entry.1.push((dp.timestamp_ns, dp.value));
        }

        // Downsample and format results.
        let mut results = Vec::new();
        for (_, (mut labels, mut points)) in series_map {
            // Float functions skip native histogram samples (Prometheus filterFloats); only
            // histogram_quantile reads them here.
            if plan.aggregation != Some(crate::plan::AggregationOp::HistogramQuantile) {
                points.retain(|(_, v)| {
                    !matches!(
                        v,
                        MetricValue::Histogram(_) | MetricValue::NativeHistogram(_)
                    )
                });
                if points.is_empty() {
                    continue;
                }
            }
            points.sort_by_key(|(timestamp, _)| *timestamp);
            // Selectors and label-preserving functions keep the name; value transforms do not.
            if !matches!(
                plan.aggregation,
                Some(
                    crate::plan::AggregationOp::Rate
                        | crate::plan::AggregationOp::Irate
                        | crate::plan::AggregationOp::Increase
                        | crate::plan::AggregationOp::Delta
                        | crate::plan::AggregationOp::HistogramQuantile
                        | crate::plan::AggregationOp::Abs
                        | crate::plan::AggregationOp::Ceil
                        | crate::plan::AggregationOp::Floor
                        | crate::plan::AggregationOp::Round
                        | crate::plan::AggregationOp::ClampMin
                        | crate::plan::AggregationOp::ClampMax
                )
            ) {
                labels = labels.merge(&LabelSet::try_from_iter(vec![(
                    "__name__",
                    plan.metric_name.clone(),
                )])?);
            }

            let samples = if let Some(step) = plan.step_ns {
                if let Some(op) = plan.aggregation {
                    crate::aggregation::downsample_plan(
                        points,
                        plan.start_ns,
                        plan.end_ns,
                        step,
                        plan.range_ns,
                        op,
                        plan.quantile,
                        plan.scalar_param,
                        plan.clamp,
                    )
                } else {
                    points
                        .into_iter()
                        .map(|(t, v)| Sample {
                            timestamp_ns: t,
                            value: v_to_f64(&v),
                        })
                        .collect()
                }
            } else {
                // Instant plans carry no step, so point-wise transforms apply per sample.
                use crate::plan::AggregationOp::{Abs, Ceil, ClampMax, ClampMin, Floor, Round};
                let op = plan
                    .aggregation
                    .filter(|op| matches!(op, Abs | Ceil | Floor | Round | ClampMin | ClampMax));
                points
                    .into_iter()
                    .map(|(t, v)| Sample {
                        timestamp_ns: t,
                        value: match op {
                            Some(op) => crate::aggregation::aggregate(
                                op,
                                &[(t, v)],
                                None,
                                plan.scalar_param,
                                plan.clamp,
                            )
                            .unwrap_or(f64::NAN),
                            None => v_to_f64(&v),
                        },
                    })
                    .collect()
            };

            results.push(TimeSeries { labels, samples });
        }
        results = apply_post_processing(results, &plan);
        let mut warnings = Vec::new();
        let cut = (one_to_one && total_series_count > scan_cap).then_some(total_series_count);
        cap_series(&mut results, plan.max_series, cut, &mut warnings);

        tracing::debug!(
            metric = %plan.metric_name,
            blocks = blocks_count,
            series = total_series_count,
            points_scanned,
            duration_ms = start_time.elapsed().as_millis(),
            "query execute complete"
        );
        Ok(QueryResult {
            series: results,
            execution_time: start_time.elapsed(),
            points_scanned,
            total_series_count,
            volume_summary,
            scanned_blocks,
            truncated_blocks,
            warnings,
        })
    }
}

/// Pushes a ref for every catalog metric a nameless selector's matchers accept.
fn collect_nameless_refs(
    expr: &crate::ast::Expr,
    catalog: &std::collections::HashSet<String>,
    out: &mut Vec<(String, Vec<crate::matcher::LabelMatcher>)>,
) {
    use crate::ast::Expr;
    match expr {
        Expr::Selector(s) if s.metric_name.is_none() => {
            for name in catalog {
                // The metric name is chosen by its __name__ matchers alone; series-level
                // matchers apply per series at evaluation.
                if s.matchers
                    .iter()
                    .filter(|m| m.name == "__name__")
                    .all(|m| m.matches(Some(name)))
                {
                    out.push((name.clone(), s.matchers.clone()));
                }
            }
        }
        Expr::Paren(e) | Expr::Unary(_, e) | Expr::Range(crate::ast::RangeExpr { expr: e, .. }) => {
            collect_nameless_refs(e, catalog, out)
        }
        Expr::Call(c) => c
            .args
            .iter()
            .for_each(|a| collect_nameless_refs(a, catalog, out)),
        Expr::Aggregation(a) => {
            if let Some(p) = &a.param {
                collect_nameless_refs(p, catalog, out);
            }
            collect_nameless_refs(&a.expr, catalog, out);
        }
        Expr::Binary(b) => {
            collect_nameless_refs(&b.lhs, catalog, out);
            collect_nameless_refs(&b.rhs, catalog, out);
        }
        _ => {}
    }
}

/// Whether the tree has a selector with no metric name.
fn has_nameless_selector(expr: &crate::ast::Expr) -> bool {
    use crate::ast::Expr;
    match expr {
        Expr::Selector(s) => s.metric_name.is_none(),
        Expr::Paren(e) | Expr::Unary(_, e) | Expr::Range(crate::ast::RangeExpr { expr: e, .. }) => {
            has_nameless_selector(e)
        }
        Expr::Call(c) => c.args.iter().any(has_nameless_selector),
        Expr::Aggregation(a) => {
            a.param.as_deref().is_some_and(has_nameless_selector) || has_nameless_selector(&a.expr)
        }
        Expr::Binary(b) => has_nameless_selector(&b.lhs) || has_nameless_selector(&b.rhs),
        Expr::Number(_) | Expr::Str(_) => false,
    }
}
