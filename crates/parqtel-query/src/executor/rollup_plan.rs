//! Choosing between raw samples and rollup buckets for one metric.
//!
//! The rollup region ends at the oldest raw block's start rounded up to
//! a bucket boundary, capped by the newest built window. The executor rejects
//! overlap between raw points and rollup buckets of the same series.
//!
//! The 5-minute tier serves recent rollup history and the 1-hour tier serves
//! older history. The planner rejects range windows narrower than a tier's
//! buckets; the executor widens the step when needed.

use super::series::Usage;
use super::QueryExecutor;
use crate::ast::RolledBucket;
use parqtel_core::storage::rollup::{read_tier, record_rollup_read, Tier};
use parqtel_core::storage::scanner::{RowBudget, SeriesFilter};
use parqtel_core::Scanner;
use parqtel_core::{Error, LabelSet, Result};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Rollup history to merge with a metric's raw samples.
pub(super) struct RolledMetric {
    /// Exclusive end of the rollup region.
    pub seam: i64,
    /// Where raw samples start (the oldest raw block of the metric).
    pub frontier: i64,
    /// Widest bucket used. A range step finer than this is widened to it.
    pub max_width_ns: i64,
    /// Bucket rows read, charged to the query's raw-sample budget.
    pub rows: usize,
    /// Tiers that contributed, oldest first.
    pub tiers: Vec<&'static str>,
    pub series: Vec<(LabelSet, Vec<RolledBucket>)>,
}

fn align_down(t: i64, w: i64) -> i64 {
    t.div_euclid(w) * w
}

fn align_up(t: i64, w: i64) -> i64 {
    align_down(t.saturating_add(w - 1), w)
}

fn secs(ns: i64) -> String {
    format!("{}s", ns / 1_000_000_000)
}

/// True when some rolled bucket holds data before `frontier` that raw no longer
/// has. A bucket that straddles the frontier was built from data raw still
/// holds, so it does not count: only history raw has expired is real rollup history.
fn holds_expired_history(series: &[(LabelSet, Vec<RolledBucket>)], frontier: i64) -> bool {
    series
        .iter()
        .any(|(_, buckets)| buckets.iter().any(|b| b.bucket.first_ts < frontier))
}

impl QueryExecutor {
    /// `Ok(None)` when raw data reaches back to `scan_start` (the common case)
    /// or no tier has anything older.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn plan_rollup(
        &self,
        name: &str,
        usage: Usage,
        filter: Option<SeriesFilter>,
        scan_start: i64,
        end_ns: i64,
        budget_left: usize,
    ) -> Result<Option<RolledMetric>> {
        let Some((five, hour)) = &self.rollups else {
            return Ok(None);
        };
        // Blocks are sorted by start, so the first one that may hold the metric
        // is the oldest. An unknown-metrics block counts as holding it.
        let frontier = {
            let idx = self.index.read().await;
            idx.blocks
                .iter()
                .take_while(|b| b.start_timestamp_ns <= end_ns)
                .find(|b| b.metric_names.is_empty() || b.metric_names.contains(name))
                .map_or(end_ns.saturating_add(1), |b| b.start_timestamp_ns)
        };
        if frontier <= scan_start {
            return Ok(None);
        }
        let ends = |idx: &parqtel_core::BlockIndex| {
            (
                idx.blocks.first().map(|b| b.start_timestamp_ns),
                idx.blocks.last().map(|b| b.start_timestamp_ns),
            )
        };
        let ((f5, last5), (f1, last1)) = (ends(&*five.read().await), ends(&*hour.read().await));
        let (five_w, hour_w) = (Tier::FiveMin.bucket_ns(), Tier::OneHour.bucket_ns());

        // Segments in time order, the newest ending at the seam. The 5m tier
        // serves from its oldest block; the 1h tier serves what is older.
        let five_serves = f5.is_some_and(|f| f < frontier);
        // The seam is the frontier rounded up to a bucket, but never past the
        // newest built window: raw data still covers whatever the tier has not
        // built yet.
        let (bucket_w, built_end) = if five_serves {
            (five_w, last5.map(|l| l + Tier::FiveMin.window_ns()))
        } else {
            (hour_w, last1.map(|l| l + Tier::OneHour.window_ns()))
        };
        let seam = align_up(frontier, bucket_w).min(built_end.unwrap_or(i64::MIN));
        let mut segments = Vec::new();
        if let (true, Some(f5)) = (five_serves, f5) {
            if let Some(f1) = f1 {
                let s = f1.max(align_down(scan_start, hour_w));
                if s < f5 {
                    segments.push((Tier::OneHour, s, f5));
                }
            }
            let s = f5.max(align_down(scan_start, five_w));
            if s < seam {
                segments.push((Tier::FiveMin, s, seam));
            }
        } else if let Some(f1) = f1 {
            let s = f1.max(align_down(scan_start, hour_w));
            if s < seam {
                segments.push((Tier::OneHour, s, seam));
            }
        }
        if segments.is_empty() {
            return Ok(None);
        }

        let budget = Arc::new(RowBudget::new(budget_left as u64));
        let mut by_series: BTreeMap<u64, (LabelSet, Vec<RolledBucket>)> = BTreeMap::new();
        let mut rows = 0usize;
        let mut max_width_ns = 0;
        let mut tiers = Vec::new();
        for (tier, start, end) in segments {
            let width = tier.bucket_ns();
            tiers.push(tier.name());
            max_width_ns = max_width_ns.max(width);
            let tier_index = if tier == Tier::FiveMin { five } else { hour };
            let blocks = tier_index.read().await.query(start, end - 1, None);
            let (metric, keep, b) = (name.to_string(), filter.clone(), budget.clone());
            let slot = Scanner::scan_slot().await?;
            let read = tokio::task::spawn_blocking(move || {
                let _slot = slot.enter();
                read_tier(&blocks, &metric, &[(start, end)], keep.as_ref(), &b)
            })
            .await
            .map_err(|e| Error::Internal(format!("rollup read task panicked: {e}")))??;

            if let Some(window) = read.skipped.first() {
                return Err(Error::Validation(format!(
                    "{name}: raw samples before {} have expired and the {} rollup of the window at {} \
                     does not summarise this metric (histogram, summary or too large)",
                    secs(frontier),
                    tier.name(),
                    secs(window.0)
                )));
            }
            // Every window of the segment must have a block: a hole is either
            // data that was never rolled up or a build still pending, and
            // answering across it would silently drop history.
            let win = tier.window_ns();
            let mut w = align_down(start, win);
            while w < end {
                if !read.covered.iter().any(|c| c.0 == w) {
                    return Err(Error::Internal(format!(
                        "{name}: the {} rollup has no block for the window at {}",
                        tier.name(),
                        secs(w)
                    )));
                }
                w += win;
            }
            record_rollup_read(tier, read.rows_read);
            rows += read.rows_read as usize;
            for s in read.series {
                let slot = by_series
                    .entry(s.labels.fingerprint())
                    .or_insert_with(|| (s.labels.clone(), Vec::new()));
                slot.1
                    .extend(s.buckets.into_iter().map(|bucket| RolledBucket {
                        width_ns: width,
                        bucket,
                    }));
            }
        }
        let series: Vec<(LabelSet, Vec<RolledBucket>)> = by_series
            .into_values()
            .map(|(labels, mut buckets)| {
                buckets.sort_by_key(|b| b.bucket.ts);
                (labels, buckets)
            })
            .collect();
        // Without expired history the rollup adds nothing raw does not hold, so raw alone
        // answers the query and the resolution limits do not apply.
        if !holds_expired_history(&series, frontier) {
            return Ok(None);
        }
        if usage.raw_only {
            return Err(Error::Validation(format!(
                "{name}: raw samples before {} have expired and this expression cannot be \
                 answered from the {} rollup (only instant selectors and sum, count, avg, min, \
                 max, last, present_over_time, rate, increase and delta over a selector can)",
                secs(frontier),
                tiers.join("+")
            )));
        }
        if usage.min_range_ns > 0 && max_width_ns > usage.min_range_ns {
            return Err(Error::Validation(format!(
                "{name}: history before {} exists only at {} resolution; use range windows of \
                 at least {}",
                secs(frontier),
                tiers.join("+"),
                secs(max_width_ns)
            )));
        }
        Ok(Some(RolledMetric {
            seam,
            frontier,
            max_width_ns,
            rows,
            tiers,
            series,
        }))
    }
}
