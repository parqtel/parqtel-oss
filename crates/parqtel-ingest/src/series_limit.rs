//! Per-metric series admission.
//!
//! A label explosion in one metric must not degrade every other series. The
//! limiter remembers the stable fingerprint of each admitted label set and
//! refuses new ones past the configured cap; existing series keep ingesting.

use parqtel_core::Metric;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

#[derive(Default)]
pub struct SeriesLimiter {
    limit: usize,
    series: Mutex<HashMap<String, HashSet<u64>>>,
    rejected: Mutex<HashMap<String, u64>>,
}

impl SeriesLimiter {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }

    /// Retain admitted points in their original order and return the rejected count.
    pub fn admit(&self, metric: &mut Metric) -> u64 {
        if self.limit == 0 || metric.data_points.is_empty() {
            return 0;
        }
        let Ok(mut series) = self.series.lock() else {
            return 0;
        };
        let known = series.entry(metric.name.clone()).or_default();
        let mut rejected = 0u64;
        metric.data_points.retain(|point| {
            let fingerprint = point.labels.fingerprint();
            if known.len() < self.limit {
                known.insert(fingerprint);
                true
            } else if known.contains(&fingerprint) {
                true
            } else {
                rejected += 1;
                false
            }
        });
        drop(series);
        if rejected > 0 {
            if let Ok(mut counts) = self.rejected.lock() {
                *counts.entry(metric.name.clone()).or_default() += rejected;
            }
        }
        rejected
    }

    /// Admits every point of `metrics` or none of them.
    ///
    /// [`Self::admit`] drops the points past the cap and lets the rest through,
    /// which suits live ingest. A caller that must know its whole batch was
    /// stored (a recording rule, whose progress advances on success) cannot
    /// accept a partial batch. Nothing is recorded as admitted unless all of it
    /// fits; on refusal the rejected points are counted and returned.
    pub fn admit_all(&self, metrics: &[Metric]) -> Result<(), u64> {
        if self.limit == 0 {
            return Ok(());
        }
        let Ok(mut series) = self.series.lock() else {
            return Ok(());
        };
        let mut added: HashMap<&str, HashSet<u64>> = HashMap::new();
        let mut rejected: HashMap<&str, u64> = HashMap::new();
        for metric in metrics {
            let known = series.get(&metric.name);
            let extra = added.entry(metric.name.as_str()).or_default();
            for point in &metric.data_points {
                let fingerprint = point.labels.fingerprint();
                if known.is_some_and(|k| k.contains(&fingerprint)) || extra.contains(&fingerprint) {
                    continue;
                }
                if known.map_or(0, HashSet::len) + extra.len() < self.limit {
                    extra.insert(fingerprint);
                } else {
                    *rejected.entry(metric.name.as_str()).or_default() += 1;
                }
            }
        }
        if rejected.is_empty() {
            for (name, fingerprints) in added {
                series
                    .entry(name.to_string())
                    .or_default()
                    .extend(fingerprints);
            }
            return Ok(());
        }
        drop(series);
        let total = rejected.values().sum();
        if let Ok(mut counts) = self.rejected.lock() {
            for (name, count) in rejected {
                *counts.entry(name.to_string()).or_default() += count;
            }
        }
        Err(total)
    }

    /// Prometheus text for rejected points, labelled by metric name.
    pub fn render_metrics(&self) -> String {
        let Ok(rejected) = self.rejected.lock() else {
            return String::new();
        };
        if rejected.is_empty() {
            return String::new();
        }
        let mut out = String::from(
            "# HELP parqtel_series_rejected_total Points rejected by the per-metric series cap\n# TYPE parqtel_series_rejected_total counter\n",
        );
        let mut names: Vec<_> = rejected.iter().collect();
        names.sort_by_key(|(name, _)| *name);
        for (name, count) in names {
            out.push_str(&format!(
                "parqtel_series_rejected_total{{metric=\"{}\"}} {count}\n",
                name.replace('\\', "\\\\").replace('"', "\\\"")
            ));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use parqtel_core::{DataPoint, LabelSet, MetricKind, MetricValue};

    fn metric(name: &str, labels: &[&str]) -> Metric {
        Metric {
            name: name.into(),
            description: String::new(),
            unit: String::new(),
            kind: MetricKind::Gauge,
            resource_attributes: LabelSet::default(),
            data_points: labels
                .iter()
                .map(|label| DataPoint {
                    timestamp_ns: 1,
                    value: MetricValue::Double(1.0),
                    labels: LabelSet::try_from_iter(vec![("user", *label)]).unwrap(),
                })
                .collect(),
        }
    }

    #[test]
    fn admits_existing_series_and_rejects_new_ones() {
        let limiter = SeriesLimiter::new(2);
        let mut first = metric("m", &["a", "b", "a"]);
        assert_eq!(limiter.admit(&mut first), 0);
        assert_eq!(first.data_points.len(), 3);
        let mut second = metric("m", &["c", "b", "d", "a"]);
        assert_eq!(limiter.admit(&mut second), 2);
        let labels: Vec<_> = second
            .data_points
            .iter()
            .map(|point| point.labels.get("user").unwrap())
            .collect();
        assert_eq!(labels, ["b", "a"]);
        assert!(limiter.render_metrics().contains("metric=\"m\""));
    }

    #[test]
    fn admit_all_takes_the_whole_batch_or_nothing() {
        let limiter = SeriesLimiter::new(2);
        let fits = [metric("m", &["a", "b", "a"])];
        assert_eq!(limiter.admit_all(&fits), Ok(()));

        // "c" is a third series: the batch is refused whole and records nothing,
        // so "b", which was already known, is not what gets it in.
        let over = [metric("m", &["b", "c"]), metric("other", &["x"])];
        assert_eq!(limiter.admit_all(&over), Err(1));
        assert!(limiter.render_metrics().contains("metric=\"m\""));
        let mut later = metric("other", &["x", "y", "z"]);
        assert_eq!(
            limiter.admit(&mut later),
            1,
            "the refused batch left no series behind: `other` still has room for two"
        );
    }

    #[test]
    fn zero_means_unlimited() {
        let limiter = SeriesLimiter::new(0);
        let mut metric = metric("m", &["a", "b"]);
        assert_eq!(limiter.admit(&mut metric), 0);
        assert_eq!(metric.data_points.len(), 2);
    }
}
