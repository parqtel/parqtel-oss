//! Delta sums and histograms become cumulative ones, which is what every query
//! over them assumes.
//!
//! The running totals live in memory, so a restart begins again from zero; to
//! `rate()` that is an ordinary counter reset. A point no newer than the last
//! one of its series is a retry or out of order, and is dropped.

use parqtel_core::{Metric, MetricValue};
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

// shortcut: a full table is emptied, which resets every series at once. An
// eviction order is worth it only past a million live delta series.
const MAX_SERIES: usize = 1_000_000;

/// Name hash, resource fingerprint, point label fingerprint.
type Key = (u64, u64, u64);

/// What the series of a batch held before it, for [`DeltaState::undo`].
pub(super) type Undo = Vec<(Key, Option<(i64, MetricValue)>)>;

#[derive(Default)]
pub(super) struct DeltaState {
    series: HashMap<Key, (i64, MetricValue)>,
}

impl DeltaState {
    /// Replaces each delta point of `metric` with its series' running total.
    pub(super) fn accumulate(&mut self, metric: &mut Metric, undo: &mut Undo) {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        metric.name.hash(&mut hasher);
        let (name, resource) = (hasher.finish(), metric.resource_attributes.fingerprint());
        metric.data_points.sort_by_key(|p| p.timestamp_ns);
        metric.data_points.retain_mut(|point| {
            let key = (name, resource, point.labels.fingerprint());
            if let Some((last, total)) = self.series.get_mut(&key) {
                if point.timestamp_ns <= *last {
                    return false;
                }
                undo.push((key, Some((*last, total.clone()))));
                *last = point.timestamp_ns;
                add(total, &point.value);
                point.value = total.clone();
            } else {
                if self.series.len() >= MAX_SERIES {
                    tracing::warn!("delta series table full; restarting every series from zero");
                    self.series.clear();
                }
                undo.push((key, None));
                self.series
                    .insert(key, (point.timestamp_ns, point.value.clone()));
            }
            true
        });
    }

    /// Takes a batch that was not stored back out, so its retry is not
    /// mistaken for a duplicate.
    pub(super) fn undo(&mut self, undo: Undo) {
        for (key, before) in undo.into_iter().rev() {
            match before {
                Some(before) => self.series.insert(key, before),
                None => self.series.remove(&key),
            };
        }
    }
}

/// Adds `delta` into `total`. A histogram whose bounds changed, or a change of
/// value type, starts the series again from `delta`.
fn add(total: &mut MetricValue, delta: &MetricValue) {
    use MetricValue::{Double, Histogram, Int};
    match (total, delta) {
        (Int(t), Int(d)) => *t = t.saturating_add(*d),
        (Double(t), Double(d)) => *t += d,
        (Histogram(t), Histogram(d)) if t.boundaries == d.boundaries => {
            t.count = t.count.saturating_add(d.count);
            t.sum += d.sum;
            t.min = t.min.into_iter().chain(d.min).reduce(f64::min);
            t.max = t.max.into_iter().chain(d.max).reduce(f64::max);
            for (t, d) in t.counts.iter_mut().zip(&d.counts) {
                *t = t.saturating_add(*d);
            }
        }
        (total, delta) => *total = delta.clone(),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use parqtel_core::DataPoint;

    fn points(values: &[(i64, i64)]) -> Metric {
        Metric {
            name: "requests".into(),
            data_points: values
                .iter()
                .map(|&(t, v)| DataPoint::new(t, MetricValue::Int(v), Default::default()).unwrap())
                .collect(),
            ..Default::default()
        }
    }

    fn totals(state: &mut DeltaState, undo: &mut Undo, values: &[(i64, i64)]) -> Vec<MetricValue> {
        let mut metric = points(values);
        state.accumulate(&mut metric, undo);
        metric.data_points.into_iter().map(|p| p.value).collect()
    }

    #[test]
    fn deltas_add_up_drop_repeats_and_survive_a_failed_batch() {
        use MetricValue::Int;
        let mut state = DeltaState::default();
        let mut undo = Undo::new();
        assert_eq!(
            totals(&mut state, &mut undo, &[(2, 3), (1, 5)]),
            [Int(5), Int(8)]
        );
        assert_eq!(totals(&mut state, &mut Undo::new(), &[(2, 3)]), []);
        let mut failed = Undo::new();
        assert_eq!(
            totals(&mut state, &mut failed, &[(3, 4), (4, 1)]),
            [Int(12), Int(13)]
        );
        state.undo(failed);
        assert_eq!(totals(&mut state, &mut undo, &[(3, 4)]), [Int(12)]);
    }
}
