//! Metric and label-name / label-value discovery.

use super::QueryExecutor;
use parqtel_core::{Scanner, SignalType};
use std::collections::{BTreeSet, HashSet};

impl QueryExecutor {
    /// Returns a list of all known metric names.
    pub async fn list_metrics(&self) -> HashSet<String> {
        self.mark_without_writers("the metric list");
        let mut names = self.index.read().await.all_metrics();
        // Include metrics from in-memory buffer
        for n in self.buffer.metric_names().await {
            names.insert(n);
        }
        names
    }
    /// Metric name → Prometheus kind (`Gauge`, `Sum`, ...), first kind seen per name across flushed
    /// blocks. A name present only in the in-memory buffer has no stored kind and maps to `unknown`.
    pub async fn list_metric_kinds(
        &self,
    ) -> parqtel_core::Result<std::collections::HashMap<String, String>> {
        self.mark_without_writers("the metric list");
        let blocks = self.index.read().await.blocks.to_vec();
        let (kept, dropped) = split_by_new_names(blocks);
        let mut kinds = Scanner::metric_kinds_all(kept).await?;
        // A name whose first block was skipped or had no kind column is still listed by a dropped
        // block, so read those blocks for the names the first pass did not resolve.
        let missing: HashSet<String> = dropped
            .iter()
            .flat_map(|b| b.metric_names.iter())
            .filter(|n| !kinds.contains_key(*n))
            .cloned()
            .collect();
        let retry: Vec<_> = dropped
            .into_iter()
            .filter(|b| b.metric_names.iter().any(|n| missing.contains(n)))
            .collect();
        for (name, kind) in Scanner::metric_kinds_all(retry).await? {
            kinds.entry(name).or_insert(kind);
        }
        // A name no block could resolve (all files gone, or no kind column) is still a stored metric.
        let listed = self.index.read().await.all_metrics();
        for name in listed {
            kinds.entry(name).or_insert_with(|| "unknown".into());
        }
        for name in self.buffer.metric_names().await {
            kinds.entry(name).or_insert_with(|| "unknown".into());
        }
        Ok(kinds)
    }

    /// Returns all label names across both metrics and logs.
    pub async fn list_labels(&self, _metric: Option<&str>) -> HashSet<String> {
        self.mark_without_writers("the label list");
        let mut names = self.index.read().await.all_labels();
        names.extend(self.log_index.read().await.all_labels());
        // Include labels from in-memory buffer
        for n in self.buffer.label_names().await {
            names.insert(n);
        }
        names
    }

    /// Label names of one signal's data in `[start_ns, end_ns]`: the names
    /// listed by every block overlapping the window, plus unflushed rows. Blocks
    /// are not read, so a name can come from just before the window.
    pub async fn label_names_in(
        &self,
        signal: SignalType,
        start_ns: i64,
        end_ns: i64,
    ) -> BTreeSet<String> {
        self.mark_without_writers("the label list");
        let (index, mut names) = match signal {
            SignalType::Logs => (
                &self.log_index,
                self.buffer.log_label_names_in(start_ns, end_ns).await,
            ),
            _ => (
                &self.index,
                self.buffer.metric_label_names_in(start_ns, end_ns).await,
            ),
        };
        for block in index.read().await.query(start_ns, end_ns, None) {
            names.extend(block.label_names);
        }
        names
    }

    /// Returns all values for a given label name across both metrics and logs.
    pub async fn list_label_values(&self, label: &str) -> HashSet<String> {
        self.mark_without_writers("the label value list");
        // Values come from the indexes' shared label-value dictionaries
        // (filled at flush time) instead of decoding blocks. A label the
        // dictionary has never seen but a recent block lists (a block adopted
        // from disk carries no values) falls back to scanning those blocks.
        // The in-memory buffer is the freshest source and is merged too.
        let mut values = self.buffer.label_values(label).await;
        let mut scan_metric = Vec::new();
        let mut scan_logs = Vec::new();

        {
            let idx = self.index.read().await;
            match idx.label_values(label) {
                Some(vs) => values.extend(vs.iter().cloned()),
                None => {
                    let start = idx.blocks.len().saturating_sub(5);
                    scan_metric.extend(
                        idx.blocks[start..]
                            .iter()
                            .filter(|b| b.label_names.contains(label))
                            .cloned(),
                    );
                }
            }
        }
        {
            let idx = self.log_index.read().await;
            match idx.label_values(label) {
                Some(vs) => values.extend(vs.iter().cloned()),
                None => {
                    let start = idx.blocks.len().saturating_sub(5);
                    scan_logs.extend(
                        idx.blocks[start..]
                            .iter()
                            .filter(|b| b.label_names.contains(label))
                            .cloned(),
                    );
                }
            }
        }

        for block in scan_metric {
            if let Ok(points) = Scanner::scan(vec![block], "".into(), 0, i64::MAX, None).await {
                for p in points {
                    if let Some(v) = p.labels.get(label) {
                        values.insert(v.to_string());
                    }
                }
            }
        }
        for block in scan_logs {
            if let Ok(logs) = Scanner::scan_logs(vec![block], 0, i64::MAX).await {
                for l in logs {
                    if let Some(v) = l.attributes.get(label) {
                        values.insert(v.to_string());
                    }
                    if let Some(v) = l.resource_attributes.get(label) {
                        values.insert(v.to_string());
                    }
                }
            }
        }

        values
    }

    /// Recent label values, freshest first, bounded and prefix-filtered.
    ///
    /// Builder autocomplete path: for high-cardinality labels (thousands of
    /// distinct values) returning the full set is useless and expensive.
    /// The in-memory buffer supplies the freshest values; the metrics index's
    /// label-value dictionary fills the rest in stable (ascending) order. The
    /// optional `prefix` filter is applied server-side and collection stops at
    /// `limit`. `max_blocks` is kept for API compatibility; the dictionary
    /// already covers every indexed block.
    pub async fn recent_label_values(
        &self,
        label: &str,
        prefix: Option<&str>,
        limit: usize,
        _max_blocks: usize,
    ) -> Vec<String> {
        self.mark_without_writers("the label value list");
        let limit = limit.clamp(1, 100);
        let mut out: Vec<String> = Vec::new();
        let mut seen: HashSet<String> = HashSet::new();

        // In-memory buffer is always the freshest source.
        for v in self.buffer.recent_label_values(label, prefix, limit).await {
            if seen.insert(v.clone()) {
                out.push(v);
            }
        }
        if out.len() >= limit {
            out.truncate(limit);
            return out;
        }

        let idx = self.index.read().await;
        if let Some(vs) = idx.label_values(label) {
            for v in vs {
                if prefix.is_none_or(|p| v.starts_with(p)) && seen.insert(v.clone()) {
                    out.push(v.clone());
                    if out.len() >= limit {
                        break;
                    }
                }
            }
        }
        out
    }
}

/// Splits blocks into those that add a metric name no earlier block listed, and the rest. A block
/// is marked covered by its names from the index alone, so skipped blocks cost no Parquet reads.
fn split_by_new_names(
    blocks: Vec<parqtel_core::BlockMetadata>,
) -> (
    Vec<parqtel_core::BlockMetadata>,
    Vec<parqtel_core::BlockMetadata>,
) {
    let mut covered: HashSet<String> = HashSet::new();
    let mut kept = Vec::new();
    let mut dropped = Vec::new();
    for b in blocks {
        if b.metric_names.iter().any(|n| !covered.contains(n)) {
            covered.extend(b.metric_names.iter().cloned());
            kept.push(b);
        } else {
            dropped.push(b);
        }
    }
    (kept, dropped)
}

#[cfg(test)]
mod tests {
    use super::split_by_new_names;
    use parqtel_core::BlockMetadata;
    use std::collections::{BTreeMap, BTreeSet, HashSet};
    use std::path::PathBuf;

    fn block(path: &str, names: &[&str]) -> BlockMetadata {
        BlockMetadata {
            path: PathBuf::from(path),
            start_timestamp_ns: 0,
            end_timestamp_ns: 0,
            row_count: 0,
            size_bytes: 0,
            metric_names: names.iter().map(|n| n.to_string()).collect::<HashSet<_>>(),
            label_names: HashSet::new(),
            label_values: BTreeMap::new(),
            signal_type: Default::default(),
            wal_range: None,
            services: None::<BTreeSet<String>>,
            log_counts: None,
            source_crc: None,
        }
    }

    /// A block adding no new name goes to the dropped half; the first block to list each name is kept.
    #[test]
    fn block_adding_no_new_name_is_dropped() {
        let (kept, dropped) = split_by_new_names(vec![
            block("a.parquet", &["cpu", "mem"]),
            block("b.parquet", &["cpu"]),
            block("c.parquet", &["disk"]),
        ]);
        let paths = |v: &[BlockMetadata]| v.iter().map(|b| b.path.clone()).collect::<Vec<_>>();
        assert_eq!(
            paths(&kept),
            vec![PathBuf::from("a.parquet"), PathBuf::from("c.parquet")]
        );
        assert_eq!(paths(&dropped), vec![PathBuf::from("b.parquet")]);
    }
}
