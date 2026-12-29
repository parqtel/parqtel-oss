//! Log queries: filtered listing, ParqtelQL search and field discovery.

use super::QueryExecutor;
use crate::matcher::evaluate_matchers;
use crate::models::LogQueryResult;
use parqtel_core::storage::{
    volume_bucket, volume_width, LogColumnPrefilter, LogParts, LogRowFilter, LogScan,
    VOLUME_BUCKETS,
};
use parqtel_core::{Result, Scanner};
use std::collections::{BTreeMap, HashSet};
use std::time::Instant;

/// Matching unflushed log rows, local buffer and remote writers together.
pub(super) struct LiveLogs {
    /// The first `limit` matches of each source in the requested order.
    pub(super) logs: Vec<parqtel_core::LogRecord>,
    /// Every match, returned or not.
    matched: usize,
    /// The 60 volume buckets over the query window.
    buckets: Vec<u64>,
}

/// Row predicate of a selector search: severity, then body, then matchers.
fn matcher_filter(
    matchers: Vec<crate::matcher::LabelMatcher>,
    severity_min: Option<i32>,
    search: Option<String>,
) -> parqtel_core::storage::LogRowFilter {
    // The needle is prepared once, not per row.
    let needle = search
        .as_ref()
        .map(|p| parqtel_core::text::CiNeedle::new(&parqtel_core::text::fold_case(p)));
    std::sync::Arc::new(move |log| {
        if severity_min.is_some_and(|min| log.severity_number < min) {
            return false;
        }
        if needle.as_ref().is_some_and(|n| !n.is_in(&log.body)) {
            return false;
        }
        if matchers.is_empty() {
            return true;
        }
        let all_labels = log.attributes.merge(&log.resource_attributes);
        evaluate_matchers(&matchers, &all_labels, "")
    })
}

/// Column conditions that hold for every row [`matcher_filter`] accepts.
fn matcher_prefilter(
    matchers: &[crate::matcher::LabelMatcher],
    severity_min: Option<i32>,
    search: Option<&str>,
) -> parqtel_core::storage::LogColumnPrefilter {
    use parqtel_core::storage::Pushdown;
    let mut pushed: Vec<Pushdown> = severity_min
        .map(Pushdown::MinSeverity)
        .into_iter()
        .collect();
    // Folding the needle makes the scan's test the same comparison as the row
    // predicate's.
    pushed.extend(search.map(|s| Pushdown::BodyContains(parqtel_core::text::fold_case(s))));
    // A label matcher also sees record attributes, which may override the
    // resource's service, so it never lowers to the service column.
    pushed.extend(matchers.iter().map(|m| {
        if m.op == crate::matcher::MatchOp::Equal && !m.value.is_empty() && m.name != "__name__" {
            Pushdown::Pair(m.name.clone(), m.value.clone())
        } else {
            Pushdown::Opaque
        }
    }));
    let mut pre = Pushdown::And(pushed).log_columns();
    // What `matcher_filter` reads when it has matchers to judge.
    if !matchers.is_empty() {
        pre.residual = parqtel_core::storage::LOG_LABEL_COLUMNS.to_vec();
        pre.residual.extend(severity_min.map(|_| "severity_number"));
        pre.residual.extend(search.map(|_| "body"));
    }
    pre
}

/// Orders matches from the scan and the live sources and keeps the first `limit`.
/// The sort is stable, so equal timestamps keep disk rows ahead of live ones.
fn order_and_limit(logs: &mut Vec<parqtel_core::LogRecord>, order_desc: bool, limit: usize) {
    if order_desc {
        logs.sort_by_key(|l| std::cmp::Reverse(l.timestamp_ns));
    } else {
        logs.sort_by_key(|l| l.timestamp_ns);
    }
    logs.truncate(limit);
}

impl QueryExecutor {
    pub(super) async fn live_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        limit: usize,
        order_desc: bool,
        keep: impl Fn(&parqtel_core::LogRecord) -> bool,
    ) -> LiveLogs {
        let window_ns = volume_width(start_ns, end_ns);
        let mut matched = 0usize;
        let mut buckets = vec![0u64; VOLUME_BUCKETS];
        let mut count = |timestamp_ns: i64| {
            matched += 1;
            if let Some(bucket) = volume_bucket(timestamp_ns, start_ns, window_ns) {
                buckets[bucket] += 1;
            }
        };
        let mut logs = self
            .buffer
            .scan_logs_top(start_ns, end_ns, limit, order_desc, &keep, &mut count)
            .await;
        // Reader tier: the writers still hold the unflushed seconds.
        for log in self.remote_logs(start_ns, end_ns).await {
            if keep(&log) {
                count(log.timestamp_ns);
                logs.push(log);
            }
        }
        LiveLogs {
            logs,
            matched,
            buckets,
        }
    }

    /// Executes a log query and returns matching [`parqtel_core::LogRecord`]s.
    #[allow(clippy::too_many_arguments)]
    pub async fn query_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        matchers: Vec<crate::matcher::LabelMatcher>,
        limit: usize,
        order_desc: bool,
        severity_min: Option<i32>,
        search: Option<String>,
    ) -> Result<LogQueryResult> {
        let prefilter = matcher_prefilter(&matchers, severity_min, search.as_deref());
        self.logs_matching(
            start_ns,
            end_ns,
            limit,
            order_desc,
            matcher_filter(matchers, severity_min, search),
            prefilter,
        )
        .await
    }

    /// The first `limit` logs `keep` accepts, newest first when `order_desc`,
    /// else oldest first, with the count and volume of every match.
    /// `prefilter` must hold for every row `keep` accepts.
    pub(super) async fn logs_matching(
        &self,
        start_ns: i64,
        end_ns: i64,
        limit: usize,
        order_desc: bool,
        keep: LogRowFilter,
        prefilter: LogColumnPrefilter,
    ) -> Result<LogQueryResult> {
        let start_time = Instant::now();
        let blocks = {
            let idx = self.log_index.read().await;
            idx.query(start_ns, end_ns, None)
        };
        // Unflushed logs: only the rows that can be returned are copied out.
        let live = self
            .live_logs(start_ns, end_ns, limit, order_desc, |l| keep(l))
            .await;
        let mut result = LogQueryResult {
            logs: live.logs,
            execution_time: Default::default(),
            total_logs_count: live.matched,
            volume_summary: live.buckets,
            scanned_blocks: 0,
            truncated_blocks: 0,
            cost: Default::default(),
        };
        if !blocks.is_empty() {
            // The predicate runs inside the scan, so only matching rows
            // materialize, bounded by `limit`, while every match is counted.
            // `desc` keeps the newest `limit` ("last N logs"), `asc` the oldest.
            let (mut logs, stats) = Scanner::scan_logs_counted_prefiltered(
                blocks,
                LogScan {
                    start_ns,
                    end_ns,
                    limit,
                    signal: LogParts {
                        keep_newest: order_desc,
                        filter: Some(keep),
                        prefilter: Some(prefilter),
                        project: None,
                    },
                },
            )
            .await?;
            logs.append(&mut result.logs);
            result.logs = logs;
            result.total_logs_count += stats.total_matched;
            for (total, disk) in result.volume_summary.iter_mut().zip(stats.volume_buckets) {
                *total += disk;
            }
            result.scanned_blocks = stats.scanned_blocks;
            result.truncated_blocks = stats.truncated_blocks;
            result.cost = stats.cost;
        }
        order_and_limit(&mut result.logs, order_desc, limit);
        result.execution_time = start_time.elapsed();
        Ok(result)
    }

    /// The newest (or oldest) `limit` matches of a query, without
    /// counting the others: the scan stops as soon as no older block can matter.
    ///
    /// `matchers` carries an already parsed label selector, which decides
    /// instead of `query` so both forms of the request match the same rows.
    pub async fn latest_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        query: &str,
        matchers: Option<Vec<crate::matcher::LabelMatcher>>,
        limit: usize,
        order_desc: bool,
    ) -> Result<LogQueryResult> {
        use crate::logql::{Predicate, PreparedLogQuery, PreparedPredicate};
        let start_time = Instant::now();
        let extra = std::collections::HashMap::new();
        // The same split as a counted search: OR and NOT need the predicate tree.
        let tree = matchers
            .is_none()
            .then(|| crate::logql::parse_predicate(query.trim()).ok())
            .flatten()
            .filter(|p| matches!(p, Predicate::Or(_) | Predicate::Not(_)));
        let (keep, prefilter): (parqtel_core::storage::LogRowFilter, _) = match (matchers, tree) {
            (Some(matchers), _) => {
                let prefilter = matcher_prefilter(&matchers, None, None);
                (matcher_filter(matchers, None, None), prefilter)
            }
            (None, Some(pred)) => {
                let prepared = PreparedPredicate::new(&pred);
                let prefilter = prepared.column_prefilter_without_extra();
                let keep = move |log: &parqtel_core::LogRecord| prepared.matches(log, &extra);
                (std::sync::Arc::new(keep), prefilter)
            }
            (None, None) => {
                let prepared = PreparedLogQuery::new(&crate::logql::parse_search(query));
                let prefilter = prepared.column_prefilter_without_extra();
                let keep = move |log: &parqtel_core::LogRecord| prepared.matches(log, &extra);
                (std::sync::Arc::new(keep), prefilter)
            }
        };
        let blocks = {
            let idx = self.log_index.read().await;
            idx.query(start_ns, end_ns, None)
        };
        let live = self
            .live_logs(start_ns, end_ns, limit, order_desc, |l| keep(l))
            .await;
        let (mut logs, stats) = Scanner::scan_logs_latest(
            blocks,
            LogScan {
                start_ns,
                end_ns,
                limit,
                signal: LogParts {
                    keep_newest: order_desc,
                    filter: Some(keep),
                    prefilter: Some(prefilter),
                    project: None,
                },
            },
        )
        .await?;
        logs.extend(live.logs);
        order_and_limit(&mut logs, order_desc, limit);
        Ok(LogQueryResult {
            logs,
            execution_time: start_time.elapsed(),
            total_logs_count: 0,
            volume_summary: Vec::new(),
            scanned_blocks: stats.scanned_blocks,
            truncated_blocks: stats.truncated_blocks,
            cost: stats.cost,
        })
    }

    /// ParqtelQL search with a boolean predicate tree (OR support).
    /// AND-only shapes use the flat SearchQuery path via search_logs.
    pub async fn search_logs_predicate(
        &self,
        start_ns: i64,
        end_ns: i64,
        pred: &crate::logql::Predicate,
        limit: usize,
        order_desc: bool,
    ) -> Result<LogQueryResult> {
        // Prepared once, then applied to every row: compiling the query's
        // regexes and lowercasing its needles in the row loop costs a regex
        // compilation per clause per row.
        let prepared = crate::logql::PreparedPredicate::new(pred);
        let prefilter = prepared.column_prefilter_without_extra();
        let extra = std::collections::HashMap::new();
        let keep = move |log: &parqtel_core::LogRecord| prepared.matches(log, &extra);
        self.logs_matching(
            start_ns,
            end_ns,
            limit,
            order_desc,
            std::sync::Arc::new(keep),
            prefilter,
        )
        .await
    }

    /// ParqtelQL search over logs: the parsed clauses and terms.
    pub async fn search_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        search: &crate::logql::SearchQuery,
        limit: usize,
        order_desc: bool,
    ) -> Result<LogQueryResult> {
        // Prepared once for the same reason as the predicate search.
        let prepared = crate::logql::PreparedLogQuery::new(search);
        let prefilter = prepared.column_prefilter_without_extra();
        let extra = std::collections::HashMap::new();
        let keep = move |log: &parqtel_core::LogRecord| prepared.matches(log, &extra);
        self.logs_matching(
            start_ns,
            end_ns,
            limit,
            order_desc,
            std::sync::Arc::new(keep),
            prefilter,
        )
        .await
    }

    /// Returns all known field names across the log schema.
    pub async fn get_log_fields(&self) -> (Vec<String>, Vec<String>) {
        let dedicated = vec![
            "service_name".into(),
            "service_version".into(),
            "k8s_namespace".into(),
            "k8s_pod_name".into(),
            "k8s_container_name".into(),
            "k8s_node_name".into(),
            "severity_text".into(),
            "body".into(),
        ];

        // Sample common attributes from recent blocks
        let mut common = HashSet::new();
        let blocks = {
            let idx = self.log_index.read().await;
            let len = idx.blocks.len();
            let start = len.saturating_sub(3);
            idx.blocks[start..].to_vec()
        };

        for b in blocks {
            for name in b.label_names {
                if !dedicated.contains(&name) {
                    common.insert(name);
                }
            }
        }

        (dedicated, common.into_iter().collect())
    }

    /// Returns distinct values for a given log field, sorted by frequency.
    pub async fn get_log_field_values(&self, field: &str, limit: usize) -> Vec<String> {
        // Label-value index: the log index keeps one dictionary of values
        // filled at flush time; use it instead of decoding blocks. A field it
        // has never seen falls back to scanning the most recent 5 blocks.
        // Dictionary values carry no frequency, so they tie and keep their
        // stable (ascending) order.
        let (blocks, indexed) = {
            let idx = self.log_index.read().await;
            match idx.label_values(field) {
                Some(values) => (
                    Vec::new(),
                    values
                        .iter()
                        .map(|v| (v.clone(), 1u64))
                        .collect::<BTreeMap<_, _>>(),
                ),
                None => {
                    let start = idx.blocks.len().saturating_sub(5);
                    (idx.blocks[start..].to_vec(), BTreeMap::new())
                }
            }
        };

        if blocks.is_empty() && !indexed.is_empty() {
            let mut entries: Vec<_> = indexed.into_iter().collect();
            entries.sort_by_key(|b| std::cmp::Reverse(b.1));
            return entries.into_iter().take(limit).map(|(v, _)| v).collect();
        }

        // Fallback scan path (pre-index blocks).
        let mut freq = indexed;
        let blocks = if blocks.is_empty() {
            let idx = self.log_index.read().await;
            let len = idx.blocks.len();
            let start = len.saturating_sub(5);
            idx.blocks[start..].to_vec()
        } else {
            blocks
        };
        for block in blocks {
            if let Ok(logs) = Scanner::scan_logs(vec![block], 0, i64::MAX).await {
                for l in logs {
                    let val = if let Some(v) = l.attributes.get(field) {
                        Some(v)
                    } else {
                        l.resource_attributes.get(field)
                    };

                    if let Some(v) = val {
                        *freq.entry(v.to_string()).or_insert(0u64) += 1;
                    }
                }
            }
        }

        let mut entries: Vec<_> = freq.into_iter().collect();
        entries.sort_by_key(|b| std::cmp::Reverse(b.1));
        entries.into_iter().take(limit).map(|(v, _)| v).collect()
    }
}
