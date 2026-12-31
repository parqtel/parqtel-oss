//! Row sources for pipeline queries.

use super::QueryExecutor;
use crate::pipeline_exec::{apply_stage, Counts, PreparedRowPredicate, Row, StageOutcome};
use parqtel_core::storage::Pushdown;
use parqtel_core::storage::SpanColumns;
use parqtel_core::storage::{LogParts, LogScan};
use parqtel_core::{Error, Result, RowBudget, Scanner, SeriesSelector};
use serde_json::json;

/// Most distinct trace ids sent to the scanner's row-group pruning in one
/// correlate. Above it the ids are matched per span instead.
const MAX_PRUNED_TRACE_IDS: usize = 2_048;

impl QueryExecutor {
    /// Executes a parsed ParqtelQL pipeline, stage by stage in the order written.
    ///
    /// Only the `filter` stages directly after `fetch` are pushed into row
    /// materialization: they see the same row the stage would have, so pushing
    /// them changes only how many rows are built. A filter after `parse`,
    /// `limit` or `correlate` stays where it is, because those stages change the
    /// rows it would judge. `correlate` runs at its own position for the same
    /// reason.
    ///
    /// Rows are bounded by `query.max_pipeline_rows`: a pipeline that would
    /// build more fails instead of aggregating a partial set.
    pub async fn execute_pipeline(
        &self,
        pipeline: &crate::pipeline::Pipeline,
        start_ns: i64,
        end_ns: i64,
    ) -> Result<crate::pipeline_exec::PipelineResult> {
        use crate::pipeline::Stage;

        let signal = pipeline.fetch_signal();
        let after_fetch = pipeline
            .stages
            .iter()
            .position(|s| matches!(s, Stage::Fetch { .. }))
            .map_or(0, |i| i + 1);
        let leading: Vec<crate::logql::Predicate> = pipeline.stages[after_fetch..]
            .iter()
            .map_while(|s| match s {
                Stage::Filter { pred } => Some(pred.clone()),
                _ => None,
            })
            .collect();
        let rest = &pipeline.stages[after_fetch + leading.len()..];
        let pushed = (!leading.is_empty()).then_some(crate::logql::Predicate::And(leading));

        // Counting needs no rows: see `count_logs`.
        if let Some(Stage::Stats {
            aggs,
            by,
            interval_ns,
        }) = rest.first()
        {
            if !matches!(signal.as_str(), "metrics" | "traces")
                && aggs.iter().all(|a| a.func == crate::pipeline::AggFn::Count)
            {
                return self
                    .count_logs(start_ns, end_ns, &pushed, aggs, by, *interval_ns)
                    .await;
            }
        }

        let mut rows: Vec<Row> = match signal.as_str() {
            "metrics" => self.fetch_metric_rows(start_ns, end_ns, &pushed).await?,
            "traces" => self.fetch_trace_rows(start_ns, end_ns, &pushed).await?,
            _ => self.fetch_log_rows(start_ns, end_ns, &pushed).await?,
        };

        for stage in rest {
            rows = match stage {
                Stage::Correlate {
                    signal: corr_signal,
                    window_ns,
                } => {
                    self.correlate_rows(rows, corr_signal, *window_ns, start_ns, end_ns)
                        .await?
                }
                other => match apply_stage(other, rows)? {
                    StageOutcome::Rows(next) => next,
                    StageOutcome::Done(result) => return Ok(result),
                },
            };
        }
        Ok(crate::pipeline_exec::PipelineResult::Rows(rows))
    }

    fn row_budget_error(&self) -> Error {
        Error::Validation(format!(
            "pipeline reads more than {} rows (query.max_pipeline_rows); \
             narrow the time range or filter right after `fetch`",
            self.max_pipeline_rows
        ))
    }

    /// Fails when a pipeline has built more rows than its budget allows.
    pub(super) fn check_pipeline_rows(&self, rows: usize) -> Result<()> {
        if rows > self.max_pipeline_rows {
            return Err(self.row_budget_error());
        }
        Ok(())
    }

    /// Spans for a pipeline: every span in range, or an error. A pipeline that
    /// aggregates over a partial set would report numbers that look complete.
    ///
    /// `filter` is the leading pipeline filter. It judges the span's row form, the
    /// same row `fetch traces` builds, and runs on every span while scanning, so
    /// only matches count against the row budget: a selective filter over a busy
    /// window does not fail a budget it never reaches.
    pub(super) async fn pipeline_spans(
        &self,
        start_ns: i64,
        end_ns: i64,
        filter: Option<std::sync::Arc<PreparedRowPredicate>>,
    ) -> Result<Vec<parqtel_core::Span>> {
        // A span's row for the predicate is built from its attributes too.
        let columns = filter.as_ref().map(|_| SpanColumns::Attributes);
        self.pipeline_spans_where(
            start_ns,
            end_ns,
            columns,
            move |span: &parqtel_core::Span| match &filter {
                Some(f) => f.matches(&super::traces::span_row(span)),
                None => true,
            },
        )
        .await
    }

    /// As [`Self::pipeline_spans`], with the span predicate given directly. It
    /// runs on every span while scanning, so only matches count against the row
    /// budget.
    pub(super) async fn pipeline_spans_where(
        &self,
        start_ns: i64,
        end_ns: i64,
        columns: Option<SpanColumns>,
        keep: impl Fn(&parqtel_core::Span) -> bool + Clone + Send + Sync + 'static,
    ) -> Result<Vec<parqtel_core::Span>> {
        let found = self
            .search_spans(
                start_ns,
                end_ns,
                None,
                self.max_pipeline_rows,
                columns,
                keep,
            )
            .await?;
        if found.truncated || !found.scan_complete {
            return Err(Error::Validation(format!(
                "pipeline reads more than {} spans or the span scan was cut short \
                 (query.max_pipeline_rows); narrow the time range",
                self.max_pipeline_rows
            )));
        }
        Ok(found.spans)
    }

    /// Enriches rows with related data from `corr_signal`: by trace id first,
    /// then by service within `window_ns` of the row's timestamp. Signals other
    /// than `traces` and `logs` leave the rows unchanged.
    async fn correlate_rows(
        &self,
        rows: Vec<Row>,
        corr_signal: &str,
        window_ns: i64,
        start_ns: i64,
        end_ns: i64,
    ) -> Result<Vec<Row>> {
        match corr_signal {
            "traces" => {
                // Phase one: the spans of the rows' traces. The ids reach the
                // scanner, which drops row groups that cannot hold any of them.
                // An all-zero id is what a record without a trace carries, so it
                // names no trace.
                let trace_ids: std::collections::BTreeSet<[u8; 16]> = rows
                    .iter()
                    .filter_map(|r| r.fields.get("trace_id").and_then(|v| v.as_str()))
                    .filter_map(|t| hex::decode(t).ok()?.try_into().ok())
                    .filter(|id| *id != [0u8; 16])
                    .collect();
                let mut spans = if trace_ids.is_empty() {
                    Vec::new()
                } else if trace_ids.len() <= MAX_PRUNED_TRACE_IDS {
                    self.pipeline_spans_for_ids(start_ns, end_ns, trace_ids.into_iter().collect())
                        .await?
                } else {
                    // Each row group's bloom check costs one lookup per id, so a
                    // large set is matched row by row with no pruning.
                    let ids: std::collections::HashSet<[u8; 16]> = trace_ids.into_iter().collect();
                    let by_id = Some(SpanColumns::Core);
                    self.pipeline_spans_where(start_ns, end_ns, by_id, move |span| {
                        ids.contains(&span.trace_id)
                    })
                    .await?
                };
                // Phase two: a row whose trace has no spans joins by service and
                // time, so only then are the services' spans scanned too.
                let found: std::collections::HashSet<String> =
                    spans.iter().map(|s| hex::encode(s.trace_id)).collect();
                let unmatched_services: std::collections::HashSet<String> = rows
                    .iter()
                    .filter(|r| {
                        !r.fields
                            .get("trace_id")
                            .and_then(|v| v.as_str())
                            .is_some_and(|t| found.contains(t))
                    })
                    .filter_map(|r| r.fields.get("service").and_then(|v| v.as_str()))
                    .map(str::to_string)
                    .collect();
                if !unmatched_services.is_empty() {
                    let by_service = self
                        .pipeline_spans_where(
                            start_ns,
                            end_ns,
                            Some(SpanColumns::Attributes),
                            move |span| {
                                span.attributes
                                    .get("service.name")
                                    .is_some_and(|svc| unmatched_services.contains(svc))
                            },
                        )
                        .await?;
                    let seen: std::collections::HashSet<_> =
                        spans.iter().map(|s| (s.trace_id, s.span_id)).collect();
                    spans.extend(
                        by_service
                            .into_iter()
                            .filter(|s| !seen.contains(&(s.trace_id, s.span_id))),
                    );
                }
                let mut by_trace: std::collections::HashMap<String, Vec<&parqtel_core::Span>> =
                    std::collections::HashMap::new();
                for s in &spans {
                    by_trace.entry(hex::encode(s.trace_id)).or_default().push(s);
                }
                // Rows without a matching trace compare against every span.
                let fallback_rows = rows
                    .iter()
                    .filter(|r| {
                        !r.fields
                            .get("trace_id")
                            .and_then(|v| v.as_str())
                            .is_some_and(|t| by_trace.contains_key(t))
                    })
                    .count();
                self.check_correlate_work(fallback_rows, spans.len())?;
                let by_service_time: Vec<&parqtel_core::Span> = spans.iter().collect();
                let mut enriched: Vec<Row> = Vec::with_capacity(rows.len());
                for mut row in rows {
                    let tid = row.fields.get("trace_id").and_then(|v| v.as_str());
                    let trace_spans = tid.and_then(|t| by_trace.get(t).map(|v| v.as_slice()));
                    let matched: Vec<&parqtel_core::Span> = match trace_spans {
                        Some(ts) => ts.to_vec(),
                        None => {
                            // Fallback: same service, within the window of the
                            // row's timestamp.
                            match row
                                .fields
                                .get("service")
                                .and_then(|v| v.as_str())
                                .map(str::to_string)
                            {
                                Some(svc) => {
                                    let ts = row.ts_ns();
                                    let w = window_ns.max(1);
                                    by_service_time
                                        .iter()
                                        .filter(|s| {
                                            s.attributes.get("service.name") == Some(svc.as_str())
                                                && (s.start_time_ns - ts).abs() <= w
                                        })
                                        .copied()
                                        .collect()
                                }
                                None => Vec::new(),
                            }
                        }
                    };
                    if !matched.is_empty() {
                        let svc_names: Vec<String> = matched
                            .iter()
                            .filter_map(|s| s.attributes.get("service.name").map(|v| v.to_string()))
                            .collect();
                        row.fields
                            .insert("correlated.trace_services".to_string(), json!(svc_names));
                        row.fields
                            .insert("correlated.span_count".to_string(), json!(matched.len()));
                        if let Some(dur) = matched.iter().map(|s| s.duration_ns()).max() {
                            row.fields.insert(
                                "correlated.trace_duration_ms".to_string(),
                                json!(dur as f64 / 1_000_000.0),
                            );
                        }
                    }
                    enriched.push(row);
                }
                Ok(enriched)
            }
            "logs" => {
                // Correlate logs onto metric/trace rows via service+window.
                let logs = self.fetch_log_rows(start_ns, end_ns, &None).await?;
                self.check_correlate_work(rows.len(), logs.len())?;
                let mut enriched: Vec<Row> = Vec::with_capacity(rows.len());
                for mut row in rows {
                    let svc = row
                        .fields
                        .get("service")
                        .and_then(|v| v.as_str())
                        .map(str::to_string);
                    let ts = row.ts_ns();
                    if let Some(svc) = svc {
                        let w = window_ns.max(1);
                        let hits: Vec<&Row> = logs
                            .iter()
                            .filter(|l| {
                                l.fields.get("service").and_then(|v| v.as_str())
                                    == Some(svc.as_str())
                                    && (l.ts_ns() - ts).abs() <= w
                            })
                            .collect();
                        if !hits.is_empty() {
                            row.fields
                                .insert("correlated.log_count".to_string(), json!(hits.len()));
                            if let Some(sev) = hits
                                .iter()
                                .filter_map(|l| l.get_num("severity_number"))
                                .fold(None::<f64>, |acc, x| {
                                    Some(match acc {
                                        Some(a) if a >= x => a,
                                        _ => x,
                                    })
                                })
                            {
                                row.fields.insert(
                                    "correlated.max_severity_number".to_string(),
                                    json!(sev),
                                );
                            }
                        }
                    }
                    enriched.push(row);
                }
                Ok(enriched)
            }
            _ => Ok(rows),
        }
    }

    /// Bounds the row-by-row comparisons one `correlate` stage makes.
    pub(super) fn check_correlate_work(&self, rows: usize, candidates: usize) -> Result<()> {
        if rows.saturating_mul(candidates) > self.max_correlate_work {
            return Err(Error::Validation(format!(
                "correlate would compare {rows} rows with {candidates} candidates; \
                 narrow the time range or filter before it"
            )));
        }
        Ok(())
    }

    /// Logs → rows. The leading filter runs while scanning and only matches are
    /// kept, so memory is bounded by the row budget rather than by the range.
    async fn fetch_log_rows(
        &self,
        start_ns: i64,
        end_ns: i64,
        first_filter: &Option<crate::logql::Predicate>,
    ) -> Result<Vec<Row>> {
        let filter = first_filter
            .as_ref()
            .map(|f| std::sync::Arc::new(PreparedRowPredicate::new(f)));
        let keep: parqtel_core::storage::scanner::LogRowFilter = {
            let filter = filter.clone();
            std::sync::Arc::new(move |l| filter.as_ref().is_none_or(|f| f.matches(&log_row(l))))
        };
        let max = self.max_pipeline_rows;
        let mut pushed = pipeline_prefilter(first_filter);
        if let Some(pred) = first_filter {
            filter_columns(pred, &mut pushed.residual);
        }
        // Listed and read under one guard: a flush cannot list its block in
        // between, so each row is seen once.
        let idx = self.log_index.read().await;
        let blocks = idx.query(start_ns, end_ns, None);
        let listed = idx.names_for(&blocks);
        // shortcut: the filter builds a row per buffered record under the
        // buffer's read lock; match on the record itself if ingest stalls show.
        let Some(live) = self
            .buffer
            .scan_logs_bounded(start_ns, end_ns, max, |l| keep(l))
            .await
        else {
            return Err(self.row_budget_error());
        };
        drop(idx);
        let mut logs = if blocks.is_empty() {
            Vec::new()
        } else {
            let room = max - live.len();
            let (disk, stats) = Scanner::scan_logs_counted_prefiltered(
                blocks,
                LogScan {
                    start_ns,
                    end_ns,
                    limit: room.saturating_add(1),
                    signal: LogParts {
                        keep_newest: true,
                        filter: Some(keep.clone()),
                        prefilter: Some(pushed),
                        project: None,
                    },
                },
            )
            .await?;
            if stats.truncated_blocks > 0 {
                return Err(blocks_truncated_error());
            }
            self.check_pipeline_rows(live.len().saturating_add(stats.total_matched))?;
            disk
        };
        logs.extend(live);
        logs.extend(
            self.remote_logs(start_ns, end_ns, listed)
                .await
                .into_iter()
                .filter(|l| keep(l)),
        );
        self.check_pipeline_rows(logs.len())?;
        Ok(logs.iter().map(log_row).collect())
    }

    /// `stats count()` over logs, counted while scanning. Blocks decode only the
    /// columns the filter and `by` read, and the row budget bounds the groups
    /// rather than the records.
    async fn count_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        first_filter: &Option<crate::logql::Predicate>,
        aggs: &[crate::pipeline::AggSpec],
        by: &[String],
        interval_ns: Option<i64>,
    ) -> Result<crate::pipeline_exec::PipelineResult> {
        let filter = first_filter.as_ref().map(PreparedRowPredicate::new);
        let mut columns = vec!["timestamp_ns"];
        if let Some(pred) = first_filter {
            filter_columns(pred, &mut columns);
        }
        by.iter().for_each(|f| field_columns(f, &mut columns));

        // shortcut: one lock for all scan threads; keep a map per block if
        // counting shows contention.
        let groups = std::sync::Arc::new(std::sync::Mutex::new(Counts::new(
            self.max_pipeline_rows,
            aggs.len(),
            interval_ns,
        )));
        let count: parqtel_core::storage::scanner::LogRowFilter = {
            let groups = groups.clone();
            let by = by.to_vec();
            std::sync::Arc::new(move |log| {
                let row = log_row(log);
                if filter.as_ref().is_none_or(|f| f.matches(&row)) {
                    let mut groups = groups.lock().unwrap_or_else(|e| e.into_inner());
                    groups.add(&row, &by);
                }
                // Nothing is kept.
                false
            })
        };
        // One guard over both, as in `fetch_log_rows`.
        let (mut blocks, listed) = {
            let idx = self.log_index.read().await;
            let blocks = idx.query(start_ns, end_ns, None);
            self.buffer
                .scan_logs_top(start_ns, end_ns, 0, true, |l| count(l), |_| {})
                .await;
            let listed = idx.names_for(&blocks);
            (blocks, listed)
        };
        if let Some(by_service) = summary_reads(first_filter, by) {
            let mut groups = groups.lock().unwrap_or_else(|e| e.into_inner());
            // Once, not per block: it compiles the filter's regexes.
            let filter = first_filter.as_ref().map(PreparedRowPredicate::new);
            blocks.retain(|block| {
                let inside =
                    block.start_timestamp_ns >= start_ns && block.end_timestamp_ns <= end_ns;
                let one_bucket = interval_ns.is_none_or(|i| {
                    block.start_timestamp_ns.div_euclid(i.max(1))
                        == block.end_timestamp_ns.div_euclid(i.max(1))
                });
                let counts = block.log_counts.as_ref().filter(|counts| {
                    // Without the resource's name, an attribute may stand in.
                    inside
                        && one_bucket
                        && (!by_service || counts.iter().all(|c| c.service.is_some()))
                });
                let Some(counts) = counts else {
                    return true;
                };
                for count in counts {
                    let row = summary_row(block.start_timestamp_ns, count);
                    if filter.as_ref().is_none_or(|f| f.matches(&row)) {
                        groups.add_many(&row, by, count.rows as usize);
                    }
                }
                false
            });
        }
        if !blocks.is_empty() {
            let (_, stats) = Scanner::scan_logs_counted_prefiltered(
                blocks,
                LogScan {
                    start_ns,
                    end_ns,
                    limit: 0,
                    signal: LogParts {
                        keep_newest: true,
                        filter: Some(count.clone()),
                        prefilter: Some(pipeline_prefilter(first_filter)),
                        project: Some(columns),
                    },
                },
            )
            .await?;
            if stats.truncated_blocks > 0 {
                return Err(blocks_truncated_error());
            }
        }
        for log in self.remote_logs(start_ns, end_ns, listed).await {
            count(&log);
        }
        let groups = std::mem::take(&mut *groups.lock().unwrap_or_else(|e| e.into_inner()));
        if groups.over_budget() {
            return Err(Error::Validation(format!(
                "pipeline builds too many result groups (query.max_pipeline_rows={}); \
                 narrow the time range, widen the interval or group by fewer fields",
                self.max_pipeline_rows
            )));
        }
        Ok(groups.into_table(aggs, by))
    }

    /// Metrics → rows: one row per data point (G9a).
    async fn fetch_metric_rows(
        &self,
        start_ns: i64,
        end_ns: i64,
        first_filter: &Option<crate::logql::Predicate>,
    ) -> Result<Vec<Row>> {
        // Every metric name from the index AND the buffer (buffered
        // metrics aren't in the index until flush).
        let mut names: Vec<String> = {
            let idx = self.index.read().await;
            idx.all_metrics().into_iter().collect()
        };
        names.extend(self.buffer.metric_names().await);
        self.mark_without_writers("the search for metric names");
        names.sort();
        names.dedup();
        // Row equality ignores ASCII case, so the narrowing does too.
        let required = first_filter.as_ref().map(pipeline_pushdown);
        if let Some(wanted) = required.as_ref().and_then(Pushdown::metric_name) {
            names.retain(|n| n.eq_ignore_ascii_case(wanted));
        }
        let filter = first_filter.as_ref().map(PreparedRowPredicate::new);
        let mut rows = Vec::new();
        // Raw points read across every metric name, charged to the same budget a
        // PromQL query uses, as they are decoded and before the filter sees them.
        let budget = std::sync::Arc::new(RowBudget::new(self.max_raw_samples as u64));
        let mut read = 0usize;
        let over = || {
            Error::Validation(format!(
                "pipeline reads more than {} raw samples (query.max_raw_samples); \
                 narrow the time range",
                self.max_raw_samples
            ))
        };
        for name in names {
            // One guard over both, as for the logs.
            let idx = self.index.read().await;
            let blocks = idx.query(start_ns, end_ns, Some(&name));
            let listed = idx.names_for(&blocks);
            let room = self.max_raw_samples.saturating_sub(read);
            let live = self
                .buffer
                .scan_metrics_bounded(&name, start_ns, end_ns, room)
                .await
                .ok_or_else(over)?;
            drop(idx);
            read = read.saturating_add(live.len());
            // Charged too, so later blocks have only what is really left.
            budget.take(live.len())?;
            let mut points: Vec<parqtel_core::DataPoint> = if blocks.is_empty() {
                Vec::new()
            } else {
                let scan = Scanner::scan_filtered_budgeted(
                    blocks,
                    name.clone(),
                    start_ns,
                    end_ns,
                    SeriesSelector::all(),
                    Some(budget.clone()),
                )
                .await?;
                if scan.truncated_blocks > 0 {
                    return Err(Error::Validation(
                        "pipeline range holds more metric blocks than one scan reads \
                         (query.max_scan_blocks); narrow the time range"
                            .into(),
                    ));
                }
                let mut points = scan.points;
                read = read.saturating_add(points.len());
                points.sort_by_key(|p| p.timestamp_ns);
                points
            };
            points.extend(live);
            let remote = self
                .remote_points_for(&name, start_ns, end_ns, None, listed)
                .await;
            read = read.saturating_add(remote.len());
            budget.take(remote.len())?;
            if read > self.max_raw_samples {
                return Err(over());
            }
            points.extend(remote);
            for p in points {
                let mut fields = std::collections::BTreeMap::new();
                fields.insert("timestamp_ns".to_string(), json!(p.timestamp_ns));
                let value = match &p.value {
                    parqtel_core::MetricValue::Double(v) => *v,
                    parqtel_core::MetricValue::Int(v) => *v as f64,
                    parqtel_core::MetricValue::Histogram(_)
                    | parqtel_core::MetricValue::Summary(_)
                    | parqtel_core::MetricValue::NativeHistogram(_) => f64::NAN,
                };
                fields.insert("value".to_string(), json!(value));
                for (k, v) in p.labels.iter() {
                    fields.insert(k.to_string(), json!(v));
                }
                if let Some(svc) = p.labels.get("service.name") {
                    fields.insert("service".to_string(), json!(svc));
                }
                // After the labels: an OTLP attribute of this name must not
                // rename the metric, and the name narrowing above relies on it.
                fields.insert("__name__".to_string(), json!(name));
                let row = Row { fields };
                if filter.as_ref().is_none_or(|f| f.matches(&row)) {
                    rows.push(row);
                    self.check_pipeline_rows(rows.len())?;
                }
            }
        }
        Ok(rows)
    }
}

/// Whether a filter and grouping read only what a block's row counts record,
/// its service and severity, and if so whether they read the service.
fn summary_reads(filter: &Option<crate::logql::Predicate>, by: &[String]) -> Option<bool> {
    let mut names: Vec<&str> = by.iter().map(String::as_str).collect();
    if let Some(filter) = filter {
        filter_fields(filter, &mut names)?;
    }
    names
        .iter()
        .all(|n| matches!(*n, "service" | "service.name" | "severity_number"))
        .then(|| names.iter().any(|n| *n != "severity_number"))
}

/// Adds the field names a filter reads; `None` when it searches the body.
fn filter_fields<'a>(pred: &'a crate::logql::Predicate, names: &mut Vec<&'a str>) -> Option<()> {
    use crate::logql::{Atom, Predicate};
    let clause = match pred {
        Predicate::And(parts) | Predicate::Or(parts) => {
            return parts.iter().try_for_each(|p| filter_fields(p, names));
        }
        Predicate::Not(inner) => return filter_fields(inner, names),
        Predicate::Atom(Atom::Term(_)) => return None,
        Predicate::Atom(Atom::Clause(clause)) => clause,
    };
    clause_field(clause, names);
    Some(())
}

fn clause_field<'a>(clause: &'a crate::logql::Clause, names: &mut Vec<&'a str>) {
    use crate::logql::Clause;
    match clause {
        Clause::Not(inner) => clause_field(inner, names),
        Clause::SeverityMin(_) => names.push("severity_number"),
        Clause::Eq { field, .. }
        | Clause::Ne { field, .. }
        | Clause::Re { field, .. }
        | Clause::Cmp { field, .. }
        | Clause::Range { field, .. }
        | Clause::Exists { field } => names.push(field),
    }
}

/// A row standing for those a block counts under one service and severity.
fn summary_row(timestamp_ns: i64, count: &parqtel_core::models::storage::LogCount) -> Row {
    let mut fields = std::collections::BTreeMap::new();
    if let Some(service) = &count.service {
        fields.insert("service".to_string(), json!(service));
        fields.insert("service.name".to_string(), json!(service));
    }
    fields.insert("timestamp_ns".to_string(), json!(timestamp_ns));
    fields.insert("severity_number".to_string(), json!(count.severity));
    Row { fields }
}

/// The row form of a log record, which pipeline filters and stages read.
fn log_row(l: &parqtel_core::LogRecord) -> Row {
    let mut fields = std::collections::BTreeMap::new();
    for (k, v) in l.attributes.iter() {
        fields.insert(format!("attr.{k}"), json!(v));
        fields.insert(k.to_string(), json!(v));
    }
    for (k, v) in l.resource_attributes.iter() {
        fields.insert(k.to_string(), json!(v));
    }
    if let Some(svc) = l.resource_attributes.get("service.name") {
        fields.insert("service".to_string(), json!(svc));
    }
    // After the attributes: one of these names must not replace the record's own
    // field, which the block scan's conditions are judged on.
    fields.insert("timestamp_ns".to_string(), json!(l.timestamp_ns));
    fields.insert("body".to_string(), json!(l.body));
    fields.insert("severity".to_string(), json!(l.severity_text));
    fields.insert("severity_number".to_string(), json!(l.severity_number));
    fields.insert("trace_id".to_string(), json!(hex::encode(l.trace_id)));
    Row { fields }
}

fn blocks_truncated_error() -> Error {
    Error::Validation(
        "pipeline range holds more log blocks than one scan reads \
         (query.max_scan_blocks); narrow the time range"
            .into(),
    )
}

/// What a log block scan may skip for the leading filter. Never exact: the
/// filter has the last word on every row.
fn pipeline_prefilter(
    first_filter: &Option<crate::logql::Predicate>,
) -> parqtel_core::storage::LogColumnPrefilter {
    Pushdown::And(vec![
        Pushdown::Opaque,
        first_filter
            .as_ref()
            .map_or(Pushdown::Opaque, pipeline_pushdown),
    ])
    .log_columns()
}

/// The block columns the fields `pred` names come from in [`log_row`].
fn filter_columns(pred: &crate::logql::Predicate, columns: &mut Vec<&'static str>) {
    use crate::logql::{Atom, Clause, Predicate};
    let clause = match pred {
        Predicate::And(parts) | Predicate::Or(parts) => {
            return parts.iter().for_each(|p| filter_columns(p, columns));
        }
        Predicate::Not(inner) => return filter_columns(inner, columns),
        Predicate::Atom(Atom::Term(_)) => return field_columns("body", columns),
        Predicate::Atom(Atom::Clause(clause)) => clause,
    };
    let field = match clause {
        Clause::Not(inner) => {
            let inner = Predicate::Atom(Atom::Clause((**inner).clone()));
            return filter_columns(&inner, columns);
        }
        Clause::SeverityMin(_) => return field_columns("severity_number", columns),
        Clause::Eq { field, .. }
        | Clause::Ne { field, .. }
        | Clause::Re { field, .. }
        | Clause::Cmp { field, .. }
        | Clause::Range { field, .. }
        | Clause::Exists { field } => field,
    };
    field_columns(field, columns);
}

/// The block columns a field of [`log_row`] comes from.
fn field_columns(field: &str, columns: &mut Vec<&'static str>) {
    let wanted: &[&'static str] = match field {
        "body" => &["body"],
        "severity" => &["severity_text"],
        "severity_number" => &["severity_number"],
        "trace_id" => &["trace_id"],
        "timestamp_ns" => &["timestamp_ns"],
        _ => &parqtel_core::storage::LOG_LABEL_COLUMNS,
    };
    for column in wanted {
        if !columns.contains(column) {
            columns.push(column);
        }
    }
}

/// What a pipeline filter lets a scan skip. Only body terms, a severity
/// threshold and the metric name: pipeline equality ignores case, which the
/// other columns and indexes do not.
fn pipeline_pushdown(pred: &crate::logql::Predicate) -> Pushdown {
    use crate::logql::{Atom, Clause, Predicate};
    match pred {
        Predicate::And(parts) => Pushdown::And(parts.iter().map(pipeline_pushdown).collect()),
        Predicate::Atom(Atom::Term(term)) if !term.negate => {
            let needle = parqtel_core::text::fold_case(&term.text);
            match term.slop {
                Some(_) => Pushdown::And(
                    needle
                        .split_whitespace()
                        .map(|w| Pushdown::BodyContains(w.to_string()))
                        .collect(),
                ),
                None => Pushdown::BodyContains(needle),
            }
        }
        // The threshold the row predicate uses for an unknown name.
        Predicate::Atom(Atom::Clause(Clause::SeverityMin(severity))) => {
            Pushdown::MinSeverity(crate::logql::severity_rank(severity).unwrap_or(9))
        }
        Predicate::Atom(Atom::Clause(Clause::Eq { field, value })) if field == "__name__" => {
            Pushdown::MetricName(value.clone())
        }
        // An OR need not satisfy any one branch, and a NOT inverts it.
        _ => Pushdown::Opaque,
    }
}
