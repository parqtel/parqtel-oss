//! Pipeline execution: runs parsed pipeline stages over unified rows.
//!
//! `fetch logs` materializes rows from the log scan
//! (buffer + blocks), then filter/parse/stats/limit/correlate transform
//! them. Metrics/traces fetch targets and correlate enrichment use the
//! same executor APIs the handlers use.

use crate::logql::{CmpOp, Predicate};
pub use crate::pipeline::{AggFn, AggSpec, Pipeline, Row, Stage};
use parqtel_core::{Error, Result};
use serde_json::{json, Value as Json};

/// Result of executing a pipeline: either rows (no stats) or a stats
/// table (with optional time bucketing).
#[derive(Debug, Clone)]
pub enum PipelineResult {
    Rows(Vec<Row>),
    Table {
        columns: Vec<String>,
        rows: Vec<Vec<Json>>,
        /// Present when interval= was set: per-bucket table rows.
        timeseries: Option<TimeseriesTable>,
    },
}

/// One output series: group key fields + per-bucket values.
pub type SeriesValues = (Vec<(String, Json)>, Vec<Vec<Json>>);

#[derive(Debug, Clone)]
pub struct TimeseriesTable {
    /// Bucket start timestamps (ns), ascending.
    pub timestamps: Vec<i64>,
    /// One row per group: (group key fields, per-bucket values per agg).
    /// (group field values, per-bucket agg values).
    pub series: Vec<SeriesValues>,
}

/// What one stage did with the rows.
pub enum StageOutcome {
    /// The rows after the stage; the next stage runs on them.
    Rows(Vec<Row>),
    /// The pipeline ended here (`stats` is terminal).
    Done(PipelineResult),
}

/// Applies one stage to `rows`.
///
/// `correlate` is a pass-through here: it enriches rows with another signal, so
/// the executor that holds both signals runs it, at its written position.
pub fn apply_stage(stage: &Stage, mut rows: Vec<Row>) -> Result<StageOutcome> {
    match stage {
        Stage::Fetch { .. } | Stage::Correlate { .. } => {}
        Stage::Filter { pred } => {
            let pred = PreparedRowPredicate::new(pred);
            rows.retain(|r| pred.matches(r));
        }
        Stage::Parse { pattern, field } => {
            let re = regex::Regex::new(pattern)
                .map_err(|e| Error::Validation(format!("parse regex: {e}")))?;
            for row in &mut rows {
                if let Some(body) = row
                    .fields
                    .get("body")
                    .and_then(|b| b.as_str())
                    .map(str::to_string)
                {
                    if let Some(caps) = re.captures(&body) {
                        if let Some(m) = caps.get(1) {
                            let text = m.as_str().to_string();
                            let value: Json = if let Ok(n) = text.parse::<f64>() {
                                json!(n)
                            } else {
                                json!(text)
                            };
                            row.fields.insert(field.clone(), value);
                        }
                    }
                }
            }
        }
        Stage::Stats {
            aggs,
            by,
            interval_ns,
        } => return finish_stats(rows, aggs, by, *interval_ns).map(StageOutcome::Done),
        Stage::Limit(n) => rows.truncate(*n),
    }
    Ok(StageOutcome::Rows(rows))
}

/// Runs the parsed pipeline stages over rows produced by `fetch`.
pub fn run_stages(
    pipeline: &Pipeline,
    fetch: impl FnOnce() -> Result<Vec<Row>>,
) -> Result<PipelineResult> {
    let mut rows: Vec<Row> = fetch()?;
    for stage in &pipeline.stages {
        match apply_stage(stage, rows)? {
            StageOutcome::Rows(next) => rows = next,
            StageOutcome::Done(result) => return Ok(result),
        }
    }
    Ok(PipelineResult::Rows(rows))
}

/// Row-level predicate evaluation (field ops against row.fields; body terms
/// against the body field).
/// A pipeline row predicate with its per-query work already done.
///
/// Mirrors [`Predicate`]; compiling the clause regexes and lowercasing the term
/// needles up front removes a `Regex::new` and a `to_lowercase` per row.
#[derive(Debug, Clone)]
pub struct PreparedRowPredicate(PreparedRowPredicateKind);

#[derive(Debug, Clone)]
enum PreparedRowPredicateKind {
    And(Vec<PreparedRowPredicate>),
    Or(Vec<PreparedRowPredicate>),
    Not(Box<PreparedRowPredicate>),
    Term {
        needle_lower: String,
        negate: bool,
    },
    /// `"a b"~N`: folded words in order with at most `slop` between them.
    Near {
        words: Vec<String>,
        slop: u32,
        negate: bool,
    },
    Clause(PreparedRowClause),
}

#[derive(Debug, Clone)]
enum PreparedRowClause {
    Eq {
        field: String,
        value: String,
    },
    Ne {
        field: String,
        value: String,
    },
    Re {
        field: String,
        regex: Option<regex::Regex>,
    },
    Cmp {
        field: String,
        op: CmpOp,
        value: f64,
    },
    Range {
        field: String,
        min: f64,
        max: f64,
    },
    Exists {
        field: String,
    },
    /// Threshold resolved from the severity name at prepare time. A pipeline
    /// row carries `severity_number` as a field, so this is a real comparison
    /// here (unlike the span path, where severity is not applicable).
    SeverityMin(i32),
    Not(Box<PreparedRowPredicate>),
}

impl PreparedRowPredicate {
    /// Prepares a parsed predicate. Build once, reuse for every row.
    pub fn new(pred: &Predicate) -> Self {
        Self(Self::prepare(pred))
    }

    fn prepare(pred: &Predicate) -> PreparedRowPredicateKind {
        use crate::logql::Atom;
        match pred {
            Predicate::And(parts) => {
                PreparedRowPredicateKind::And(parts.iter().map(PreparedRowPredicate::new).collect())
            }
            Predicate::Or(parts) => {
                PreparedRowPredicateKind::Or(parts.iter().map(PreparedRowPredicate::new).collect())
            }
            Predicate::Not(inner) => {
                PreparedRowPredicateKind::Not(Box::new(PreparedRowPredicate::new(inner)))
            }
            Predicate::Atom(Atom::Term(term)) => {
                let folded = parqtel_core::text::fold_case(&term.text);
                match term.slop {
                    Some(slop) => PreparedRowPredicateKind::Near {
                        words: folded.split_whitespace().map(str::to_string).collect(),
                        slop,
                        negate: term.negate,
                    },
                    None => PreparedRowPredicateKind::Term {
                        needle_lower: folded,
                        negate: term.negate,
                    },
                }
            }
            Predicate::Atom(Atom::Clause(clause)) => {
                PreparedRowPredicateKind::Clause(PreparedRowClause::prepare(clause))
            }
        }
    }

    /// Wraps a single clause, used for `Clause::Not(inner)`.
    fn from_clause(clause: &crate::logql::Clause) -> Self {
        Self(PreparedRowPredicateKind::Clause(
            PreparedRowClause::prepare(clause),
        ))
    }

    /// Evaluates against one row.
    pub fn matches(&self, row: &Row) -> bool {
        self.0.matches(row)
    }
}

impl PreparedRowPredicateKind {
    fn matches(&self, row: &Row) -> bool {
        match self {
            // `.0` reaches this kind's matcher rather than the public per-row
            // entry point on `PreparedRowPredicate`.
            PreparedRowPredicateKind::And(parts) => parts.iter().all(|p| p.0.matches(row)),
            PreparedRowPredicateKind::Or(parts) => parts.iter().any(|p| p.0.matches(row)),
            PreparedRowPredicateKind::Not(inner) => !inner.0.matches(row),
            PreparedRowPredicateKind::Term {
                needle_lower,
                negate,
            } => {
                let hay = row
                    .fields
                    .get("body")
                    .and_then(|b| b.as_str())
                    .unwrap_or("");
                let found = crate::logql::contains_ci(hay, needle_lower);
                if *negate {
                    !found
                } else {
                    found
                }
            }
            PreparedRowPredicateKind::Near {
                words,
                slop,
                negate,
            } => {
                let hay = row
                    .fields
                    .get("body")
                    .and_then(|b| b.as_str())
                    .unwrap_or("");
                parqtel_core::text::within(hay, words, *slop) != *negate
            }
            PreparedRowPredicateKind::Clause(c) => c.matches(row),
        }
    }
}

impl PreparedRowClause {
    fn prepare(clause: &crate::logql::Clause) -> Self {
        use crate::logql::Clause;
        match clause {
            Clause::Eq { field, value } => PreparedRowClause::Eq {
                field: field.clone(),
                value: value.clone(),
            },
            Clause::Ne { field, value } => PreparedRowClause::Ne {
                field: field.clone(),
                value: value.clone(),
            },
            Clause::Re { field, regex } => PreparedRowClause::Re {
                field: field.clone(),
                regex: regex::Regex::new(regex).ok(),
            },
            Clause::Cmp { field, op, value } => PreparedRowClause::Cmp {
                field: field.clone(),
                op: *op,
                value: *value,
            },
            Clause::Range { field, min, max } => PreparedRowClause::Range {
                field: field.clone(),
                min: *min,
                max: *max,
            },
            Clause::Exists { field } => PreparedRowClause::Exists {
                field: field.clone(),
            },
            Clause::SeverityMin(sev) => {
                PreparedRowClause::SeverityMin(crate::logql::severity_rank(sev).unwrap_or(9))
            }
            Clause::Not(inner) => {
                PreparedRowClause::Not(Box::new(PreparedRowPredicate::from_clause(inner)))
            }
        }
    }

    fn matches(&self, row: &Row) -> bool {
        match self {
            PreparedRowClause::Eq { field, value } => row
                .fields
                .get(field)
                .map(|v| value_matches(v, value))
                .unwrap_or(false),
            PreparedRowClause::Ne { field, value } => row
                .fields
                .get(field)
                .map(|v| !value_matches(v, value))
                .unwrap_or(true),
            PreparedRowClause::Re { field, regex } => match (row.fields.get(field), regex) {
                (Some(v), Some(re)) => re.is_match(&value_str(v)),
                _ => false,
            },
            PreparedRowClause::Cmp { field, op, value } => match (row.get_num(field), op) {
                (Some(n), CmpOp::Gt) => n > *value,
                (Some(n), CmpOp::Ge) => n >= *value,
                (Some(n), CmpOp::Lt) => n < *value,
                (Some(n), CmpOp::Le) => n <= *value,
                _ => false,
            },
            PreparedRowClause::Range { field, min, max } => match field.as_str() {
                "duration" | "duration_ms" => row
                    .get_num(field)
                    .map(|n| n >= *min && n <= *max)
                    .unwrap_or(false),
                _ => false,
            },
            PreparedRowClause::Exists { field } => row.fields.contains_key(field),
            PreparedRowClause::SeverityMin(min) => row
                .get_num("severity_number")
                .map(|n| n >= *min as f64)
                .unwrap_or(false),
            PreparedRowClause::Not(inner) => !inner.matches(row),
        }
    }
}

/// Evaluates a parsed predicate against a pipeline row.
///
/// Prepares first, so calling this per row repeats the preparation. Prefer
/// [`PreparedRowPredicate`] in a filter loop.
pub fn row_matches_pred(row: &Row, pred: &Predicate) -> bool {
    PreparedRowPredicate::new(pred).matches(row)
}

fn value_matches(v: &Json, needle: &str) -> bool {
    value_str(v).eq_ignore_ascii_case(needle)
}

fn value_str(v: &Json) -> String {
    match v {
        Json::String(s) => s.clone(),
        // A whole number prints without a fractional part: `parse` stores `9`
        // as the float 9.0, and `filter ms=9` must match it.
        Json::Number(n) => match n.as_f64() {
            Some(f) if n.is_f64() && f.fract() == 0.0 && f.abs() < 1e15 => (f as i64).to_string(),
            _ => n.to_string(),
        },
        Json::Bool(b) => b.to_string(),
        other => other.to_string(),
    }
}

// ── Stats ─────────────────────────────────────────────────────────────────────

fn finish_stats(
    rows: Vec<Row>,
    aggs: &[AggSpec],
    by: &[String],
    interval_ns: Option<i64>,
) -> Result<PipelineResult> {
    // Group rows by the by-key.
    use std::collections::BTreeMap;
    // Json isn't Ord; key groups by the canonical string form and carry the
    // original key in the value.
    let mut groups: BTreeMap<String, (Vec<Json>, Vec<Row>)> = BTreeMap::new();
    for row in rows {
        let key: Vec<Json> = by
            .iter()
            .map(|f| row.fields.get(f).cloned().unwrap_or(Json::Null))
            .collect();
        let key_str = serde_json::to_string(&key).unwrap_or_default();
        groups
            .entry(key_str)
            .or_insert((key, Vec::new()))
            .1
            .push(row);
    }

    let mut columns: Vec<String> = by.to_vec();
    for agg in aggs {
        columns.push(default_agg_name(agg));
    }

    if let Some(interval) = interval_ns {
        // wall-clock-snapped buckets — timestamps aligned to interval
        // boundaries from the epoch (0, 5m, 10m, ...), and sparse gaps
        // between observed buckets stay explicit.
        let interval = interval.max(1);
        let snap = |ts: i64| ts.div_euclid(interval) * interval;
        let mut bucket_ids: BTreeMap<i64, ()> = BTreeMap::new();
        for row in groups.values().flat_map(|(_, rs)| rs.iter()) {
            bucket_ids.insert(snap(row.ts_ns()), ());
        }
        let timestamps: Vec<i64> = bucket_ids.keys().copied().collect();
        let cells = groups.len().saturating_mul(timestamps.len());
        if cells.saturating_mul(aggs.len()) > MAX_STATS_CELLS {
            return Err(too_many_cells());
        }

        let mut series = Vec::new();
        for (key, group_rows) in groups.values() {
            // Recompute per-bucket aggregates directly.
            let mut bucket_rows: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
            for row in group_rows.iter() {
                bucket_rows.entry(snap(row.ts_ns())).or_default().push(row);
            }
            let mut values: Vec<Vec<Json>> = Vec::with_capacity(timestamps.len());
            for ts in &timestamps {
                let empty: Vec<&Row> = vec![];
                let bucket = bucket_rows.get(ts).unwrap_or(&empty);
                let mut vals = Vec::with_capacity(aggs.len());
                for agg in aggs {
                    vals.push(compute_agg(agg, bucket));
                }
                values.push(vals);
            }
            let group_fields: Vec<(String, Json)> =
                by.iter().cloned().zip(key.iter().cloned()).collect();
            series.push((group_fields, values));
        }
        return Ok(PipelineResult::Table {
            columns,
            rows: Vec::new(),
            timeseries: Some(TimeseriesTable { timestamps, series }),
        });
    }

    // Flat table: one row per group.
    let mut out_rows = Vec::new();
    for (key, group_rows) in groups.values() {
        let mut vals: Vec<Json> = key.clone();
        for agg in aggs {
            vals.push(compute_agg(agg, &group_rows.iter().collect::<Vec<_>>()));
        }
        out_rows.push(vals);
    }

    Ok(PipelineResult::Table {
        columns,
        rows: out_rows,
        timeseries: None,
    })
}

/// Most values (groups × time buckets × aggregations) one `stats` table holds.
/// Sparse input makes the table far larger than the rows it came from.
const MAX_STATS_CELLS: usize = 4_000_000;

fn too_many_cells() -> Error {
    Error::Validation(format!(
        "stats would build more than {MAX_STATS_CELLS} values (groups x time buckets x \
         aggregations); widen the interval, group by fewer fields or narrow the range"
    ))
}

/// `stats count()` accumulated row by row: what [`finish_stats`] returns for
/// count aggregations, without holding the rows.
#[derive(Default)]
pub(crate) struct Counts {
    interval_ns: Option<i64>,
    budget: usize,
    aggs: usize,
    /// Group key (as `finish_stats` orders it) to key and count per bucket.
    groups: std::collections::BTreeMap<String, (Vec<Json>, std::collections::BTreeMap<i64, u64>)>,
    buckets: std::collections::BTreeSet<i64>,
    rows: usize,
    full: bool,
}

impl Counts {
    pub(crate) fn new(budget: usize, aggs: usize, interval_ns: Option<i64>) -> Self {
        Self {
            aggs,
            interval_ns: interval_ns.map(|i| i.max(1)),
            budget,
            ..Default::default()
        }
    }

    /// Whether both the rows and the result's cells exceed `budget`; rows stop
    /// being counted from then on. Either one within it bounds what is held, and
    /// a query that fit before rows were counted in place still does.
    pub(crate) fn over_budget(&self) -> bool {
        self.full
    }

    pub(crate) fn add(&mut self, row: &Row, by: &[String]) {
        self.add_many(row, by, 1);
    }

    /// Counts `rows` rows alike in everything the query reads.
    pub(crate) fn add_many(&mut self, row: &Row, by: &[String], rows: usize) {
        if self.full {
            return;
        }
        let key: Vec<Json> = by
            .iter()
            .map(|f| row.fields.get(f).cloned().unwrap_or(Json::Null))
            .collect();
        let bucket = self
            .interval_ns
            .map_or(0, |i| row.ts_ns().div_euclid(i) * i);
        let key_str = serde_json::to_string(&key).unwrap_or_default();
        let group = self
            .groups
            .entry(key_str)
            .or_insert_with(|| (key, Default::default()));
        *group.1.entry(bucket).or_default() += rows as u64;
        self.buckets.insert(bucket);
        self.rows = self.rows.saturating_add(rows);
        let cells = self.groups.len().saturating_mul(self.buckets.len());
        self.full = cells.saturating_mul(self.aggs) > MAX_STATS_CELLS
            || (self.rows > self.budget && cells > self.budget);
    }

    pub(crate) fn into_table(self, aggs: &[AggSpec], by: &[String]) -> PipelineResult {
        let mut columns = by.to_vec();
        columns.extend(aggs.iter().map(default_agg_name));
        let cells = |n: u64| std::iter::repeat_n(json!(n), aggs.len());
        if self.interval_ns.is_none() {
            let rows = self
                .groups
                .into_values()
                .map(|(mut key, counts)| {
                    key.extend(cells(counts.values().sum()));
                    key
                })
                .collect();
            return PipelineResult::Table {
                columns,
                rows,
                timeseries: None,
            };
        }
        let timestamps: Vec<i64> = self.buckets.into_iter().collect();
        let series = self
            .groups
            .into_values()
            .map(|(key, counts)| {
                let values = timestamps
                    .iter()
                    .map(|ts| cells(counts.get(ts).copied().unwrap_or(0)).collect())
                    .collect();
                (by.iter().cloned().zip(key).collect(), values)
            })
            .collect();
        PipelineResult::Table {
            columns,
            rows: Vec::new(),
            timeseries: Some(TimeseriesTable { timestamps, series }),
        }
    }
}

fn default_agg_name(agg: &AggSpec) -> String {
    agg.alias.clone().unwrap_or_else(|| match &agg.field {
        Some(f) => format!("{}_{}", agg_name(&agg.func), f),
        None => agg_name(&agg.func).to_string(),
    })
}

fn agg_name(f: &AggFn) -> &'static str {
    match f {
        AggFn::Count => "count",
        AggFn::Avg => "avg",
        AggFn::Min => "min",
        AggFn::Max => "max",
        AggFn::Sum => "sum",
        AggFn::P50 => "p50",
        AggFn::P95 => "p95",
        AggFn::P99 => "p99",
    }
}

fn compute_agg(agg: &AggSpec, rows: &[&Row]) -> Json {
    let field = agg.field.as_deref();
    let nums: Vec<f64> = match field {
        Some(f) => rows.iter().filter_map(|r| r.get_num(f)).collect(),
        None => Vec::new(),
    };
    match agg.func {
        AggFn::Count => json!(rows.len()),
        AggFn::Sum => json!(nums.iter().sum::<f64>()),
        AggFn::Avg => {
            if nums.is_empty() {
                Json::Null
            } else {
                json!(nums.iter().sum::<f64>() / nums.len() as f64)
            }
        }
        AggFn::Min => {
            if nums.is_empty() {
                Json::Null
            } else {
                json!(nums.iter().copied().fold(f64::INFINITY, f64::min))
            }
        }
        AggFn::Max => {
            if nums.is_empty() {
                Json::Null
            } else {
                json!(nums.iter().copied().fold(f64::NEG_INFINITY, f64::max))
            }
        }
        AggFn::P50 | AggFn::P95 | AggFn::P99 => {
            let mut sorted = nums.clone();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            if sorted.is_empty() {
                Json::Null
            } else {
                let q = match agg.func {
                    AggFn::P50 => 0.5,
                    AggFn::P95 => 0.95,
                    _ => 0.99,
                };
                let pos = q * (sorted.len() - 1) as f64;
                let lo = pos.floor() as usize;
                let hi = pos.ceil() as usize;
                let v = if lo == hi {
                    sorted[lo]
                } else {
                    sorted[lo] * (1.0 - (pos - lo as f64)) + sorted[hi] * (pos - lo as f64)
                };
                json!(v)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::pipeline::parse_pipeline;

    fn row(body: &str, sev: i32, svc: &str, ts: i64, dur: Option<f64>) -> Row {
        let mut r = Row::default();
        r.fields.insert("body".into(), json!(body));
        r.fields.insert("severity_number".into(), json!(sev));
        r.fields.insert("service".into(), json!(svc));
        r.fields.insert("timestamp_ns".into(), json!(ts));
        if let Some(d) = dur {
            r.fields.insert("duration_ms".into(), json!(d));
        }
        r
    }

    const S: i64 = 1_000_000_000;

    fn fixture() -> Vec<Row> {
        vec![
            row("upstream timeout after 500ms", 13, "api", 0, Some(500.0)),
            row(
                "upstream timeout after 900ms",
                17,
                "api",
                10 * S,
                Some(900.0),
            ),
            row("request ok", 9, "web", 20 * S, Some(50.0)),
            row("request ok", 9, "web", 30 * S, Some(60.0)),
        ]
    }

    #[test]
    fn filter_parse_stats_pipeline() {
        let p = parse_pipeline(
            r#"fetch logs
               | filter service=api OR severity>=ERROR
               | parse "after (\d+)ms" as latency_ms
               | stats count(), p95(latency_ms) by service"#,
        )
        .unwrap();
        let result = run_stages(&p, || Ok(fixture())).unwrap();
        match result {
            PipelineResult::Table { columns, rows, .. } => {
                assert_eq!(rows.len(), 1, "one group (api)");
                assert!(columns.contains(&"count".to_string()));
                // p95 of [500, 900] ≈ 880
                let p95 = rows[0].last().unwrap().as_f64().unwrap();
                assert!((p95 - 880.0).abs() < 25.0, "p95 = {p95}");
            }
            other => panic!("expected table, got {other:?}"),
        }
    }

    #[test]
    fn interval_bucketing() {
        let p = parse_pipeline("fetch logs | stats count() by service interval=10s").unwrap();
        let result = run_stages(&p, || Ok(fixture())).unwrap();
        match result {
            PipelineResult::Table {
                timeseries: Some(ts),
                ..
            } => {
                assert_eq!(ts.timestamps.len(), 4, "buckets at 0/10/20/30s");
                assert_eq!(ts.series.len(), 2, "api + web");
            }
            other => panic!("expected timeseries, got {other:?}"),
        }
    }

    #[test]
    fn limit_stage() {
        let p = parse_pipeline("fetch logs | filter timeout | limit 1").unwrap();
        let result = run_stages(&p, || Ok(fixture())).unwrap();
        match result {
            PipelineResult::Rows(rows) => assert_eq!(rows.len(), 1),
            other => panic!("expected rows, got {other:?}"),
        }
    }

    #[test]
    fn filter_after_stats_rejected() {
        // Rejected at parse time (stats is terminal for row filtering).
        assert!(parse_pipeline("fetch logs | stats count() | filter x").is_err());
    }
}

#[cfg(test)]
mod equality_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::pipeline::parse_pipeline;

    fn matches(value: Json, filter: &str) -> bool {
        let p = parse_pipeline(&format!("fetch logs | filter {filter}")).unwrap();
        let Stage::Filter { pred } = &p.stages[1] else {
            unreachable!("second stage is the filter")
        };
        let mut row = Row::default();
        row.fields.insert("n".into(), value);
        row_matches_pred(&row, pred)
    }

    #[test]
    fn a_proximity_filter_allows_words_between() {
        let p = parse_pipeline(r#"fetch logs | filter "connection refused"~1"#).unwrap();
        let Stage::Filter { pred } = &p.stages[1] else {
            unreachable!("second stage is the filter")
        };
        let matches = |body: &str| {
            let mut row = Row::default();
            row.fields.insert("body".into(), json!(body));
            row_matches_pred(&row, pred)
        };
        assert!(matches("connection was refused"));
        assert!(!matches("connection was then refused"));
        assert!(!matches("refused connection"));
    }

    /// A number a `parse` stage extracted is a float; equality against the
    /// number as the user typed it must hold, and must not turn 9.5 into 9.
    #[test]
    fn whole_floats_equal_their_integer_text() {
        assert!(matches(json!(9.0), "n=9"));
        assert!(matches(json!(9), "n=9"));
        assert!(matches(json!(9.5), "n=9.5"));
        assert!(!matches(json!(9.5), "n=9"));
        assert!(!matches(json!(10.0), "n=9"));
        assert!(matches(json!(-3.0), "n=-3"));
        assert!(!matches(json!(9.0), "n!=9"));
        // Beyond exact integer range the float keeps its own text.
        assert!(!matches(json!(1e20), "n=100000000000000000000.0x"));
    }
}
