//! Metric exemplars: the sample values a sender linked to a trace.
//!
//! Kept beside the metric blocks rather than in them: a bounded ring of the most
//! recently received exemplars, appended to disk before the request is
//! acknowledged so a restart keeps them.

// shortcut: local to the ingest node, bounded by count and flushed without
// fsync; put them in blocks if readers or longer history need them.

use crate::decode::{
    json_attrs_to_labels, kv_labels, le_label, parse_json_hex, parse_json_timestamp, recorded,
};
use crate::otel::collector::metrics::v1::ExportMetricsServiceRequest;
use crate::otel::metrics::v1::{exemplar, metric::Data, Exemplar as ProtoExemplar};
use parqtel_core::{Error, LabelSet, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const CURRENT: &str = "current.jsonl";
const PREVIOUS: &str = "previous.jsonl";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Exemplar {
    /// Series the exemplar belongs to.
    pub metric: String,
    pub series: LabelSet,
    pub timestamp_ns: i64,
    pub value: f64,
    /// `trace_id`, `span_id` and the sender's filtered attributes.
    pub labels: LabelSet,
}

#[derive(Debug)]
struct Inner {
    ring: VecDeque<Exemplar>,
    file: fs::File,
    lines: usize,
}

#[derive(Debug)]
pub struct ExemplarStore {
    dir: PathBuf,
    capacity: usize,
    inner: Mutex<Inner>,
}

fn open_append(path: &Path) -> Result<fs::File> {
    Ok(fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?)
}

impl ExemplarStore {
    /// Opens the store in `dir`, reloading the newest `capacity` exemplars. A
    /// line cut short by a crash is skipped.
    pub fn open(dir: PathBuf, capacity: usize) -> Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut ring = VecDeque::new();
        let mut lines = 0;
        for name in [PREVIOUS, CURRENT] {
            let Ok(file) = fs::File::open(dir.join(name)) else {
                continue;
            };
            lines = 0;
            for line in BufReader::new(file).split(b'\n') {
                lines += 1;
                if let Ok(e) = serde_json::from_slice(&line?) {
                    ring.push_back(e);
                    if ring.len() > capacity {
                        ring.pop_front();
                    }
                }
            }
        }
        let mut file = open_append(&dir.join(CURRENT))?;
        // Start on a fresh line in case the last write was cut short.
        file.write_all(b"\n")?;
        Ok(Self {
            dir,
            capacity,
            inner: Mutex::new(Inner { ring, file, lines }),
        })
    }

    /// Appends `exemplars`; they are on disk when this returns.
    pub fn add(&self, exemplars: Vec<Exemplar>) -> Result<()> {
        let mut text = Vec::new();
        for e in &exemplars {
            serde_json::to_writer(&mut text, e).map_err(Error::Serde)?;
            text.push(b'\n');
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.lines >= self.capacity {
            fs::rename(self.dir.join(CURRENT), self.dir.join(PREVIOUS))?;
            inner.file = open_append(&self.dir.join(CURRENT))?;
            inner.lines = 0;
        }
        inner.file.write_all(&text)?;
        inner.lines += exemplars.len();
        inner.ring.extend(exemplars);
        let excess = inner.ring.len().saturating_sub(self.capacity);
        inner.ring.drain(..excess);
        Ok(())
    }

    /// The held exemplars `keep` accepts, in arrival order.
    pub fn select(&self, keep: impl Fn(&Exemplar) -> bool) -> Vec<Exemplar> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.ring.iter().filter(|e| keep(e)).cloned().collect()
    }
}

/// The series a data point's exemplars belong to: its attributes, plus the
/// resource's service name as stored points carry it.
fn series_of(point: LabelSet, resource: &LabelSet) -> LabelSet {
    match resource.get("service.name") {
        Some(service) if point.get("service.name").is_none() => point.with("service.name", service),
        _ => point,
    }
}

fn linked(trace_id: &[u8], span_id: &[u8], mut labels: LabelSet) -> LabelSet {
    for (name, id) in [("trace_id", trace_id), ("span_id", span_id)] {
        if id.iter().any(|b| *b != 0) {
            labels = labels.with(name, &hex::encode(id));
        }
    }
    labels
}

/// The bucket series of an explicit-bounds histogram that `value` falls in, as
/// Prometheus attaches histogram exemplars.
fn bucket(series: &LabelSet, bounds: &[f64], value: f64) -> LabelSet {
    let le = bounds
        .iter()
        .copied()
        .find(|b| value <= *b)
        .unwrap_or(f64::INFINITY);
    series.with("le", &le_label(le))
}

/// The exemplars of an OTLP protobuf request. `classic` says whether explicit
/// histograms are also stored as `_bucket` series.
pub(crate) fn from_proto(
    request: &ExportMetricsServiceRequest,
    classic: bool,
) -> Result<Vec<Exemplar>> {
    let mut out = Vec::new();
    for rm in &request.resource_metrics {
        let resource = match rm.resource.as_ref() {
            Some(r) => kv_labels(&r.attributes)?,
            None => LabelSet::default(),
        };
        for m in rm.scope_metrics.iter().flat_map(|s| &s.metrics) {
            let mut add = |attributes: &[crate::otel::common::v1::KeyValue],
                           exemplars: &[ProtoExemplar],
                           bounds: Option<&[f64]>|
             -> Result<()> {
                if exemplars.is_empty() {
                    return Ok(());
                }
                let series = series_of(kv_labels(attributes)?, &resource);
                for e in exemplars {
                    let value = match e.value {
                        Some(exemplar::Value::AsDouble(v)) => v,
                        Some(exemplar::Value::AsInt(v)) => v as f64,
                        None => continue,
                    };
                    let (metric, series) = match bounds {
                        Some(bounds) if classic && !bounds.is_empty() => {
                            (format!("{}_bucket", m.name), bucket(&series, bounds, value))
                        }
                        _ => (m.name.clone(), series.clone()),
                    };
                    out.push(Exemplar {
                        metric,
                        series,
                        timestamp_ns: e.time_unix_nano as i64,
                        value,
                        labels: linked(&e.trace_id, &e.span_id, kv_labels(&e.filtered_attributes)?),
                    });
                }
                Ok(())
            };
            match &m.data {
                Some(Data::Gauge(g)) => {
                    for p in g.data_points.iter().filter(|p| recorded(p.flags)) {
                        add(&p.attributes, &p.exemplars, None)?;
                    }
                }
                Some(Data::Sum(s)) => {
                    for p in s.data_points.iter().filter(|p| recorded(p.flags)) {
                        add(&p.attributes, &p.exemplars, None)?;
                    }
                }
                Some(Data::Histogram(h)) => {
                    for p in h.data_points.iter().filter(|p| recorded(p.flags)) {
                        add(&p.attributes, &p.exemplars, Some(&p.explicit_bounds))?;
                    }
                }
                Some(Data::ExponentialHistogram(h)) => {
                    for p in h.data_points.iter().filter(|p| recorded(p.flags)) {
                        add(&p.attributes, &p.exemplars, None)?;
                    }
                }
                Some(Data::Summary(_)) | None => {}
            }
        }
    }
    Ok(out)
}

fn pick<'a>(v: &'a Value, camel: &str, snake: &str) -> Option<&'a Value> {
    v.get(camel).or_else(|| v.get(snake))
}

fn items<'a>(v: &'a Value, camel: &str, snake: &str) -> impl Iterator<Item = &'a Value> {
    pick(v, camel, snake)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

fn attributes(v: Option<&Value>) -> Result<LabelSet> {
    match v.and_then(Value::as_array) {
        Some(attrs) => json_attrs_to_labels(attrs),
        None => Ok(LabelSet::default()),
    }
}

fn number(v: &Value) -> Option<f64> {
    v.as_f64().or_else(|| v.as_str()?.parse().ok())
}

/// The exemplars of an OTLP/JSON request.
pub(crate) fn from_json(json: &Value, classic: bool) -> Result<Vec<Exemplar>> {
    let mut out = Vec::new();
    for rm in items(json, "resourceMetrics", "resource_metrics") {
        let resource = attributes(rm.get("resource").and_then(|r| r.get("attributes")))?;
        for m in
            items(rm, "scopeMetrics", "scope_metrics").flat_map(|s| items(s, "metrics", "metrics"))
        {
            let Some(name) = m.get("name").and_then(Value::as_str) else {
                continue;
            };
            let data = m.get("data").unwrap_or(m);
            let kinds = [
                data.get("gauge"),
                data.get("sum"),
                data.get("histogram"),
                pick(data, "exponentialHistogram", "exponential_histogram"),
            ];
            for point in kinds
                .into_iter()
                .flatten()
                .flat_map(|k| items(k, "dataPoints", "data_points"))
            {
                if point
                    .get("flags")
                    .and_then(number)
                    .is_some_and(|f| !recorded(f as u32))
                {
                    continue;
                }
                let mut exemplars = items(point, "exemplars", "exemplars").peekable();
                if exemplars.peek().is_none() {
                    continue;
                }
                let series = series_of(attributes(point.get("attributes"))?, &resource);
                let bounds: Vec<f64> = items(point, "explicitBounds", "explicit_bounds")
                    .filter_map(number)
                    .collect();
                for e in exemplars {
                    let Some(value) = pick(e, "asDouble", "as_double")
                        .or_else(|| pick(e, "asInt", "as_int"))
                        .and_then(number)
                    else {
                        continue;
                    };
                    let (metric, series) = if classic && !bounds.is_empty() {
                        (format!("{name}_bucket"), bucket(&series, &bounds, value))
                    } else {
                        (name.to_string(), series.clone())
                    };
                    out.push(Exemplar {
                        metric,
                        series,
                        timestamp_ns: parse_json_timestamp(pick(
                            e,
                            "timeUnixNano",
                            "time_unix_nano",
                        ))?,
                        value,
                        labels: linked(
                            &parse_json_hex::<16>(pick(e, "traceId", "trace_id"))?,
                            &parse_json_hex::<8>(pick(e, "spanId", "span_id"))?,
                            attributes(pick(e, "filteredAttributes", "filtered_attributes"))?,
                        ),
                    });
                }
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    fn exemplar(n: i64) -> Exemplar {
        Exemplar {
            metric: "m".into(),
            series: LabelSet::default(),
            timestamp_ns: n,
            value: n as f64,
            labels: LabelSet::default(),
        }
    }

    fn times(store: &ExemplarStore) -> Vec<i64> {
        store
            .select(|_| true)
            .iter()
            .map(|e| e.timestamp_ns)
            .collect()
    }

    #[test]
    fn keeps_the_newest_across_rotation_restart_and_a_torn_line() {
        let dir = tempfile::tempdir().unwrap();
        let store = ExemplarStore::open(dir.path().into(), 3).unwrap();
        for n in 1..=8 {
            store.add(vec![exemplar(n)]).unwrap();
        }
        assert_eq!(times(&store), [6, 7, 8]);
        drop(store);
        open_append(&dir.path().join(CURRENT))
            .unwrap()
            .write_all(b"{\"metric\":")
            .unwrap();
        let store = ExemplarStore::open(dir.path().into(), 3).unwrap();
        assert_eq!(times(&store), [6, 7, 8]);
        store.add(vec![exemplar(9)]).unwrap();
        drop(store);
        let store = ExemplarStore::open(dir.path().into(), 3).unwrap();
        assert_eq!(times(&store), [7, 8, 9]);
    }

    #[test]
    fn json_histogram_exemplar_lands_on_its_bucket_with_its_trace() {
        let json = serde_json::json!({ "resourceMetrics": [{
            "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "api" } }] },
            "scopeMetrics": [{ "metrics": [{ "name": "latency", "histogram": { "dataPoints": [{
                "explicitBounds": [0.1, 1.0],
                "exemplars": [{
                    "timeUnixNano": "5",
                    "asDouble": 0.5,
                    "traceId": "0102030405060708090a0b0c0d0e0f10",
                    "spanId": "0102030405060708"
                }]
            }] } }] }]
        }] });
        let got = from_json(&json, true).unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].metric, "latency_bucket");
        assert_eq!(got[0].series.get("le"), Some("1"));
        assert_eq!(got[0].series.get("service.name"), Some("api"));
        assert_eq!(
            got[0].labels.get("trace_id"),
            Some("0102030405060708090a0b0c0d0e0f10")
        );
        assert_eq!(from_json(&json, false).unwrap()[0].metric, "latency");
    }
}
