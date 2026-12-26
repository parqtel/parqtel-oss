//! OTLP/gRPC load generator: sends one signal, or all three, at full speed or a
//! fixed rate, and reports the accepted rate and request latency.
//!
//! Run against a separate server:
//! `cargo run --release -p parqtel-server --example otlp_load -- \
//!     http://127.0.0.1:4317 <logs|metrics|traces|mixed> <seconds> <connections> [items/s]`

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use parqtel_ingest::otel::collector::logs::v1::logs_service_client::LogsServiceClient;
use parqtel_ingest::otel::collector::logs::v1::ExportLogsServiceRequest;
use parqtel_ingest::otel::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use parqtel_ingest::otel::collector::metrics::v1::ExportMetricsServiceRequest;
use parqtel_ingest::otel::collector::trace::v1::trace_service_client::TraceServiceClient;
use parqtel_ingest::otel::collector::trace::v1::ExportTraceServiceRequest;
use parqtel_ingest::otel::common::v1::{any_value::Value, AnyValue, KeyValue};
use parqtel_ingest::otel::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use parqtel_ingest::otel::metrics::v1::{
    metric, number_data_point, Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use parqtel_ingest::otel::resource::v1::Resource;
use parqtel_ingest::otel::trace::v1::{ResourceSpans, ScopeSpans, Span};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tonic::transport::Channel;

const BATCH: u64 = 1_000;
const SERIES: u64 = 10_000;

fn attr(key: &str, value: String) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(value)),
        }),
    }
}

fn resource() -> Option<Resource> {
    Some(Resource {
        attributes: vec![attr("service.name", "load".into())],
        ..Default::default()
    })
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn logs(first: u64) -> ExportLogsServiceRequest {
    let now = now_ns();
    let log_records = (first..first + BATCH)
        .map(|i| LogRecord {
            time_unix_nano: now + i % BATCH,
            severity_number: if i % 10 == 0 { 17 } else { 9 },
            body: Some(AnyValue {
                value: Some(Value::StringValue(format!(
                    "request {i} handled by checkout in {} ms",
                    i % 500
                ))),
            }),
            trace_id: (u128::from(i / 8) + 1).to_be_bytes().to_vec(),
            span_id: (i + 1).to_be_bytes().to_vec(),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: resource(),
            scope_logs: vec![ScopeLogs {
                log_records,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn metrics(first: u64) -> ExportMetricsServiceRequest {
    let now = now_ns();
    let data_points = (first..first + BATCH)
        .map(|i| NumberDataPoint {
            time_unix_nano: now,
            attributes: vec![attr("host", format!("h{}", i % SERIES))],
            value: Some(number_data_point::Value::AsDouble(i as f64)),
            ..Default::default()
        })
        .collect();
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: resource(),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "load_value".into(),
                    data: Some(metric::Data::Gauge(Gauge { data_points })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn spans(first: u64) -> ExportTraceServiceRequest {
    let now = now_ns();
    let spans = (first..first + BATCH)
        .map(|i| Span {
            trace_id: (u128::from(i / 8) + 1).to_be_bytes().to_vec(),
            span_id: (i + 1).to_be_bytes().to_vec(),
            name: "op".into(),
            kind: 2,
            start_time_unix_nano: now,
            end_time_unix_nano: now + 2_000_000,
            ..Default::default()
        })
        .collect();
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource(),
            scope_spans: vec![ScopeSpans {
                spans,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [url, signal, seconds, connections] = &args[..4] else {
        panic!("usage: <url> <logs|metrics|traces|mixed> <seconds> <connections> [items/s]");
    };
    let connections: u64 = connections.parse().unwrap();
    let rate: Option<f64> = args.get(4).map(|r| r.parse().unwrap());
    let started = Instant::now();
    let deadline = started + Duration::from_secs(seconds.parse().unwrap());
    let workers: Vec<_> = (0..connections)
        .map(|worker| {
            let (url, signal) = (url.clone(), signal.clone());
            tokio::spawn(async move {
                let channel = Channel::from_shared(url).unwrap().connect().await.unwrap();
                let mut log_client = LogsServiceClient::new(channel.clone());
                let mut metric_client = MetricsServiceClient::new(channel.clone());
                let mut trace_client = TraceServiceClient::new(channel);
                let mut latency = Vec::new();
                let (mut accepted, mut refused) = (0u64, std::collections::BTreeMap::new());
                for sent in 0u64.. {
                    if let Some(rate) = rate {
                        // Each worker carries an equal share of the rate.
                        let due = (sent * BATCH * connections) as f64 / rate;
                        tokio::time::sleep_until((started + Duration::from_secs_f64(due)).into())
                            .await;
                    }
                    if Instant::now() >= deadline {
                        break;
                    }
                    let first = (sent * connections + worker) * BATCH;
                    let kind = match signal.as_str() {
                        "mixed" => ["logs", "metrics", "traces"][(sent % 3) as usize],
                        other => other,
                    };
                    let asked = Instant::now();
                    let result = match kind {
                        "logs" => log_client.export(logs(first)).await.map(drop),
                        "metrics" => metric_client.export(metrics(first)).await.map(drop),
                        "traces" => trace_client.export(spans(first)).await.map(drop),
                        other => panic!("unknown signal {other}"),
                    };
                    match result {
                        Ok(()) => {
                            accepted += BATCH;
                            latency.push(asked.elapsed());
                        }
                        Err(status) => {
                            *refused.entry(status.code() as i32).or_insert(0u64) += 1;
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
                (accepted, refused, latency)
            })
        })
        .collect();
    let (mut accepted, mut latency) = (0, Vec::new());
    let mut refused = std::collections::BTreeMap::new();
    for worker in workers {
        let (a, r, l) = worker.await.unwrap();
        accepted += a;
        latency.extend(l);
        for (code, n) in r {
            *refused.entry(code).or_insert(0) += n;
        }
    }
    let elapsed = started.elapsed().as_secs_f64();
    latency.sort();
    let at = |q: f64| {
        latency
            .get(((latency.len() as f64 * q) as usize).min(latency.len().saturating_sub(1)))
            .map_or(0.0, |d| d.as_secs_f64() * 1e3)
    };
    println!(
        "{signal}: {accepted} accepted in {elapsed:.1}s = {:.0}/s, batch p50 {:.1}ms p99 {:.1}ms, refused by gRPC code {refused:?}",
        accepted as f64 / elapsed,
        at(0.5),
        at(0.99),
    );
}
