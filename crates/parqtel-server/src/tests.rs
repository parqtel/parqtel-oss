#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use crate::router::build_router;
use crate::state::AppState;
#[cfg(test)]
use axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
};
use flate2::write::GzEncoder;
use flate2::Compression;
use parqtel_core::{BlockIndex, Config};
use parqtel_ingest::otel::collector::metrics::v1::ExportMetricsServiceRequest;
use parqtel_ingest::{IngestionService, LogIngestionService, TraceIngestionService};
use parqtel_query::QueryExecutor;
use prost::Message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::io::Write;
use std::sync::Arc;
use tokio::sync::mpsc;
use tower::util::ServiceExt;

#[cfg(test)]
async fn setup_test_app() -> axum::Router {
    build_router(setup_test_state().await)
}

/// The test router with `[query]` language settings applied before the state is built.
async fn setup_test_app_with_query(
    configure: impl FnOnce(&mut parqtel_core::config::QueryConfig),
) -> axum::Router {
    let mut config = temp_config();
    configure(&mut config.query);
    build_router(setup_test_state_from(config).await)
}

#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn reader_router_omits_ingest_while_writer_serves_it() {
    use parqtel_core::config::NodeRole;

    let reader = build_router(setup_test_state_with_role(NodeRole::Reader).await);
    let response = reader
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = reader
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let writer = build_router(setup_test_state_with_role(NodeRole::Writer).await);
    let response = writer
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(response.status(), StatusCode::NOT_FOUND);
    let response = writer
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = writer
        .oneshot(
            Request::builder()
                .uri("/api/v1/query?query=up")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

/// `query.experimental_functions` reaches the instant handler's PromQL parse: with it off,
/// `info(...)` is a parse error; with it on, the parse succeeds (the query then runs against the
/// empty store, so the body is a success either way once parsed).
#[tokio::test]
async fn experimental_setting_gates_promql_instant_queries() {
    for (on, expect_error) in [(false, true), (true, false)] {
        let mut config = temp_config();
        config.query.experimental_functions = on;
        let router = build_router(setup_test_state_from(config).await);
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/v1/query?query=info(up)&lang=promql")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let is_error = body["status"] == "error";
        assert_eq!(
            is_error, expect_error,
            "experimental_functions={on}: expected error={expect_error}, body={body}"
        );
    }
}

/// The `anchored` range modifier reaches the range handler's PromQL parse through the same
/// setting: off, the query is an error; on, it parses.
#[tokio::test]
async fn experimental_setting_gates_promql_range_modifiers() {
    for (on, expect_error) in [(false, true), (true, false)] {
        let mut config = temp_config();
        config.query.experimental_functions = on;
        let router = build_router(setup_test_state_from(config).await);
        let response = router
            .oneshot(
                Request::builder()
                    .uri("/api/v1/query_range?query=rate(up%5B5m%5D%20anchored)&start=0&end=60&step=15&lang=promql")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let is_error = body["status"] == "error";
        assert_eq!(
            is_error, expect_error,
            "experimental_functions={on}: expected error={expect_error}, body={body}"
        );
    }
}

#[cfg(test)]
#[test]
fn figment_env_selects_node_role() {
    use figment::{
        providers::{Env, Serialized},
        Figment,
    };

    std::env::set_var("PARQTEL__SERVER__ROLE", "reader");
    let figment = Figment::from(Serialized::defaults(Config::default()))
        .merge(Env::prefixed("PARQTEL__").split("__"));
    let config: Config = figment.extract().unwrap();
    std::env::remove_var("PARQTEL__SERVER__ROLE");
    assert_eq!(config.server.role, parqtel_core::config::NodeRole::Reader);
}

#[test]
fn figment_env_selects_query_language_and_override_policy() {
    use figment::{
        providers::{Env, Serialized},
        Figment,
    };
    use parqtel_core::config::QueryLanguageSetting;

    std::env::set_var("PARQTEL__QUERY__LANGUAGE", "promql");
    std::env::set_var("PARQTEL__QUERY__ALLOW_LANGUAGE_OVERRIDE", "false");
    let figment = Figment::from(Serialized::defaults(Config::default()))
        .merge(Env::prefixed("PARQTEL__").split("__"));
    let config: Config = figment.extract().unwrap();
    std::env::remove_var("PARQTEL__QUERY__LANGUAGE");
    std::env::remove_var("PARQTEL__QUERY__ALLOW_LANGUAGE_OVERRIDE");
    assert_eq!(config.query.language, QueryLanguageSetting::Promql);
    assert!(!config.query.allow_language_override);
}

#[tokio::test(flavor = "current_thread")]
async fn health_answers_while_main_runtime_is_blocked() {
    use std::io::{Read, Write};
    use std::time::Duration;

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let router = build_router(setup_test_state().await);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let server = crate::server::spawn_http_server(listener, router, None, async move {
        let _ = shutdown_rx.await;
    })
    .unwrap();

    let (started_tx, started_rx) = std::sync::mpsc::channel();
    let (response_tx, response_rx) = std::sync::mpsc::channel();
    let client = std::thread::spawn(move || {
        let mut stream =
            std::net::TcpStream::connect_timeout(&address, Duration::from_secs(2)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        stream
            .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        started_tx.send(()).unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response_tx.send(response).unwrap();
    });

    started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    std::thread::sleep(Duration::from_millis(300));
    let response = response_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("health request must finish while the main runtime is blocked");
    client.join().unwrap();
    shutdown_tx.send(()).unwrap();
    tokio::task::spawn_blocking(move || server.join())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(response.starts_with("HTTP/1.1 200 OK"));
    assert!(response.contains(r#"{"status":"ok"}"#));
}

/// A default configuration whose block directories live in a temporary directory
/// that outlives the test, so services that flush from background tasks never
/// write into the working directory.
fn temp_config() -> Config {
    let dir = tempfile::tempdir().unwrap().keep();
    let mut config = Config::default();
    config.storage.data_dir = dir.clone();
    config.logs.data_dir = dir.join("logs");
    config
}

async fn setup_test_state() -> AppState {
    setup_test_state_with_role(parqtel_core::config::NodeRole::All).await
}

#[cfg(test)]
async fn setup_test_state_with_role(role: parqtel_core::config::NodeRole) -> AppState {
    let mut config = temp_config();
    config.server.role = role;
    setup_test_state_from(config).await
}

/// Builds the state for an explicit configuration, so a test can configure
/// internals (the buffer token) before the router is built.
/// Like `setup_test_state_from`, but returns the startup error instead of
/// panicking, so a test can assert that a configuration is refused.
#[cfg(test)]
async fn try_setup_test_state_from(config: Config) -> anyhow::Result<AppState> {
    // Production resolves the block store before anything else touches it, so
    // an unreachable bucket refuses startup here too instead of silently
    // serving local disk.
    let object_catalog = crate::state::resolve_block_store(&config, |_| Ok(()))?;
    let dir = config.storage.data_dir.clone();
    let (tx, _) = mpsc::unbounded_channel();
    let (ltx, _) = mpsc::unbounded_channel();
    let (ttx, _) = mpsc::unbounded_channel();
    let index = Arc::new(tokio::sync::RwLock::new(BlockIndex::new(&dir)));
    let log_index = Arc::new(tokio::sync::RwLock::new(BlockIndex::new(&dir.join("logs"))));
    let ui_content = Vec::new();
    AppState::new(
        IngestionService::new(config.storage.clone(), tx),
        LogIngestionService::new(config.logs.clone(), ltx),
        TraceIngestionService::new(config.storage.clone(), ttx),
        parqtel_pipeline::rule::registry::RuleRegistry::new(),
        QueryExecutor::new(
            index.clone(),
            log_index,
            config.storage.data_dir.join("traces"),
        ),
        index,
        config,
        ui_content,
        String::new(),
        Arc::new(parqtel_core::ContentionMetrics::new()),
        std::array::from_fn(|_| {
            Arc::new(parqtel_core::BlockIndexStore::at_path(
                dir.join("index.json"),
            ))
        }),
        object_catalog,
    )
    .await
}

/// An enabled remote backend that cannot be reached must refuse startup. A
/// silent fall back to local disk would serve scoped ownership over the wrong
/// store. The endpoint is a closed local port, so the read probe fails fast.
#[tokio::test(flavor = "multi_thread")]
async fn unreachable_object_store_refuses_startup_without_local_fallback() {
    let mut config = temp_config();
    config.object_store.enabled = true;
    config.object_store.bucket = "parqtel-unreachable".into();
    config.object_store.region = "us-east-1".into();
    config.object_store.endpoint = Some("http://127.0.0.1:1".into());
    config.object_store.access_key = Some("unused".into());
    config.object_store.secret_key = Some("unused".into());
    let result = try_setup_test_state_from(config).await;
    let err = match result {
        Ok(_) => panic!("startup must fail when the enabled object store is unreachable"),
        Err(e) => e,
    };
    let msg = err.to_string();
    assert!(
        msg.contains("object store read check failed"),
        "the read probe must refuse startup, got: {msg}"
    );
}

#[cfg(test)]
async fn setup_test_state_from(config: Config) -> AppState {
    // Kept for the life of the test process: the ingestion services write blocks
    // under it from background tasks, so it must not vanish with this function.
    let dir = config.storage.data_dir.clone();
    let (tx, _) = mpsc::unbounded_channel();
    let (ltx, _) = mpsc::unbounded_channel();
    let (ttx, _) = mpsc::unbounded_channel();
    let index = Arc::new(tokio::sync::RwLock::new(BlockIndex::new(&dir)));
    let log_index = Arc::new(tokio::sync::RwLock::new(BlockIndex::new(&dir.join("logs"))));

    let ui_html = "<html><body>Test</body></html>";
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(ui_html.as_bytes()).unwrap();
    let ui_content = encoder.finish().unwrap();

    let mut hasher = Sha256::new();
    hasher.update(ui_html.as_bytes());
    let ui_etag = format!("\"{}\"", hex::encode(hasher.finalize()));

    let state = AppState::new(
        IngestionService::new(config.storage.clone(), tx),
        LogIngestionService::new(config.logs.clone(), ltx),
        TraceIngestionService::new(config.storage.clone(), ttx),
        parqtel_pipeline::rule::registry::RuleRegistry::new(),
        QueryExecutor::new(
            index.clone(),
            log_index,
            config.storage.data_dir.join("traces"),
        ),
        index,
        config,
        ui_content,
        ui_etag,
        Arc::new(parqtel_core::ContentionMetrics::new()),
        std::array::from_fn(|_| {
            Arc::new(parqtel_core::BlockIndexStore::at_path(
                dir.join("index.json"),
            ))
        }),
        None,
    )
    .await
    .expect("the test configuration builds an app state");

    state
}

/// The internal buffer endpoint is the reader tier's window into unflushed
/// rows. It must stay closed by default: an unauthenticated buffer endpoint
/// would expose live telemetry to anything that can reach the pod.
#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn internal_buffer_endpoint_is_closed_without_a_configured_token() {
    let app = setup_test_app().await;
    let body = serde_json::to_vec(&parqtel_query::remote::RemoteBufferRequest {
        signal: parqtel_query::remote::RemoteSignal::Logs,
        metric: None,
        since_ns: 0,
        start_ns: 0,
        end_ns: 1_000,
        listed: Vec::new(),
        limit: 10,
    })
    .unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/internal/v1/buffer")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("internal_auth_token"),
        "the rejection must name the setting that enables the endpoint: {text}"
    );
}

/// With a token configured the endpoint answers only authenticated calls and
/// returns every buffered row in the window.
#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn internal_buffer_endpoint_requires_the_token_and_returns_late_rows() {
    use parqtel_query::remote::{RemoteBufferRequest, RemoteSignal};

    let mut config = temp_config();
    config.query.internal_auth_token = Some("s3cret".into());
    let state = setup_test_state_from(config).await;
    state
        .inner
        .query_executor
        .memory_buffer()
        .push_metrics(
            "cpu",
            &[parqtel_core::DataPoint {
                timestamp_ns: 1_000,
                value: parqtel_core::MetricValue::Double(1.0),
                labels: parqtel_core::LabelSet::default(),
            }],
        )
        .await;
    // A published block newer than the buffered point: late data stays visible.
    state
        .inner
        .index
        .write()
        .await
        .add(parqtel_core::models::storage::BlockMetadata {
            path: state.inner.config.storage.data_dir.join("newer.parquet"),
            start_timestamp_ns: 2_000,
            end_timestamp_ns: 9_000,
            row_count: 1,
            size_bytes: 1,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: parqtel_core::models::storage::SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    let app = build_router(state);

    let request = |token: Option<&'static str>| {
        let body = serde_json::to_vec(&RemoteBufferRequest {
            signal: RemoteSignal::Metrics,
            metric: Some("cpu".into()),
            since_ns: 0,
            start_ns: 0,
            end_ns: 5_000,
            listed: Vec::new(),
            limit: 100,
        })
        .unwrap();
        let mut builder = Request::builder()
            .method("POST")
            .uri("/internal/v1/buffer")
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        builder.body(Body::from(body)).unwrap()
    };

    let unauthorized = app.clone().oneshot(request(None)).await.unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    let wrong = app.clone().oneshot(request(Some("wrong"))).await.unwrap();
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    let ok = app.clone().oneshot(request(Some("s3cret"))).await.unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let body = to_bytes(ok.into_body(), usize::MAX).await.unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(value["points"].as_array().unwrap().len(), 1);
}

/// Writes a real `cpu` block (one series, `host="r1"`) so the reader can decode
/// the flushed rows, and returns the metadata to index.
fn write_cpu_block(
    dir: &std::path::Path,
    file_name: &str,
    mut points: Vec<parqtel_core::DataPoint>,
) -> parqtel_core::BlockMetadata {
    use parqtel_core::models::storage::MetricRun;
    use parqtel_core::storage::{write_block_file, FooterIndex};
    use parqtel_core::StorageModel;

    points.sort_by(|a, b| {
        a.labels
            .fingerprint()
            .cmp(&b.labels.fingerprint())
            .then(a.timestamp_ns.cmp(&b.timestamp_ns))
    });
    let resource = parqtel_core::LabelSet::default();
    let run = MetricRun {
        name: "cpu",
        kind: parqtel_core::MetricKind::Gauge,
        resource: &resource,
        points: points.iter().collect(),
    };
    let (batch, table) = StorageModel::metric_runs_to_block(&[run]).unwrap();
    let path = dir.join(file_name);
    write_block_file(
        &path,
        batch,
        "zstd",
        None,
        1024,
        None,
        Some(FooterIndex::Series(&table)),
    )
    .unwrap();
    parqtel_core::BlockMetadata {
        path: path.clone(),
        start_timestamp_ns: points.iter().map(|point| point.timestamp_ns).min().unwrap(),
        end_timestamp_ns: points.iter().map(|point| point.timestamp_ns).max().unwrap(),
        row_count: points.len(),
        size_bytes: std::fs::metadata(path).unwrap().len(),
        metric_names: std::iter::once("cpu".to_string()).collect(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: parqtel_core::SignalType::Metrics,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    }
}

/// Runs the same instant query the UI issues and returns `(ns, value)` pairs,
/// sorted, with no assumption about order on the wire.
async fn instant_cpu_samples(app: &axum::Router) -> Vec<(i64, f64)> {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/query?query=cpu&time=0.000001&lookback_delta=1h")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let value: Value = serde_json::from_slice(&body).unwrap();
    let result = value["data"]["result"].as_array().unwrap();
    assert_eq!(result.len(), 1, "one series in the answer: {value}");
    let values = result[0]["values"].as_array().unwrap();
    let mut samples: Vec<(i64, f64)> = values
        .iter()
        .map(|pair| {
            let seconds = pair[0].as_f64().unwrap();
            let value = pair[1].as_str().unwrap().parse::<f64>().unwrap();
            ((seconds * 1e9).round() as i64, value)
        })
        .collect();
    samples.sort_by_key(|(timestamp_ns, _)| *timestamp_ns);
    samples
}

/// Two writers flush on skewed schedules: writer-0 flushed through ts=1000,
/// writer-1 still holds the older 300/600/900 in its buffer. They must reach the
/// answer although the reader already sees a newer block. Once writer-1 flushes, the same rows must arrive
/// through block storage with no duplicate.
#[tokio::test(flavor = "current_thread")]
async fn skewed_writers_lose_no_buffered_rows_and_do_not_duplicate_them() {
    use crate::remote_buffer::HttpWriterFanout;
    use parqtel_core::config::NodeRole;
    use parqtel_core::{LabelSet, MetricValue};

    let labels = LabelSet::try_from_iter([("host", "r1")]).unwrap();
    let point = |timestamp_ns: i64, value: f64| parqtel_core::DataPoint {
        timestamp_ns,
        value: MetricValue::Double(value),
        labels: labels.clone(),
    };

    // Writer-0: flushed through ts=1000, nothing buffered.
    let mut writer0_config = temp_config();
    writer0_config.server.role = NodeRole::Writer;
    writer0_config.query.internal_auth_token = Some("tok".into());
    let writer0 = setup_test_state_from(writer0_config).await;
    let writer0_dir = writer0.inner.config.storage.data_dir.clone();
    let writer0_block = write_cpu_block(&writer0_dir, "w0-flushed.parquet", vec![point(1000, 1.0)]);
    writer0.inner.index.write().await.add(writer0_block.clone());
    let writer0_router = build_router(writer0.clone());

    // Writer-1: same token, never flushed, three buffered seconds.
    let mut writer1_config = temp_config();
    writer1_config.server.role = NodeRole::Writer;
    writer1_config.query.internal_auth_token = Some("tok".into());
    let writer1 = setup_test_state_from(writer1_config).await;
    let writer1_dir = writer1.inner.config.storage.data_dir.clone();
    let buffered = vec![point(300, 0.3), point(600, 0.6), point(900, 0.9)];
    writer1
        .inner
        .query_executor
        .memory_buffer()
        .push_metrics("cpu", &buffered)
        .await;
    let writer1_router = build_router(writer1.clone());

    // Bind ephemeral ports and serve both writers. The listener is listening
    // as soon as `bind` returns, so the reader can connect without a sleep.
    let listener0 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let writer0_url = format!("http://{}", listener0.local_addr().unwrap());
    let writer0_task =
        tokio::spawn(async move { axum::serve(listener0, writer0_router).await.unwrap() });
    let listener1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let writer1_url = format!("http://{}", listener1.local_addr().unwrap());
    let writer1_task =
        tokio::spawn(async move { axum::serve(listener1, writer1_router).await.unwrap() });

    // Reader: sees writer-0's published block, fans out to both writers.
    let mut reader_config = temp_config();
    reader_config.server.role = NodeRole::Reader;
    reader_config.query.internal_auth_token = Some("tok".into());
    let reader = setup_test_state_from(reader_config).await;
    let fanout = HttpWriterFanout::new(
        vec![writer0_url, writer1_url],
        Some("tok".into()),
        std::time::Duration::from_secs(5),
    )
    .unwrap();
    let mut inner = match Arc::try_unwrap(reader.inner) {
        Ok(inner) => inner,
        Err(_) => panic!("the reader state is not shared yet"),
    };
    let reader_index = inner.index.clone();
    let reader_dir = inner.config.storage.data_dir.clone();
    let reader_logs = reader_dir.join("logs");
    inner.query_executor = QueryExecutor::new(
        reader_index.clone(),
        Arc::new(tokio::sync::RwLock::new(BlockIndex::new(&reader_logs))),
        reader_dir.join("traces"),
    )
    .with_remote_buffer(Arc::new(fanout));
    let reader = AppState {
        inner: Arc::new(inner),
    };
    reader_index.write().await.add(writer0_block);
    let reader_router = build_router(reader);

    let first = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        instant_cpu_samples(&reader_router),
    )
    .await
    .expect("the reader query must not hang");
    assert_eq!(
        first.iter().map(|(ts, _)| *ts).collect::<Vec<_>>(),
        vec![300, 600, 900, 1000],
        "no buffered writer-1 row may be lost, and writer-0's flush must be there"
    );
    for (timestamp_ns, expected) in [(300, 0.3), (600, 0.6), (900, 0.9), (1000, 1.0)] {
        let actual = first
            .iter()
            .find(|(ts, _)| *ts == timestamp_ns)
            .map(|(_, value)| *value)
            .unwrap();
        assert!(
            (actual - expected).abs() < 1e-9,
            "timestamp {timestamp_ns}: expected {expected}, got {actual}"
        );
    }

    // Writer-1 flushes the same rows: the block lands in its own index and in the
    // reader's view, and the rows leave its buffer, so none is served twice.
    let writer1_block = write_cpu_block(&writer1_dir, "w1-flushed.parquet", buffered);
    writer1.inner.index.write().await.add(writer1_block.clone());
    reader_index.write().await.add(writer1_block);
    writer1
        .inner
        .query_executor
        .memory_buffer()
        .take_metrics()
        .await;

    let second = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        instant_cpu_samples(&reader_router),
    )
    .await
    .expect("the reader query after the flush must not hang");
    assert_eq!(
        second, first,
        "after writer-1 flushes, the answer must be identical and duplicate-free"
    );
    let mut timestamps: Vec<i64> = second.iter().map(|(ts, _)| *ts).collect();
    timestamps.dedup();
    assert_eq!(
        timestamps.len(),
        second.len(),
        "no timestamp may appear twice: {second:?}"
    );

    writer0_task.abort();
    writer1_task.abort();
}

/// A reader must say so when a writer's rows are missing from its answer.
#[tokio::test]
async fn a_reader_reports_a_writer_it_cannot_reach() {
    use crate::remote_buffer::HttpWriterFanout;
    use parqtel_core::config::NodeRole;
    use parqtel_query::QueryExecutor;
    let mut config = temp_config();
    config.server.role = NodeRole::Reader;
    let reader = setup_test_state_from(config).await;
    let fanout = HttpWriterFanout::new(
        vec!["http://127.0.0.1:1".into()],
        None,
        std::time::Duration::from_secs(5),
    )
    .unwrap();
    let Ok(mut inner) = Arc::try_unwrap(reader.inner) else {
        panic!("the reader state is not shared yet");
    };
    inner.query_executor = QueryExecutor::new(
        inner.index.clone(),
        Arc::new(tokio::sync::RwLock::new(BlockIndex::new(
            &inner.config.storage.data_dir.join("logs"),
        ))),
        inner.config.storage.data_dir.join("traces"),
    )
    .with_remote_buffer(Arc::new(fanout));
    let router = build_router(AppState {
        inner: Arc::new(inner),
    });
    let dashboard = serde_json::json!({
        "name": "d",
        "panels": [{"title": "p", "signal": "metrics", "query": "cpu"}]
    });
    let request = Request::post("/api/v1/dashboards")
        .header("content-type", "application/json")
        .body(Body::from(dashboard.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    assert!(response.status().is_success(), "{}", response.status());
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let created: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let render = format!(
        "/api/v1/dashboards/{}/render?start=0&end=30",
        created["data"]["id"].as_str().unwrap()
    );
    for uri in [
        "/api/v1/query?query=cpu",
        "/api/v1/query?query=cpu%2B1",
        "/api/v1/query_range?query=cpu&start=0&end=30&step=1",
        "/api/v1/series?match[]=cpu",
        "/api/v1/logs?query=x&start=0&end=30",
        "/v1/logs/count?query=x&start=0&end=30",
        "/v1/traces/search?start=0&end=30",
        "/v1/correlate?anchor_signal=logs&anchor_timestamp_ns=15&anchor_labels=%7B%22trace_id%22%3A%220102030405060708090a0b0c0d0e0f10%22%7D&target_signal=logs",
        "/api/v1/labels",
        "/api/v1/label/__name__/values",
        "/api/v1/label/host/values",
        "/v1/logs/fields",
        render.as_str(),
    ] {
        let request = Request::get(uri).body(Body::empty()).unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        assert_eq!(response.headers()["x-parqtel-incomplete"], "true", "{uri}");
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(!json["warnings"].as_array().unwrap().is_empty(), "{uri}");
    }
    // The export runs after the middleware, so it says so in the stream.
    let request = Request::get("/api/v1/logs/stream?query=x&start=0&end=30")
        .body(Body::empty())
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("\"warning\""));
    // An endless stream must come back with the header, not be read to its end.
    let request = Request::get("/api/v1/logs/tail")
        .body(Body::empty())
        .unwrap();
    let response = tokio::time::timeout(std::time::Duration::from_secs(5), router.oneshot(request))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.headers()["x-parqtel-incomplete"], "true");
}

/// An alert must not resolve because some rows were missing, and may still fire.
#[tokio::test]
async fn an_alert_does_not_resolve_on_incomplete_data() {
    use crate::remote_buffer::HttpWriterFanout;
    use parqtel_query::QueryExecutor;
    let state = setup_test_state_from(temp_config()).await;
    let fanout = HttpWriterFanout::new(
        vec!["http://127.0.0.1:1".into()],
        None,
        std::time::Duration::from_secs(5),
    )
    .unwrap();
    let Ok(mut inner) = Arc::try_unwrap(state.inner) else {
        panic!("the state is not shared yet");
    };
    let executor = QueryExecutor::new(
        inner.index.clone(),
        Arc::new(tokio::sync::RwLock::new(BlockIndex::new(
            &inner.config.storage.data_dir.join("logs"),
        ))),
        inner.config.storage.data_dir.join("traces"),
    )
    .with_remote_buffer(Arc::new(fanout));
    let buffer = executor.memory_buffer();
    inner.query_executor = executor;
    let state = AppState {
        inner: Arc::new(inner),
    };
    let rule: parqtel_alert::AlertRule = serde_json::from_value(serde_json::json!({
        "id": "r", "name": "r", "query": "cpu", "severity": "critical",
        "condition": {"type": "threshold", "operator": ">", "value": 5.0}
    }))
    .unwrap();
    state.inner.alert_registry.insert(rule).await;
    let waiting: parqtel_alert::AlertRule = serde_json::from_value(serde_json::json!({
        "id": "waiting", "name": "waiting", "query": "cpu", "severity": "critical",
        "condition": {"type": "threshold", "operator": ">", "value": 5.0,
                      "for_duration_secs": 3600}
    }))
    .unwrap();
    state.inner.alert_registry.insert(waiting).await;
    let task = crate::tasks::spawn_alert_eval_task(state.clone(), 1);
    let sample = |value| {
        let at = chrono::Utc::now().timestamp_nanos_opt().unwrap();
        [parqtel_core::DataPoint {
            timestamp_ns: at,
            value: parqtel_core::MetricValue::Double(value),
            labels: Default::default(),
        }]
    };
    let evaluations = || {
        state
            .inner
            .metrics
            .alert_evals_incomplete
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let wait_more = |from: u64| async move {
        for _ in 0..200 {
            // Two rules: four more evaluations include one whole later cycle.
            if evaluations() >= from + 4 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        panic!("the rule was not evaluated");
    };

    buffer.push_metrics("cpu", &sample(10.0)).await;
    wait_more(0).await;
    let alert = |rule: &'static str| {
        let fingerprint = parqtel_alert::AlertInstance::compute_fingerprint(
            rule,
            &[("__name__".to_string(), "cpu".to_string())].into(),
        );
        let store = state.inner.alert_store.clone();
        async move { store.get_by_fingerprint(fingerprint).await.map(|a| a.state) }
    };
    let firing = alert("r").await;
    assert!(firing.is_some(), "a met condition still raises the alert");
    assert_eq!(
        alert("waiting").await,
        Some(parqtel_alert::AlertState::Pending)
    );

    buffer.push_metrics("cpu", &sample(1.0)).await;
    wait_more(evaluations()).await;
    task.abort();
    assert_eq!(alert("r").await, firing, "a fired alert must not resolve");
    assert_eq!(
        alert("waiting").await,
        Some(parqtel_alert::AlertState::Resolved),
        "a pending one still clears"
    );
}

/// A rule that aggregates sees the value `/api/v1/query` shows: one alert per
/// group, not one per series, and never the groups' values added up.
#[tokio::test]
async fn an_alert_rule_aggregates_across_series() {
    let state = setup_test_state_from(temp_config()).await;
    let buffer = state.inner.query_executor.memory_buffer();
    let at = chrono::Utc::now().timestamp_nanos_opt().unwrap();
    let points: Vec<parqtel_core::DataPoint> =
        [("a", "1", 10.0), ("a", "2", 30.0), ("b", "1", 7.0)]
            .into_iter()
            .map(|(service, pod, value)| parqtel_core::DataPoint {
                timestamp_ns: at,
                value: parqtel_core::MetricValue::Double(value),
                labels: parqtel_core::LabelSet::try_from_iter([("service", service), ("pod", pod)])
                    .unwrap(),
            })
            .collect();
    // An earlier sample of each, for the evidence graph, and a series that
    // stopped a minute ago: the `[10s]` rule must not alert on it.
    let earlier: Vec<_> = points
        .iter()
        .cloned()
        .chain([parqtel_core::DataPoint {
            labels: parqtel_core::LabelSet::try_from_iter([("service", "gone")]).unwrap(),
            ..points[0].clone()
        }])
        .map(|mut p| {
            p.timestamp_ns = at - 60_000_000_000;
            p
        })
        .collect();
    buffer.push_metrics("cpu", &earlier).await;
    buffer.push_metrics("cpu", &points).await;
    let rules = [
        ("max", "max by (service) (cpu)"),
        ("avg", "avg(cpu)"),
        ("sum", "sum(cpu) by (service)"),
        (
            "recent",
            "max by (service) (max_over_time(cpu{service=\"gone\"}[10s]))",
        ),
    ];
    for (id, query) in rules {
        let rule: parqtel_alert::AlertRule = serde_json::from_value(serde_json::json!({
            "id": id, "name": id, "query": query, "severity": "critical",
            "condition": {"type": "threshold", "operator": ">", "value": 1.0}
        }))
        .unwrap();
        state.inner.alert_registry.insert(rule).await;
    }
    let task = crate::tasks::spawn_alert_eval_task(state.clone(), 1);
    let mut alerts = Vec::new();
    for _ in 0..200 {
        alerts = state.inner.alert_store.list_active().await;
        if alerts.len() >= 7 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    task.abort();
    for alert in &alerts {
        let points = &alert.evidence.as_ref().unwrap().points;
        assert!(points.len() > 1, "{}: {points:?}", alert.rule_id);
    }
    let mut seen: Vec<(String, Option<String>, f64)> = alerts
        .iter()
        .map(|a| {
            let service = a.labels.get("service").cloned();
            (a.rule_id.clone(), service, a.value.unwrap())
        })
        .collect();
    seen.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let group = |rule: &str, service: Option<&str>, value| {
        (rule.to_string(), service.map(str::to_string), value)
    };
    assert_eq!(
        seen,
        [
            group("avg", None, 57.0 / 4.0),
            group("max", Some("a"), 30.0),
            group("max", Some("b"), 7.0),
            // Silent for a minute, still inside the lookback.
            group("max", Some("gone"), 10.0),
            group("sum", Some("a"), 40.0),
            group("sum", Some("b"), 7.0),
            group("sum", Some("gone"), 10.0),
        ]
    );
}

/// A lone `rate()` or `increase()` is computed, not read as the counter's raw
/// value.
#[tokio::test]
async fn an_alert_rule_computes_a_lone_counter_function() {
    let state = setup_test_state_from(temp_config()).await;
    let buffer = state.inner.query_executor.memory_buffer();
    let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
    for (name, values) in [("flat_total", [100.0, 100.0]), ("up_total", [100.0, 130.0])] {
        let points: Vec<parqtel_core::DataPoint> = values
            .into_iter()
            .zip([now - 60_000_000_000, now])
            .map(|(value, timestamp_ns)| parqtel_core::DataPoint {
                timestamp_ns,
                value: parqtel_core::MetricValue::Double(value),
                labels: Default::default(),
            })
            .collect();
        buffer.push_metrics(name, &points).await;
    }
    // Every rule's threshold is under the raw value, so a flat counter would
    // alert if it were read raw.
    for (id, query, threshold) in [
        ("flat-increase", "increase(flat_total[5m])", 5.0),
        ("flat-rate", "rate(flat_total[5m])", 0.01),
        ("up-increase", "increase(up_total[5m])", 5.0),
        ("up-rate", "rate(up_total[5m])", 0.01),
    ] {
        let rule: parqtel_alert::AlertRule = serde_json::from_value(serde_json::json!({
            "id": id, "name": id, "query": query, "severity": "critical",
            "condition": {"type": "threshold", "operator": ">", "value": threshold}
        }))
        .unwrap();
        state.inner.alert_registry.insert(rule).await;
    }
    let task = crate::tasks::spawn_alert_eval_task(state.clone(), 1);
    // A first alert, then another interval: every rule has been evaluated.
    for _ in 0..200 {
        if state.inner.alert_store.list_active().await.len() >= 2 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let alerts = state.inner.alert_store.list_active().await;
    task.abort();
    let mut ids: Vec<&str> = alerts.iter().map(|a| a.rule_id.as_str()).collect();
    ids.sort_unstable();
    assert_eq!(ids, ["up-increase", "up-rate"], "{alerts:?}");
    let value = |id: &str| {
        let alert = alerts.iter().find(|a| a.rule_id == id).unwrap();
        alert.value.unwrap()
    };
    // The rise of 30, extrapolated a little; never the counter's 130.
    let increase = value("up-increase");
    assert!((30.0..60.0).contains(&increase), "{increase}");
    // Per second over the 5-minute range.
    let rate = value("up-rate");
    assert!((rate - increase / 300.0).abs() < 0.01, "{rate}");
}

/// The console's suggestions: one signal's label names, from a recent window.
#[tokio::test]
async fn labels_can_be_listed_for_one_signal_and_window() {
    let state = setup_test_state_from(temp_config()).await;
    let buffer = state.inner.query_executor.memory_buffer();
    let now = chrono::Utc::now().timestamp_nanos_opt().unwrap();
    let hour = 3_600_000_000_000i64;
    let point = |label: &str, timestamp_ns| parqtel_core::DataPoint {
        timestamp_ns,
        value: parqtel_core::MetricValue::Double(1.0),
        labels: parqtel_core::LabelSet::try_from_iter([(label, "x")]).unwrap(),
    };
    buffer
        .push_metrics("m", &[point("stale", now - 2 * hour), point("fresh", now)])
        .await;
    let app = crate::router::build_router(state);
    let names = |query: String| {
        let app = app.clone();
        async move {
            let response = app
                .oneshot(
                    Request::builder()
                        .uri(format!("/api/v1/labels?{query}"))
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = response.status();
            let body = axum::body::to_bytes(response.into_body(), 1 << 20)
                .await
                .unwrap();
            let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
            (status, json["data"].clone())
        }
    };
    let window = format!(
        "start={}&end={}",
        (now - hour) / 1_000_000_000,
        now / 1_000_000_000 + 1
    );
    assert_eq!(
        names(format!("signal=metrics&{window}")).await.1,
        serde_json::json!(["fresh"])
    );
    assert_eq!(
        names(format!("signal=logs&{window}")).await.1,
        serde_json::json!([])
    );
    // Without a signal the listing is unchanged: everything, whatever its age.
    let all = names(window).await.1;
    let mut all: Vec<&str> = all
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v.as_str())
        .collect();
    all.sort_unstable();
    assert_eq!(all, ["fresh", "stale"]);
    assert_eq!(
        names("signal=spans".into()).await.0,
        StatusCode::BAD_REQUEST
    );
}

/// Grafana SimpleJSON has only its series list to carry the warning.
#[tokio::test]
async fn a_simplejson_answer_names_what_is_missing() {
    use crate::remote_buffer::HttpWriterFanout;
    use parqtel_query::QueryExecutor;
    let config = temp_config();
    let state = setup_test_state_from(config).await;
    let fanout = HttpWriterFanout::new(
        vec!["http://127.0.0.1:1".into()],
        None,
        std::time::Duration::from_secs(5),
    )
    .unwrap();
    let Ok(mut inner) = Arc::try_unwrap(state.inner) else {
        panic!("the state is not shared yet");
    };
    inner.query_executor = QueryExecutor::new(
        inner.index.clone(),
        Arc::new(tokio::sync::RwLock::new(BlockIndex::new(
            &inner.config.storage.data_dir.join("logs"),
        ))),
        inner.config.storage.data_dir.join("traces"),
    )
    .with_remote_buffer(Arc::new(fanout));
    let router = build_router(AppState {
        inner: Arc::new(inner),
    });
    let body = serde_json::json!({
        "range": {"from": "2026-01-01T00:00:00Z", "to": "2026-01-01T01:00:00Z"},
        "interval_ms": 1000, "max_data_points": 100, "targets": [{"target": "cpu{}"}]
    });
    let request = Request::post("/query")
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.oneshot(request).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert!(
        json[0]["target"].as_str().unwrap().starts_with("WARNING"),
        "{json}"
    );
}

/// A writer says when its reply was cut at the row limit.
#[tokio::test]
async fn a_writer_reports_a_cut_reply() {
    use parqtel_core::config::NodeRole;
    let point = |timestamp_ns| parqtel_core::DataPoint {
        timestamp_ns,
        value: parqtel_core::MetricValue::Double(1.0),
        labels: Default::default(),
    };
    let mut config = temp_config();
    config.server.role = NodeRole::Writer;
    config.query.internal_auth_token = Some("tok".into());
    let writer = setup_test_state_from(config).await;
    writer
        .inner
        .query_executor
        .memory_buffer()
        .push_metrics("cpu", &[point(300), point(600), point(900)])
        .await;
    let router = build_router(writer);
    for (limit, truncated) in [(2, true), (3, false)] {
        let body = serde_json::json!({
            "signal": "metrics", "metric": "cpu", "start_ns": 0, "end_ns": 1000, "limit": limit
        });
        let request = Request::post("/internal/v1/buffer")
            .header("authorization", "Bearer tok")
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            json["truncated"].as_bool().unwrap_or(false),
            truncated,
            "{json}"
        );
    }
}

/// Liveness and readiness answer different questions and must not be the same
/// handler: a static 200 on the readiness probe routes traffic to an instance
/// whose storage is broken.
#[tokio::test]
async fn test_health_is_liveness_and_ready_checks_storage() {
    let app = setup_test_app().await;

    // Liveness is static and always ok.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // Readiness returns 200 on a healthy state.
    let resp = app
        .oneshot(
            Request::builder()
                .uri("/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_ui_redirect() {
    let app = setup_test_app().await;
    let response = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::SEE_OTHER);
    assert_eq!(response.headers().get("location").unwrap(), "/ui");
}

#[tokio::test]
async fn test_ui_headers() {
    let app = setup_test_app().await;
    let response = app
        .oneshot(Request::builder().uri("/ui").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(response
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap()
        .contains("text/html"));
    assert_eq!(response.headers().get("content-encoding").unwrap(), "gzip");
    assert!(response.headers().contains_key("etag"));
}

#[tokio::test]
async fn test_ui_caching() {
    let app = setup_test_app().await;
    let response1 = app
        .clone()
        .oneshot(Request::builder().uri("/ui").body(Body::empty()).unwrap())
        .await
        .unwrap();

    let etag = response1.headers().get("etag").unwrap();

    let response2 = app
        .oneshot(
            Request::builder()
                .uri("/ui")
                .header("if-none-match", etag)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response2.status(), StatusCode::NOT_MODIFIED);
}

/// Traces run retention only, which meant they also had no index persist
/// loop: `start_maintenance` owns the loop and is called for metrics and logs
/// only. The trace sidecar was written on exactly one line of the shutdown
/// sequence, so anything slow before it (a large WAL replay, a slow flush) meant
/// the grace period expired first and the sidecar was never written — leaving
/// orphaned trace blocks that reconcile cannot adopt.
#[tokio::test]
async fn trace_index_is_persisted_like_every_other_signal() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let index = Arc::new(tokio::sync::RwLock::new(BlockIndex::new(&data_dir)));
    let store = Arc::new(parqtel_core::BlockIndexStore::at_path(
        data_dir.join("index.json"),
    ));

    index.write().await.add(parqtel_core::BlockMetadata {
        path: data_dir.join("traces_1_2_abc.parquet"),
        start_timestamp_ns: 1,
        end_timestamp_ns: 2,
        row_count: 1,
        size_bytes: 10,
        metric_names: Default::default(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: parqtel_core::SignalType::Traces,
        wal_range: None,
        services: None,
        log_counts: None,
        source_crc: None,
    });

    // persist_blocking does filesystem I/O, so it belongs off the runtime thread.
    let for_persist = index.clone();
    let store_for_persist = store.clone();
    tokio::task::spawn_blocking(move || {
        parqtel_core::storage::persist_blocking(&for_persist.blocking_read(), &store_for_persist)
    })
    .await
    .unwrap()
    .unwrap();

    assert!(
        data_dir.join("index.json").exists(),
        "the trace index sidecar must exist once a block is added"
    );

    let mut reloaded = BlockIndex::new(&data_dir);
    reloaded.load().unwrap();
    assert_eq!(
        reloaded.total_blocks(),
        1,
        "a persisted trace block must survive a reload"
    );
}

#[tokio::test]
async fn test_metrics_endpoint() {
    let app = setup_test_app().await;
    let response = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    // Generous body buffer: the endpoint now also emits the ingest lock-wait,
    // flush and index-contention series for all three signals.
    let body = to_bytes(response.into_body(), 65536).await.unwrap();
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    assert!(body_str.contains("parqtel_storage_blocks"));
    assert!(body_str.contains("parqtel_ingest_lock_wait_seconds"));
    assert!(body_str.contains("parqtel_flush_duration_seconds"));
    assert!(body_str.contains("parqtel_index_lock_wait_seconds"));
    // Every signal must be present from boot so dashboards do not have to
    // handle series appearing and disappearing.
    for signal in ["metrics", "logs", "traces"] {
        assert!(
            body_str.contains(&format!("parqtel_flush_inflight{{signal=\"{signal}\"}}")),
            "missing flush_inflight series for {signal}"
        );
    }
}

#[tokio::test]
async fn test_prometheus_query_range_missing_params() {
    let app = setup_test_app().await;
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/query_range")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(response.into_body(), 1024).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "error");
}

#[tokio::test]
async fn test_config_validation() {
    let mut config = Config::default();
    config.server.bind_address = "".into();
    assert!(config.validate().is_err());
}

#[tokio::test]
async fn test_ingest_empty_body() {
    let app = setup_test_app().await;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_ingest_metrics_json() {
    let app = setup_test_app().await;
    let payload = serde_json::json!({
        "resourceMetrics": [{"scopeMetrics": [{"metrics": [{"name": "test", "gauge": {"dataPoints": [{"timeUnixNano": 1000, "asDouble": 1.0}]}}]}]}]
    });
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/metrics/json")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_ingest_logs_json() {
    let app = setup_test_app().await;
    let payload = serde_json::json!({
        "resourceLogs": [{"scopeLogs": [{"logRecords": [{"timeUnixNano": 1000, "body": "test"}]}]}]
    });
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/logs/json")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_prometheus_list_handlers() {
    let app = setup_test_app().await;

    let req = Request::builder()
        .uri("/api/v1/labels")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let req = Request::builder()
        .uri("/api/v1/label/__name__/values")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let req = Request::builder()
        .uri("/api/v1/label/host/values")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let req = Request::builder()
        .uri("/v1/logs/fields")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_correlate_rejects_oversized_anchor_labels() {
    let app = setup_test_app().await;
    let labels = format!("{{\"k\":\"{}\"}}", "x".repeat(8192));
    let uri = format!("/v1/correlate?anchor_signal=metric&anchor_timestamp_ns=1000&anchor_labels={}&target_signal=log",
                      urlencoding::encode(&labels));
    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_saved_search_rejects_malformed_body() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/saved_searches")
        .header("content-type", "application/json")
        .body(Body::from("{not json"))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}
#[tokio::test]
async fn test_correlate_handler() {
    let app = setup_test_app().await;
    let labels = serde_json::json!({"service_name": "test"}).to_string();
    let uri = format!("/v1/correlate?anchor_signal=metric&anchor_timestamp_ns=1000&anchor_labels={}&target_signal=log", 
                      urlencoding::encode(&labels));

    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_query_instant() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .uri("/api/v1/query?query=up")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_query_logs() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .uri("/api/v1/logs?query=m&start=0&end=100")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn count_false_matches_selectors_like_a_counted_query() {
    let state = AppState::default_for_tests().await;
    let record = |level: &str, t: u64| {
        serde_json::json!({"timeUnixNano": t.to_string(), "body": {"stringValue": level},
            "attributes": [{"key": "level", "value": {"stringValue": level}}]})
    };
    let payload = serde_json::json!({"resourceLogs": [{"scopeLogs": [{"logRecords": [
        record("debug", 1_000_000_000), record("error", 2_000_000_000)]}]}]});
    state
        .inner
        .log_ingestion_service
        .ingest_json(bytes::Bytes::from(payload.to_string()))
        .await
        .unwrap();
    let app = build_router(state);

    // {level!="debug"} and {level=~"err.*"}
    for query in ["%7Blevel!%3D%22debug%22%7D", "%7Blevel%3D~%22err.*%22%7D"] {
        for count in [true, false] {
            let uri = format!("/api/v1/logs?query={query}&start=0&end=100&count={count}");
            let req = Request::builder().uri(&uri).body(Body::empty()).unwrap();
            let res = app.clone().oneshot(req).await.unwrap();
            let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let logs = body["data"]["logs"].as_array().unwrap();
            assert_eq!(logs.len(), 1, "{uri}: {body}");
            assert_eq!(logs[0]["body"], "error", "{uri}");
        }
    }
}

#[tokio::test]
async fn an_unbraced_quoted_filter_narrows_every_log_endpoint() {
    let state = AppState::default_for_tests().await;
    let logs = |service: &str, n: u64| {
        let records: Vec<_> = (0..n)
            .map(|i| {
                serde_json::json!({"timeUnixNano": ((i + 1) * 1_000_000_000).to_string(),
                "body": {"stringValue": format!("{service} {i}")}})
            })
            .collect();
        serde_json::json!({"resource": {"attributes": [
            {"key": "service.name", "value": {"stringValue": service}}]},
            "scopeLogs": [{"logRecords": records}]})
    };
    let payload = serde_json::json!({"resourceLogs": [logs("api", 3), logs("web", 5)]});
    state
        .inner
        .log_ingestion_service
        .ingest_json(bytes::Bytes::from(payload.to_string()))
        .await
        .unwrap();
    let dashboard = serde_json::json!({"name": "d", "panels": [
        {"title": "p", "signal": "logs", "query": "service.name=\"api\""}]});
    let app = build_router(state);
    let json = |res: axum::response::Response| async {
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()
    };

    // `service.name="api"`, `service="api"`, `service.name=api` and the braced form.
    for (query, want) in [
        ("service.name%3D%22api%22", 3),
        ("service%3D%22api%22", 3),
        ("service.name%3Dapi", 3),
        ("%7Bservice.name%3D%22api%22%7D", 3),
        ("service.name%3D%22none%22", 0),
    ] {
        for count in ["true", "false"] {
            let uri = format!("/api/v1/logs?query={query}&start=0&end=100&count={count}");
            let res = app
                .clone()
                .oneshot(Request::get(&uri).body(Body::empty()).unwrap());
            let body = json(res.await.unwrap()).await;
            assert_eq!(
                body["data"]["logs"].as_array().unwrap().len(),
                want,
                "{uri}: {body}"
            );
        }
        let uri = format!("/v1/logs/count?query={query}&start=0&end=100");
        let res = app
            .clone()
            .oneshot(Request::get(&uri).body(Body::empty()).unwrap());
        let body = json(res.await.unwrap()).await;
        let total: u64 = body["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["count"].as_u64().unwrap())
            .sum();
        assert_eq!(total, want as u64, "{uri}: {body}");
    }

    let request = Request::post("/api/v1/dashboards")
        .header("content-type", "application/json")
        .body(Body::from(dashboard.to_string()))
        .unwrap();
    let created = json(app.clone().oneshot(request).await.unwrap()).await;
    let uri = format!(
        "/api/v1/dashboards/{}/render?start=0&end=100",
        created["data"]["id"].as_str().unwrap()
    );
    let body = json(
        app.clone()
            .oneshot(Request::get(&uri).body(Body::empty()).unwrap())
            .await
            .unwrap(),
    )
    .await;
    let panel = &body["data"]["panels"][0];
    assert_eq!(
        panel["result"]["logs"].as_array().unwrap().len(),
        3,
        "{panel}"
    );
}

#[tokio::test]
async fn order_score_ranks_by_term_weight() {
    let state = AppState::default_for_tests().await;
    let records: Vec<_> = [
        "timeout in a long line with many other words about the request and its caller",
        "pool exhausted",
        "timeout timeout upstream",
        "timeout upstream",
    ]
    .iter()
    .enumerate()
    .map(|(i, body)| {
        serde_json::json!({"timeUnixNano": ((i as u64 + 1) * 1_000_000_000).to_string(),
            "body": {"stringValue": body}})
    })
    .collect();
    let payload = serde_json::json!({"resourceLogs": [{"scopeLogs": [{"logRecords": records}]}]});
    state
        .inner
        .log_ingestion_service
        .ingest_json(bytes::Bytes::from(payload.to_string()))
        .await
        .unwrap();
    let app = build_router(state);
    let get = |uri: &'static str| {
        let app = app.clone();
        async move {
            let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
            let res = app.oneshot(req).await.unwrap();
            let status = res.status();
            let body = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            (
                status,
                serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
            )
        }
    };

    let (status, body) =
        get("/api/v1/logs?query=timeout&start=0&end=100&order=score&limit=2").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let bodies: Vec<&str> = body["data"]["logs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["body"].as_str().unwrap())
        .collect();
    assert_eq!(bodies, ["timeout timeout upstream", "timeout upstream"]);
    assert_eq!(body["data"]["total_matched"], 3);
    assert!(body["data"]["scores"][0].as_f64() > body["data"]["scores"][1].as_f64());

    let (status, _) =
        get("/api/v1/logs?query=severity%3E%3DERROR&start=0&end=100&order=score").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn delta_sums_are_queried_as_cumulative() {
    let state = AppState::default_for_tests().await;
    for (time, value) in [(1, "5"), (2, "3"), (2, "3")] {
        let payload = serde_json::json!({"resourceMetrics": [{"scopeMetrics": [{"metrics": [
            {"name": "hits", "sum": {"aggregationTemporality": 1, "isMonotonic": true,
             "dataPoints": [{"timeUnixNano": (time * 1_000_000_000i64).to_string(),
                             "asInt": value}]}}]}]}]});
        state
            .inner
            .ingestion_service
            .ingest_json(bytes::Bytes::from(payload.to_string()))
            .await
            .unwrap();
    }
    let req = Request::builder()
        .uri("/api/v1/query?query=hits&time=10")
        .body(Body::empty())
        .unwrap();
    let res = build_router(state).oneshot(req).await.unwrap();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["data"]["result"][0]["value"][1], "8", "{body}");
}

#[tokio::test]
async fn metric_queries_explain_their_work_on_request() {
    let app = setup_test_app().await;
    for (uri, explained) in [
        ("/api/v1/query?query=m&time=10", false),
        ("/api/v1/query?query=m&time=10&explain=true", true),
        (
            "/api/v1/query?query=sum(rate(m%5B1m%5D))&time=10&explain=true",
            true,
        ),
        (
            "/api/v1/query_range?query=m&start=0&end=60&step=15s&explain=true",
            true,
        ),
    ] {
        let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            body["data"]["explain"]["scanned_blocks"].is_u64(),
            explained,
            "{uri}: {body}"
        );
    }
}

#[tokio::test]
async fn a_missing_block_marks_the_response() {
    let state = AppState::default_for_tests().await;
    state
        .inner
        .index
        .write()
        .await
        .add(parqtel_core::models::storage::BlockMetadata {
            path: "/nonexistent/m_l0_gone.parquet".into(),
            start_timestamp_ns: 1,
            end_timestamp_ns: 2,
            row_count: 1,
            size_bytes: 1,
            metric_names: std::collections::HashSet::from(["gone".to_string()]),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: parqtel_core::models::storage::SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        });
    let req = Request::builder()
        .uri("/api/v1/query_range?query=gone&start=0&end=60&step=15s")
        .body(Body::empty())
        .unwrap();
    let res = build_router(state).oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["x-parqtel-missing-blocks"], "true");
}

#[tokio::test]
async fn test_search_traces() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .uri("/v1/traces/search?trace_id=123")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_inspect_logic() {
    let dir = tempfile::tempdir().unwrap();
    let index = Arc::new(tokio::sync::RwLock::new(BlockIndex::new(dir.path())));
    let log_index = Arc::new(tokio::sync::RwLock::new(BlockIndex::new(
        &dir.path().join("logs"),
    )));

    crate::commands::run_inspect(index, log_index)
        .await
        .unwrap();
}

#[test]
fn test_v_to_f64() {
    use parqtel_core::MetricValue;
    assert_eq!(crate::commands::v_to_f64(&MetricValue::Double(1.0)), 1.0);
    assert_eq!(crate::commands::v_to_f64(&MetricValue::Int(42)), 42.0);
}

#[tokio::test]
async fn test_prometheus_query_range() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .uri("/api/v1/query_range?query=cpu&start=0&end=100&step=10s")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

async fn range_json(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn test_query_range_widens_a_tiny_step_on_both_engines() {
    let app = setup_test_app().await;
    // Default cap is 10_000 points: a 20-day range for the legacy engine, 90 days for the AST engine.
    let range = "start=0&end=7776000";
    for (query, range) in [("vector(1)", range), ("cpu", "start=0&end=1728000")] {
        let (status, body) = range_json(
            &app,
            &format!("/api/v1/query_range?query={query}&{range}&step=1s"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        let warnings = body["warnings"].to_string();
        assert!(warnings.contains("step widened"), "{query}: {warnings}");
        for series in body["data"]["result"].as_array().unwrap() {
            let n = series["values"].as_array().unwrap().len();
            assert!(n <= 10_000, "{query}: {n} points");
        }
    }
    // The AST path always has a series for vector(1): the points spread over
    // the whole interval instead of bunching at the start.
    let (_, body) = range_json(
        &app,
        &format!("/api/v1/query_range?query=vector(1)&{range}&step=1s"),
    )
    .await;
    let values = body["data"]["result"][0]["values"].as_array().unwrap();
    assert!(values.len() > 1);
    let last = values.last().unwrap()[0].as_f64().unwrap();
    assert!(last > 7_776_000.0 * 0.99, "last point at {last}");
}

#[tokio::test]
async fn test_malformed_function_arity_is_bad_data_on_every_route() {
    let app = setup_test_app().await;
    for query in [
        "clamp(x,1)",
        "clamp(x,1,2,3)",
        "histogram_fraction(1)",
        "histogram_quantile()",
        "abs()",
        "label_replace(x,\"a\")",
        "sum(clamp(x,1))",
    ] {
        let q = urlencoding::encode(query);
        for uri in [
            format!("/api/v1/query?query={q}"),
            format!("/api/v1/query_range?query={q}&start=0&end=100&step=10s"),
        ] {
            let (status, body) = range_json(&app, &uri).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
            assert_eq!(body["errorType"], "bad_data", "{uri}: {body}");
        }
    }
    // Valid calls on the same routes are unaffected.
    for uri in [
        "/api/v1/query?query=clamp(vector(1),0,2)",
        "/api/v1/query_range?query=clamp(vector(1),2,0)&start=0&end=100&step=10s",
    ] {
        let (status, body) = range_json(&app, uri).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
    }
}

async fn query_lang(
    app: &axum::Router,
    uri: &str,
    header: Option<&str>,
) -> (StatusCode, Option<String>, Value) {
    let mut req = Request::builder().uri(uri);
    if let Some(h) = header {
        req = req.header("x-parqtel-query-language", h);
    }
    let res = app
        .clone()
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let lang = res
        .headers()
        .get("x-parqtel-query-language")
        .map(|v| v.to_str().unwrap().to_string());
    let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
    (status, lang, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn test_query_language_selection_and_strict_rejection() {
    let app = setup_test_app().await;
    let range = "start=0&end=100&step=10s";
    let ld = urlencoding::encode(r#"label_del(up, "a", "b")"#).into_owned();

    // Default is ParQL; param, header and alias each select PromQL or ParQL.
    let ok: [(String, Option<&str>, &str); 9] = [
        ("/api/v1/query?query=up".into(), None, "parql"),
        ("/api/v1/query?query=up&lang=promql".into(), None, "promql"),
        ("/api/v1/query?query=up".into(), Some("promql"), "promql"),
        ("/promql/api/v1/query?query=up".into(), None, "promql"),
        ("/parql/api/v1/query?query=up".into(), None, "parql"),
        // A request param or header overrides the route pin.
        (
            "/promql/api/v1/query?query=up&lang=parql".into(),
            None,
            "parql",
        ),
        (
            "/parql/api/v1/query?query=up".into(),
            Some("promql"),
            "promql",
        ),
        (
            format!("/promql/api/v1/query_range?query=up&{range}"),
            None,
            "promql",
        ),
        (
            "/parql/api/v1/query?query=up&lang=parql".into(),
            Some("parql"),
            "parql",
        ),
    ];
    for (uri, header, want) in ok {
        let (status, lang, body) = query_lang(&app, &uri, header).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert_eq!(lang.as_deref(), Some(want), "{uri}");
    }

    // Param and header that disagree, or an unknown name, are bad_data. The error reports the
    // route's language, or ParQL.
    let bad: [(String, Option<&str>, &str); 3] = [
        ("/api/v1/query?query=up&lang=sql".into(), None, "parql"),
        (
            "/api/v1/query?query=up&lang=promql".into(),
            Some("parql"),
            "parql",
        ),
        (
            "/promql/api/v1/query?query=up&lang=parql".into(),
            Some("promql"),
            "promql",
        ),
    ];
    for (uri, header, want) in bad {
        let (status, lang, body) = query_lang(&app, &uri, header).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["errorType"], "bad_data", "{uri}: {body}");
        assert_eq!(lang.as_deref(), Some(want), "{uri}");
    }

    // PromQL rejects ParQL-only syntax on every path, legacy or AST, and the route still reports promql.
    let strict: [(String, Option<&str>); 4] = [
        (format!("/api/v1/query?query={ld}&lang=promql"), None),
        (format!("/promql/api/v1/query?query={ld}"), None),
        (format!("/api/v1/query?query={ld}"), Some("promql")),
        (
            format!("/promql/api/v1/query_range?query={ld}&{range}"),
            None,
        ),
    ];
    for (uri, header) in strict {
        let (status, lang, body) = query_lang(&app, &uri, header).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}: {body}");
        assert_eq!(body["errorType"], "bad_data", "{uri}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains("ParQL extension"),
            "{uri}: {body}"
        );
        assert_eq!(lang.as_deref(), Some("promql"), "{uri}");
    }
    // The same expression is accepted by the default ParQL route.
    let (status, lang, body) = query_lang(&app, &format!("/api/v1/query?query={ld}"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(lang.as_deref(), Some("parql"));
}

#[tokio::test]
async fn test_query_language_configured_default_and_overrides() {
    use parqtel_core::config::QueryLanguageSetting;

    let app = setup_test_app_with_query(|q| q.language = QueryLanguageSetting::Promql).await;
    let range = "start=0&end=100&step=10s";
    for (uri, header, want) in [
        ("/api/v1/query?query=up", None, "promql"),
        ("/api/v1/query?query=up&lang=parql", None, "parql"),
        ("/parql/api/v1/query?query=up", None, "parql"),
        ("/promql/api/v1/query?query=up", Some("parql"), "parql"),
        (
            "/api/v1/query_range?query=up&start=0&end=100&step=10s",
            None,
            "promql",
        ),
    ] {
        let (status, lang, body) = query_lang(&app, uri, header).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert_eq!(lang.as_deref(), Some(want), "{uri}");
    }
    let (status, lang, body) = query_lang(
        &app,
        &format!("/promql/api/v1/query_range?query=up&lang=parql&{range}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(lang.as_deref(), Some("parql"));

    let fixed = setup_test_app_with_query(|q| {
        q.language = QueryLanguageSetting::Promql;
        q.allow_language_override = false;
    })
    .await;
    for (uri, header) in [
        ("/api/v1/query?query=up&lang=parql", None),
        ("/api/v1/query?query=up", Some("parql")),
        ("/parql/api/v1/query?query=up", None),
        ("/promql/api/v1/query?query=up&lang=parql", None),
        ("/api/v1/query?query=up&lang=sql", None),
        (
            "/parql/api/v1/query_range?query=up&start=0&end=100&step=10s",
            None,
        ),
    ] {
        let (status, lang, body) = query_lang(&fixed, uri, header).await;
        assert_eq!(status, StatusCode::OK, "{uri}: {body}");
        assert_eq!(lang.as_deref(), Some("promql"), "{uri}");
    }

    let fixed_parql = setup_test_app_with_query(|q| q.allow_language_override = false).await;
    let (status, lang, body) = query_lang(
        &fixed_parql,
        "/promql/api/v1/query?query=up&lang=promql",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(lang.as_deref(), Some("parql"));
}

#[tokio::test]
async fn test_query_range_rejects_invalid_ranges() {
    let app = setup_test_app().await;
    for uri in [
        "/api/v1/query_range?query=vector(1)&start=100&end=0&step=10s",
        "/api/v1/query_range?query=vector(1)&start=5&end=5&step=10s",
        "/api/v1/query_range?query=vector(1)&start=0&end=NaN&step=10s",
        "/api/v1/query_range?query=vector(1)&start=0&end=inf&step=10s",
        "/api/v1/query_range?query=cpu&start=100&end=0&step=10s",
        "/api/v1/query_range?query=vector(1)&start=0&end=100&step=0",
    ] {
        let (status, _) = range_json(&app, uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
    }
    // One-point cap case is covered by `bounded_step`; a step beyond the range
    // yields exactly one evaluation at `start`.
    let (status, body) = range_json(
        &app,
        "/api/v1/query_range?query=vector(1)&start=0&end=100&step=1h",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body["data"]["result"][0]["values"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn test_prometheus_invalid_step() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .uri("/api/v1/query_range?query=cpu&start=0&end=100&step=invalid")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_query_instant_missing_query() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .uri("/api/v1/query")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn test_list_log_field_values() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .uri("/v1/logs/field_values?field_name=host")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_query_logs_count() {
    let app = setup_test_app().await;
    let req = Request::builder()
        .uri("/v1/logs/count?query=m&start=0&end=100")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_ingest_metrics_proto() {
    let app = setup_test_app().await;
    use parqtel_ingest::otel::metrics::v1::metric::Data;
    use parqtel_ingest::otel::metrics::v1::number_data_point::Value;
    use parqtel_ingest::otel::metrics::v1::{
        Gauge, Metric as ProtoMetric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
    };

    let req_proto = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: None,
            scope_metrics: vec![ScopeMetrics {
                scope: None,
                metrics: vec![ProtoMetric {
                    name: "test".into(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: 1000,
                            value: Some(Value::AsDouble(1.0)),
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let mut body = Vec::new();
    req_proto.encode(&mut body).unwrap();

    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/metrics")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

/// The Collector's OTLP/gRPC exporter compresses with gzip by default. A client
/// that does must be served, and the points must land.
#[tokio::test]
async fn test_otlp_grpc_accepts_gzip_compressed_exports() {
    use parqtel_ingest::otel::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
    use parqtel_ingest::otel::metrics::v1::metric::Data;
    use parqtel_ingest::otel::metrics::v1::number_data_point::Value;
    use parqtel_ingest::otel::metrics::v1::{
        Gauge, Metric as ProtoMetric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
    };

    let state = setup_test_state().await;
    // Reserve a free port, then hand it to the server.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let server_state = state.clone();
    let server = tokio::spawn(async move {
        let _ = crate::grpc::OtlpGrpcService::serve(server_state, addr).await;
    });

    let mut client = None;
    for _ in 0..100 {
        if let Ok(c) = MetricsServiceClient::connect(format!("http://{addr}")).await {
            client = Some(c);
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut client = client
        .expect("gRPC server should accept connections")
        .send_compressed(tonic::codec::CompressionEncoding::Gzip);

    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![ProtoMetric {
                    name: "grpc_gz".into(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: (1..=50)
                            .map(|i| NumberDataPoint {
                                time_unix_nano: i,
                                value: Some(Value::AsDouble(i as f64)),
                                ..Default::default()
                            })
                            .collect(),
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    client
        .export(request)
        .await
        .expect("a gzip-compressed export must be accepted");

    assert_eq!(state.inner.ingestion_service.stats().2, 50);
    server.abort();
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    enc.write_all(bytes).unwrap();
    enc.finish().unwrap()
}

async fn post(
    app: axum::Router,
    uri: &str,
    content_type: &str,
    encoding: Option<&str>,
    body: Vec<u8>,
) -> StatusCode {
    let mut req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, content_type);
    if let Some(e) = encoding {
        req = req.header(header::CONTENT_ENCODING, e);
    }
    app.oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap()
        .status()
}

/// The OpenTelemetry Collector's `otlphttp` exporter gzips by default, so a
/// gzip-encoded body must be inflated and handled exactly like a plain one.
#[tokio::test]
async fn test_otlp_http_accepts_gzip_request_bodies() {
    let json = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"gz","gauge":{"dataPoints":[{"timeUnixNano":"1000","asDouble":1.5}]}}]}]}]}"#;
    let app = setup_test_app().await;
    assert_eq!(
        post(
            app.clone(),
            "/v1/metrics",
            "application/json",
            None,
            json.to_vec()
        )
        .await,
        StatusCode::OK
    );
    assert_eq!(
        post(
            app.clone(),
            "/v1/metrics",
            "application/json",
            Some("gzip"),
            gzip(json)
        )
        .await,
        StatusCode::OK,
        "gzip JSON"
    );

    use parqtel_ingest::otel::metrics::v1::metric::Data;
    use parqtel_ingest::otel::metrics::v1::number_data_point::Value;
    use parqtel_ingest::otel::metrics::v1::{
        Gauge, Metric as ProtoMetric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
    };
    let proto = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![ProtoMetric {
                    name: "gz_proto".into(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: 1000,
                            value: Some(Value::AsDouble(2.0)),
                            ..Default::default()
                        }],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec();
    assert_eq!(
        post(
            app.clone(),
            "/v1/metrics",
            "application/x-protobuf",
            Some("gzip"),
            gzip(&proto)
        )
        .await,
        StatusCode::OK,
        "gzip protobuf"
    );
}

/// A Prometheus remote-write request with `Content-Encoding: snappy` reaches the handler through
/// the router and is accepted. The path-scoped middleware keeps the gzip-only decompression layer
/// from refusing it with 415. Pins the fix in the default suite, without the compat binary.
#[tokio::test]
async fn remote_write_accepts_snappy_content_encoding() {
    // WriteRequest { timeseries: [ TimeSeries { labels: [__name__=probe], samples: [1.0 @ T0] } ] }
    // encoded by hand: the handler's own decoder reads these fields.
    fn varint(mut v: u64, out: &mut Vec<u8>) {
        loop {
            let b = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                out.push(b);
                return;
            }
            out.push(b | 0x80);
        }
    }
    fn len(tag: u8, payload: &[u8], out: &mut Vec<u8>) {
        out.push(tag);
        varint(payload.len() as u64, out);
        out.extend_from_slice(payload);
    }
    let mut label = Vec::new();
    len(0x0a, b"__name__", &mut label);
    len(0x12, b"snappy_probe", &mut label);
    let mut sample = vec![0x09];
    sample.extend_from_slice(&1.0_f64.to_le_bytes());
    sample.push(0x10);
    varint(1_767_225_600_000, &mut sample);
    let mut series = Vec::new();
    len(0x0a, &label, &mut series);
    len(0x12, &sample, &mut series);
    let mut request = Vec::new();
    len(0x0a, &series, &mut request);
    let body = snap::raw::Encoder::new().compress_vec(&request).unwrap();

    let app = setup_test_app().await;
    let status = post(
        app,
        "/api/v1/write",
        "application/x-protobuf",
        Some("snappy"),
        body,
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "snappy remote-write must be accepted"
    );
}

/// The middleware only touches `/api/v1/write`; a gzip-encoded OTLP JSON body still decompresses
/// and is ingested.
#[tokio::test]
async fn gzip_otlp_json_still_decodes_after_snappy_passthrough() {
    use std::io::Write;
    let body = br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"gzip_probe","gauge":{"dataPoints":[{"timeUnixNano":"1767225600000000000","asDouble":2.0,"attributes":[]}]}}]}]}]}"#;
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(body).unwrap();
    let gz = enc.finish().unwrap();
    let app = setup_test_app().await;
    let status = post(
        app,
        "/v1/metrics/json",
        "application/json",
        Some("gzip"),
        gz,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "gzip OTLP JSON must still decode");
}

#[tokio::test]
async fn test_otlp_http_rejects_bad_or_oversized_compressed_bodies() {
    let app = setup_test_app().await;
    // Not gzip at all.
    let bad = post(
        app.clone(),
        "/v1/metrics",
        "application/json",
        Some("gzip"),
        b"definitely not gzip".to_vec(),
    )
    .await;
    assert!(
        bad.is_client_error(),
        "malformed gzip must be a client error, got {bad}"
    );
    // An encoding we do not implement.
    assert_eq!(
        post(
            app.clone(),
            "/v1/metrics",
            "application/json",
            Some("br"),
            b"{}".to_vec()
        )
        .await,
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    // A tiny gzip body that inflates past `ingest.max_body_size` (10 MB default).
    let bomb = gzip(&vec![b' '; 32 * 1024 * 1024]);
    assert!(bomb.len() < 1024 * 1024, "the bomb is small on the wire");
    assert_eq!(
        post(app, "/v1/metrics", "application/json", Some("gzip"), bomb).await,
        StatusCode::PAYLOAD_TOO_LARGE,
        "limits must apply to the decompressed size"
    );
}

/// OTLP/HTTP lets a client send traces as protobuf; `/v1/traces` must accept
/// that exactly as `/v1/metrics` and `/v1/logs` do, and still take JSON.
#[tokio::test]
async fn test_ingest_traces_proto_and_json_on_one_endpoint() {
    use parqtel_ingest::otel::collector::trace::v1::ExportTraceServiceRequest;
    use parqtel_ingest::otel::trace::v1::{ResourceSpans, ScopeSpans, Span as ProtoSpan};

    let req_proto = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: None,
            scope_spans: vec![ScopeSpans {
                scope: None,
                spans: vec![ProtoSpan {
                    trace_id: vec![1; 16],
                    span_id: vec![2; 8],
                    name: "proto-span".into(),
                    kind: 2,
                    start_time_unix_nano: 1_000,
                    end_time_unix_nano: 2_000,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let mut body = Vec::new();
    req_proto.encode(&mut body).unwrap();

    let app = setup_test_app().await;
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "protobuf traces accepted"
    );

    let json_body = r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"01010101010101010101010101010101","spanId":"0202020202020202","name":"json-span","kind":2,"startTimeUnixNano":"1000","endTimeUnixNano":"2000"}]}]}]}"#;
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/traces")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "JSON traces still accepted"
    );
}

#[tokio::test]
async fn test_export_logic() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = Config::default();
    config.storage.data_dir = dir.path().to_path_buf();
    let index = Arc::new(tokio::sync::RwLock::new(BlockIndex::new(dir.path())));
    let output = dir.path().join("export.csv");

    crate::commands::run_export(
        config,
        index,
        "cpu".into(),
        "2023-01-01T00:00:00Z".into(),
        "2023-01-01T01:00:00Z".into(),
        output.clone(),
    )
    .await
    .unwrap();

    assert!(output.exists());
}

#[tokio::test]
async fn test_simplejson_handlers() {
    let app = setup_test_app().await;

    let req = Request::builder()
        .method("POST")
        .uri("/search")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let payload = serde_json::json!({
        "range": {"from": "2023-01-01T00:00:00Z", "to": "2023-01-01T01:00:00Z"},
        "interval_ms": 1000,
        "targets": [{"target": "cpu"}],
        "max_data_points": 100
    });
    let req = Request::builder()
        .method("POST")
        .uri("/query")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let req = Request::builder()
        .method("POST")
        .uri("/tag-keys")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let req = Request::builder()
        .method("POST")
        .uri("/tag-values")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);

    let req = Request::builder()
        .method("POST")
        .uri("/annotations")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn test_grpc_trace_export_and_immediate_query() {
    use parqtel_ingest::otel::collector::trace::v1::trace_service_client::TraceServiceClient;
    use parqtel_ingest::otel::collector::trace::v1::ExportTraceServiceRequest;
    use parqtel_ingest::otel::trace::v1::Span as OtelSpan;

    let state = AppState::default_for_tests().await;

    // Bind gRPC on an ephemeral port
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let grpc_state = state.clone();
    tokio::spawn(async move {
        let _ = crate::grpc::OtlpGrpcService::serve(grpc_state, addr).await;
    });
    // Give the server a moment to bind
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let mut client = TraceServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("gRPC connect");

    let span = OtelSpan {
        trace_id: vec![0x42; 16],
        span_id: vec![0x24; 8],
        name: "grpc-test-op".into(),
        kind: 2,
        start_time_unix_nano: 5_000,
        end_time_unix_nano: 6_000,
        ..Default::default()
    };
    let request = ExportTraceServiceRequest {
        resource_spans: vec![parqtel_ingest::otel::trace::v1::ResourceSpans {
            scope_spans: vec![parqtel_ingest::otel::trace::v1::ScopeSpans {
                spans: vec![span],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };

    client.export(request).await.expect("gRPC export ok");

    // Spans must be queryable IMMEDIATELY via the memory buffer (F2),
    // long before any Parquet block flush.
    let spans = state
        .inner
        .query_executor
        .query_traces(0, i64::MAX, None, 10)
        .await
        .expect("query traces");
    assert_eq!(spans.len(), 1, "span should be queryable from buffer");
    assert_eq!(spans[0].name, "grpc-test-op");
}

#[tokio::test]
async fn test_grpc_metrics_and_logs_export() {
    use parqtel_ingest::otel::collector::logs::v1::logs_service_client::LogsServiceClient;
    use parqtel_ingest::otel::collector::logs::v1::ExportLogsServiceRequest;
    use parqtel_ingest::otel::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
    use parqtel_ingest::otel::collector::metrics::v1::ExportMetricsServiceRequest;
    use parqtel_ingest::otel::logs::v1::LogRecord;
    use parqtel_ingest::otel::metrics::v1::{Gauge, Metric, NumberDataPoint};
    use parqtel_ingest::otel::trace::v1::ScopeSpans;

    let state = AppState::default_for_tests().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let grpc_state = state.clone();
    tokio::spawn(async move {
        let _ = crate::grpc::OtlpGrpcService::serve(grpc_state, addr).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Metrics
    let mut mclient = MetricsServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("metrics connect");
    let metric = Metric {
        name: "grpc_requests".into(),
        data: Some(parqtel_ingest::otel::metrics::v1::metric::Data::Gauge(
            Gauge {
                data_points: vec![NumberDataPoint {
                    time_unix_nano: 42,
                    value: Some(
                        parqtel_ingest::otel::metrics::v1::number_data_point::Value::AsDouble(7.0),
                    ),
                    ..Default::default()
                }],
            },
        )),
        ..Default::default()
    };
    mclient
        .export(ExportMetricsServiceRequest {
            resource_metrics: vec![parqtel_ingest::otel::metrics::v1::ResourceMetrics {
                scope_metrics: vec![parqtel_ingest::otel::metrics::v1::ScopeMetrics {
                    metrics: vec![metric],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        })
        .await
        .expect("metrics export");

    // Logs — reusing ScopeSpans import path shape
    let mut lclient = LogsServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("logs connect");
    let record = LogRecord {
        time_unix_nano: 42,
        body: Some(parqtel_ingest::otel::common::v1::AnyValue {
            value: Some(
                parqtel_ingest::otel::common::v1::any_value::Value::StringValue("grpc log".into()),
            ),
        }),
        ..Default::default()
    };
    let _ = ScopeSpans::default(); // import sanity
    lclient
        .export(ExportLogsServiceRequest {
            resource_logs: vec![parqtel_ingest::otel::logs::v1::ResourceLogs {
                scope_logs: vec![parqtel_ingest::otel::logs::v1::ScopeLogs {
                    log_records: vec![record],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        })
        .await
        .expect("logs export");

    // Buffered metrics should be queryable immediately
    let points = state
        .inner
        .query_executor
        .memory_buffer()
        .scan_metrics("grpc_requests", 0, i64::MAX)
        .await;
    assert_eq!(points.len(), 1);
}

#[tokio::test]
async fn test_span_metrics_red_bridge_end_to_end() {
    use parqtel_ingest::otel::collector::trace::v1::ExportTraceServiceRequest;
    use parqtel_ingest::otel::trace::v1::Span as OtelSpan;
    use tokio::sync::mpsc;

    let state = AppState::default_for_tests().await;

    // The test-state trace service has no span-metrics sink wired (it's built
    // by main.rs in production), so drive the bridge directly through the
    // public channel surface the same way main.rs does.
    let (span_metrics_tx, mut rx) = mpsc::channel(8);
    // Rebuild a trace service with the sink to exercise process_traces.
    let (ttx, _trx) = mpsc::unbounded_channel();
    let config = temp_config();
    let buffer = state.inner.query_executor.memory_buffer();
    let trace_service = TraceIngestionService::new(config.storage.clone(), ttx)
        .with_memory_buffer(buffer)
        .with_span_metrics(span_metrics_tx);

    // One successful + one failed server span across two services.
    let mk_span = |name: &str, status: i32| OtelSpan {
        trace_id: vec![0x99; 16],
        span_id: vec![0x11; 8],
        name: name.into(),
        kind: 2, // SERVER
        start_time_unix_nano: 10_000,
        end_time_unix_nano: 20_000,
        status: Some(parqtel_ingest::otel::trace::v1::Status {
            code: status,
            message: String::new(),
        }),
        ..Default::default()
    };
    let request = ExportTraceServiceRequest {
        resource_spans: vec![parqtel_ingest::otel::trace::v1::ResourceSpans {
            resource: Some(parqtel_ingest::otel::resource::v1::Resource {
                attributes: vec![parqtel_ingest::otel::common::v1::KeyValue {
                    key: "service.name".into(),
                    value: Some(parqtel_ingest::otel::common::v1::AnyValue {
                        value: Some(
                            parqtel_ingest::otel::common::v1::any_value::Value::StringValue(
                                "api".into(),
                            ),
                        ),
                    }),
                }],
                ..Default::default()
            }),
            scope_spans: vec![parqtel_ingest::otel::trace::v1::ScopeSpans {
                spans: vec![mk_span("GET /ok", 0), mk_span("GET /fail", 2)],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };

    // Encode + decode through the proto path (mirrors gRPC handling).
    let body = prost::Message::encode_to_vec(&request);
    trace_service
        .ingest_proto(bytes::Bytes::from(body))
        .await
        .expect("trace ingest");

    // The RED bridge must have emitted metrics on the channel.
    let derived = rx.recv().await.expect("span metrics emitted").metrics;
    let names: Vec<&str> = derived.iter().map(|m| m.name.as_str()).collect();
    assert!(names.contains(&"traces_service_requests_total"));
    assert!(names.contains(&"traces_service_errors_total"));
    assert!(names.contains(&"traces_service_duration_ms"));

    // Ingest them and verify queryability via the buffer.
    state
        .inner
        .ingestion_service
        .ingest_metrics(derived)
        .await
        .expect("metric ingest");
    let pts = state
        .inner
        .query_executor
        .memory_buffer()
        .scan_metrics("traces_service_errors_total", 0, i64::MAX)
        .await;
    assert_eq!(pts.len(), 2);
    let svc_label = pts[0]
        .labels
        .get("service.name")
        .expect("service.name label");
    assert_eq!(svc_label, "api");
}

#[tokio::test]
async fn test_tail_sampling_keeps_red_full_fidelity() {
    use parqtel_core::config::TailSamplingConfig;
    use parqtel_ingest::otel::collector::trace::v1::ExportTraceServiceRequest;
    use parqtel_ingest::otel::trace::v1::{ResourceSpans, ScopeSpans, Span as OtelSpan, Status};
    use tokio::sync::mpsc;

    // Drop ALL traces (ratio 0, keep_errors off) — the RED bridge must
    // still emit metrics from the full span set.
    let policy = TailSamplingConfig {
        keep_errors: false,
        slow_trace_ms: None,
        sampling_ratio: 0.0,
        per_service: std::collections::HashMap::new(),
    };
    let (span_metrics_tx, mut rx) = mpsc::channel(8);
    let (ttx, _trx) = mpsc::unbounded_channel();
    let config = temp_config();
    let trace_service = TraceIngestionService::new(config.storage.clone(), ttx)
        .with_span_metrics(span_metrics_tx)
        .with_tail_sampling(policy);

    let mk = |id: u8, status: i32| OtelSpan {
        trace_id: vec![id; 16],
        span_id: vec![id; 8],
        name: format!("GET /{id}"),
        kind: 2,
        start_time_unix_nano: 1_000,
        end_time_unix_nano: 2_000,
        status: Some(Status {
            code: status,
            message: String::new(),
        }),
        ..Default::default()
    };
    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(parqtel_ingest::otel::resource::v1::Resource {
                attributes: vec![parqtel_ingest::otel::common::v1::KeyValue {
                    key: "service.name".into(),
                    value: Some(parqtel_ingest::otel::common::v1::AnyValue {
                        value: Some(
                            parqtel_ingest::otel::common::v1::any_value::Value::StringValue(
                                "sampled-svc".into(),
                            ),
                        ),
                    }),
                }],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                spans: vec![mk(1, 0), mk(2, 2)],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let body = prost::Message::encode_to_vec(&request);
    trace_service
        .ingest_proto(bytes::Bytes::from(body))
        .await
        .expect("ingest");

    // RED metrics MUST be emitted despite 100% trace dropping.
    let derived = rx
        .recv()
        .await
        .expect("RED metrics from full span set")
        .metrics;
    let reqs = derived
        .iter()
        .find(|m| m.name == "traces_service_requests_total")
        .expect("requests metric");
    assert_eq!(reqs.data_points.len(), 2, "RED sees ALL spans, unsampled");
}

#[tokio::test]
async fn test_tail_sampling_drops_from_storage() {
    use parqtel_core::config::TailSamplingConfig;
    use parqtel_core::MemoryBuffer;
    use parqtel_ingest::otel::collector::trace::v1::ExportTraceServiceRequest;
    use parqtel_ingest::otel::trace::v1::{ResourceSpans, ScopeSpans, Span as OtelSpan, Status};

    // 100% drop policy.
    let policy = TailSamplingConfig {
        keep_errors: false,
        slow_trace_ms: None,
        sampling_ratio: 0.0,
        per_service: std::collections::HashMap::new(),
    };
    let (ttx, _trx) = mpsc::unbounded_channel();
    let config = temp_config();
    let buffer = MemoryBuffer::new();
    let svc = TraceIngestionService::new(config.storage.clone(), ttx)
        .with_memory_buffer(buffer.clone())
        .with_tail_sampling(policy);

    let request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(parqtel_ingest::otel::resource::v1::Resource {
                attributes: vec![parqtel_ingest::otel::common::v1::KeyValue {
                    key: "service.name".into(),
                    value: Some(parqtel_ingest::otel::common::v1::AnyValue {
                        value: Some(
                            parqtel_ingest::otel::common::v1::any_value::Value::StringValue(
                                "dropped-svc".into(),
                            ),
                        ),
                    }),
                }],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                spans: vec![OtelSpan {
                    trace_id: vec![5; 16],
                    span_id: vec![5; 8],
                    name: "GET /x".into(),
                    kind: 2,
                    start_time_unix_nano: 1_000,
                    end_time_unix_nano: 2_000,
                    status: Some(Status {
                        code: 0,
                        message: String::new(),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let body = prost::Message::encode_to_vec(&request);
    let count = svc
        .ingest_proto(bytes::Bytes::from(body))
        .await
        .expect("ingest");
    assert_eq!(count, 1, "ingest count reflects received spans");

    // Buffer must be EMPTY — all spans dropped by sampling.
    let spans = buffer.scan_spans(0, i64::MAX).await;
    assert!(
        spans.is_empty(),
        "sampled-out spans must not be stored/buffered"
    );

    // Error trace survives even under ratio 0 when keep_errors is on.
    let (ttx2, _trx2) = mpsc::unbounded_channel();
    let keep_errors_policy = TailSamplingConfig {
        keep_errors: true,
        ..Default::default()
    };
    let buffer2 = MemoryBuffer::new();
    let svc2 = TraceIngestionService::new(config.storage.clone(), ttx2)
        .with_memory_buffer(buffer2.clone())
        .with_tail_sampling(keep_errors_policy);
    let err_request = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: Some(parqtel_ingest::otel::resource::v1::Resource {
                attributes: vec![parqtel_ingest::otel::common::v1::KeyValue {
                    key: "service.name".into(),
                    value: Some(parqtel_ingest::otel::common::v1::AnyValue {
                        value: Some(
                            parqtel_ingest::otel::common::v1::any_value::Value::StringValue(
                                "err-svc".into(),
                            ),
                        ),
                    }),
                }],
                ..Default::default()
            }),
            scope_spans: vec![ScopeSpans {
                spans: vec![OtelSpan {
                    trace_id: vec![6; 16],
                    span_id: vec![6; 8],
                    name: "GET /err".into(),
                    kind: 2,
                    start_time_unix_nano: 1_000,
                    end_time_unix_nano: 2_000,
                    status: Some(Status {
                        code: 2,
                        message: "boom".into(),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let body2 = prost::Message::encode_to_vec(&err_request);
    svc2.ingest_proto(bytes::Bytes::from(body2))
        .await
        .expect("ingest");
    let kept = buffer2.scan_spans(0, i64::MAX).await;
    assert_eq!(kept.len(), 1, "error traces survive sampling");
}

#[tokio::test]
async fn test_ast_composed_queries_end_to_end() {
    let state = AppState::default_for_tests().await;

    // Seed: two services, counters rising 1/sec, 10s interval, 100s.
    let now_ns = 1_788_300_000_000_000_000i64;
    let mut metrics = Vec::new();
    for (svc, mult) in [("a", 1.0), ("b", 3.0)] {
        for i in 0..11 {
            metrics.push(parqtel_core::Metric {
                name: "ast_requests".into(),
                description: String::new(),
                unit: String::new(),
                kind: parqtel_core::MetricKind::Sum,
                resource_attributes: parqtel_core::LabelSet::default(),
                data_points: vec![parqtel_core::DataPoint {
                    timestamp_ns: now_ns + i * 10_000_000_000,
                    value: parqtel_core::MetricValue::Double(i as f64 * mult * 10.0),
                    labels: parqtel_core::LabelSet::try_from_iter(vec![(
                        "service".to_string(),
                        svc.to_string(),
                    )])
                    .unwrap(),
                }],
            });
        }
    }
    state
        .inner
        .ingestion_service
        .ingest_metrics(metrics)
        .await
        .unwrap();

    let t_end = now_ns + 100_000_000_000;

    // 1. THE canonical RED pattern.
    let expr = parqtel_query::parser::parse_expr("sum(rate(ast_requests[1m]))").unwrap();
    let r = state
        .inner
        .query_executor
        .execute_ast(&expr, t_end - 30_000_000_000, t_end, Some(15_000_000_000))
        .await
        .unwrap();
    assert_eq!(r.series.len(), 1, "aggregated to one series");
    let last = r.series[0].samples.last().unwrap();
    // combined rate = 1 + 3 = 4/sec (± extrapolation slack)
    assert!(
        (last.value - 4.0).abs() < 0.8,
        "sum(rate) ≈ 4.0, got {}",
        last.value
    );

    // 2. Grouped aggregation with a nested range fn.
    let expr =
        parqtel_query::parser::parse_expr("sum by (service) (rate(ast_requests[1m]))").unwrap();
    let r = state
        .inner
        .query_executor
        .execute_ast(&expr, t_end - 30_000_000_000, t_end, Some(15_000_000_000))
        .await
        .unwrap();
    assert_eq!(r.series.len(), 2, "one series per service");

    // 3. Binary ratio.
    let expr = parqtel_query::parser::parse_expr(
        r#"sum(ast_requests{service="a"}) / sum(ast_requests{service="b"})"#,
    )
    .unwrap();
    let r = state
        .inner
        .query_executor
        .execute_ast(&expr, t_end, t_end + 1, None)
        .await
        .unwrap();
    assert_eq!(r.series.len(), 1);
    let v = r.series[0].samples[0].value;
    assert!((v - 100.0 / 300.0).abs() < 1e-6, "a/b = 1/3, got {v}");

    // 4. avg_over_time family.
    let expr = parqtel_query::parser::parse_expr("avg_over_time(ast_requests[1m])").unwrap();
    let r = state
        .inner
        .query_executor
        .execute_ast(&expr, t_end - 1, t_end, None)
        .await
        .unwrap();
    assert_eq!(r.series.len(), 2);

    // 5. Comparison with bool.
    let expr = parqtel_query::parser::parse_expr("ast_requests > bool 15").unwrap();
    let r = state
        .inner
        .query_executor
        .execute_ast(&expr, t_end, t_end + 1, None)
        .await
        .unwrap();
    assert!(r
        .series
        .iter()
        .all(|s| s.samples[0].value == 0.0 || s.samples[0].value == 1.0));

    // 6. Vector matching with on().
    let expr = parqtel_query::parser::parse_expr(
        r#"sum(ast_requests{service="a"}) * on() sum(ast_requests{service="b"})"#,
    )
    .unwrap();
    let r = state
        .inner
        .query_executor
        .execute_ast(&expr, t_end, t_end + 1, None)
        .await
        .unwrap();
    assert_eq!(r.series.len(), 1);
    let v = r.series[0].samples[0].value;
    assert!((v - 100.0 * 300.0).abs() < 1e-6, "product 30000, got {v}");
}

#[tokio::test]
async fn test_ast_avg_over_time_range_bug() {
    let state = AppState::default_for_tests().await;
    let base = 1_788_400_000_000_000_000i64;
    let mut metrics = Vec::new();
    for i in 0..10 {
        metrics.push(parqtel_core::Metric {
            name: "gauge_x".into(),
            description: String::new(),
            unit: String::new(),
            kind: parqtel_core::MetricKind::Gauge,
            resource_attributes: parqtel_core::LabelSet::default(),
            data_points: vec![parqtel_core::DataPoint {
                timestamp_ns: base + i * 10_000_000_000,
                value: parqtel_core::MetricValue::Double(i as f64),
                labels: parqtel_core::LabelSet::try_from_iter(vec![(
                    "service".to_string(),
                    "s1".to_string(),
                )])
                .unwrap(),
            }],
        });
    }
    state
        .inner
        .ingestion_service
        .ingest_metrics(metrics)
        .await
        .unwrap();

    let expr = parqtel_query::parser::parse_expr("avg_over_time(gauge_x[1m])").unwrap();
    let end = base + 100_000_000_000;
    let r = state
        .inner
        .query_executor
        .execute_ast(&expr, end - 60_000_000_000, end, Some(30_000_000_000))
        .await
        .unwrap();
    assert!(
        !r.series.is_empty(),
        "avg_over_time must return series; got {} (samples {:?})",
        r.series.len(),
        r.series.first().map(|s| &s.samples)
    );
}

#[tokio::test]
async fn test_ast_avg_over_time_block_backed() {
    let state = AppState::default_for_tests().await;
    let base = 1_788_400_000_000_000_000i64;
    let mut metrics = Vec::new();
    for i in 0..10 {
        metrics.push(parqtel_core::Metric {
            name: "gauge_y".into(),
            description: String::new(),
            unit: String::new(),
            kind: parqtel_core::MetricKind::Gauge,
            resource_attributes: parqtel_core::LabelSet::default(),
            data_points: vec![parqtel_core::DataPoint {
                timestamp_ns: base + i * 10_000_000_000,
                value: parqtel_core::MetricValue::Double(i as f64),
                labels: parqtel_core::LabelSet::try_from_iter(vec![(
                    "service".to_string(),
                    "s1".to_string(),
                )])
                .unwrap(),
            }],
        });
    }
    state
        .inner
        .ingestion_service
        .ingest_metrics(metrics)
        .await
        .unwrap();
    // Force a block flush so the data lives on disk, not the buffer.
    state.inner.ingestion_service.shutdown().await.unwrap();
    // Give the async index-update task a beat to register the new block.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let expr = parqtel_query::parser::parse_expr("avg_over_time(gauge_y[1m])").unwrap();
    let end = base + 100_000_000_000;
    let r = state
        .inner
        .query_executor
        .execute_ast(&expr, end - 60_000_000_000, end, Some(30_000_000_000))
        .await
        .unwrap();
    assert!(
        !r.series.is_empty(),
        "block-backed avg_over_time must return series; got {}",
        r.series.len()
    );
}

#[tokio::test]
async fn test_parqtelql_log_search_end_to_end() {
    let state = AppState::default_for_tests().await;
    let base = 1_788_500_000_000_000_000i64;

    // Ingest through the JSON path (production entry point).
    let payload = serde_json::json!({
        "resourceLogs": [{
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "api"}}
            ]},
            "scopeLogs": [{
                "logRecords": [
                    {"timeUnixNano": (base + 1_000_000_000).to_string(), "severityText": "ERROR",
                     "severityNumber": 17,
                     "body": {"stringValue": "upstream connection timeout after 5000ms"},
                     "attributes": [{"key": "http.status_code", "value": {"stringValue": "500"}}]},
                    {"timeUnixNano": (base + 2_000_000_000).to_string(), "severityText": "INFO",
                     "severityNumber": 9,
                     "body": {"stringValue": "request completed status=200"},
                     "attributes": [{"key": "http.status_code", "value": {"stringValue": "500"}}]}
                ]
            }]
        }, {
            "resource": {"attributes": [
                {"key": "service.name", "value": {"stringValue": "web"}}
            ]},
            "scopeLogs": [{
                "logRecords": [
                    {"timeUnixNano": (base + 3_000_000_000).to_string(), "severityText": "WARN",
                     "severityNumber": 13,
                     "body": {"stringValue": "slow query detected duration_ms=850"},
                     "attributes": [{"key": "http.status_code", "value": {"stringValue": "500"}}]},
                    {"timeUnixNano": (base + 4_000_000_000).to_string(), "severityText": "ERROR",
                     "severityNumber": 17,
                     "body": {"stringValue": "database connection refused"},
                     "attributes": [{"key": "http.status_code", "value": {"stringValue": "500"}}]}
                ]
            }]
        }]
    });
    state
        .inner
        .log_ingestion_service
        .ingest_json(bytes::Bytes::from(payload.to_string()))
        .await
        .unwrap();

    let search = |q: &str| {
        let q = parqtel_query::logql::parse_search(q);
        let executor = &state.inner.query_executor;
        async move {
            executor
                .search_logs(base, base + 10_000_000_000, &q, 100, true)
                .await
                .unwrap()
        }
    };

    // Terms + exclude
    let r = search("connection -refused").await;
    assert_eq!(r.total_logs_count, 1, "connection but not refused");

    // Field equality + body term (term matches the BODY, not severity).
    let r = search("service=api timeout").await;
    assert_eq!(r.total_logs_count, 1, "api + body term 'timeout'");
    let r = search("service=api").await;
    assert_eq!(r.total_logs_count, 2, "both api logs");

    // severity threshold
    let r = search("severity>=WARN").await;
    assert_eq!(r.total_logs_count, 3, "WARN and above");

    // attr comparison
    let r = search("attr.http.status_code >= 400").await;
    assert_eq!(r.total_logs_count, 4, "all have 500");

    // phrase
    let r = search("\"connection refused\"").await;
    assert_eq!(r.total_logs_count, 1);
}

#[tokio::test]
async fn test_saved_searches_end_to_end() {
    let state = AppState::default_for_tests().await;
    // (store is bound to the test tempdir through default_for_tests config)
    let s = state
        .inner
        .saved_searches
        .create(crate::saved_searches::SavedSearch {
            id: String::new(),
            name: "api errors".into(),
            signal: "logs".into(),
            query: "service=api severity>=ERROR".into(),
            range_minutes: 60,
            created_at: 0,
        })
        .await
        .unwrap();
    let all = state.inner.saved_searches.list().await;
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].query, "service=api severity>=ERROR");
    assert!(state.inner.saved_searches.delete(&s.id).await);
    assert!(state.inner.saved_searches.list().await.is_empty());
}

#[tokio::test]
async fn test_pipeline_end_to_end() {
    let state = AppState::default_for_tests().await;
    let base = 1_788_600_000_000_000_000i64;

    // Seed logs through the production JSON path.
    let records: Vec<(i64, &str, i32, &str)> = vec![
        (1, "ERROR", 17, "api"),
        (2, "ERROR", 17, "api"),
        (3, "WARN", 13, "web"),
        (4, "INFO", 9, "web"),
    ];
    let payload = serde_json::json!({
        "resourceLogs": [
            json_resource("api", &records[..2], base),
            json_resource("web", &records[2..], base),
        ]
    });
    state
        .inner
        .log_ingestion_service
        .ingest_json(bytes::Bytes::from(payload.to_string()))
        .await
        .unwrap();

    // 1. stats by service
    let p =
        parqtel_query::pipeline::parse_pipeline("fetch logs | stats count() by service").unwrap();
    let result = state
        .inner
        .query_executor
        .execute_pipeline(&p, base, base + 10_000_000_000)
        .await
        .unwrap();
    match result {
        parqtel_query::pipeline_exec::PipelineResult::Table { rows, .. } => {
            // api=2, web=2 (sorted by canonical key)
            assert_eq!(rows.len(), 2);
        }
        other => panic!("expected table, got {other:?}"),
    }

    // 2. filter OR + stats
    let p = parqtel_query::pipeline::parse_pipeline(
        "fetch logs | filter service=api OR severity>=WARN | stats count()",
    )
    .unwrap();
    let result = state
        .inner
        .query_executor
        .execute_pipeline(&p, base, base + 10_000_000_000)
        .await
        .unwrap();
    match result {
        parqtel_query::pipeline_exec::PipelineResult::Table { rows, .. } => {
            // api(2 ERROR) + web(1 WARN) = 3
            let count = rows[0].last().unwrap().as_i64().unwrap();
            assert_eq!(count, 3, "api errors + web warn");
        }
        other => panic!("expected table, got {other:?}"),
    }

    // 3. parse extraction
    let payload2 = serde_json::json!({
        "resourceLogs": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "api"}}]},
            "scopeLogs": [{"logRecords": [
                {"timeUnixNano": (base + 5_000_000_000).to_string(),
                 "severityText": "ERROR", "severityNumber": 17,
                 "body": {"stringValue": "slow request duration_ms=420"},
                 "attributes": []}
            ]}]
        }]
    });
    state
        .inner
        .log_ingestion_service
        .ingest_json(bytes::Bytes::from(payload2.to_string()))
        .await
        .unwrap();
    let p = parqtel_query::pipeline::parse_pipeline(
        r#"fetch logs | parse "duration_ms=(\d+)" as dur | stats max(dur)"#,
    )
    .unwrap();
    let result = state
        .inner
        .query_executor
        .execute_pipeline(&p, base, base + 10_000_000_000)
        .await
        .unwrap();
    match result {
        parqtel_query::pipeline_exec::PipelineResult::Table { rows, .. } => {
            let max = rows[0].last().unwrap().as_f64().unwrap();
            assert_eq!(max, 420.0, "parsed duration");
        }
        other => panic!("expected table, got {other:?}"),
    }
}

fn json_resource(svc: &str, recs: &[(i64, &str, i32, &str)], base: i64) -> serde_json::Value {
    let mut logs = Vec::new();
    for (i, sev, num, _svc) in recs {
        let bodies = [
            "upstream timeout after 500ms",
            "upstream error boom",
            "slow query detected",
            "request ok",
        ];
        logs.push(serde_json::json!({
            "timeUnixNano": (base + i * 1_000_000_000).to_string(),
            "severityText": sev,
            "severityNumber": num,
            "body": {"stringValue": bodies[(*i as usize) % 4]},
            "attributes": []
        }));
    }
    serde_json::json!({
        "resource": {"attributes": [
            {"key": "service.name", "value": {"stringValue": svc}}
        ]},
        "scopeLogs": [{"logRecords": logs}]
    })
}

#[tokio::test]
async fn test_pipeline_fetch_metrics_and_traces() {
    let state = AppState::default_for_tests().await;
    let base = 1_788_700_000_000_000_000i64;

    // Metrics: two series, 10 points each.
    let mut metrics = Vec::new();
    for (svc, mult) in [("api", 1.0), ("web", 5.0)] {
        for i in 0..10 {
            metrics.push(parqtel_core::Metric {
                name: "pipeline_requests".into(),
                description: String::new(),
                unit: String::new(),
                kind: parqtel_core::MetricKind::Sum,
                resource_attributes: parqtel_core::LabelSet::default(),
                data_points: vec![parqtel_core::DataPoint {
                    timestamp_ns: base + i * 10_000_000_000,
                    value: parqtel_core::MetricValue::Double(i as f64 * mult),
                    labels: parqtel_core::LabelSet::try_from_iter(vec![(
                        "service".to_string(),
                        svc.to_string(),
                    )])
                    .unwrap(),
                }],
            });
        }
    }
    state
        .inner
        .ingestion_service
        .ingest_metrics(metrics)
        .await
        .unwrap();

    // Traces: two server spans, one ERROR.
    let (ttx, _trx) = tokio::sync::mpsc::unbounded_channel();
    let config = temp_config();
    let buffer = state.inner.query_executor.memory_buffer();
    let trace_svc =
        TraceIngestionService::new(config.storage.clone(), ttx).with_memory_buffer(buffer);
    let mk = |id: u8, name: &str, status: i32| parqtel_ingest::otel::trace::v1::Span {
        trace_id: vec![id; 16],
        span_id: vec![id; 8],
        name: name.into(),
        kind: 2,
        start_time_unix_nano: base as u64,
        end_time_unix_nano: (base + 100_000_000) as u64,
        status: Some(parqtel_ingest::otel::trace::v1::Status {
            code: status,
            message: String::new(),
        }),
        attributes: vec![parqtel_ingest::otel::common::v1::KeyValue {
            key: "service.name".into(),
            value: Some(parqtel_ingest::otel::common::v1::AnyValue {
                value: Some(
                    parqtel_ingest::otel::common::v1::any_value::Value::StringValue("api".into()),
                ),
            }),
        }],
        ..Default::default()
    };
    let req = parqtel_ingest::otel::collector::trace::v1::ExportTraceServiceRequest {
        resource_spans: vec![parqtel_ingest::otel::trace::v1::ResourceSpans {
            resource: Some(parqtel_ingest::otel::resource::v1::Resource {
                attributes: vec![parqtel_ingest::otel::common::v1::KeyValue {
                    key: "service.name".into(),
                    value: Some(parqtel_ingest::otel::common::v1::AnyValue {
                        value: Some(
                            parqtel_ingest::otel::common::v1::any_value::Value::StringValue(
                                "api".into(),
                            ),
                        ),
                    }),
                }],
                ..Default::default()
            }),
            scope_spans: vec![parqtel_ingest::otel::trace::v1::ScopeSpans {
                spans: vec![mk(1, "GET /ok", 0), mk(2, "GET /fail", 2)],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let body = prost::Message::encode_to_vec(&req);
    trace_svc
        .ingest_proto(bytes::Bytes::from(body))
        .await
        .unwrap();

    let end = base + 100_000_000_000;

    // G9a: fetch metrics — sum(value) by service.
    let p = parqtel_query::pipeline::parse_pipeline("fetch metrics | stats sum(value) by service")
        .unwrap();
    let result = state
        .inner
        .query_executor
        .execute_pipeline(&p, base, end)
        .await
        .unwrap();
    match result {
        parqtel_query::pipeline_exec::PipelineResult::Table { rows, .. } => {
            // api: 0+1+..9=45, web: 5x45=225
            assert_eq!(rows.len(), 2, "two service groups");
            let sum: f64 = rows
                .iter()
                .find(|r| r[0] == serde_json::json!("api"))
                .and_then(|r| r.last().unwrap().as_f64())
                .unwrap();
            assert!((sum - 45.0).abs() < 1e-9, "api sum 45, got {sum}");
        }
        other => panic!("expected table, got {other:?}"),
    }

    // G9b: fetch traces — stats by status.
    let p = parqtel_query::pipeline::parse_pipeline(
        "fetch traces | filter status=ERROR | stats count()",
    )
    .unwrap();
    let result = state
        .inner
        .query_executor
        .execute_pipeline(&p, base, end)
        .await
        .unwrap();
    match result {
        parqtel_query::pipeline_exec::PipelineResult::Table { rows, .. } => {
            let count = rows[0].last().unwrap().as_i64().unwrap();
            assert_eq!(count, 1, "one ERROR span");
        }
        other => panic!("expected table, got {other:?}"),
    }

    // G9b + duration: p95 of duration_ms.
    let p =
        parqtel_query::pipeline::parse_pipeline("fetch traces | stats p95(duration_ms)").unwrap();
    let result = state
        .inner
        .query_executor
        .execute_pipeline(&p, base, end)
        .await
        .unwrap();
    match result {
        parqtel_query::pipeline_exec::PipelineResult::Table { rows, .. } => {
            let p95 = rows[0].last().unwrap().as_f64().unwrap();
            assert!(
                (p95 - 100.0).abs() < 1e-6,
                "both spans 100ms, p95=100, got {p95}"
            );
        }
        other => panic!("expected table, got {other:?}"),
    }

    // fetch metrics | correlate traces window — service+window join
    // (metric rows have no trace_id → fallback path).
    let p = parqtel_query::pipeline::parse_pipeline(
        "fetch metrics | filter service=api | correlate traces window=10m | stats max(correlated.span_count)",
    )
    .unwrap();
    let result = state
        .inner
        .query_executor
        .execute_pipeline(&p, base, end)
        .await
        .unwrap();
    match result {
        parqtel_query::pipeline_exec::PipelineResult::Table { rows, .. } => {
            let max_sc = rows[0].last().unwrap().as_f64().unwrap();
            assert!(
                max_sc >= 2.0,
                "correlated spans joined via service+window, got {max_sc}"
            );
        }
        other => panic!("expected table, got {other:?}"),
    }
}

#[tokio::test]
async fn test_ingest_rates_history_secs_param() {
    let app = setup_test_app().await;

    // Default window: 180s of per-second history.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v1/ingest_rates")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["data"]["history_secs"], 180);
    assert_eq!(
        json["data"]["history"]["logs"].as_array().unwrap().len(),
        180,
        "history arrays must match the default history_secs"
    );

    // Requesting the full 15-minute wheel returns 900 one-second buckets.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v1/ingest_rates?history_secs=900")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["data"]["history_secs"], 900);
    assert_eq!(
        json["data"]["history"]["metrics"].as_array().unwrap().len(),
        900,
        "history arrays must match the requested history_secs"
    );

    // Over-large requests clamp to the 900-slot in-memory wheel.
    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v1/ingest_rates?history_secs=99999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["data"]["history_secs"], 900);
}

#[tokio::test]
async fn test_ingest_rates_endpoint_reflects_ingest() {
    let app = setup_test_app().await;

    // Ingest one log record via the JSON path (should count as 1 log).
    let payload = serde_json::json!({
        "resourceLogs": [{"scopeLogs": [{"logRecords": [{"timeUnixNano": 1000, "body": "rate-test"}]}]}]
    });
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/logs/json")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // One metrics point too.
    let payload = serde_json::json!({
        "resourceMetrics": [{"scopeMetrics": [{"metrics": [{"name": "rate_test", "gauge": {"dataPoints": [{"timeUnixNano": 1000, "asDouble": 1.0}]}}]}]}]
    });
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/metrics/json")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // Now the rates endpoint must reflect both signals.
    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v1/ingest_rates")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "success");
    let d = &json["data"];
    assert_eq!(
        d["logs"]["total"], 1,
        "log total must count the ingested record"
    );
    assert_eq!(
        d["metrics"]["total"], 1,
        "metrics total must count the ingested point"
    );
    assert_eq!(d["traces"]["total"], 0, "no spans ingested");
    // Shape: per-signal stats + sparkline history arrays.
    for sig in ["metrics", "logs", "traces"] {
        assert!(d[sig]["current_per_sec"].is_u64(), "{sig} current_per_sec");
        assert!(d[sig]["avg_60s"].is_number(), "{sig} avg_60s");
        assert!(d[sig]["avg_5m"].is_number(), "{sig} avg_5m");
        assert!(d[sig]["avg_15m"].is_number(), "{sig} avg_15m");
        assert!(d[sig]["bytes_per_sec"].is_number(), "{sig} bytes_per_sec");
        assert!(d[sig]["gap_secs"].is_u64(), "{sig} gap_secs");
        let hist = &d["history"][sig];
        assert!(hist.is_array(), "{sig} history array");
        assert_eq!(
            hist.as_array().unwrap().len(),
            d["history_secs"].as_u64().unwrap() as usize,
            "{sig} history length == history_secs"
        );
    }
    // The ingested second shows up as at least one nonzero bucket in logs history.
    let logs_hist = d["history"]["logs"].as_array().unwrap();
    assert!(
        logs_hist.iter().any(|v| v.as_u64().unwrap_or(0) > 0),
        "logs history must contain the ingested second: {logs_hist:?}"
    );
    // Gap for logs is 0 (just ingested); metrics likewise.
    assert_eq!(d["logs"]["gap_secs"], 0);
    assert_eq!(d["metrics"]["gap_secs"], 0);
}

fn dataset_block(
    dir: &std::path::Path,
    name: &str,
    services: Option<&[&str]>,
    rows: usize,
) -> parqtel_core::models::storage::BlockMetadata {
    parqtel_core::models::storage::BlockMetadata {
        path: dir.join(name),
        start_timestamp_ns: 1,
        end_timestamp_ns: 2,
        row_count: rows,
        size_bytes: rows as u64 * 10,
        metric_names: ["m".to_string()].into(),
        label_names: Default::default(),
        label_values: Default::default(),
        signal_type: parqtel_core::models::storage::SignalType::Metrics,
        wal_range: None,
        services: services.map(|s| s.iter().map(|v| v.to_string()).collect()),
        log_counts: None,
        source_crc: None,
    }
}

async fn dataset_stats_body(app: &axum::Router, dataset: &str) -> Value {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/stats?dataset={dataset}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice::<Value>(&bytes).unwrap()["data"]["dataset"].clone()
}

/// `/api/v1/stats?dataset=` counts the blocks that hold the service, not every
/// block, and says so plainly when a block does not know its services.
#[tokio::test(flavor = "current_thread")]
async fn dataset_stats_count_the_service_and_report_unknown_blocks() {
    let state = setup_test_state().await;
    let dir = state.inner.config.storage.data_dir.clone();
    {
        let mut index = state.inner.index.write().await;
        index.add(dataset_block(&dir, "a.parquet", Some(&["api"]), 5));
        index.add(dataset_block(&dir, "b.parquet", Some(&["api", "web"]), 7));
        index.add(dataset_block(&dir, "c.parquet", Some(&["web"]), 11));
    }
    let app = build_router(state.clone());

    let api = dataset_stats_body(&app, "api").await;
    assert_eq!(api["available"], true);
    assert_eq!(
        (api["blocks"].as_u64(), api["rows"].as_u64()),
        (Some(2), Some(12))
    );
    let web = dataset_stats_body(&app, "web").await;
    assert_eq!(
        (web["blocks"].as_u64(), web["rows"].as_u64()),
        (Some(2), Some(18))
    );
    let none = dataset_stats_body(&app, "db").await;
    assert_eq!(
        (none["available"].clone(), none["blocks"].as_u64()),
        (true.into(), Some(0))
    );

    state
        .inner
        .index
        .write()
        .await
        .add(dataset_block(&dir, "old.parquet", None, 3));
    let unknown = dataset_stats_body(&app, "api").await;
    assert_eq!(unknown["available"], false);
    assert_eq!(unknown["unknown_blocks"], 1);
    assert!(
        unknown.get("rows").is_none(),
        "no count when it would be low"
    );
}

/// `/api/v1/series` returns the label set of every series matching any `match[]`, from the Prometheus
/// envelope. Two repeated `match[]` values must both contribute (serde_urlencoded would keep only one).
#[tokio::test(flavor = "current_thread")]
async fn series_returns_label_sets_for_every_repeated_match() {
    use parqtel_core::{LabelSet, MetricValue};
    let state = setup_test_state_from(temp_config()).await;
    let app = build_router(state.clone());
    let mk = |host: &str, value: f64| parqtel_core::DataPoint {
        timestamp_ns: 60_000_000_000,
        value: MetricValue::Double(value),
        labels: LabelSet::try_from_iter([("host", host)]).unwrap(),
    };
    state
        .inner
        .query_executor
        .memory_buffer()
        .push_metrics("cpu", &[mk("a", 1.0), mk("b", 2.0)])
        .await;
    let uri = "/api/v1/series?match%5B%5D=cpu%7Bhost%3D%22a%22%7D&match%5B%5D=cpu%7Bhost%3D%22b%22%7D&start=0&end=120";
    let (status, body) = range_json(&app, uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "success", "{body}");
    let series = body["data"].as_array().unwrap();
    assert_eq!(
        series.len(),
        2,
        "both repeated match[] selectors contribute: {body}"
    );
    for item in series {
        // Prometheus series keeps __name__ (count_over_time alone would drop it).
        assert_eq!(item["__name__"], "cpu", "{body}");
    }
    let hosts: Vec<&str> = series.iter().map(|s| s["host"].as_str().unwrap()).collect();
    assert!(hosts.contains(&"a") && hosts.contains(&"b"), "{hosts:?}");

    // POST takes the same parameters from a form body (Grafana sends this form).
    let form = "match%5B%5D=cpu%7Bhost%3D%22a%22%7D&start=0&end=120";
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/series")
        .header("content-type", "application/x-www-form-urlencoded")
        .body(Body::from(form))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"].as_array().unwrap().len(), 1, "{body}");

    // A match[] that is not a bare selector is rejected, not spliced into a query.
    // Unparseable input, and a parseable expression that is not a bare selector (count(...)).
    for bad in ["cpu%29%20or%20vector%281", "count%28cpu%29"] {
        let uri = format!("/api/v1/series?match%5B%5D={bad}&start=0&end=120");
        let (status, body) = range_json(&app, &uri).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
    }
}

/// `status/buildinfo` returns the Prometheus envelope with Parqtel's own version, and `features` an
/// empty data object (Parqtel has no feature registry).
#[tokio::test]
async fn status_buildinfo_and_features_return_the_prometheus_envelope() {
    let app = setup_test_app().await;
    let (status, body) = range_json(&app, "/api/v1/status/buildinfo").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "success", "{body}");
    assert_eq!(body["data"]["version"], env!("CARGO_PKG_VERSION"), "{body}");
    let (status, body) = range_json(&app, "/api/v1/features").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "success", "{body}");
    #[cfg(not(feature = "sql"))]
    assert!(body["data"].as_object().unwrap().is_empty(), "{body}");
    #[cfg(feature = "sql")]
    assert_eq!(body["data"]["parqtel_sql"], true, "{body}");
}

/// Posts `body` as JSON to `/api/v1/sql` and returns the status and parsed body.
async fn post_sql(app: &axum::Router, body: String) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri("/api/v1/sql")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[cfg(not(feature = "sql"))]
#[tokio::test]
async fn sql_disabled_route_is_not_mounted() {
    let app = setup_test_app().await;
    let (status, _) = post_sql(
        &app,
        r#"{"query":"SELECT 1 AS one","start":0,"end":60}"#.into(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[cfg(feature = "sql")]
#[tokio::test]
async fn sql_route_is_mounted_only_on_the_all_role() {
    use parqtel_core::config::NodeRole;
    let body = r#"{"query":"SELECT 1 AS one","start":0,"end":60}"#;
    for role in [NodeRole::Reader, NodeRole::Writer] {
        let app = build_router(setup_test_state_with_role(role).await);
        let (status, _) = post_sql(&app, body.into()).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{role:?}");
    }
    let app = setup_test_app().await;
    let (status, body) = post_sql(&app, body.into()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["rows"], serde_json::json!([[1]]), "{body}");
}

#[cfg(feature = "sql")]
#[tokio::test]
async fn sql_rejects_bad_bodies() {
    let app = setup_test_app().await;
    let huge = format!(r#"{{"query":"{}","start":0,"end":60}}"#, "x".repeat(70_000));
    let (status, _) = post_sql(&app, huge).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    let (status, _) = post_sql(&app, "{".into()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = post_sql(&app, r#"{"query":"SELECT 1","start":5,"end":5}"#.into()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = post_sql(
        &app,
        r#"{"query":"DROP TABLE logs","start":0,"end":60}"#.into(),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// One `match[]` regex that matches two metrics returns each series with its own `__name__`, and a
/// selector without a name (`{host="a"}`) still reports the stored name. `sel.metric_name` is `None`
/// for both, so the name must come from the stored series.
#[tokio::test(flavor = "current_thread")]
async fn series_reports_each_metrics_own_name_for_nameless_selectors() {
    use parqtel_core::{LabelSet, MetricValue};
    let state = setup_test_state_from(temp_config()).await;
    let app = build_router(state.clone());
    let mk = |host: &str| parqtel_core::DataPoint {
        timestamp_ns: 60_000_000_000,
        value: MetricValue::Double(1.0),
        labels: LabelSet::try_from_iter([("host", host)]).unwrap(),
    };
    for name in ["cpu", "mem"] {
        state
            .inner
            .query_executor
            .memory_buffer()
            .push_metrics(name, &[mk("a")])
            .await;
    }
    // {__name__=~"cpu|mem"} and {host="a"}, URL-encoded.
    for sel in ["%7B__name__%3D~%22cpu%7Cmem%22%7D", "%7Bhost%3D%22a%22%7D"] {
        let uri = format!("/api/v1/series?match%5B%5D={sel}&start=0&end=120");
        let (status, body) = range_json(&app, &uri).await;
        assert_eq!(status, StatusCode::OK, "{sel}: {body}");
        let mut names: Vec<&str> = body["data"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["__name__"].as_str().unwrap())
            .collect();
        names.sort();
        assert_eq!(names, ["cpu", "mem"], "{sel}: {body}");
    }
}

/// A sample exactly at `start` is in the window (Prometheus includes it). The engine's range is
/// left-open, so the series helper widens the window by 1 ms to include it.
#[tokio::test(flavor = "current_thread")]
async fn series_includes_a_sample_exactly_at_start() {
    use parqtel_core::{LabelSet, MetricValue};
    let state = setup_test_state_from(temp_config()).await;
    let app = build_router(state.clone());
    let at_start = parqtel_core::DataPoint {
        timestamp_ns: 60_000_000_000,
        value: MetricValue::Double(1.0),
        labels: LabelSet::try_from_iter([("host", "a")]).unwrap(),
    };
    state
        .inner
        .query_executor
        .memory_buffer()
        .push_metrics("cpu", &[at_start])
        .await;
    // start=60 s is exactly the sample's timestamp.
    let uri = "/api/v1/series?match%5B%5D=cpu&start=60&end=120";
    let (status, body) = range_json(&app, uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"].as_array().unwrap().len(),
        1,
        "sample at start is included: {body}"
    );
}

/// `label/:name/values` with `match[]` returns that label's values only from the series the selector
/// matches. The selector here keeps `host=a`, so `b` must not appear.
#[tokio::test(flavor = "current_thread")]
async fn label_values_with_match_returns_only_matched_series_values() {
    use parqtel_core::{LabelSet, MetricValue};
    let state = setup_test_state_from(temp_config()).await;
    let app = build_router(state.clone());
    let mk = |host: &str| parqtel_core::DataPoint {
        timestamp_ns: 60_000_000_000,
        value: MetricValue::Double(1.0),
        labels: LabelSet::try_from_iter([("host", host)]).unwrap(),
    };
    state
        .inner
        .query_executor
        .memory_buffer()
        .push_metrics("cpu", &[mk("a"), mk("b")])
        .await;
    let uri = "/api/v1/label/host/values?match%5B%5D=cpu%7Bhost%3D%22a%22%7D&start=0&end=120";
    let (status, body) = range_json(&app, uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "success", "{body}");
    assert_eq!(
        body["data"],
        serde_json::json!(["a"]),
        "only the matched series' values: {body}"
    );
}

/// Two repeated `match[]` values on label values, and the `__name__` route with `match[]`. Both use the
/// same selector path as `series`. `cpu{host="a"}` keeps only host a; the __name__ route returns only the
/// metric names the selectors match.
#[tokio::test(flavor = "current_thread")]
async fn label_values_and_name_route_honour_repeated_match() {
    use parqtel_core::{LabelSet, MetricValue};
    let state = setup_test_state_from(temp_config()).await;
    let app = build_router(state.clone());
    let mk = |host: &str| parqtel_core::DataPoint {
        timestamp_ns: 60_000_000_000,
        value: MetricValue::Double(1.0),
        labels: LabelSet::try_from_iter([("host", host)]).unwrap(),
    };
    for (name, hosts) in [("cpu", vec!["a", "b"]), ("mem", vec!["c"])] {
        let pts: Vec<_> = hosts.iter().map(|h| mk(h)).collect();
        state
            .inner
            .query_executor
            .memory_buffer()
            .push_metrics(name, &pts)
            .await;
    }

    // Two repeated match[] on label values: cpu{host="a"} and mem, so host values a and c.
    let uri = "/api/v1/label/host/values?match%5B%5D=cpu%7Bhost%3D%22a%22%7D&match%5B%5D=mem&start=0&end=120";
    let (status, body) = range_json(&app, uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], serde_json::json!(["a", "c"]), "{body}");

    // __name__ route with match[]: cpu{host="a"} alone returns only the cpu metric name.
    let uri = "/api/v1/label/__name__/values?match%5B%5D=cpu%7Bhost%3D%22a%22%7D&start=0&end=120";
    let (status, body) = range_json(&app, uri).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], serde_json::json!(["cpu"]), "{body}");
}

/// A malformed `start` is a 400 `bad_data` on every match[] endpoint: Prometheus rejects it, and it is
/// not silently treated as 0. Every URI is checked before asserting, so a failure names each endpoint
/// that accepted the bad time.
#[tokio::test]
async fn malformed_match_start_is_bad_data_on_every_match_endpoint() {
    let app = setup_test_app().await;
    let uris = [
        "/api/v1/series?match%5B%5D=cpu&start=abc",
        "/api/v1/label/host/values?match%5B%5D=cpu&start=abc",
        "/api/v1/label/__name__/values?match%5B%5D=cpu&start=abc",
    ];
    let mut accepted = Vec::new();
    for uri in uris {
        let (status, _) = range_json(&app, uri).await;
        if status != StatusCode::BAD_REQUEST {
            accepted.push(uri);
        }
    }
    assert!(
        accepted.is_empty(),
        "these match[] endpoints accepted start=abc: {accepted:?}"
    );
}

/// The scrape- and alert-model endpoints answer 500 (errorType unavailable) with the Prometheus error envelope and a reason,
/// not 404, so a client knows the endpoint exists and is not supported.
#[tokio::test]
async fn scrape_model_endpoints_answer_500_unavailable_with_a_reason() {
    let app = setup_test_app().await;
    for uri in [
        "/api/v1/targets",
        "/api/v1/targets/metadata",
        "/api/v1/scrape_pools",
        "/api/v1/alertmanagers",
        "/api/v1/status/walreplay",
        "/api/v1/status/tsdb",
    ] {
        let (status, body) = range_json(&app, uri).await;
        // Prometheus maps errorType `unavailable` to HTTP 500 (getDefaultErrorCode, default case).
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{uri}: {body}");
        assert_eq!(body["status"], "error", "{uri}: {body}");
        assert_eq!(body["errorType"], "unavailable", "{uri}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains("not supported"),
            "{uri}: {body}"
        );
    }
}

/// Drives `/api/v1/format_query` and returns the parsed JSON body.
async fn format_query_body(
    router: axum::Router,
    request: Request<Body>,
) -> (axum::http::StatusCode, Value) {
    let response = router.oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn format_query_get_returns_the_canonical_form() {
    let router = setup_test_app().await;
    let (status, body) = format_query_body(
        router,
        Request::builder()
            .uri("/api/v1/format_query?query=sum%20by(job,foo)%20(rate(x%5B5m%5D))")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{body}");
    assert_eq!(body["status"], "success");
    assert_eq!(body["data"], "sum by (job, foo) (rate(x[5m]))");
}

#[tokio::test]
async fn format_query_post_form_value_wins_over_the_url_query() {
    let router = setup_test_app().await;
    let (status, body) = format_query_body(
        router,
        Request::builder()
            .method("POST")
            .uri("/api/v1/format_query?query=up")
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Body::from("query=up%7Bjob%3D%22a%22%2Cenv%21%3D%22b%22%7D"))
            .unwrap(),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{body}");
    assert_eq!(body["data"], r#"up{env!="b",job="a"}"#);
}

#[tokio::test]
async fn format_query_parse_error_is_bad_data_naming_the_parameter() {
    let router = setup_test_app().await;
    let (status, body) = format_query_body(
        router,
        Request::builder()
            .uri("/api/v1/format_query?query=sum%20by(job,foo)%20(")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(body["errorType"], "bad_data");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .starts_with("invalid parameter \"query\": "),
        "{body}"
    );
}

#[tokio::test]
async fn format_query_missing_parameter_is_its_own_bad_data() {
    let router = setup_test_app().await;
    let (status, body) = format_query_body(
        router,
        Request::builder()
            .uri("/api/v1/format_query")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::BAD_REQUEST);
    assert_eq!(body["errorType"], "bad_data");
    assert_eq!(
        body["error"], "invalid parameter \"query\": missing query parameter",
        "{body}"
    );
}

#[tokio::test]
async fn format_query_experimental_function_follows_the_server_flag() {
    for (on, expect_error) in [(false, true), (true, false)] {
        let mut config = temp_config();
        config.query.experimental_functions = on;
        let router = build_router(setup_test_state_from(config).await);
        let (status, body) = format_query_body(
            router,
            Request::builder()
                .uri("/api/v1/format_query?query=double_exponential_smoothing(x%5B5m%5D%2C%200.5%2C%200.5)&lang=promql")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        let is_error = body["status"] == "error";
        assert_eq!(
            is_error, expect_error,
            "experimental_functions={on}: status={status} body={body}"
        );
    }
}

#[tokio::test]
async fn format_query_splits_a_query_over_100_characters() {
    let router = setup_test_app().await;
    let long = "sum by (job, instance, region, zone, cluster) (rate(http_requests_total{job=\"api-server\",env=\"production\"}[5m]))";
    let encoded = long
        .replace(' ', "%20")
        .replace('(', "%28")
        .replace(')', "%29")
        .replace('{', "%7B")
        .replace('}', "%7D")
        .replace('"', "%22")
        .replace('=', "%3D")
        .replace(',', "%2C")
        .replace('[', "%5B")
        .replace(']', "%5D");
    let (status, body) = format_query_body(
        router,
        Request::builder()
            .uri(format!("/api/v1/format_query?query={encoded}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::OK, "{body}");
    let data = body["data"].as_str().unwrap();
    assert!(
        data.contains('\n'),
        "a query over 100 characters must split: {data}"
    );
    assert!(
        data.starts_with("sum by (job, instance, region, zone, cluster) (\n"),
        "{data}"
    );
}

/// `parse_query` answers the translated tree for a valid query and `bad_data` 400 for a parse error.
#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn parse_query_returns_the_parse_tree_and_bad_data_on_error() {
    let app = setup_test_app().await;
    let ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v1/parse_query?query=x%7Ba%3D%22b%22%7D")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let body = to_bytes(ok.into_body(), usize::MAX).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["status"], "success");
    assert_eq!(v["data"]["type"], "vectorSelector");
    assert_eq!(v["data"]["name"], "x");
    // `a="b"` first, then the __name__ matcher from the name outside the braces (parse.go:466-476).
    assert_eq!(v["data"]["matchers"][1]["name"], "__name__");

    let bad = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v1/parse_query?query=sum(")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    let body = to_bytes(bad.into_body(), usize::MAX).await.unwrap();
    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(v["errorType"], "bad_data");
}

#[tokio::test]
async fn test_metadata_reports_stored_kind_per_metric() {
    let state = AppState::default_for_tests().await;
    let now = 1_788_300_000_000_000_000i64;
    let point = |t: i64| parqtel_core::DataPoint {
        timestamp_ns: t,
        value: parqtel_core::MetricValue::Double(1.0),
        labels: parqtel_core::LabelSet::default(),
    };
    let metric = |name: &str, kind: parqtel_core::MetricKind| parqtel_core::Metric {
        name: name.into(),
        description: String::new(),
        unit: String::new(),
        kind,
        resource_attributes: parqtel_core::LabelSet::default(),
        data_points: vec![point(now)],
    };
    let ingested = state
        .inner
        .ingestion_service
        .ingest_metrics(vec![
            metric("meta_gauge", parqtel_core::MetricKind::Gauge),
            metric("meta_counter", parqtel_core::MetricKind::Sum),
        ])
        .await
        .unwrap();
    assert_eq!(ingested, 2);
    // Flush so both names are in a block the index knows about, as the flush test does.
    state.inner.ingestion_service.shutdown().await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let app = build_router(state.clone());
    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/v1/metadata")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["status"], "success");
    assert_eq!(body["data"]["meta_gauge"][0]["type"], "gauge", "{body}");
    assert_eq!(body["data"]["meta_counter"][0]["type"], "counter", "{body}");
    assert_eq!(body["data"]["meta_gauge"][0]["help"], "", "{body}");

    // A name ingested after the flush sits only in the buffer, so it reports `unknown`.
    let buffered = state
        .inner
        .ingestion_service
        .ingest_metrics(vec![metric(
            "meta_buffered",
            parqtel_core::MetricKind::Gauge,
        )])
        .await
        .unwrap();
    assert_eq!(buffered, 1);
    let get = |uri: &str| {
        let app = build_router(state.clone());
        let uri = uri.to_string();
        async move {
            let r = app
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri(uri)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let status = r.status();
            let v: serde_json::Value = serde_json::from_slice(
                &axum::body::to_bytes(r.into_body(), usize::MAX)
                    .await
                    .unwrap(),
            )
            .unwrap();
            (status, v)
        }
    };
    let (_, all) = get("/api/v1/metadata").await;
    assert_eq!(all["data"]["meta_buffered"][0]["type"], "unknown", "{all}");

    // `metric` selects exactly one name.
    let (_, one) = get("/api/v1/metadata?metric=meta_counter").await;
    assert_eq!(one["data"].as_object().unwrap().len(), 1, "{one}");
    assert_eq!(one["data"]["meta_counter"][0]["type"], "counter", "{one}");

    // `limit` caps the number of names (api.go: limit >= 0).
    let (_, capped) = get("/api/v1/metadata?limit=1").await;
    assert_eq!(capped["data"].as_object().unwrap().len(), 1, "{capped}");

    // `limit_per_metric` > 0 keeps the single entry per name; 0 means no cap (api.go).
    let (_, per) = get("/api/v1/metadata?limit_per_metric=0").await;
    assert_eq!(per["data"]["meta_gauge"][0]["type"], "gauge", "{per}");
    let (_, one_per) = get("/api/v1/metadata?limit_per_metric=1").await;
    assert_eq!(
        one_per["data"]["meta_gauge"][0]["type"], "gauge",
        "{one_per}"
    );

    // A non-numeric limit is bad_data, as api.go returns.
    let (status, bad) = get("/api/v1/metadata?limit=abc").await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
    assert_eq!(bad["errorType"], "bad_data", "{bad}");
}

/// Every query route reports the work its block scans did.
#[tokio::test]
async fn every_query_route_explains_its_work() {
    let dir = tempfile::tempdir().unwrap();
    let state = AppState::default_for_tests().await;
    // The test server drops flushed log blocks, so write one and index it.
    let mut writer = parqtel_ingest::writer::LogWriter::new(parqtel_core::config::LogBlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..state.inner.config.logs.clone()
    });
    let log = parqtel_core::LogRecord::new(
        1_000_000_000,
        1_000_000_000,
        17,
        "ERROR".into(),
        "upstream timeout".into(),
        Default::default(),
        parqtel_core::LabelSet::try_from_iter(vec![("service.name", "web")]).unwrap(),
        [0; 16],
        [0; 8],
        0,
        String::new(),
        String::new(),
    );
    assert!(writer.push(log).unwrap().is_none());
    let block = writer.flush().unwrap();
    state
        .inner
        .query_executor
        .log_blocks()
        .write()
        .await
        .add(block);
    let app = build_router(state);

    // The count route's `data` is an array, so `explain` sits beside it.
    for explain in [false, true] {
        let req = Request::builder()
            .uri(format!(
                "/v1/logs/count?query=%7B%7D&start=0&end=10&explain={explain}"
            ))
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert!(body["data"].is_array(), "{body}");
        assert_eq!(
            body["explain"]["blocks_scanned"].is_u64(),
            explain,
            "{body}"
        );
    }

    // No span blocks here: trace search still answers with its counters.
    let req = Request::builder()
        .uri("/v1/traces/search?start=0&end=10&explain=true")
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let body = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["data"]["explain"]["blocks_scanned"], 0, "{body}");

    for (request, explained) in [
        (("/api/v1/logs?query=timeout&start=0&end=10", None), false),
        (("/api/v1/logs?query=timeout&start=0&end=10&explain=true", None), true),
        (("/v1/correlate?anchor_signal=logs&anchor_timestamp_ns=1000000000&anchor_labels=%7B%22service.name%22%3A%22web%22%7D&target_signal=logs&explain=true", None), true),
        #[cfg(feature = "sql")]
        (("/api/v1/sql", Some(r#"{"query":"SELECT body FROM logs","start":0,"end":10,"explain":true}"#)), true),
        (("/v1/search", Some(r#"{"query":"fetch logs","start":0,"end":10,"explain":true}"#)), true),
    ] {
        let (uri, body) = request;
        let req = match body {
            None => Request::builder().uri(uri).body(Body::empty()).unwrap(),
            Some(body) => Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap(),
        };
        let res = app.clone().oneshot(req).await.unwrap();
        let body = axum::body::to_bytes(res.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let explain = &body["data"]["explain"];
        assert_eq!(!explain.is_null(), explained, "{uri}: {body}");
        if explained {
            assert_eq!(explain["blocks_scanned"], 1, "{uri}: {body}");
        assert!(explain["read_us"].as_u64() > Some(0), "{uri}: {body}");
        assert!(explain["evaluate_us"].is_u64(), "{uri}: {body}");
        assert!(explain["block_rows"].as_u64() > Some(0), "{uri}: {body}");
            assert!(explain["rows_decoded"].as_u64() >= Some(1), "{uri}: {body}");
            assert!(explain["rows_returned"].as_u64() >= Some(1), "{uri}: {body}");
        }
    }
}

#[tokio::test]
async fn a_principal_over_its_share_waits_while_others_are_served() {
    a_principal_over_its_limit_waits(|c| c.max_scans_per_principal = 1, |s| &s.scan_shares).await;
}

/// The stream takes a permit per slice, not one for the whole response, so a
/// limit of one does not deadlock it.
#[tokio::test]
async fn a_principal_over_its_query_limit_waits_while_others_are_served() {
    a_principal_over_its_limit_waits(|c| c.max_queries_per_principal = 1, |s| &s.query_shares)
        .await;
}

/// The records a principal's queries have decoded stay charged until the
/// response holding them has been sent.
#[tokio::test]
async fn a_principal_over_its_memory_budget_is_refused() {
    use parqtel_core::config::{AuthConfig, AuthScope, AuthTokenConfig};

    let mut config = temp_config();
    // Room for one of these queries, not two.
    config.query.max_bytes_per_principal = 192 * 1024;
    let token = |name: &str| AuthTokenConfig {
        name: name.into(),
        token: Some(format!("{name}-token")),
        token_sha256: None,
        actions: vec![AuthScope::Read],
        datasets: Vec::new(),
    };
    config.auth = AuthConfig {
        enabled: true,
        tokens: vec![token("one"), token("two")],
        header: "authorization".into(),
        oidc: None,
    };
    let state = setup_test_state_from(config).await;
    let dir = tempfile::tempdir().unwrap();
    let mut writer = parqtel_ingest::writer::LogWriter::new(parqtel_core::config::LogBlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..state.inner.config.logs.clone()
    });
    for i in 1..=20 {
        let log = parqtel_core::LogRecord::new(
            i * 1_000_000_000,
            i * 1_000_000_000,
            9,
            "INFO".into(),
            "x".repeat(4096),
            Default::default(),
            Default::default(),
            [0; 16],
            [0; 8],
            0,
            String::new(),
            String::new(),
        );
        assert!(writer.push(log).unwrap().is_none());
    }
    let block = writer.flush().unwrap();
    let executor = &state.inner.query_executor;
    executor.log_blocks().write().await.add(block);
    let app = build_router(state);
    let send = |name: &'static str, uri: &'static str| {
        let request = Request::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {name}-token"))
            .body(Body::empty())
            .unwrap();
        app.clone().oneshot(request)
    };
    let logs = "/api/v1/logs?query=xxx&start=0&end=30&limit=100";

    let unread = send("one", logs).await.unwrap();
    assert_eq!(unread.status(), StatusCode::OK);
    let refused = send("one", logs).await.unwrap();
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    let body = axum::body::to_bytes(refused.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("max_bytes_per_principal"));
    // Another principal has a budget of its own.
    let other = send("two", logs).await.unwrap();
    assert_eq!(other.status(), StatusCode::OK);
    // Sending the first response gives its bytes back.
    drop(unread);
    let again = send("one", logs).await.unwrap();
    assert_eq!(again.status(), StatusCode::OK);
}

/// A slow client's responses still occupy memory, so they still count.
#[tokio::test]
async fn an_unread_response_keeps_its_query_permit() {
    use http_body_util::BodyExt as _;
    use parqtel_core::config::{AuthConfig, AuthScope, AuthTokenConfig};
    use std::time::Duration;

    let mut config = temp_config();
    config.query.max_queries_per_principal = 1;
    config.auth = AuthConfig {
        enabled: true,
        tokens: vec![AuthTokenConfig {
            name: "slow".into(),
            token: Some("slow-token".into()),
            token_sha256: None,
            actions: vec![AuthScope::Read],
            datasets: Vec::new(),
        }],
        header: "authorization".into(),
        oidc: None,
    };
    let state = setup_test_state_from(config).await;
    let dir = tempfile::tempdir().unwrap();
    let mut writer = parqtel_ingest::writer::LogWriter::new(parqtel_core::config::LogBlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..state.inner.config.logs.clone()
    });
    for i in 1..=3 {
        let log = parqtel_core::LogRecord::new(
            i * 1_000_000_000,
            i * 1_000_000_000,
            9,
            "INFO".into(),
            "timeout".into(),
            Default::default(),
            Default::default(),
            [0; 16],
            [0; 8],
            0,
            String::new(),
            String::new(),
        );
        assert!(writer.push(log).unwrap().is_none());
    }
    let block = writer.flush().unwrap();
    state
        .inner
        .query_executor
        .log_blocks()
        .write()
        .await
        .add(block);
    let app = build_router(state);
    let send = |uri: &'static str| {
        let request = Request::builder()
            .uri(uri)
            .header("authorization", "Bearer slow-token")
            .body(Body::empty())
            .unwrap();
        app.clone().oneshot(request)
    };
    let whole = "/api/v1/logs?query=timeout&start=0&end=10";
    let soon = Duration::from_millis(200);
    let later = Duration::from_secs(20);

    // A buffered response the client has not read.
    let unread = send(whole).await.unwrap();
    let mut next = std::pin::pin!(send(whole));
    assert!(tokio::time::timeout(soon, &mut next).await.is_err());
    drop(unread);
    let served = tokio::time::timeout(later, next).await.unwrap().unwrap();
    assert_eq!(served.status(), StatusCode::OK);
    drop(served);

    // A stream stalled after its first line, then a second one.
    let stream = "/api/v1/logs/stream?query=timeout&start=0&end=10";
    let mut stalled = send(stream).await.unwrap().into_body();
    stalled.frame().await.unwrap().unwrap();
    let mut second = send(stream).await.unwrap().into_body();
    let mut frame = std::pin::pin!(second.frame());
    assert!(tokio::time::timeout(soon, &mut frame).await.is_err());
    drop(stalled);
    tokio::time::timeout(later, frame)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

async fn a_principal_over_its_limit_waits(
    limit: fn(&mut parqtel_core::config::QueryConfig),
    shares: fn(&crate::state::AppStateInner) -> &crate::limits::ScanShares,
) {
    use parqtel_core::config::{AuthConfig, AuthScope, AuthTokenConfig};
    use std::time::Duration;

    let token = |name: &str| AuthTokenConfig {
        name: name.into(),
        token: Some(format!("{name}-token")),
        token_sha256: None,
        actions: vec![AuthScope::Read],
        datasets: Vec::new(),
    };
    let mut config = temp_config();
    limit(&mut config.query);
    config.auth = AuthConfig {
        enabled: true,
        tokens: vec![token("busy"), token("other")],
        header: "authorization".into(),
        oidc: None,
    };
    let dir = tempfile::tempdir().unwrap();
    let state = setup_test_state_from(config).await;
    let mut writer = parqtel_ingest::writer::LogWriter::new(parqtel_core::config::LogBlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..state.inner.config.logs.clone()
    });
    let log = parqtel_core::LogRecord::new(
        1_000_000_000,
        1_000_000_000,
        17,
        "ERROR".into(),
        "upstream timeout".into(),
        Default::default(),
        Default::default(),
        [0; 16],
        [0; 8],
        0,
        String::new(),
        String::new(),
    );
    assert!(writer.push(log).unwrap().is_none());
    let block = writer.flush().unwrap();
    state
        .inner
        .query_executor
        .log_blocks()
        .write()
        .await
        .add(block);

    // What one of "busy"'s queries holds while it reads a block.
    let share = shares(&state.inner).of("busy").unwrap();
    let held = share.clone().acquire_owned().await.unwrap();
    let app = build_router(state);
    let get = |who: &str, uri: &str| {
        let request = Request::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {who}-token"))
            .body(Body::empty())
            .unwrap();
        let app = app.clone();
        async move {
            let response = app.oneshot(request).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            String::from_utf8(body.to_vec()).unwrap()
        }
    };
    // The stream reads its slices after the handler has returned.
    for uri in [
        "/api/v1/logs?query=timeout&start=0&end=10",
        "/api/v1/logs/stream?query=timeout&start=0&end=10",
    ] {
        let mut waiting = std::pin::pin!(get("busy", uri));
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut waiting)
                .await
                .is_err(),
            "{uri}: ran past its principal's share"
        );
        let served = tokio::time::timeout(Duration::from_secs(20), get("other", uri))
            .await
            .unwrap();
        assert!(served.contains("upstream timeout"), "{uri}: {served}");
    }
    drop(held);
    let served = tokio::time::timeout(
        Duration::from_secs(20),
        get("busy", "/api/v1/logs?query=timeout&start=0&end=10"),
    )
    .await
    .unwrap();
    assert!(served.contains("upstream timeout"), "{served}");
}

/// A writer still buffers a block's rows for a moment after publishing it. A
/// reader that scans the block must not get them a second time.
#[cfg(test)]
#[tokio::test(flavor = "current_thread")]
async fn internal_buffer_leaves_out_rows_the_reader_already_scans() {
    use parqtel_query::remote::{RemoteBufferRequest, RemoteBufferRows, RemoteSignal};

    let mut config = temp_config();
    config.query.internal_auth_token = Some("s3cret".into());
    let state = setup_test_state_from(config).await;
    let buffer = state.inner.query_executor.memory_buffer();
    let log = parqtel_core::LogRecord::new(
        1_000,
        1_000,
        9,
        "INFO".into(),
        "x".into(),
        Default::default(),
        Default::default(),
        [0; 16],
        [0; 8],
        0,
        String::new(),
        String::new(),
    );
    let range = buffer.push_logs(&[log]).await.unwrap();
    buffer.hide_flushed_logs(&[range], "l.parquet".into()).await;
    let point = parqtel_core::DataPoint {
        timestamp_ns: 1_000,
        value: parqtel_core::MetricValue::Double(1.0),
        labels: Default::default(),
    };
    buffer.push_metrics_tagged("cpu", &[point], 0, 1).await;
    buffer.hide_flushed_metrics(&[(0, 1)], "m.parquet".into());
    let span = parqtel_core::Span {
        trace_id: [1; 16],
        span_id: [1; 8],
        parent_span_id: [0; 8],
        name: "s".into(),
        kind: 0,
        start_time_ns: 1_000,
        end_time_ns: 2_000,
        attributes: Default::default(),
        status: parqtel_core::SpanStatus {
            code: 0,
            message: String::new(),
        },
        events: Vec::new(),
        links: Vec::new(),
        flags: 0,
        trace_state: String::new(),
    };
    let range = buffer.push_spans(&[span]).await.unwrap();
    buffer
        .hide_flushed_spans(&[range], "t.parquet".into())
        .await;
    let app = build_router(state);

    // (listed, rows each signal returns)
    for (listed, want) in [
        (vec![], 1),
        (vec!["other.parquet"], 1),
        (vec!["l.parquet", "m.parquet", "t.parquet"], 0),
    ] {
        for signal in [
            RemoteSignal::Logs,
            RemoteSignal::Metrics,
            RemoteSignal::Traces,
        ] {
            let body = serde_json::to_vec(&RemoteBufferRequest {
                signal,
                metric: Some("cpu".into()),
                since_ns: 0,
                start_ns: 0,
                end_ns: 5_000,
                listed: listed.iter().map(|s| s.to_string()).collect(),
                limit: 100,
            })
            .unwrap();
            let request = Request::builder()
                .method("POST")
                .uri("/internal/v1/buffer")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::AUTHORIZATION, "Bearer s3cret")
                .body(Body::from(body))
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let rows: RemoteBufferRows = serde_json::from_slice(&body).unwrap();
            let got = rows.logs.len() + rows.points.len() + rows.spans.len();
            assert_eq!(got, want, "{signal:?} {listed:?}");
        }
    }
}

/// A block's attribute row lists answer `name:value` as reading its rows does:
/// the same records, newest first, and the same total.
#[tokio::test]
async fn attribute_lists_answer_like_a_scan() {
    let dir = tempfile::tempdir().unwrap();
    let state = setup_test_state_from(temp_config()).await;
    let mut writer = parqtel_ingest::writer::LogWriter::new(parqtel_core::config::LogBlockConfig {
        data_dir: dir.path().to_path_buf(),
        ..state.inner.config.logs.clone()
    });
    let labels =
        |pairs: &[(&str, &str)]| parqtel_core::LabelSet::try_from_iter(pairs.to_vec()).unwrap();
    for i in 0..6_000u64 {
        let route = ["/a", "/b", "/c"][(i % 3) as usize];
        let id = i.to_string();
        // Every seventh row holds "zone" in both places, with two values.
        let attributes = match i % 7 {
            0 => labels(&[("route", route), ("zone", "own"), ("id", &id)]),
            _ => labels(&[("route", route), ("id", &id)]),
        };
        let mut log = parqtel_core::LogRecord::new(
            (i as i64 + 1) * 1_000_000,
            (i as i64 + 1) * 1_000_000,
            if i % 5 == 0 { 17 } else { 9 },
            "INFO".into(),
            format!("record {i}"),
            attributes,
            labels(&[("zone", "shared"), ("service.name", "api")]),
            [0; 16],
            [0; 8],
            0,
            String::new(),
            String::new(),
        );
        log.trace_id[0] = (i % 4) as u8 + 1;
        assert!(writer.push(log).unwrap().is_none());
    }
    let block = writer.flush().unwrap();
    let list = parqtel_core::storage::attr_index::path_of(&block.path);
    assert!(list.exists());
    state
        .inner
        .query_executor
        .log_blocks()
        .write()
        .await
        .add(block);
    let app = build_router(state);
    let ask = |query: &'static str| {
        let app = app.clone();
        async move {
            let uri = format!(
                "/api/v1/logs?query={}&start=0&end=100&limit=5",
                query.replace(' ', "%20").replace('>', "%3E")
            );
            let request = Request::builder().uri(uri).body(Body::empty()).unwrap();
            let response = app.oneshot(request).await.unwrap();
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
            (
                body["data"]["logs"].clone(),
                body["data"]["total_matched"].clone(),
            )
        }
    };
    let queries = [
        "route:/b",
        "route:/b zone:shared",
        "zone:shared",
        "zone:own",
        "route:/a severity>=ERROR",
        "route:/a service:api",
        "route:/zzz",
        "nothing:here",
        "id:4321",
        "id:4321 route:/b",
        "attr.route:/c",
        "res.zone:shared route:/c",
        "route:/c record",
        "trace_id:02000000000000000000000000000000 route:/b",
    ];
    let mut with = Vec::new();
    for query in queries {
        with.push(ask(query).await);
    }
    assert_eq!(with[0].1, 2_000, "{}", with[0].0);
    assert!(with[3].1.as_u64() > Some(0));
    std::fs::remove_file(list).unwrap();
    for (query, expected) in queries.into_iter().zip(with) {
        assert_eq!(ask(query).await, expected, "{query}");
    }
}
