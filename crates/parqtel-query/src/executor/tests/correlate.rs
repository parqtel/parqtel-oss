//! Correlation by service, pod and namespace.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use super::*;

#[tokio::test]
async fn test_correlation_with_service_name() {
    let (exec, _dir) = setup_with_data().await;
    let labels = LabelSet::try_from_iter(vec![("service_name", "web")]).unwrap();
    let res = exec
        .correlate("metric", 2000, labels, "log", 5000, 10)
        .await
        .unwrap();
    assert_eq!(res.correlation_dimension_used, "service_name");
}

#[tokio::test]
async fn test_correlation_pod_uid_dimension() {
    let (exec, _dir) = setup_with_data().await;
    let labels = LabelSet::try_from_iter(vec![("k8s_pod_uid", "uid-123")]).unwrap();
    let res = exec
        .correlate("metric", 2000, labels, "log", 5000, 10)
        .await
        .unwrap();
    assert_eq!(res.correlation_dimension_used, "k8s_pod_uid");
}

#[tokio::test]
async fn test_correlation_pod_namespace_dimension() {
    let (exec, _dir) = setup_with_data().await;
    let labels =
        LabelSet::try_from_iter(vec![("k8s_pod_name", "pod-1"), ("k8s_namespace", "prod")])
            .unwrap();
    let res = exec
        .correlate("metric", 2000, labels, "log", 5000, 10)
        .await
        .unwrap();
    assert_eq!(res.correlation_dimension_used, "k8s_pod_name+namespace");
}

#[tokio::test]
async fn test_correlation_namespace_only() {
    let (exec, _dir) = setup_with_data().await;
    let labels = LabelSet::try_from_iter(vec![("k8s_namespace", "prod")]).unwrap();
    let res = exec
        .correlate("metric", 2000, labels, "log", 5000, 10)
        .await
        .unwrap();
    assert_eq!(res.correlation_dimension_used, "k8s_namespace");
}

#[tokio::test]
async fn test_correlation_metric_target() {
    let (exec, _dir) = setup_with_data().await;
    let labels = LabelSet::try_from_iter(vec![("service_name", "web")]).unwrap();
    let res = exec
        .correlate("log", 2000, labels, "metric", 5000, 10)
        .await
        .unwrap();
    assert_eq!(res.correlation_dimension_used, "service_name");
}

#[tokio::test]
async fn test_empty_correlation_no_dimension() {
    let (exec, _dir) = setup_with_data().await;
    let labels = LabelSet::try_from_iter(vec![("random_key", "val")]).unwrap();
    let res = exec
        .correlate("metric", 2000, labels, "log", 5000, 10)
        .await
        .unwrap();
    assert_eq!(res.correlation_dimension_used, "none");
    assert!(res.correlated.is_empty());
}

/// OTLP data: dotted resource names, ids in their own columns, and a second
/// environment that runs a service of the same name.
async fn otlp_fixture() -> (QueryExecutor, tempfile::TempDir) {
    let (exec, dir) = setup_with_data().await;
    let log = |ts: i64, body: &str, env: &str, trace: u8| {
        parqtel_core::LogRecord::new(
            ts,
            ts,
            9,
            "INFO".into(),
            body.into(),
            LabelSet::default(),
            LabelSet::try_from_iter(vec![
                ("service.name", "api"),
                ("deployment.environment.name", env),
            ])
            .unwrap(),
            [trace; 16],
            [1; 8],
            0,
            String::new(),
            String::new(),
        )
    };
    exec.buffer
        .push_logs(&[
            log(9_000, "far before", "prod", 7),
            log(10_000, "near", "prod", 0),
            log(10_100, "other env", "staging", 0),
            log(12_000, "far after", "prod", 0),
        ])
        .await;
    (exec, dir)
}

fn bodies(res: &crate::models::CorrelationResult) -> Vec<&str> {
    res.correlated
        .iter()
        .filter_map(|e| e.record["body"].as_str())
        .collect()
}

#[tokio::test]
async fn correlates_by_trace_id_column() {
    let (exec, _dir) = otlp_fixture().await;
    let id = hex::encode([7u8; 16]);
    let labels = LabelSet::try_from_iter(vec![("trace_id", id.as_str())]).unwrap();
    let res = exec
        .correlate("traces", 10_000, labels, "logs", 5_000, 10)
        .await
        .unwrap();
    assert_eq!(bodies(&res), ["far before"]);
    assert!(!res.inferred);
}

#[tokio::test]
async fn inferred_correlation_keeps_environments_apart_and_the_nearest_rows() {
    let (exec, _dir) = otlp_fixture().await;
    let labels = LabelSet::try_from_iter(vec![
        ("service_name", "api"),
        ("environment", "ignored-when-otlp-name-is-given"),
        ("deployment.environment.name", "prod"),
    ])
    .unwrap();
    let res = exec
        .correlate("metrics", 10_000, labels, "logs", 5_000, 1)
        .await
        .unwrap();
    assert_eq!(bodies(&res), ["near"]);
    assert!(res.inferred && res.truncated);
}

#[tokio::test]
async fn unknown_target_signal_is_rejected() {
    let (exec, _dir) = otlp_fixture().await;
    let labels = LabelSet::try_from_iter(vec![("service_name", "api")]).unwrap();
    assert!(exec
        .correlate("metrics", 10_000, labels, "profiles", 5_000, 1)
        .await
        .is_err());
}

/// `limit` cannot make one request hold an unbounded number of records.
#[tokio::test]
async fn correlate_caps_the_limit() {
    let (exec, _dir) = otlp_fixture().await;
    let many: Vec<_> = (0..10_001)
        .map(|i| {
            parqtel_core::LogRecord::new(
                20_000 + i,
                20_000 + i,
                9,
                "INFO".into(),
                "x".into(),
                LabelSet::default(),
                LabelSet::default(),
                [3; 16],
                [1; 8],
                0,
                String::new(),
                String::new(),
            )
        })
        .collect();
    exec.buffer.push_logs(&many).await;
    let id = hex::encode([3u8; 16]);
    let labels = LabelSet::try_from_iter(vec![("trace_id", id.as_str())]).unwrap();
    let res = exec
        .correlate("traces", 20_000, labels, "logs", 1_000_000, usize::MAX)
        .await
        .unwrap();
    assert_eq!(res.correlated.len(), 10_000);
    assert!(res.truncated);
}
