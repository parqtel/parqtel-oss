//! Server-sent-events live log tail over the in-memory buffer.
//!
//! Polls the buffer rather than introducing a second publication path; the
//! buffer already holds exactly the rows that arrived since the last flush.

use crate::state::AppState;
use async_stream::stream;
use axum::{
    extract::{Query, State},
    response::sse::{Event, KeepAlive, Sse},
};
use futures::Stream;
use parqtel_core::text::{fold_case, CiNeedle};
use parqtel_core::LogRecord;
use serde::Deserialize;
use std::convert::Infallible;
use std::time::Duration;

#[derive(Debug, Deserialize)]
pub struct TailParams {
    pub service_name: Option<String>,
    pub body_contains: Option<String>,
    pub limit: Option<usize>,
}

pub async fn tail_logs(
    State(state): State<AppState>,
    Query(params): Query<TailParams>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    // The tail polls this node's buffer, which stays empty on a reader.
    state
        .inner
        .query_executor
        .mark_without_writers("the live tail");
    let limit = params.limit.unwrap_or(100).clamp(1, 1000);
    // Ignores case, as `/api/v1/logs` does.
    let needle = params
        .body_contains
        .as_deref()
        .map(|n| CiNeedle::new(&fold_case(n)));
    let stream = stream! {
        let mut last_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(last_ns);
            let logs = state
                .inner
                .query_executor
                .memory_buffer()
                .scan_logs(last_ns.saturating_add(1), now_ns)
                .await;
            last_ns = now_ns;
            let mut sent = 0usize;
            for log in logs {
                if sent >= limit {
                    break;
                }
                if !tail_matches(&log, params.service_name.as_deref(), needle.as_ref()) {
                    continue;
                }
                if let Ok(json) = serde_json::to_string(&log) {
                    sent += 1;
                    yield Ok(Event::default().event("log").data(json));
                }
            }
        }
    };
    Sse::new(stream).keep_alive(KeepAlive::default())
}

fn tail_matches(log: &LogRecord, service: Option<&str>, needle: Option<&CiNeedle>) -> bool {
    let wanted = service.is_none_or(|service| {
        log.resource_attributes
            .get("service.name")
            .or_else(|| log.attributes.get("service.name"))
            .unwrap_or("")
            == service
    });
    wanted && needle.is_none_or(|needle| needle.is_in(&log.body))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use parqtel_core::LabelSet;

    #[test]
    fn the_body_match_ignores_case_and_the_service_match_does_not() {
        let log = LogRecord::new(
            1,
            1,
            9,
            "INFO".into(),
            "Upstream TIMEOUT in Straße".into(),
            LabelSet::try_from_iter(Vec::<(&str, &str)>::new()).unwrap(),
            LabelSet::try_from_iter(vec![("service.name", "Web")]).unwrap(),
            [0; 16],
            [0; 8],
            0,
            "".into(),
            "".into(),
        );
        let needle = |n: &str| CiNeedle::new(&fold_case(n));
        assert!(tail_matches(&log, None, Some(&needle("timeout"))));
        assert!(tail_matches(&log, Some("Web"), Some(&needle("STRAẞE"))));
        assert!(!tail_matches(&log, None, Some(&needle("refused"))));
        assert!(!tail_matches(&log, Some("web"), None));
    }
}
