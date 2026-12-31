//! Fan-out to the writers' in-memory buffers.
//!
//! A sharded deployment gives the reader tier no ingest path: writers hold the
//! newest rows in memory until the next flush, and the reader sees only what
//! has landed in object storage. The reader therefore asks every writer for its
//! buffered rows, which is how the newest and latest-arriving rows are seen.
//!
//! The transport lives in `parqtel-server`; this module only defines the
//! request/response shape and the one hook the executor needs.

use std::future::Future;
use std::pin::Pin;

use parqtel_core::{DataPoint, Error, LogRecord, Span};
use serde::{Deserialize, Serialize};

/// Which signal a buffer query asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RemoteSignal {
    Metrics,
    Logs,
    Traces,
}

/// Rows a reader asks each writer for.
///
/// A writer answers with every buffered row in the window. A row leaves its
/// buffer once the block holding it is published, so age says nothing about
/// whether the reader already has it: late data is buffered next to new data.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RemoteBufferRequest {
    pub signal: RemoteSignal,
    /// Metric name for `Metrics`; ignored by the other signals.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metric: Option<String>,
    /// Always 0. Writers before 0.7 require the field and return only newer
    /// rows, so 0 gets every row from them during a rolling upgrade.
    #[serde(default)]
    pub since_ns: i64,
    pub start_ns: i64,
    pub end_ns: i64,
    /// File names of the blocks the query scans. A writer leaves out the rows
    /// those hold, which it still buffers for a moment after publishing them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub listed: Vec<String>,
    /// Upper bound on returned rows, so one writer cannot flood a reader.
    pub limit: usize,
}

/// Buffered rows returned by one writer.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct RemoteBufferRows {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub points: Vec<(String, DataPoint)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub logs: Vec<LogRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spans: Vec<Span>,
    /// The writer had more rows than the request's limit.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
    /// The writer's buffer dropped rows in the window that may be in no block yet.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub overflowed: bool,
    /// How long the writer keeps flushed rows; after a fan-out, the shortest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keeps_flushed_secs: Option<u64>,
    /// Writers that did not answer.
    #[serde(skip)]
    pub missing_writers: usize,
}

/// One writer's buffer query, boxed so the trait stays object-safe without an
/// async-trait dependency.
pub type RemoteFuture<'a> =
    Pin<Box<dyn Future<Output = Result<RemoteBufferRows, Error>> + Send + 'a>>;

/// Fetch hook the reader installs into the executor.
pub trait RemoteBuffer: Send + Sync {
    fn fetch(&self, request: RemoteBufferRequest) -> RemoteFuture<'_>;

    /// How long writers keep a flushed row. A reader whose catalog view is older
    /// may see such a row on neither side.
    fn max_view_age(&self) -> Option<std::time::Duration> {
        None
    }
}

/// Cap on rows one writer may return per request, the default row cap of the
/// largest block.
// shortcut: rows past this are left out of a reader's answer with only a log
// warning; push the query predicate to writers before raising block sizes past it.
pub const MAX_BUFFER_ROWS: usize = 1_000_000;
