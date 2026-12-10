//! Trace ingest: decode an OTLP span request, derive RED metrics, apply tail
//! sampling and rotate the kept spans into blocks.

use super::common::{
    check_json_body_size, decode_offloading, lock_rotator, IngestionStats, INDEX_DURABILITY_TIMEOUT,
};
use super::serial::TraceRotator;
use crate::decode::OtlpDecoder;
use crate::otel::collector::trace::v1::ExportTraceServiceRequest;
use bytes::Bytes;
use parqtel_core::storage::PendingIndex;
use parqtel_core::wal::WalWriter;
use parqtel_core::MemoryBuffer;
use parqtel_core::{
    BlockConfig, ContentionMetrics, Error, Metric, Result, SignalType, Span, TailSamplingConfig,
};
use prost::Message;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::{mpsc, Mutex, OwnedSemaphorePermit, Semaphore};

/// Spans whose derived RED batches may be queued or in ingestion at once. A
/// server span yields at most three points, so this bounds the held points.
pub(super) const RED_SPAN_BUDGET: usize = 262_144;

/// A derived RED batch. The memory budget it holds is released when the batch
/// is dropped, so the consumer keeps it until `ingest_metrics` has returned.
pub struct RedBatch {
    pub metrics: Vec<Metric>,
    _budget: OwnedSemaphorePermit,
}

/// Public service for ingesting OTLP traces.
pub struct TraceIngestionService {
    pub(super) rotator: Arc<Mutex<TraceRotator>>,
    wal_enabled: bool,
    stats: Arc<IngestionStats>,
    memory_buffer: Option<MemoryBuffer>,
    /// When set, span-metrics RED derivation sends metric batches here
    /// (consumed by a task that feeds the metrics ingestion service).
    span_metrics_tx: Option<mpsc::Sender<RedBatch>>,
    /// Spans whose RED batches are queued or being ingested. Bounds memory,
    /// which the slot count alone does not: one request can derive a huge batch.
    red_budget: Arc<Semaphore>,
    /// Tail-sampling policy; default (keep-all) short-circuits to zero cost.
    tail_sampling: TailSamplingConfig,
    contention: Option<Arc<ContentionMetrics>>,
    /// Block layout and index channel for startup recovery; the same values the
    /// rotator was built with, kept here so recovery never reaches into it.
    recovery_config: BlockConfig,
    recovery_index_tx: mpsc::UnboundedSender<PendingIndex>,
}

impl TraceIngestionService {
    pub fn new(config: BlockConfig, metadata_tx: mpsc::UnboundedSender<PendingIndex>) -> Self {
        Self::with_wal(config, metadata_tx, None)
    }

    /// Creates the service with an optional write-ahead log.
    pub fn with_wal(
        config: BlockConfig,
        metadata_tx: mpsc::UnboundedSender<PendingIndex>,
        wal: Option<WalWriter>,
    ) -> Self {
        let recovery_config = config.clone();
        let recovery_index_tx = metadata_tx.clone();
        let mut rotator = TraceRotator::new(config, metadata_tx);
        let wal_enabled = wal.is_some();
        if let Some(w) = wal {
            rotator = rotator.with_wal(w);
        }
        Self {
            rotator: Arc::new(Mutex::new(rotator)),
            wal_enabled,
            stats: Arc::new(IngestionStats::default()),
            memory_buffer: None,
            span_metrics_tx: None,
            red_budget: Arc::new(Semaphore::new(RED_SPAN_BUDGET)),
            tail_sampling: TailSamplingConfig::default(),
            contention: None,
            recovery_config,
            recovery_index_tx,
        }
    }

    /// Set the shared memory buffer for stream-queryable spans.
    ///
    /// The rotator gets a handle too: it feeds the buffer next to its writer and
    /// removes a block's spans once that block is durable.
    pub fn with_memory_buffer(mut self, buffer: MemoryBuffer) -> Self {
        // Builder-time, before the service is shared: the lock is uncontended.
        if let Ok(mut rotator) = self.rotator.try_lock() {
            rotator.set_buffer(Some(buffer.clone()));
        }
        self.memory_buffer = Some(buffer);
        self
    }

    /// Share lock-wait and flush counters with the `/metrics` renderer.
    pub fn with_contention(mut self, contention: Arc<ContentionMetrics>) -> Self {
        self.contention = Some(contention);
        self
    }

    /// Enable the span-metrics RED bridge: derived metrics
    /// (`traces_service_{requests,errors,duration_ms}_total`) are sent to
    /// this channel for ingestion as normal metrics.
    ///
    /// The channel bounds the batches in flight and a span budget bounds their
    /// memory. Both are reserved before a request is derived or accepted, and a
    /// full channel or an exhausted budget rejects the request
    /// with a retryable [`Error::Overloaded`] before anything is written.
    pub fn with_span_metrics(mut self, tx: mpsc::Sender<RedBatch>) -> Self {
        self.span_metrics_tx = Some(tx);
        self
    }

    /// Set the tail-sampling policy for traces.
    pub fn with_tail_sampling(mut self, policy: TailSamplingConfig) -> Self {
        self.tail_sampling = policy;
        self
    }

    pub async fn ingest_proto(&self, body: Bytes) -> Result<u64> {
        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        let spans = decode_offloading(move || {
            let req = ExportTraceServiceRequest::decode(body)
                .map_err(|e| Error::Validation(format!("Protobuf decode error: {e}")))?;
            OtlpDecoder::decode_traces(req)
        })
        .await
        .inspect_err(|_| {
            self.stats.failed_batches.fetch_add(1, Ordering::Relaxed);
        })?;
        self.ingest_spans(spans).await
    }

    /// Ingests a request a transport has already decoded (gRPC).
    pub async fn ingest_request(&self, request: ExportTraceServiceRequest) -> Result<u64> {
        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        let spans = decode_offloading(move || OtlpDecoder::decode_traces(request))
            .await
            .inspect_err(|_| {
                self.stats.failed_batches.fetch_add(1, Ordering::Relaxed);
            })?;
        self.ingest_spans(spans).await
    }

    pub async fn ingest_json(&self, body: Bytes) -> Result<u64> {
        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        let spans = decode_offloading(move || {
            check_json_body_size(&body)?;
            let json: serde_json::Value = serde_json::from_slice(&body)
                .map_err(|e| Error::Validation(format!("JSON parse error: {e}")))?;
            OtlpDecoder::decode_traces_json(json)
        })
        .await
        .inspect_err(|_| {
            self.stats.failed_batches.fetch_add(1, Ordering::Relaxed);
        })?;
        self.ingest_spans(spans).await
    }

    /// Ingests already-decoded spans.
    ///
    /// Public because WAL replay feeds recovered records back through exactly
    /// this path, so recovered telemetry is treated identically to live data.
    /// Writes one recovered span batch as one block and waits for its index
    /// receipt. Startup recovery only: no RED derivation, no tail sampling, and
    /// nothing is appended to the WAL. The caller may advance the checkpoint
    /// only on [`parqtel_core::storage::IndexReceipt::Durable`].
    pub async fn recover_spans(
        &self,
        spans: Vec<Span>,
        covers: (u64, u64),
    ) -> Result<parqtel_core::storage::IndexReceipt> {
        let meta =
            crate::writer::write_recovered_spans(self.recovery_config.clone(), spans, covers)?;
        let (pending, receipt) = PendingIndex::tracked(meta);
        self.recovery_index_tx
            .send(pending)
            .map_err(|_| Error::Internal("trace index task is not running".into()))?;
        match tokio::time::timeout(INDEX_DURABILITY_TIMEOUT, receipt).await {
            Ok(Ok(receipt)) => Ok(receipt),
            Ok(Err(_)) => Err(Error::Internal(
                "trace index task dropped the recovered block before it was persisted".into(),
            )),
            Err(_) => Err(Error::Internal(
                "timed out waiting for the recovered span block to become durable".into(),
            )),
        }
    }

    pub async fn ingest_spans(&self, spans: Vec<Span>) -> Result<u64> {
        let count = spans.len() as u64;
        // Span-metrics RED bridge: derive metrics from the FULL span set
        // (BEFORE tail sampling) so RED rates stay accurate while trace
        // storage is sampled. The slot is reserved first, so a saturated
        // bridge rejects the request while it can still be retried whole; the
        // derived batch is handed over only once the spans are accepted.
        let red = match self.span_metrics_tx {
            Some(ref tx) => match tx.try_reserve() {
                Ok(permit) => {
                    // A request larger than the whole budget is charged the
                    // budget, so it can still pass when nothing else is held.
                    let weight = spans.len().clamp(1, RED_SPAN_BUDGET) as u32;
                    let Ok(budget) = self.red_budget.clone().try_acquire_many_owned(weight) else {
                        return Err(Error::Overloaded(
                            "span-metrics memory budget is exhausted; retry shortly".into(),
                        ));
                    };
                    let derived = crate::span_metrics::derive_span_metrics(&spans);
                    Some((permit, derived, budget))
                }
                Err(mpsc::error::TrySendError::Full(())) => {
                    return Err(Error::Overloaded(
                        "span-metrics queue is full; retry shortly".into(),
                    ));
                }
                // The consumer is gone (shutdown): RED is best-effort.
                Err(mpsc::error::TrySendError::Closed(())) => None,
            },
            None => None,
        };
        // Tail sampling: decide which traces to persist.
        let (spans, dropped) = crate::tail_sampling::sample_spans(&self.tail_sampling, spans);
        if dropped > 0 {
            self.stats
                .dropped_spans
                .fetch_add(dropped, Ordering::Relaxed);
        }
        // Framing the WAL records is the CPU-heavy half of logging them and
        // needs no lock; the rotator then writes the whole request in one go.
        let wal_records = if self.wal_enabled {
            let mut bytes = Vec::with_capacity(spans.len() * 512);
            for span in &spans {
                parqtel_core::wal::encode_record_into(span, &mut bytes)?;
            }
            Some(bytes)
        } else {
            None
        };
        let contention = self.contention.clone();
        let mut rotator =
            lock_rotator(&self.rotator, SignalType::Traces, contention.as_deref()).await;
        // The rotator also makes the spans queryable (memory buffer) as it
        // accepts them.
        let mut flushed = rotator
            .push_batch(spans, wal_records, contention.as_ref())
            .await?;
        // Accepted: only now does the reserved slot carry the derived batch.
        if let Some((permit, metrics, _budget)) = red {
            if !metrics.is_empty() {
                permit.send(RedBatch { metrics, _budget });
            }
        }
        if rotator.check_and_flush(contention.as_ref()).await? {
            flushed = true;
        }
        drop(rotator);
        self.stats
            .ingested_points
            .fetch_add(count, Ordering::Relaxed);
        tracing::debug!(
            signal = "traces",
            ingested = count,
            flushed = flushed,
            "traces ingestion complete"
        );
        Ok(count)
    }

    /// Checks for duration-based flush; returns `true` when a flush started.
    /// The spans leave the memory buffer when their block is durable.
    pub async fn check_and_flush(&self) -> Result<bool> {
        let contention = self.contention.clone();
        lock_rotator(&self.rotator, SignalType::Traces, contention.as_deref())
            .await
            .check_and_flush(contention.as_ref())
            .await
    }

    pub async fn shutdown(&self) -> Result<()> {
        let contention = self.contention.clone();
        let mut rotator =
            lock_rotator(&self.rotator, SignalType::Traces, contention.as_deref()).await;
        let _ = rotator.flush(contention.as_ref()).await;
        Ok(())
    }

    pub fn stats(&self) -> (u64, u64, u64) {
        (
            self.stats.total_batches.load(Ordering::Relaxed),
            self.stats.failed_batches.load(Ordering::Relaxed),
            self.stats.ingested_points.load(Ordering::Relaxed),
        )
    }
}
