//! Metric ingest: decode an OTLP metric request, buffer its points and hand
//! them to the sharded rotator; also derives the RED series for server spans.

use super::common::{
    check_json_body_size, decode_offloading, IngestionStats, INDEX_DURABILITY_TIMEOUT,
};
use super::rotator::BlockRotator;
use crate::decode::OtlpDecoder;
use crate::exemplars::{self, ExemplarStore};
use crate::otel::collector::metrics::v1::ExportMetricsServiceRequest;
use crate::series_limit::SeriesLimiter;
use bytes::Bytes;
use parqtel_core::storage::PendingIndex;
use parqtel_core::wal::WalWriter;
use parqtel_core::MemoryBuffer;
use parqtel_core::{BlockConfig, ContentionMetrics, DataPoint, Error, Metric, Result};
use prost::Message;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Public service for ingesting OTLP metrics.
pub struct IngestionService {
    rotator: Arc<BlockRotator>,
    stats: Arc<IngestionStats>,
    memory_buffer: Option<MemoryBuffer>,
    contention: Option<Arc<ContentionMetrics>>,
    series_limiter: Arc<SeriesLimiter>,
    /// Whether explicit-bucket histograms also get classic `_bucket`/`_sum`/`_count` series.
    classic_histogram_series: bool,
    exemplars: Option<Arc<ExemplarStore>>,
    delta: tokio::sync::Mutex<super::delta::DeltaState>,
    /// Block layout and index channel for startup recovery; the same values the
    /// rotator was built with, kept here so recovery never reaches into it.
    recovery_config: BlockConfig,
    recovery_index_tx: mpsc::UnboundedSender<PendingIndex>,
}

/// A malformed exemplar costs the request its exemplars, never its points.
fn or_none(found: Result<Vec<exemplars::Exemplar>>) -> Vec<exemplars::Exemplar> {
    found.unwrap_or_else(|e| {
        tracing::warn!("exemplars ignored: {e}");
        Vec::new()
    })
}

fn decode_request(
    request: ExportMetricsServiceRequest,
    keep_exemplars: bool,
    classic: bool,
) -> Result<Decoded> {
    let found = if keep_exemplars {
        or_none(exemplars::from_proto(&request, classic))
    } else {
        Vec::new()
    };
    let delta = crate::decode::delta_metrics(&request);
    Ok((OtlpDecoder::decode_metrics(request)?, delta, found))
}

/// The metrics of a request, which of them are delta, and its exemplars.
type Decoded = (Vec<Metric>, Vec<usize>, Vec<exemplars::Exemplar>);

/// The points of `metric` as the memory buffer should hold them: each carrying
/// the resource's `service.name` unless the point has its own.
///
/// Label sets are shared by many points, so the labels with `service.name`
/// added are built once per distinct set rather than once per point.
fn buffer_points(metric: &Metric) -> Vec<DataPoint> {
    let Some(svc) = metric.resource_attributes.get("service.name") else {
        return metric.data_points.clone();
    };
    let mut resolved: std::collections::HashMap<parqtel_core::LabelSet, parqtel_core::LabelSet> =
        std::collections::HashMap::new();
    metric
        .data_points
        .iter()
        .map(|dp| {
            let labels = match resolved.get(&dp.labels) {
                Some(l) => l.clone(),
                None => {
                    let l = if dp.labels.get("service.name").is_some() {
                        dp.labels.clone()
                    } else {
                        parqtel_core::LabelInterner::global().intern_with(
                            &dp.labels,
                            "service.name",
                            svc,
                        )
                    };
                    resolved.insert(dp.labels.clone(), l.clone());
                    l
                }
            };
            DataPoint {
                timestamp_ns: dp.timestamp_ns,
                value: dp.value.clone(),
                labels,
            }
        })
        .collect()
}

impl IngestionService {
    pub fn new(config: BlockConfig, metadata_tx: mpsc::UnboundedSender<PendingIndex>) -> Self {
        Self::with_shards(config, metadata_tx, 1, None)
    }

    /// Creates a service whose rotator uses `shards` writer shards, with an
    /// optional write-ahead log.
    ///
    /// See [`BlockRotator`] for why the shards are merged into one block
    /// rather than each producing their own.
    pub fn with_shards(
        config: BlockConfig,
        metadata_tx: mpsc::UnboundedSender<PendingIndex>,
        shards: usize,
        wal: Option<WalWriter>,
    ) -> Self {
        let recovery_config = config.clone();
        let recovery_index_tx = metadata_tx.clone();
        let mut rotator = BlockRotator::with_shards(config, metadata_tx, shards);
        if let Some(wal) = wal {
            rotator = rotator.with_wal(wal);
        }
        Self {
            rotator: Arc::new(rotator),
            stats: Arc::new(IngestionStats::default()),
            memory_buffer: None,
            contention: None,
            series_limiter: Arc::new(SeriesLimiter::new(0)),
            classic_histogram_series: true,
            exemplars: None,
            delta: Default::default(),
            recovery_config,
            recovery_index_tx,
        }
    }

    /// Writes one recovered metrics frame as one block and waits for its index
    /// receipt. Startup recovery only; see [`recover_span`] on the log service
    /// for the contract: nothing is appended to the WAL, and the caller may
    /// advance the checkpoint only on [`IndexReceipt::Durable`].
    pub async fn recover_frame(
        &self,
        metrics: Vec<Metric>,
        covers: (u64, u64),
    ) -> Result<parqtel_core::storage::IndexReceipt> {
        let meta =
            crate::writer::write_recovered_metrics(self.recovery_config.clone(), metrics, covers)?;
        let (pending, receipt) = parqtel_core::storage::PendingIndex::tracked(meta);
        self.recovery_index_tx
            .send(pending)
            .map_err(|_| Error::Internal("metrics index task is not running".into()))?;
        match tokio::time::timeout(INDEX_DURABILITY_TIMEOUT, receipt).await {
            Ok(Ok(receipt)) => Ok(receipt),
            Ok(Err(_)) => Err(Error::Internal(
                "metrics index task dropped the recovered block before it was persisted".into(),
            )),
            Err(_) => Err(Error::Internal(
                "timed out waiting for the recovered metrics block to become durable".into(),
            )),
        }
    }

    /// Number of writer shards in use.
    pub fn rotator_shards(&self) -> usize {
        self.rotator.shard_count()
    }

    /// Set the shared memory buffer for stream-queryable data.
    ///
    /// The rotator gets a handle too: with a background flush worker it must
    /// drain the buffer when a block becomes *durable*, which is long after
    /// this request returns.
    pub fn with_memory_buffer(mut self, buffer: MemoryBuffer) -> Self {
        self.rotator.set_buffer(Some(buffer.clone()));
        self.memory_buffer = Some(buffer);
        self
    }

    /// Registers every flushed block in `ledger` for forwarding; see [`BlockRotator::set_ledger`].
    pub fn with_forward_ledger(
        self,
        ledger: parqtel_core::storage::forward_ledger::ForwardLedger,
    ) -> Self {
        self.rotator.set_ledger(Some(ledger));
        self
    }

    /// Share lock-wait and flush counters with the `/metrics` renderer.
    pub fn with_contention(mut self, contention: Arc<ContentionMetrics>) -> Self {
        self.contention = Some(contention);
        self
    }

    /// Cap distinct series per metric. `0` disables the cap.
    pub fn with_series_limit(mut self, limit: usize) -> Self {
        self.series_limiter = Arc::new(SeriesLimiter::new(limit));
        self
    }

    /// Whether explicit-bucket histograms also get classic `_bucket`/`_sum`/`_count` series (default on).
    pub fn with_classic_histogram_series(mut self, enabled: bool) -> Self {
        self.classic_histogram_series = enabled;
        self
    }

    /// Keeps the exemplars of OTLP requests in `store`.
    pub fn with_exemplars(mut self, store: Arc<ExemplarStore>) -> Self {
        self.exemplars = Some(store);
        self
    }

    pub fn exemplars(&self) -> Option<&ExemplarStore> {
        self.exemplars.as_deref()
    }

    /// Stores what an accepted request linked. The points are already in, so a
    /// failure here is logged rather than making the sender repeat them.
    fn keep_exemplars(&self, found: Vec<exemplars::Exemplar>) {
        if let Some(store) = &self.exemplars {
            if !found.is_empty() {
                if let Err(e) = store.add(found) {
                    tracing::warn!("exemplars not stored: {e}");
                }
            }
        }
    }

    /// Prometheus text for per-metric series rejections.
    pub fn render_series_metrics(&self) -> String {
        self.series_limiter.render_metrics()
    }

    /// Starts the background flush worker.
    ///
    /// `max_in_flight` bounds concurrent encodes; when the queue is full a flush
    /// encodes inline instead, so backpressure degrades to the previous
    /// synchronous behaviour rather than growing a backlog.
    pub fn start_flush_worker(&self, max_in_flight: usize) {
        self.rotator.start_flush_worker(max_in_flight);
    }

    /// Schedules a flush without stopping the worker, so a test can observe the
    /// window between a flush being scheduled and its block becoming durable.
    pub async fn schedule_flush_for_test(&self) -> Result<bool> {
        let contention = self.contention.clone();
        self.rotator.flush(contention).await?;
        Ok(true)
    }

    pub async fn ingest_proto(&self, body: Bytes) -> Result<u64> {
        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        let (keep, classic) = (self.exemplars.is_some(), self.classic_histogram_series);
        let decoded = decode_offloading(move || {
            let req = ExportMetricsServiceRequest::decode(body)
                .map_err(|e| Error::Validation(format!("Protobuf decode error: {e}")))?;
            decode_request(req, keep, classic)
        })
        .await;
        self.accept(decoded).await
    }

    /// Ingests a request a transport has already decoded (gRPC), skipping the
    /// encode and decode a byte-oriented entry point would need.
    pub async fn ingest_request(&self, request: ExportMetricsServiceRequest) -> Result<u64> {
        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        let (keep, classic) = (self.exemplars.is_some(), self.classic_histogram_series);
        let decoded = decode_offloading(move || decode_request(request, keep, classic)).await;
        self.accept(decoded).await
    }

    async fn accept(&self, decoded: Result<Decoded>) -> Result<u64> {
        let (mut metrics, delta, found) = decoded.inspect_err(|_| {
            self.stats.failed_batches.fetch_add(1, Ordering::Relaxed);
        })?;
        // shortcut: delta batches are stored one at a time. The lock is held
        // until the batch is in, so taking a failed one back out cannot remove
        // another's increments.
        let mut undo = super::delta::Undo::new();
        let mut state = match delta.is_empty() {
            true => None,
            false => Some(self.delta.lock().await),
        };
        if let Some(state) = state.as_mut() {
            for i in delta {
                if let Some(metric) = metrics.get_mut(i) {
                    state.accumulate(metric, &mut undo);
                }
            }
        }
        let count = match self.process_metrics(metrics).await {
            Ok(count) => count,
            Err(e) => {
                if let Some(state) = state.as_mut() {
                    state.undo(undo);
                }
                return Err(e);
            }
        };
        drop(state);
        self.keep_exemplars(found);
        Ok(count)
    }

    /// Ingest already-decoded metrics directly (used by the span-metrics
    /// RED bridge, which derives metrics from trace spans).
    pub async fn ingest_metrics(&self, metrics: Vec<Metric>) -> Result<u64> {
        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        self.process_metrics(metrics).await
    }

    /// As [`Self::ingest_metrics`], but a batch that the series cap would only
    /// partly admit is refused whole, before anything is written.
    ///
    /// For callers whose progress advances on success, such as the recording
    /// rules: `Ok` means every point was accepted. A failure after admission
    /// (a WAL append, say) can still leave the earlier metrics of the batch
    /// stored, so a retry may store them again; this is at-least-once.
    pub async fn ingest_metrics_all_or_nothing(&self, metrics: Vec<Metric>) -> Result<u64> {
        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        if let Err(rejected) = self.series_limiter.admit_all(&metrics) {
            self.stats.failed_batches.fetch_add(1, Ordering::Relaxed);
            return Err(Error::Overloaded(format!(
                "series cap reached: {rejected} points not admitted, batch refused"
            )));
        }
        self.process_metrics(metrics).await
    }

    pub async fn ingest_json(&self, body: Bytes) -> Result<u64> {
        self.stats.total_batches.fetch_add(1, Ordering::Relaxed);
        let (keep, classic) = (self.exemplars.is_some(), self.classic_histogram_series);
        let decoded = decode_offloading(move || {
            check_json_body_size(&body)?;
            let json: serde_json::Value = serde_json::from_slice(&body)
                .map_err(|e| Error::Validation(format!("JSON parse error: {e}")))?;
            let found = if keep {
                or_none(exemplars::from_json(&json, classic))
            } else {
                Vec::new()
            };
            let (metrics, delta) = crate::decode::decode_metrics_json_flagged(json)?;
            Ok((metrics, delta, found))
        })
        .await;
        self.accept(decoded).await
    }

    async fn process_metrics(&self, metrics: Vec<Metric>) -> Result<u64> {
        let metrics = crate::decode::expand_summaries(metrics);
        let metrics = if self.classic_histogram_series {
            crate::decode::with_classic_series(metrics)
        } else {
            metrics
        };
        let mut count = 0;
        let contention = self.contention.clone();
        for mut m in metrics {
            let rejected = self.series_limiter.admit(&mut m);
            if rejected > 0 {
                tracing::warn!(metric = %m.name, rejected, "series cap reached");
            }
            if m.data_points.is_empty() {
                continue;
            }
            count += m.data_points.len() as u64;
            // The memory buffer copy carries `service.name` from the resource
            // attributes, so label matchers behave the same before and after a
            // flush. It is placed by the rotator, inside the shard lock, to keep
            // buffer order identical to writer order. The rotator measures its
            // own per-shard lock wait.
            let buffered = self.memory_buffer.as_ref().map(|_| buffer_points(&m));
            self.rotator
                .push_buffered(m, buffered, contention.clone())
                .await?;
        }
        // Duration-based rotation. Whatever a flush covers leaves the buffer
        // when its block is durable, not here.
        // The points are stored by now, so a failed flush must not fail the
        // request: the client would send them again.
        if let Err(e) = self.rotator.check_and_flush(contention.clone()).await {
            tracing::warn!(error = %e, "metrics flush failed; the batch is stored");
        }
        self.stats
            .ingested_points
            .fetch_add(count, Ordering::Relaxed);
        tracing::debug!(
            signal = "metrics",
            ingested = count,
            "metrics ingestion complete"
        );
        Ok(count)
    }

    /// Checks for duration-based flush; returns `true` when a flush happened
    /// (the shared memory buffer is drained so flushed rows aren't double-read).
    pub async fn check_and_flush(&self) -> Result<bool> {
        let contention = self.contention.clone();
        self.rotator.check_and_flush(contention).await
    }

    pub async fn shutdown(&self) -> Result<()> {
        let contention = self.contention.clone();
        let _ = self.rotator.flush(contention.clone()).await;
        // Stops the worker after it drains, so every scheduled block is written
        // and its WAL position committed before we exit.
        self.rotator.stop_flush_worker().await;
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
