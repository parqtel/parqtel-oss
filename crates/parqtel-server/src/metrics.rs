use parqtel_core::{BlockIndex, BlockIndexStore, ContentionMetrics, Histogram, SignalType};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::RwLock;

/// Log and trace block indexes, in that order.
pub type SignalIndexes = (Arc<RwLock<BlockIndex>>, Arc<RwLock<BlockIndex>>);

/// Internal metrics for self-observability.
pub struct ServerMetrics {
    pub ingested_points: AtomicU64,
    pub ingest_errors: AtomicU64,
    pub ingest_rejected: AtomicU64,
    pub batches_received: AtomicU64,
    pub queries_executed: AtomicU64,
    pub query_errors: AtomicU64,
    /// Alert evaluations that ran without some rows.
    pub alert_evals_incomplete: AtomicU64,
    pub query_duration_ms: Mutex<Histogram>,
    /// Live per-signal ingestion rates (metrics samples / log records /
    /// spans) — 1-second buckets over a 15-minute window.
    pub rates: RatesSnapshot,
    /// Lock-wait and flush-shape counters, shared with the ingestion services
    /// and the block-index tasks.
    pub contention: Arc<ContentionMetrics>,
    /// Index sidecar stores for metrics, logs and traces, so `/metrics` can
    /// report sidecar size and block counts without reading the files.
    pub index_stores: [Arc<BlockIndexStore>; 3],
    /// Log and trace block indexes; the metrics index is passed to `render`.
    signal_indexes: Option<SignalIndexes>,
    /// Alertmanager routing and notification delivery metrics.
    pub routing_metrics: Arc<parqtel_alert::dispatcher::metrics::RoutingMetrics>,
    /// Process RSS in bytes, sampled by the background tick rather than read
    /// from `/proc` on every `/metrics` scrape.
    process_rss_bytes: AtomicU64,
}

impl Default for ServerMetrics {
    fn default() -> Self {
        Self {
            ingested_points: AtomicU64::new(0),
            ingest_errors: AtomicU64::new(0),
            ingest_rejected: AtomicU64::new(0),
            batches_received: AtomicU64::new(0),
            queries_executed: AtomicU64::new(0),
            query_errors: AtomicU64::new(0),
            alert_evals_incomplete: AtomicU64::new(0),
            query_duration_ms: Mutex::new(Histogram::new(vec![
                1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0,
            ])),
            rates: RatesSnapshot::default(),
            contention: Arc::new(ContentionMetrics::new()),
            index_stores: std::array::from_fn(|_| {
                Arc::new(BlockIndexStore::at_path(std::path::PathBuf::from(
                    "index.json",
                )))
            }),
            signal_indexes: None,
            routing_metrics: Arc::new(parqtel_alert::dispatcher::metrics::RoutingMetrics::new()),
            process_rss_bytes: AtomicU64::new(0),
        }
    }
}

impl ServerMetrics {
    /// Builds metrics backed by an existing [`ContentionMetrics`], so the
    /// ingestion services and `/metrics` report the same counters.
    pub fn with_contention(contention: Arc<ContentionMetrics>) -> Self {
        Self {
            contention,
            ..Self::default()
        }
    }

    pub fn with_routing_metrics(
        mut self,
        routing_metrics: Arc<parqtel_alert::dispatcher::metrics::RoutingMetrics>,
    ) -> Self {
        self.routing_metrics = routing_metrics;
        self
    }

    /// Attaches the log and trace indexes so block and backlog gauges cover every signal.
    pub fn with_signal_indexes(mut self, indexes: SignalIndexes) -> Self {
        self.signal_indexes = Some(indexes);
        self
    }

    /// Attaches the index sidecar stores so `/metrics` can report sidecar
    /// size and per-signal block counts.
    ///
    /// Index size is the number that predicts "disk full in N days" and it is
    /// invisible without this: nothing else reports how large the sidecar has
    /// grown with the retention window.
    pub fn with_index_stores(mut self, stores: [Arc<BlockIndexStore>; 3]) -> Self {
        self.index_stores = stores;
        self
    }

    /// Count an ingest request rejected by the concurrency guard.
    pub fn record_ingest_rejected(&self) {
        self.ingest_rejected.fetch_add(1, Ordering::Relaxed);
    }

    /// Samples process memory and caches it for [`Self::render`].
    ///
    /// Called from the background tick: reading `/proc/self/status` is a
    /// blocking syscall, and doing it per Prometheus scrape put file I/O on
    /// the request path for a gauge that changes slowly.
    pub fn refresh_process_memory(&self) {
        self.process_rss_bytes
            .store(read_rss_bytes(), Ordering::Relaxed);
    }

    /// Last sampled process RSS in bytes (0 until the first sample).
    pub fn process_rss_bytes(&self) -> u64 {
        self.process_rss_bytes.load(Ordering::Relaxed)
    }
}

/// Number of 1-second rate buckets kept per signal (15 minutes).
pub const RATE_WINDOW_BUCKETS: usize = 900;

/// Rolling per-signal ingest-rate wheel: one slot per 1-second epoch
/// bucket. Each slot is a single packed atomic — high 32 bits hold the
/// epoch second, low 32 bits the count — so a slot overwrites itself when
/// its second comes around again and **no ticker task or background
/// rotation is needed**. Ingest threads only pay one CAS; readers get an
/// exact trailing-window sum with no locks.
struct RateWheel {
    slots: Vec<AtomicU64>,
}

/// Pack (epoch_sec, count) into one word. Count saturates at u32::MAX
/// items/sec per signal — far beyond any real ingest rate.
#[inline]
fn pack(sec: u64, count: u64) -> u64 {
    (sec << 32) | (count.min(u32::MAX as u64))
}

#[inline]
fn slot_index(sec: u64) -> usize {
    (sec % RATE_WINDOW_BUCKETS as u64) as usize
}

impl Default for RateWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl RateWheel {
    fn new() -> Self {
        Self {
            slots: (0..RATE_WINDOW_BUCKETS)
                .map(|_| AtomicU64::new(0))
                .collect(),
        }
    }

    /// Add `n` items ingested during epoch second `sec`.
    fn record(&self, n: u64, sec: u64) {
        if n == 0 {
            return;
        }
        let slot = &self.slots[slot_index(sec)];
        let mut cur = slot.load(Ordering::Relaxed);
        loop {
            let (stamp, count) = (cur >> 32, cur & 0xFFFF_FFFF);
            let next = if stamp == sec {
                // Same second — bump the count in place.
                pack(sec, count.saturating_add(n))
            } else {
                // New second claims the slot (any old second's data is by
                // construction ≥ RATE_WINDOW_SECS old and already expired).
                pack(sec, n)
            };
            match slot.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Sum counts for the inclusive second range [start, end] (end <
    /// start → 0). Slots whose stamp falls outside the range are skipped,
    /// which is how old data expires.
    fn sum_range(&self, start: u64, end: u64) -> u64 {
        if end < start {
            return 0;
        }
        // Span can be up to the window size; walk by epoch second so each
        // slot is visited at most once.
        let mut sum = 0u64;
        let mut t = start;
        while t <= end {
            let v = self.slots[slot_index(t)].load(Ordering::Relaxed);
            if v >> 32 == t {
                sum += v & 0xFFFF_FFFF;
            }
            t += 1;
        }
        sum
    }

    /// Seconds since the newest non-zero bucket, searching back at most
    /// the whole window. 0 = ingesting right now (or in this second).
    fn gap_secs(&self, now: u64) -> u64 {
        for back in 0..=RATE_WINDOW_BUCKETS as u64 {
            let t = now.saturating_sub(back);
            let v = self.slots[slot_index(t)].load(Ordering::Relaxed);
            if v >> 32 == t && v & 0xFFFF_FFFF > 0 {
                return back;
            }
            if t == 0 {
                break;
            }
        }
        // Nothing in the entire window: report full-window silence. Use
        // RATE_WINDOW_BUCKETS so "gap == window" reads as "no data for
        // 15m", never an unbounded value.
        RATE_WINDOW_BUCKETS as u64
    }
}

/// Live ingestion rates for one signal, as rendered for API/UI.
#[derive(Debug, Clone, Copy, serde::Serialize)]
pub struct SignalRates {
    /// Items ingested in the last complete 1s bucket.
    pub current_per_sec: u64,
    /// Items/sec averaged over the trailing 60 complete seconds.
    pub avg_60s: f64,
    /// Items/sec averaged over the trailing 5 minutes.
    pub avg_5m: f64,
    /// Items/sec averaged over the trailing 15 minutes.
    pub avg_15m: f64,
    /// Wire payload bytes/sec averaged over the trailing 60 complete
    /// seconds. Shows protocol-level ingest pressure (big batches
    /// vs many small ones).
    pub bytes_per_sec: f64,
    /// Seconds since the last non-zero ingest bucket (capped at the
    /// 900s window; 0 = active right now).
    pub gap_secs: u64,
    /// Total items recorded since process start.
    pub total: u64,
}

/// Per-signal rate wheels + totals, shared between ingest handlers, the
/// gRPC service, and the API handlers. Lock-free; hot path is one CAS.
pub struct RatesSnapshot {
    metrics: RateWheel,
    logs: RateWheel,
    spans: RateWheel,
    bytes_metrics: RateWheel,
    bytes_logs: RateWheel,
    bytes_spans: RateWheel,
    total_metrics: AtomicU64,
    total_logs: AtomicU64,
    total_spans: AtomicU64,
    total_bytes_metrics: AtomicU64,
    total_bytes_logs: AtomicU64,
    total_bytes_spans: AtomicU64,
}

impl Default for RatesSnapshot {
    fn default() -> Self {
        Self {
            metrics: RateWheel::new(),
            logs: RateWheel::new(),
            spans: RateWheel::new(),
            bytes_metrics: RateWheel::new(),
            bytes_logs: RateWheel::new(),
            bytes_spans: RateWheel::new(),
            total_metrics: AtomicU64::new(0),
            total_logs: AtomicU64::new(0),
            total_spans: AtomicU64::new(0),
            total_bytes_metrics: AtomicU64::new(0),
            total_bytes_logs: AtomicU64::new(0),
            total_bytes_spans: AtomicU64::new(0),
        }
    }
}

impl RatesSnapshot {
    /// Record `n` metric samples ingested now from a wire payload of
    /// `bytes` bytes.
    pub fn record_metrics(&self, n: u64, bytes: u64) {
        self.total_metrics.fetch_add(n, Ordering::Relaxed);
        self.total_bytes_metrics.fetch_add(bytes, Ordering::Relaxed);
        let now = now_secs();
        self.metrics.record(n, now);
        self.bytes_metrics.record(bytes, now);
    }

    /// Record `n` log records ingested now from a wire payload of `bytes`
    /// bytes.
    pub fn record_logs(&self, n: u64, bytes: u64) {
        self.total_logs.fetch_add(n, Ordering::Relaxed);
        self.total_bytes_logs.fetch_add(bytes, Ordering::Relaxed);
        let now = now_secs();
        self.logs.record(n, now);
        self.bytes_logs.record(bytes, now);
    }

    /// Record `n` trace spans ingested now from a wire payload of `bytes`
    /// bytes.
    pub fn record_spans(&self, n: u64, bytes: u64) {
        self.total_spans.fetch_add(n, Ordering::Relaxed);
        self.total_bytes_spans.fetch_add(bytes, Ordering::Relaxed);
        let now = now_secs();
        self.spans.record(n, now);
        self.bytes_spans.record(bytes, now);
    }

    /// Render the live rates for all three signals, as of `now`.
    pub fn snapshot(&self, now: u64) -> [SignalRates; 3] {
        [
            self.one(&self.metrics, &self.bytes_metrics, &self.total_metrics, now),
            self.one(&self.logs, &self.bytes_logs, &self.total_logs, now),
            self.one(&self.spans, &self.bytes_spans, &self.total_spans, now),
        ]
    }

    /// Per-second counts for the `secs` most recent seconds (including the
    /// current, still-filling one), oldest first (zeros where nothing
    /// arrived). Clamped to the window size. Powers the live-rate
    /// sparklines in the UI overview.
    pub fn history(&self, secs: usize, now: u64) -> [Vec<u64>; 3] {
        let secs = secs.clamp(1, RATE_WINDOW_BUCKETS) as u64;
        let end = now;
        let start = end.saturating_sub(secs - 1);
        let series = |w: &RateWheel| -> Vec<u64> {
            (start..=end)
                .map(|t| {
                    let v = w.slots[slot_index(t)].load(Ordering::Relaxed);
                    if v >> 32 == t {
                        v & 0xFFFF_FFFF
                    } else {
                        0
                    }
                })
                .collect()
        };
        [
            series(&self.metrics),
            series(&self.logs),
            series(&self.spans),
        ]
    }

    fn one(
        &self,
        wheel: &RateWheel,
        bytes_wheel: &RateWheel,
        total: &AtomicU64,
        now: u64,
    ) -> SignalRates {
        let last_complete = now.saturating_sub(1);
        let avg = |secs: u64| -> f64 {
            // Average over complete seconds only; early in the process's
            // life the window is clamped to what exists.
            let start = last_complete.saturating_sub(secs - 1);
            let span = last_complete.saturating_sub(start) + 1;
            wheel.sum_range(start, last_complete) as f64 / span as f64
        };
        let bytes_start = last_complete.saturating_sub(59);
        let bytes_span = last_complete.saturating_sub(bytes_start) + 1;
        SignalRates {
            current_per_sec: wheel.sum_range(last_complete, last_complete),
            avg_60s: avg(60),
            avg_5m: avg(300),
            avg_15m: avg(900),
            bytes_per_sec: bytes_wheel.sum_range(bytes_start, last_complete) as f64
                / bytes_span as f64,
            gap_secs: wheel.gap_secs(now),
            total: total.load(Ordering::Relaxed),
        }
    }
}

pub fn now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

impl ServerMetrics {
    #[cfg(test)]
    pub async fn render(&self, index: &Arc<RwLock<BlockIndex>>) -> String {
        self.render_with_replica(index, "").await
    }

    pub async fn render_with_replica(
        &self,
        index: &Arc<RwLock<BlockIndex>>,
        replica_id: &str,
    ) -> String {
        let mut out = String::new();

        let idx = index.read().await;

        out.push_str("# HELP parqtel_build_info Parqtel build and replica information\n");
        out.push_str("# TYPE parqtel_build_info gauge\n");
        out.push_str(&format!(
            "parqtel_build_info{{replica=\"{}\"}} 1\n",
            escape_prometheus_label_value(replica_id)
        ));

        out.push_str("# HELP parqtel_ingested_points_total Total data points ingested\n");
        out.push_str("# TYPE parqtel_ingested_points_total counter\n");
        out.push_str(&format!(
            "parqtel_ingested_points_total {}\n",
            self.ingested_points.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP parqtel_ingest_errors_total Total ingestion errors\n");
        out.push_str("# TYPE parqtel_ingest_errors_total counter\n");
        out.push_str(&format!(
            "parqtel_ingest_errors_total {}\n",
            self.ingest_errors.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP parqtel_ingest_rejected_total Ingest requests rejected by the concurrency guard\n");
        out.push_str("# TYPE parqtel_ingest_rejected_total counter\n");
        out.push_str(&format!(
            "parqtel_ingest_rejected_total {}\n",
            self.ingest_rejected.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP parqtel_batches_received_total Total OTLP batches received\n");
        out.push_str("# TYPE parqtel_batches_received_total counter\n");
        out.push_str(&format!(
            "parqtel_batches_received_total {}\n",
            self.batches_received.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP parqtel_queries_executed_total Total queries executed\n");
        out.push_str("# TYPE parqtel_queries_executed_total counter\n");
        out.push_str(&format!(
            "parqtel_queries_executed_total {}\n",
            self.queries_executed.load(Ordering::Relaxed)
        ));

        out.push_str(
            "# HELP parqtel_alert_evals_incomplete_total Alert evaluations missing some rows\n",
        );
        out.push_str("# TYPE parqtel_alert_evals_incomplete_total counter\n");
        out.push_str(&format!(
            "parqtel_alert_evals_incomplete_total {}\n",
            self.alert_evals_incomplete.load(Ordering::Relaxed)
        ));
        out.push_str("# HELP parqtel_query_errors_total Total query errors\n");
        out.push_str("# TYPE parqtel_query_errors_total counter\n");
        out.push_str(&format!(
            "parqtel_query_errors_total {}\n",
            self.query_errors.load(Ordering::Relaxed)
        ));

        out.push_str("# HELP parqtel_query_duration_ms Query duration in milliseconds\n");
        out.push_str("# TYPE parqtel_query_duration_ms histogram\n");
        if let Ok(guard) = self.query_duration_ms.lock() {
            out.push_str(&guard.render("parqtel_query_duration_ms", ""));
        }

        out.push_str("# HELP parqtel_storage_blocks Total number of data blocks on disk\n");
        out.push_str("# TYPE parqtel_storage_blocks gauge\n");
        out.push_str(&format!("parqtel_storage_blocks {}\n", idx.total_blocks()));

        out.push_str("# HELP parqtel_storage_bytes Total size of all data blocks in bytes\n");
        out.push_str("# TYPE parqtel_storage_bytes gauge\n");
        out.push_str(&format!("parqtel_storage_bytes {}\n", idx.total_bytes()));

        // Per-signal block counts. Logs and traces report 0 until their indexes are attached.
        let (log_blocks, trace_blocks) = match &self.signal_indexes {
            Some((logs, traces)) => (
                logs.read().await.total_blocks(),
                traces.read().await.total_blocks(),
            ),
            None => (0, 0),
        };
        out.push_str("# HELP parqtel_block_index_blocks Blocks in the in-memory block index\n");
        out.push_str("# TYPE parqtel_block_index_blocks gauge\n");
        for (signal, count) in [
            ("metrics", idx.total_blocks()),
            ("logs", log_blocks),
            ("traces", trace_blocks),
        ] {
            out.push_str(&format!(
                "parqtel_block_index_blocks{{signal=\"{signal}\"}} {count}\n"
            ));
        }

        out.push_str("# HELP parqtel_compaction_backlog_blocks Metric blocks by compaction level (l0 = unmerged ingest flush). Logs and traces backlog is not measured\n");
        out.push_str("# TYPE parqtel_compaction_backlog_blocks gauge\n");
        // Every metric level prints on every scrape, zero included, so an alert
        // on `l0 > N` does not see the series vanish when L0 drains.
        let mut level_counts: std::collections::BTreeMap<&'static str, u64> =
            parqtel_core::SCAN_BLOCK_LEVELS
                .iter()
                .filter(|level| !matches!(**level, "logs" | "traces" | "other"))
                .map(|level| (*level, 0))
                .collect();
        let mut oldest_l0_start_ns: Option<i64> = None;
        for block in &idx.blocks {
            let level = parqtel_core::block_level(&block.path);
            if level == "l0" {
                oldest_l0_start_ns = Some(match oldest_l0_start_ns {
                    Some(prev) => prev.min(block.start_timestamp_ns),
                    None => block.start_timestamp_ns,
                });
            }
            if let Some(count) = level_counts.get_mut(level) {
                *count += 1;
            }
        }
        for (level, count) in &level_counts {
            out.push_str(&format!(
                "parqtel_compaction_backlog_blocks{{signal=\"metrics\",level=\"{level}\"}} {count}\n"
            ));
        }
        out.push_str("# HELP parqtel_compaction_oldest_uncompacted_seconds Age of the oldest unmerged L0 block, 0 when none (metrics only; logs and traces have no compaction levels)\n");
        out.push_str("# TYPE parqtel_compaction_oldest_uncompacted_seconds gauge\n");
        let oldest_age = oldest_l0_start_ns.map_or(0, |start| {
            let now_ns =
                i64::try_from(now_secs().saturating_mul(1_000_000_000)).unwrap_or(i64::MAX);
            now_ns.saturating_sub(start).max(0) / 1_000_000_000
        });
        out.push_str(&format!(
            "parqtel_compaction_oldest_uncompacted_seconds{{signal=\"metrics\"}} {oldest_age}\n"
        ));
        let io = parqtel_core::storage::object_io::snapshot();
        out.push_str("# HELP parqtel_object_store_get_requests_total Whole-object GETs issued for block cache fills\n");
        out.push_str("# TYPE parqtel_object_store_get_requests_total counter\n");
        out.push_str(&format!(
            "parqtel_object_store_get_requests_total{{kind=\"block\"}} {}
parqtel_object_store_get_requests_total{{kind=\"catalog\"}} {}
",
            io.get_requests, io.catalog_reads
        ));
        out.push_str("# HELP parqtel_object_store_get_bytes_total Bytes read from the object store by cache fills\n");
        out.push_str("# TYPE parqtel_object_store_get_bytes_total counter\n");
        out.push_str(&format!(
            "parqtel_object_store_get_bytes_total {}\n",
            io.get_bytes
        ));
        out.push_str(
            "# HELP parqtel_object_store_put_requests_total Object PUTs for published blocks\n",
        );
        out.push_str("# TYPE parqtel_object_store_put_requests_total counter\n");
        out.push_str(&format!(
            "parqtel_object_store_put_requests_total {}\n",
            io.put_requests
        ));
        out.push_str("# HELP parqtel_object_store_put_bytes_total Bytes written to the object store by block publishes\n");
        out.push_str("# TYPE parqtel_object_store_put_bytes_total counter\n");
        out.push_str(&format!(
            "parqtel_object_store_put_bytes_total {}\n",
            io.put_bytes
        ));
        out.push_str("# HELP parqtel_catalog_manifest_bytes Size of the most recently read catalog manifest\n");
        out.push_str("# TYPE parqtel_catalog_manifest_bytes gauge\n");
        out.push_str(&format!(
            "parqtel_catalog_manifest_bytes {}\n",
            io.catalog_manifest_bytes
        ));
        out.push_str("# HELP parqtel_catalog_reads_total Catalog manifest reads\n");
        out.push_str("# TYPE parqtel_catalog_reads_total counter\n");
        out.push_str(&format!(
            "parqtel_catalog_reads_total {}\n",
            io.catalog_reads
        ));
        out.push_str("# HELP parqtel_catalog_not_modified_total Conditional manifest reads answered unchanged, with no body\n");
        out.push_str("# TYPE parqtel_catalog_not_modified_total counter\n");
        out.push_str(&format!(
            "parqtel_catalog_not_modified_total {}\n",
            io.catalog_not_modified
        ));
        out.push_str(
            "# HELP parqtel_catalog_publish_retries_total Refused conditional creates while appending catalog deltas\n",
        );
        out.push_str("# TYPE parqtel_catalog_publish_retries_total counter\n");
        out.push_str(&format!(
            "parqtel_catalog_publish_retries_total {}\n",
            io.catalog_publish_retries
        ));
        out.push_str(
            "# HELP parqtel_catalog_fold_retries_total Catalog snapshot swaps a fold lost to another folder\n",
        );
        out.push_str("# TYPE parqtel_catalog_fold_retries_total counter\n");
        out.push_str(&format!(
            "parqtel_catalog_fold_retries_total {}\n",
            io.catalog_fold_retries
        ));
        out.push_str("# HELP parqtel_catalog_sync_seconds Seconds spent reading the catalog manifest during sync\n");
        out.push_str("# TYPE parqtel_catalog_sync_seconds counter\n");
        out.push_str(&format!(
            "parqtel_catalog_sync_seconds {:.9}\n",
            io.catalog_sync_seconds
        ));
        out.push_str("# HELP parqtel_catalog_syncs_total Catalog manifest reads during sync\n");
        out.push_str("# TYPE parqtel_catalog_syncs_total counter\n");
        out.push_str(&format!(
            "parqtel_catalog_syncs_total {}\n",
            io.catalog_syncs
        ));
        out.push_str("# HELP parqtel_storage_rows Total number of data points stored\n");
        out.push_str("# TYPE parqtel_storage_rows gauge\n");
        out.push_str(&format!("parqtel_storage_rows {}\n", idx.total_rows()));

        out.push_str("# HELP parqtel_process_rss_bytes Process RSS memory in bytes\n");
        out.push_str("# TYPE parqtel_process_rss_bytes gauge\n");
        out.push_str(&format!(
            "parqtel_process_rss_bytes {}\n",
            self.process_rss_bytes()
        ));

        let scans = parqtel_core::Scanner::scan_metrics_snapshot();
        out.push_str("# HELP parqtel_scan_slots_in_use Process-wide block scan slots in use\n");
        out.push_str("# TYPE parqtel_scan_slots_in_use gauge\n");
        out.push_str(&format!(
            "parqtel_scan_slots_in_use {}\n",
            scans.active_slots
        ));
        out.push_str("# HELP parqtel_scan_slots_limit Process-wide block scan slot limit\n");
        out.push_str("# TYPE parqtel_scan_slots_limit gauge\n");
        out.push_str(&format!("parqtel_scan_slots_limit {}\n", scans.slot_limit));
        out.push_str("# HELP parqtel_scan_background_slots_in_use Dedicated alert-evaluation scan slots in use\n");
        out.push_str("# TYPE parqtel_scan_background_slots_in_use gauge\n");
        out.push_str(&format!(
            "parqtel_scan_background_slots_in_use {}\n",
            scans.background_active_slots
        ));
        out.push_str("# HELP parqtel_scan_background_slots_limit Dedicated alert-evaluation scan slot limit\n");
        out.push_str("# TYPE parqtel_scan_background_slots_limit gauge\n");
        out.push_str(&format!(
            "parqtel_scan_background_slots_limit {}\n",
            scans.background_slot_limit
        ));
        out.push_str("# HELP parqtel_scan_low_priority_skips_total Background work deferred while the process scan budget was full\n");
        out.push_str("# TYPE parqtel_scan_low_priority_skips_total counter\n");
        out.push_str(&format!(
            "parqtel_scan_low_priority_skips_total {}\n",
            scans.low_priority_skips
        ));
        out.push_str("# HELP parqtel_scan_admission_wait_seconds_total Time block scans waited for admission\n");
        out.push_str("# TYPE parqtel_scan_admission_wait_seconds_total counter\n");
        out.push_str(&format!(
            "parqtel_scan_admission_wait_seconds_total {:.9}\n",
            scans.admission_wait_ns as f64 / 1_000_000_000.0
        ));
        out.push_str("# HELP parqtel_scan_blocks_total Blocks scanned across all signals\n");
        out.push_str("# TYPE parqtel_scan_blocks_total counter\n");
        out.push_str(&format!("parqtel_scan_blocks_total {}\n", scans.blocks));
        out.push_str("# HELP parqtel_scan_footer_cache_hits_total Cached block footers used\n");
        out.push_str("# TYPE parqtel_scan_footer_cache_hits_total counter\n");
        out.push_str(&format!(
            "parqtel_scan_footer_cache_hits_total {}\n",
            scans.footer_cache_hits
        ));
        out.push_str("# HELP parqtel_scan_footer_cache_misses_total Block footer cache misses\n");
        out.push_str("# TYPE parqtel_scan_footer_cache_misses_total counter\n");
        out.push_str(&format!(
            "parqtel_scan_footer_cache_misses_total {}\n",
            scans.footer_cache_misses
        ));
        out.push_str("# HELP parqtel_scan_footer_cache_bytes Estimated bytes held by the block footer cache\n");
        out.push_str("# TYPE parqtel_scan_footer_cache_bytes gauge\n");
        out.push_str(&format!(
            "parqtel_scan_footer_cache_bytes {}\n",
            scans.footer_cache_bytes
        ));
        out.push_str("# HELP parqtel_scan_index_cache_bytes Estimated bytes held by the parsed block index cache\n");
        out.push_str("# TYPE parqtel_scan_index_cache_bytes gauge\n");
        out.push_str(&format!(
            "parqtel_scan_index_cache_bytes {}\n",
            scans.index_cache_bytes
        ));
        out.push_str("# HELP parqtel_scan_footer_load_seconds_total Time spent loading block footers and indexes\n");
        out.push_str("# TYPE parqtel_scan_footer_load_seconds_total counter\n");
        out.push_str(&format!(
            "parqtel_scan_footer_load_seconds_total {:.9}\n",
            scans.footer_load_ns as f64 / 1_000_000_000.0
        ));
        out.push_str(
            "# HELP parqtel_scan_index_estimated_bytes_total Estimated index bytes loaded\n",
        );
        out.push_str("# TYPE parqtel_scan_index_estimated_bytes_total counter\n");
        out.push_str(&format!(
            "parqtel_scan_index_estimated_bytes_total {}\n",
            scans.index_estimated_bytes
        ));
        out.push_str("# HELP parqtel_scan_blocks_by_level_total Blocks scanned by block level\n");
        out.push_str("# TYPE parqtel_scan_blocks_by_level_total counter\n");
        out.push_str("# HELP parqtel_scan_footer_cache_hits_by_level_total Cached block footers used by block level\n");
        out.push_str("# TYPE parqtel_scan_footer_cache_hits_by_level_total counter\n");
        out.push_str("# HELP parqtel_scan_footer_cache_misses_by_level_total Block footer cache misses by block level\n");
        out.push_str("# TYPE parqtel_scan_footer_cache_misses_by_level_total counter\n");
        out.push_str("# HELP parqtel_scan_footer_load_seconds_by_level_total Time spent loading block footers and indexes by block level\n");
        out.push_str("# TYPE parqtel_scan_footer_load_seconds_by_level_total counter\n");
        out.push_str("# HELP parqtel_scan_index_estimated_bytes_by_level_total Estimated index bytes loaded by block level\n");
        out.push_str("# TYPE parqtel_scan_index_estimated_bytes_by_level_total counter\n");
        for (i, level) in parqtel_core::ScanMetricsSnapshot::BLOCK_LEVELS
            .iter()
            .enumerate()
        {
            out.push_str(&format!(
                "parqtel_scan_blocks_by_level_total{{level=\"{level}\"}} {}\n",
                scans.blocks_by_level[i]
            ));
            out.push_str(&format!(
                "parqtel_scan_footer_cache_hits_by_level_total{{level=\"{level}\"}} {}\n",
                scans.footer_cache_hits_by_level[i]
            ));
            out.push_str(&format!(
                "parqtel_scan_footer_cache_misses_by_level_total{{level=\"{level}\"}} {}\n",
                scans.footer_cache_misses_by_level[i]
            ));
            out.push_str(&format!(
                "parqtel_scan_footer_load_seconds_by_level_total{{level=\"{level}\"}} {:.9}\n",
                scans.footer_load_ns_by_level[i] as f64 / 1_000_000_000.0
            ));
            out.push_str(&format!(
                "parqtel_scan_index_estimated_bytes_by_level_total{{level=\"{level}\"}} {}\n",
                scans.index_estimated_bytes_by_level[i]
            ));
        }
        let rollups = parqtel_core::rollup_metrics_snapshot();
        out.push_str("# HELP parqtel_rollup_windows_built_total Rollup windows built, by tier\n");
        out.push_str("# TYPE parqtel_rollup_windows_built_total counter\n");
        out.push_str("# HELP parqtel_rollup_deferred_total Rollup builds that failed or found no free compaction slot, by tier\n");
        out.push_str("# TYPE parqtel_rollup_deferred_total counter\n");
        out.push_str("# HELP parqtel_rollup_backlog_age_seconds Age of the oldest settled window not yet built, by tier\n");
        out.push_str("# TYPE parqtel_rollup_backlog_age_seconds gauge\n");
        out.push_str("# HELP parqtel_rollup_bytes Bytes of rollup blocks on disk, by tier\n");
        out.push_str("# TYPE parqtel_rollup_bytes gauge\n");
        out.push_str("# HELP parqtel_rollup_queries_total Queries that read a rollup tier\n");
        out.push_str("# TYPE parqtel_rollup_queries_total counter\n");
        out.push_str(
            "# HELP parqtel_rollup_rows_read_total Bucket rows read by queries, by tier\n",
        );
        out.push_str("# TYPE parqtel_rollup_rows_read_total counter\n");
        for (i, tier) in parqtel_core::storage::Tier::NAMES.iter().enumerate() {
            out.push_str(&format!(
                "parqtel_rollup_windows_built_total{{tier=\"{tier}\"}} {}\n\
                 parqtel_rollup_deferred_total{{tier=\"{tier}\"}} {}\n\
                 parqtel_rollup_backlog_age_seconds{{tier=\"{tier}\"}} {}\n\
                 parqtel_rollup_bytes{{tier=\"{tier}\"}} {}\n\
                 parqtel_rollup_queries_total{{tier=\"{tier}\"}} {}\n\
                 parqtel_rollup_rows_read_total{{tier=\"{tier}\"}} {}\n",
                rollups.windows_built[i],
                rollups.windows_deferred[i],
                rollups.backlog_age_secs[i],
                rollups.bytes[i],
                rollups.queries[i],
                rollups.rows_read[i]
            ));
        }
        out.push_str("# HELP parqtel_scan_rows_considered_total Metric rows read from blocks\n");
        out.push_str("# TYPE parqtel_scan_rows_considered_total counter\n");
        out.push_str(&format!(
            "parqtel_scan_rows_considered_total {}\n",
            scans.rows_considered
        ));
        out.push_str("# HELP parqtel_scan_rows_returned_total Rows retained by block scans\n");
        out.push_str("# TYPE parqtel_scan_rows_returned_total counter\n");
        out.push_str(&format!(
            "parqtel_scan_rows_returned_total {}\n",
            scans.rows_returned
        ));

        let now = now_secs();
        let [metrics, logs, spans] = self.rates.snapshot(now);
        out.push_str("# HELP parqtel_ingest_rate_per_sec Items ingested per second (last complete 1s bucket)\n");
        out.push_str("# TYPE parqtel_ingest_rate_per_sec gauge\n");
        out.push_str(&format!(
            "parqtel_ingest_rate_per_sec{{signal=\"metrics\"}} {}\n",
            metrics.current_per_sec
        ));
        out.push_str(&format!(
            "parqtel_ingest_rate_per_sec{{signal=\"logs\"}} {}\n",
            logs.current_per_sec
        ));
        out.push_str(&format!(
            "parqtel_ingest_rate_per_sec{{signal=\"traces\"}} {}\n",
            spans.current_per_sec
        ));

        out.push_str("# HELP parqtel_ingest_rate_avg_60s Items/sec averaged over the last 60s\n");
        out.push_str("# TYPE parqtel_ingest_rate_avg_60s gauge\n");
        for (name, r) in [("metrics", metrics), ("logs", logs), ("traces", spans)] {
            out.push_str(&format!(
                "parqtel_ingest_rate_avg_60s{{signal=\"{name}\"}} {}\n",
                r.avg_60s
            ));
        }

        out.push_str(
            "# HELP parqtel_ingest_gap_secs Seconds since the last ingested item (capped at 900)\n",
        );
        out.push_str("# TYPE parqtel_ingest_gap_secs gauge\n");
        for (name, r) in [("metrics", metrics), ("logs", logs), ("traces", spans)] {
            out.push_str(&format!(
                "parqtel_ingest_gap_secs{{signal=\"{name}\"}} {}\n",
                r.gap_secs
            ));
        }

        out.push_str(
            "# HELP parqtel_ingest_bytes_per_sec Wire payload bytes/sec ingested over the last 60s\n",
        );
        out.push_str("# TYPE parqtel_ingest_bytes_per_sec gauge\n");
        for (name, r) in [("metrics", metrics), ("logs", logs), ("traces", spans)] {
            out.push_str(&format!(
                "parqtel_ingest_bytes_per_sec{{signal=\"{name}\"}} {}\n",
                r.bytes_per_sec
            ));
        }

        out.push_str(
            "# HELP parqtel_ingested_items_total Items ingested per signal since process start\n",
        );
        out.push_str("# TYPE parqtel_ingested_items_total counter\n");
        for (name, r) in [("metrics", metrics), ("logs", logs), ("traces", spans)] {
            out.push_str(&format!(
                "parqtel_ingested_items_total{{signal=\"{name}\"}} {}\n",
                r.total
            ));
        }

        out.push_str(
            "# HELP parqtel_index_sidecar_bytes Size of the block-index sidecar on disk\n",
        );
        out.push_str("# TYPE parqtel_index_sidecar_bytes gauge\n");
        for (i, signal) in SignalType::ALL.iter().enumerate() {
            out.push_str(&format!(
                "parqtel_index_sidecar_bytes{{signal=\"{}\"}} {}\n",
                signal.as_str(),
                self.index_stores[i].size_bytes()
            ));
        }

        out.push_str("# HELP parqtel_label_values_bytes Size of the per-signal label-value dictionary on disk\n");
        out.push_str("# TYPE parqtel_label_values_bytes gauge\n");
        for (i, signal) in SignalType::ALL.iter().enumerate() {
            out.push_str(&format!(
                "parqtel_label_values_bytes{{signal=\"{}\"}} {}\n",
                signal.as_str(),
                self.index_stores[i].label_values_size_bytes()
            ));
        }

        out.push_str("# HELP parqtel_index_pending_writes Index sidecars with unwritten changes\n");
        out.push_str("# TYPE parqtel_index_pending_writes gauge\n");
        for (i, signal) in SignalType::ALL.iter().enumerate() {
            out.push_str(&format!(
                "parqtel_index_pending_writes{{signal=\"{}\"}} {}\n",
                signal.as_str(),
                i32::from(self.index_stores[i].is_dirty())
            ));
        }

        // Lock waits, flush shape and index contention.
        out.push_str(&self.contention.render());

        // Alertmanager routing & notification delivery metrics.
        out.push_str(&self.routing_metrics.render_prometheus());

        out
    }
}

fn escape_prometheus_label_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Reads VmRSS from `/proc/self/status`. Returns 0 on non-Linux or when the
/// field cannot be parsed, which renders as a zero gauge rather than a gap.
fn read_rss_bytes() -> u64 {
    #[cfg(target_os = "linux")]
    {
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    if let Some(kb) = rest
                        .split_whitespace()
                        .next()
                        .and_then(|v| v.parse::<u64>().ok())
                    {
                        return kb.saturating_mul(1024);
                    }
                }
            }
        }
    }
    0
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    #[allow(unused_imports)]
    use parqtel_core::SignalType;
    use std::sync::atomic::Ordering;
    use tempfile::tempdir;

    #[test]
    fn test_histogram_new() {
        let h = Histogram::new(vec![1.0, 5.0, 10.0]);
        let rendered = h.render("test", "");
        assert!(rendered.contains("test_bucket{le=\"1\"} 0"));
        assert!(rendered.contains("test_bucket{le=\"+Inf\"} 0"));
        assert!(rendered.contains("test_sum 0"));
        assert!(rendered.contains("test_count 0"));
    }

    #[test]
    fn test_server_metrics_default() {
        let m = ServerMetrics::default();
        assert_eq!(m.ingested_points.load(Ordering::Relaxed), 0);
        assert_eq!(m.queries_executed.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn test_render_metrics() {
        let dir = tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        let metrics = ServerMetrics::default();
        metrics.ingested_points.store(100, Ordering::Relaxed);
        metrics.batches_received.store(5, Ordering::Relaxed);

        let output = metrics.render(&index).await;
        assert!(output.contains("parqtel_ingested_points_total 100"));
        assert!(output.contains("parqtel_batches_received_total 5"));
        assert!(output.contains("parqtel_storage_blocks 0"));
        assert!(output.contains("parqtel_process_rss_bytes"));
        assert!(output.contains("parqtel_scan_slots_in_use"));
        assert!(output.contains("parqtel_scan_footer_cache_misses_total"));
        assert!(output.contains("parqtel_scan_footer_cache_bytes"));
        assert!(output.contains("parqtel_scan_index_cache_bytes"));
        assert!(output.contains("parqtel_scan_index_estimated_bytes_total"));
        assert!(output.contains("parqtel_ingest_rate_per_sec{signal=\"metrics\"}"));
        assert!(output.contains("parqtel_ingest_gap_secs{signal=\"traces\"}"));
        assert!(output.contains("parqtel_ingested_items_total{signal=\"logs\"}"));
        assert!(output.contains("parqtel_build_info{replica=\"\"} 1"));
    }

    #[tokio::test]
    async fn test_render_reports_log_and_trace_block_counts() {
        let dir = tempdir().unwrap();
        let block = |name: &str, signal_type: SignalType| parqtel_core::BlockMetadata {
            path: dir.path().join(name),
            start_timestamp_ns: 0,
            end_timestamp_ns: 1,
            row_count: 0,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        };
        let mut logs = BlockIndex::new(dir.path());
        logs.add(block("logs_a.parquet", SignalType::Logs));
        logs.add(block("logs_b.parquet", SignalType::Logs));
        let mut traces = BlockIndex::new(dir.path());
        traces.add(block("traces_a.parquet", SignalType::Traces));
        let metrics = ServerMetrics::default()
            .with_signal_indexes((Arc::new(RwLock::new(logs)), Arc::new(RwLock::new(traces))));
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        let output = metrics.render(&index).await;

        assert!(output.contains("parqtel_block_index_blocks{signal=\"logs\"} 2"));
        assert!(output.contains("parqtel_block_index_blocks{signal=\"traces\"} 1"));
        assert!(output.contains("parqtel_block_index_blocks{signal=\"metrics\"} 0"));
        // Logs and traces have no compaction levels, so no backlog series.
        assert!(!output.contains("parqtel_compaction_backlog_blocks{signal=\"logs\""));
        assert!(!output.contains("parqtel_compaction_backlog_blocks{signal=\"traces\""));
        assert!(output.contains("parqtel_object_store_get_requests_total{kind=\"block\"}"));
    }

    #[tokio::test]
    async fn test_render_reports_compaction_levels_including_zero_counts() {
        let dir = tempdir().unwrap();
        let mut idx = BlockIndex::new(dir.path());
        let block = |name: &str, start_ns: i64| parqtel_core::BlockMetadata {
            path: dir.path().join(name),
            start_timestamp_ns: start_ns,
            end_timestamp_ns: start_ns + 1,
            row_count: 0,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        };
        // Start one hour ago so the age is clearly non-zero.
        let one_hour_ago_ns =
            i64::try_from(now_secs().saturating_sub(3600)).unwrap() * 1_000_000_000;
        idx.add(block("m_l0_a.parquet", one_hour_ago_ns));
        idx.add(block("m_l1_b.parquet", one_hour_ago_ns));
        let index = Arc::new(RwLock::new(idx));
        let metrics = ServerMetrics::default();
        let output = metrics.render(&index).await;

        assert!(
            output.contains("parqtel_compaction_backlog_blocks{signal=\"metrics\",level=\"l0\"} 1")
        );
        assert!(
            output.contains("parqtel_compaction_backlog_blocks{signal=\"metrics\",level=\"l1\"} 1")
        );
        // Levels with no blocks still print, as zero, so alerts do not lose the series.
        assert!(
            output.contains("parqtel_compaction_backlog_blocks{signal=\"metrics\",level=\"l2\"} 0")
        );
        assert!(output.contains(
            "parqtel_compaction_backlog_blocks{signal=\"metrics\",level=\"normalized\"} 0"
        ));
        assert!(!output
            .contains("parqtel_compaction_backlog_blocks{signal=\"metrics\",level=\"logs\"}"));
        assert!(!output
            .contains("parqtel_compaction_backlog_blocks{signal=\"metrics\",level=\"traces\"}"));
        let age_line = output
            .lines()
            .find(|l| {
                l.starts_with("parqtel_compaction_oldest_uncompacted_seconds{signal=\"metrics\"} ")
            })
            .expect("age gauge present");
        let age: u64 = age_line.rsplit(' ').next().unwrap().parse().unwrap();
        assert!(
            age >= 3500,
            "oldest L0 age should be about one hour, got {age}"
        );
    }

    #[tokio::test]
    async fn test_render_includes_scan_level_series_after_blocks_are_scanned() {
        let dir = tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        let block = |name: &str| parqtel_core::BlockMetadata {
            path: dir.path().join(name),
            start_timestamp_ns: 0,
            end_timestamp_ns: 1,
            row_count: 0,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: SignalType::Metrics,
            wal_range: None,
            services: None,
            log_counts: None,
            source_crc: None,
        };
        let before = parqtel_core::Scanner::scan_metrics_snapshot();
        parqtel_core::Scanner::scan(
            vec![block("m_l0_metrics.parquet"), block("m_l1_metrics.parquet")],
            "test".into(),
            0,
            1,
            None,
        )
        .await
        .unwrap();

        let output = ServerMetrics::default().render(&index).await;
        for (i, level) in ["l0", "l1"].iter().enumerate() {
            let prefix = format!("parqtel_scan_blocks_by_level_total{{level=\"{level}\"}} ");
            let value = output
                .lines()
                .find_map(|line| line.strip_prefix(&prefix))
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!(value > before.blocks_by_level[i]);
        }
        assert!(output.contains("parqtel_scan_footer_cache_hits_by_level_total{level=\"l0\"}"));
        assert!(output.contains("parqtel_scan_footer_cache_misses_by_level_total{level=\"l1\"}"));
        assert!(output.contains("parqtel_scan_footer_load_seconds_by_level_total{level=\"l0\"}"));
        assert!(output.contains("parqtel_scan_index_estimated_bytes_by_level_total{level=\"l1\"}"));
    }

    #[tokio::test]
    async fn build_info_escapes_replica_label() {
        let dir = tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        let output = ServerMetrics::default()
            .render_with_replica(&index, "pod\\\"name\nline")
            .await;

        assert!(output.contains("parqtel_build_info{replica=\"pod\\\\\\\"name\\nline\"} 1"));
        assert_eq!(output.matches("replica=").count(), 1);
    }

    /// `/metrics` must not read `/proc` — the gauge is sampled by the
    /// background tick so a scrape is not a blocking syscall on the request
    /// path. Before the first sample it renders 0, not a gap.
    #[tokio::test]
    async fn test_render_does_not_sample_process_memory() {
        let dir = tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        let metrics = ServerMetrics::default();
        assert_eq!(metrics.process_rss_bytes(), 0, "no sample taken yet");

        let before = metrics.render(&index).await;
        assert!(before.contains("parqtel_process_rss_bytes 0\n"));
        assert_eq!(
            metrics.process_rss_bytes(),
            0,
            "rendering must not populate the cached gauge"
        );

        metrics.refresh_process_memory();
        // On Linux with a populated /proc the value must now be non-zero;
        // elsewhere the test only asserts the render stays well formed.
        let after = metrics.render(&index).await;
        assert!(after.contains("parqtel_process_rss_bytes "));
        #[cfg(target_os = "linux")]
        assert!(
            metrics.process_rss_bytes() > 0,
            "Linux must sample a non-zero RSS"
        );
    }

    /// The `/metrics` body must carry the shared contention counters, so the
    /// ingest lock-wait and flush histograms are actually scrapeable.
    #[tokio::test]
    async fn test_render_includes_contention_and_index_metrics() {
        let dir = tempdir().unwrap();
        let index = Arc::new(RwLock::new(BlockIndex::new(dir.path())));
        let contention = Arc::new(ContentionMetrics::new());
        contention
            .record_ingest_lock_wait(SignalType::Metrics, std::time::Duration::from_millis(250));
        {
            let _guard = contention.flush_started(SignalType::Metrics);
        }
        let metrics_store = Arc::new(BlockIndexStore::at_path(dir.path().join("index.json")));
        metrics_store.mark_dirty();
        let metrics = ServerMetrics::with_contention(contention).with_index_stores([
            metrics_store,
            Arc::new(BlockIndexStore::at_path(dir.path().join("logs.json"))),
            Arc::new(BlockIndexStore::at_path(dir.path().join("traces.json"))),
        ]);

        let output = metrics.render(&index).await;
        assert!(output.contains("parqtel_ingest_lock_wait_seconds_count{signal=\"metrics\"} 1"));
        assert!(output.contains("parqtel_flush_duration_seconds_count{signal=\"metrics\"} 1"));
        // Every signal must be present from boot so dashboards do not have to
        // handle series appearing and disappearing.
        assert!(output.contains("parqtel_ingest_lock_wait_seconds_count{signal=\"logs\"} 0"));
        assert!(output.contains("parqtel_flush_inflight{signal=\"traces\"} 0"));
        assert!(output.contains("parqtel_index_lock_wait_seconds_count 0"));

        // Sidecar gauges: an absent file is 0, and an unwritten change is
        // visible so an operator can see persistence falling behind.
        assert!(output.contains("parqtel_index_sidecar_bytes{signal=\"metrics\"} 0"));
        assert!(output.contains("parqtel_index_pending_writes{signal=\"metrics\"} 1"));
        assert!(output.contains("parqtel_index_pending_writes{signal=\"logs\"} 0"));
        assert!(output.contains("parqtel_index_pending_writes{signal=\"traces\"} 0"));
    }

    #[test]
    fn test_rate_wheel_record_and_sum() {
        let w = RateWheel::new();
        // Empty wheel: everything zero, gap = full window.
        assert_eq!(w.sum_range(100, 200), 0);
        assert_eq!(w.gap_secs(1000), RATE_WINDOW_BUCKETS as u64);

        // Record 3 items in second 1000, 4 items in second 1001.
        w.record(3, 1000);
        w.record(1, 1001);
        w.record(3, 1001);
        assert_eq!(w.sum_range(1000, 1001), 7);
        assert_eq!(w.sum_range(1001, 1001), 4);
        assert_eq!(w.gap_secs(1001), 0);
        assert_eq!(w.gap_secs(1005), 4);

        // A second ≥ RATE_WINDOW_BUCKETS later reclaims the same slot: the
        // old second's data must expire (stamp mismatch → skipped). 1900
        // maps to the same slot as 1000, 1901 to the same as 1001.
        w.record(9, 1900);
        assert_eq!(w.sum_range(1000, 1000), 0);
        assert_eq!(w.sum_range(1001, 1001), 4); // not yet reclaimed
        w.record(1, 1901);
        assert_eq!(w.sum_range(1001, 1001), 0);
        assert_eq!(w.sum_range(1900, 1901), 10);
    }

    #[test]
    fn test_rate_wheel_concurrent_record() {
        // Hammer the same second from many threads: the packed CAS loop
        // must not lose counts.
        let w = Arc::new(RateWheel::new());
        let threads: Vec<_> = (0..8)
            .map(|_| {
                let w = w.clone();
                std::thread::spawn(move || {
                    for _ in 0..1000 {
                        w.record(1, 42);
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(w.sum_range(42, 42), 8000);
    }

    #[test]
    fn test_rates_snapshot_signals() {
        let r = RatesSnapshot::default();
        r.record_metrics(10, 1000);
        r.record_logs(5, 500);
        r.record_spans(2, 200);
        let now = now_secs();
        let [m, l, s] = r.snapshot(now);
        assert_eq!(m.total, 10);
        assert_eq!(l.total, 5);
        assert_eq!(s.total, 2);
        assert_eq!(m.gap_secs, 0);
        assert!(m.avg_60s >= 0.0);
        // Byte wheels track alongside item wheels; the current-second
        // bytes may not be in avg yet, but the byte wheel holds the data.
        assert!(m.bytes_per_sec >= 0.0);
        assert!(l.bytes_per_sec >= 0.0);
        assert!(s.bytes_per_sec >= 0.0);
        // current_per_sec reads the last COMPLETE second; recorded data is
        // in "now" so it may be 0 until the second rolls over — but totals
        // are always exact.
        assert!(m.total >= m.current_per_sec);
    }
}
