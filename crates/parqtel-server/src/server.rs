//! The `serve` subcommand: wires the ingestion services, indexes, query executor
//! and background tasks together, serves HTTP and gRPC, and shuts down in order.

use crate::recovery::{open_wal, reconcile_and_persist};
use crate::router::build_router;
use crate::state::AppState;
use crate::tasks::{
    activate_alert_presets, load_alert_rules, shutdown_signal, spawn_alert_eval_task,
    spawn_catalog_sync_task, spawn_filter_backfill, spawn_flush_task, spawn_index_task,
    spawn_span_metrics_consumer,
};
use crate::{grpc, telemetry};
use flate2::write::GzEncoder;
use flate2::Compression;
use parqtel_core::{
    start_maintenance_owned, BlockIndex, BlockIndexStore, Config, OwnershipRegistry,
    RetentionPolicy,
};
use parqtel_ingest::{IngestionService, LogIngestionService, TraceIngestionService};
use parqtel_pipeline::config::RulerConfig;
use parqtel_pipeline::ruler::{RulerEvaluator, RulerScheduler};
use parqtel_query::QueryExecutor;
use sha2::{Digest, Sha256};
use std::future::Future;
use std::io::Write;
use std::sync::Arc;
use tokio::sync::mpsc;

/// Derived RED batches that may wait for the metrics path. Each batch is
/// bounded by the span request that produced it, so this also bounds memory.
const SPAN_METRICS_QUEUE_BATCHES: usize = 64;

const UI_HTML: &str = include_str!("ui.html");

/// The embedded console, gzipped once at startup, with the ETag served for it.
fn ui_assets() -> anyhow::Result<(Vec<u8>, String)> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(UI_HTML.as_bytes())?;
    let content = encoder.finish()?;

    let mut hasher = Sha256::new();
    hasher.update(UI_HTML.as_bytes());
    let etag = format!("\"{}\"", hex::encode(hasher.finalize()));
    Ok((content, etag))
}

/// Keeps HTTP probes schedulable when ingest and flush work occupies the main runtime.
pub(crate) fn spawn_http_server<F>(
    listener: std::net::TcpListener,
    router: axum::Router,
    tls: Option<tokio_rustls::rustls::ServerConfig>,
    shutdown: F,
) -> std::io::Result<std::thread::JoinHandle<anyhow::Result<()>>>
where
    F: Future<Output = ()> + Send + 'static,
{
    listener.set_nonblocking(true)?;
    std::thread::Builder::new()
        .name("parqtel-http".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener)?;
                match tls {
                    Some(tls) => crate::tls::serve(listener, router, tls, shutdown).await,
                    None => {
                        axum::serve(listener, router)
                            .with_graceful_shutdown(shutdown)
                            .await?;
                        Ok(())
                    }
                }
            })
        })
}

/// Per signal (metrics, logs, traces), how long a row can wait to be published:
/// its block's duration, then the background tick that notices a quiet block is due.
// shortcut: the upload itself is not counted; track publication if it matters.
fn publish_periods(config: &Config) -> [std::time::Duration; 3] {
    let tick = config.server.flush_interval_secs.max(1);
    [
        config.storage.block_duration_secs,
        config.logs.block_duration_secs,
        config
            .storage
            .for_traces(Default::default())
            .block_duration_secs,
    ]
    .map(|block| std::time::Duration::from_secs(block.saturating_add(tick)))
}

/// Settings that are accepted by validation but nothing acts on: starting anyway
/// would let an operator believe their blocks are being forwarded.
fn refuse_unbuilt(config: &Config) -> anyhow::Result<()> {
    anyhow::ensure!(
        !config.forward.enabled,
        "forward.enabled = true, but this build does not forward blocks; remove [forward]"
    );
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_server(
    config: Config,
    index: Arc<tokio::sync::RwLock<BlockIndex>>,
    index_store: Arc<BlockIndexStore>,
    log_index: Arc<tokio::sync::RwLock<BlockIndex>>,
    log_index_store: Arc<BlockIndexStore>,
    telemetry_guard: telemetry::TelemetryGuard,
    object_catalog: Option<Arc<parqtel_core::storage::ObjectCatalog>>,
) -> anyhow::Result<()> {
    let object_catalog_at_exit = object_catalog.clone();
    let role = config.server.role;
    refuse_unbuilt(&config)?;
    let node_id = config.server.resolved_node_id();
    // In a sharded deployment this node shares the catalog with other writers:
    // compaction and retention must not retire the blocks they own. A
    // compactor is the exception: it has no staged copies of writer blocks and
    // is the single authority for the bucket, so it retires whatever it merges
    // or expires. Local single-node deployments keep the unscoped registry.
    let ownership = std::sync::Arc::new(match role {
        parqtel_core::config::NodeRole::Compactor => OwnershipRegistry::compactor(),
        _ if config.object_store.enabled => OwnershipRegistry::scoped(),
        _ => OwnershipRegistry::everything(),
    });
    let runs_alert_evaluator = role.runs_alert_evaluator(config.server.alert_evaluator);
    parqtel_core::Scanner::configure_footer_cache_budget(config.query.footer_cache_bytes)
        .map_err(anyhow::Error::msg)?;
    parqtel_core::Scanner::configure_index_cache_budget(config.query.index_cache_bytes)
        .map_err(anyhow::Error::msg)?;
    parqtel_core::Scanner::configure_limits(
        config.query.max_scan_blocks,
        config.query.max_concurrent_scans,
        config.query.compaction_scan_slots,
    )
    .map_err(anyhow::Error::msg)?;
    tracing::info!(
        role = %role,
        node_id = %node_id,
        "starting parqtel node"
    );
    if config.logs.term_index {
        parqtel_core::storage::term_index::enable();
    }
    let (ui_content, ui_etag) = ui_assets()?;
    parqtel_core::LabelInterner::set_capacity(config.ingest.label_interner_capacity);

    // Metrics pipeline.
    //
    // `ContentionMetrics` is created once and shared with the three ingestion
    // services, the three block-index tasks and the /metrics renderer, so a
    // lock wait recorded on the ingest path is the same series an operator
    // scrapes. The index writer measures how long it waits for the write lock
    // because every query handler contends for it.
    let contention = Arc::new(parqtel_core::ContentionMetrics::new());
    let (tx, rx) = mpsc::unbounded_channel::<parqtel_core::storage::PendingIndex>();
    let receipt_catalog = object_catalog
        .clone()
        .filter(|_| role.runs_catalog_publish() && role.runs_ingest())
        .map(|catalog| crate::tasks::CatalogReceipt {
            catalog,
            node_id: node_id.clone(),
        });
    let index_task = spawn_index_task(
        rx,
        index.clone(),
        index_store.clone(),
        contention.clone(),
        receipt_catalog.clone(),
    );

    // Logs pipeline
    let (log_tx, log_rx) = mpsc::unbounded_channel::<parqtel_core::storage::PendingIndex>();
    let log_index_task = spawn_index_task(
        log_rx,
        log_index.clone(),
        log_index_store.clone(),
        contention.clone(),
        receipt_catalog.clone(),
    );

    // Create shared in-memory buffer for stream-queryable data. The writer and
    // WAL hold the same rows, so the bounds govern queryability, not durability.
    // A role without ingest never writes it; it still exists because the query
    // executor reads through it, but it takes no configured ingest capacity.
    let memory_buffer = if role.runs_ingest() {
        // Readers see a new block only at their next catalog sync; until then
        // they get its rows from this buffer. Three intervals allow for a slow one.
        let linger = match role == parqtel_core::config::NodeRole::Writer
            && config.object_store.enabled
            && config.query.internal_auth_token.is_some()
        {
            true => {
                parqtel_core::storage::writer_linger_secs(config.object_store.catalog_interval_secs)
            }
            false => 0,
        };
        parqtel_core::MemoryBuffer::with_limits(
            config.ingest.buffer_max_points,
            config.ingest.buffer_max_bytes,
            config.ingest.buffer_overflow_policy,
        )
        .with_linger(std::time::Duration::from_secs(linger))
        .with_flush_periods(publish_periods(&config))
    } else {
        parqtel_core::MemoryBuffer::new()
    };

    // Opened before the service so replay can feed the same path live ingest
    // uses. A WAL that cannot be opened stops startup: continuing would accept
    // data we could not promise to recover. Non-ingest roles never open it.
    let metrics_wal = if role.runs_ingest() && config.ingest.wal_enabled {
        match parqtel_core::wal::WalWriter::open_with_segment_limit(
            &config.storage.data_dir,
            "metrics",
            config.ingest.wal_sync_mode,
            std::time::Duration::from_millis(config.ingest.wal_sync_interval_ms.max(1)),
            config.ingest.wal_max_segment_bytes,
        ) {
            Ok(w) => Some(w),
            Err(e) => {
                tracing::error!("Failed to open the metrics WAL: {e}");
                return Err(e.into());
            }
        }
    } else {
        if role.runs_ingest() {
            tracing::warn!("metrics WAL is disabled; a crash can lose up to a whole block window");
        }
        None
    };

    // Only an ingest role gets the configured shards, WAL, buffer and flush
    // worker. Other roles still hold an inert service because `AppState` is
    // shared with handlers that are simply not mounted for them; it never
    // receives a row and owns no rotator worker, WAL or buffer.
    let ingestion_service = if role.runs_ingest() {
        let mut service = IngestionService::with_shards(
            config.storage.clone(),
            tx,
            config.ingest.rotator_shards,
            metrics_wal,
        )
        .with_memory_buffer(memory_buffer.clone())
        .with_contention(contention.clone())
        .with_series_limit(config.ingest.series_limit_per_metric)
        .with_classic_histogram_series(config.ingest.classic_histogram_series);
        if config.ingest.max_exemplars > 0 {
            service = service.with_exemplars(Arc::new(parqtel_ingest::ExemplarStore::open(
                config.storage.data_dir.join("exemplars"),
                config.ingest.max_exemplars,
            )?));
        }
        // Background flush: a request that crosses the block cap is
        // acknowledged once the WAL has its rows rather than after the Parquet
        // encode. Measured on a 7 MiB batch the encode is ~125 ms of a ~300 ms
        // request, and it serialises concurrent requests behind the flush lock.
        service.start_flush_worker(config.ingest.max_inflight_flushes);
        // Report the shard count so an operator can correlate lock-wait
        // behaviour with the configured concurrency. 0 means "not reported", so
        // the gauge is only meaningful once this runs.
        contention.set_ingest_rotator_shards(service.rotator_shards());
        tracing::debug!(
            shards = service.rotator_shards(),
            "metrics ingest rotator shard count"
        );
        service
    } else {
        IngestionService::with_shards(config.storage.clone(), tx, 1, None)
            .with_contention(contention.clone())
    };
    let logs_wal = if role.runs_ingest() {
        open_wal(
            &config,
            "logs",
            &config.logs.data_dir,
            config.ingest.log_wal_enabled,
        )?
    } else {
        None
    };
    // Recording rules and pipelines live beside the alert rules. Load them at
    // startup and write API-created definitions back into the same directories,
    // so a restart does not silently lose them.
    let rules_root = std::path::PathBuf::from(&config.alerts.rules_dir);
    let recording_dir = rules_root.join("recording");
    let pipeline_dir = rules_root.join("pipelines");
    let pipeline_registry = parqtel_pipeline::rule::registry::RuleRegistry::new()
        .with_dirs(recording_dir.clone(), pipeline_dir.clone());
    for dir in [&recording_dir, &pipeline_dir] {
        if let Err(e) = pipeline_registry.load_dir(dir) {
            tracing::warn!(path = %dir.display(), error = %e, "failed to load rule definitions");
        }
    }
    // Extracted pipeline metrics go through the metrics service, which owns
    // that signal's WAL and buffer. The channel is bounded: if the metric path
    // is slower than log ingest, derived metrics are dropped with a warning
    // rather than growing an unbounded backlog.
    let (pipeline_metric_tx, mut pipeline_metric_rx) =
        mpsc::channel::<Vec<parqtel_core::Metric>>(64);
    let log_ingestion_service = if role.runs_ingest() {
        LogIngestionService::with_wal(config.logs.clone(), log_tx, logs_wal)
            .with_memory_buffer(memory_buffer.clone())
            .with_contention(contention.clone())
            .with_pipelines(pipeline_registry.clone(), pipeline_metric_tx)
    } else {
        LogIngestionService::new(config.logs.clone(), log_tx).with_contention(contention.clone())
    };
    let (trace_tx, trace_rx) = mpsc::unbounded_channel::<parqtel_core::storage::PendingIndex>();
    // Span-metrics RED bridge: trace ingestion derives
    // traces_service_{requests,errors,duration_ms} metrics and feeds them
    // back through the normal metrics path.
    let (span_metrics_tx, span_metrics_rx) =
        mpsc::channel::<parqtel_ingest::RedBatch>(SPAN_METRICS_QUEUE_BATCHES);
    // Trace blocks live under their own directory so the trace index's
    // sidecar parent is also the directory reconcile scans. Keeping them in
    // the metrics directory made a restart drop every trace entry as orphaned.
    let trace_data_dir = config.storage.data_dir.join("traces");
    std::fs::create_dir_all(&trace_data_dir).unwrap_or_default();
    let trace_storage = config.trace_storage();

    let traces_wal = if role.runs_ingest() {
        open_wal(
            &config,
            "traces",
            &config.storage.data_dir,
            config.ingest.wal_enabled,
        )?
    } else {
        None
    };
    let trace_ingestion_service = if role.runs_ingest() {
        TraceIngestionService::with_wal(trace_storage, trace_tx, traces_wal)
            .with_memory_buffer(memory_buffer.clone())
            .with_span_metrics(span_metrics_tx)
            .with_tail_sampling(config.ingest.tail_sampling.clone())
            .with_contention(contention.clone())
    } else {
        TraceIngestionService::new(trace_storage, trace_tx).with_contention(contention.clone())
    };

    // Trace index lives beside its blocks, so reconcile sees the same directory.
    let mut trace_index = BlockIndex::new(&trace_data_dir);
    trace_index.load().unwrap_or_default();
    // One store, shared by the reconcile below, the index task, and the
    // persist loop. It previously existed twice — the reconcile step built one
    // and the index task captured a different one — so a dirty flag set by the
    // task was invisible to the store the reconcile step persisted through.
    let trace_index_store = Arc::new(BlockIndexStore::new(&trace_index));
    reconcile_and_persist(
        &mut trace_index,
        &trace_index_store,
        parqtel_core::SignalType::Traces,
        "traces",
    );
    tracing::debug!(
        blocks = trace_index.blocks.len(),
        "trace block index loaded"
    );
    let trace_index = Arc::new(tokio::sync::RwLock::new(trace_index));

    let trace_index_task = spawn_index_task(
        trace_rx,
        trace_index.clone(),
        trace_index_store.clone(),
        contention.clone(),
        receipt_catalog.clone(),
    );

    // Keep retention, compaction, and rollups behind the recovery barrier.
    // Replay before the listener binds, so nothing is served until recovered
    // telemetry is back in the write path. The order lives in `recover_wal`,
    // which the startup restart test drives with the same indexes.
    let wal_replay = crate::recovery::recover_wal(
        object_catalog.as_deref(),
        role,
        &config,
        &crate::recovery::RecoveryTargets {
            metrics_index: &index,
            trace_index: &trace_index,
            log_index: &log_index,
            metrics: &ingestion_service,
            logs: &log_ingestion_service,
            traces: &trace_ingestion_service,
        },
    )
    .await?;

    let persist_interval_secs = config.server.index_persist_interval_secs;
    // Rollups need every raw block of the node and a local disk to hold the
    // tiers. Sharded roles and object storage key blocks by filename in a shared
    // catalog that knows nothing of tiers, so they run without rollups.
    let rollups_supported =
        role == parqtel_core::config::NodeRole::All && !config.object_store.enabled;
    if config.rollup.enabled && !rollups_supported {
        tracing::warn!(
            role = %role,
            object_store = config.object_store.enabled,
            "rollup.enabled is ignored: rollups run only with role \"all\" and local storage"
        );
    }
    let raw_hold =
        (config.rollup.enabled && rollups_supported).then(parqtel_core::RetentionHold::new);
    let rollups = match raw_hold.clone() {
        Some(hold) => match parqtel_core::start_rollups(
            &config.storage.data_dir,
            index.clone(),
            hold,
            config.storage.clone(),
            config.rollup.clone(),
            persist_interval_secs,
        ) {
            Ok(handle) => Some(handle),
            Err(e) => {
                // The hold stays at its initial floor, so raw retention keeps
                // everything rather than deleting what no rollup covers.
                tracing::error!("rollups disabled, could not open the tiers: {e}");
                None
            }
        },
        None => None,
    };
    let mut query_executor = QueryExecutor::with_trace_index(
        index.clone(),
        log_index.clone(),
        trace_index.clone(),
        memory_buffer.clone(),
        trace_data_dir.clone(),
    )
    .with_query_lookback(config.query.lookback_delta_ns)
    .with_result_limits(config.query.max_series, config.query.max_samples_per_series)
    .with_max_raw_samples(config.query.max_raw_samples)
    .with_max_pipeline_rows(config.query.max_pipeline_rows);
    if let Some(rollups) = &rollups {
        let (five_minute, one_hour) = rollups.service().tiers();
        query_executor = query_executor.with_rollups(five_minute, one_hour);
    }
    if !role.runs_ingest() {
        if config.query.writer_endpoints.is_empty() {
            tracing::warn!(
                role = ?role,
                "query.writer_endpoints is empty: this node cannot see rows still buffered on the writers"
            );
        } else {
            let fanout = crate::remote_buffer::HttpWriterFanout::new(
                config.query.writer_endpoints.clone(),
                config.query.internal_auth_token.clone(),
                std::time::Duration::from_millis(config.query.writer_fanout_timeout_ms.max(1)),
            )
            .map_err(anyhow::Error::msg)?;
            // Without an object store readers have no catalog to fall behind.
            let fanout = match config.object_store.enabled {
                true => fanout.with_max_view_age(std::time::Duration::from_secs(
                    parqtel_core::storage::writer_linger_secs(
                        config.object_store.catalog_interval_secs,
                    ),
                )),
                false => fanout,
            };
            tracing::info!(
                writers = fanout.writer_count(),
                "writer buffer fan-out enabled"
            );
            query_executor = query_executor.with_remote_buffer(std::sync::Arc::new(fanout));
        }
    }

    let retention_interval_secs = config.server.retention_interval_secs;
    // Compaction owns block files, so it is also who completes them.
    if role.runs_compaction() {
        spawn_filter_backfill([index.clone(), log_index.clone()]);
    }
    let metrics_maintenance = if role.runs_compaction() {
        Some(start_maintenance_owned(
            index.clone(),
            index_store.clone(),
            config.storage.clone(),
            retention_interval_secs,
            persist_interval_secs,
            ownership.clone(),
            raw_hold.clone(),
        ))
    } else {
        None
    };
    let logs_maintenance = if role.runs_compaction() {
        Some(start_maintenance_owned(
            log_index.clone(),
            log_index_store.clone(),
            config.logs.clone().into(),
            retention_interval_secs,
            persist_interval_secs,
            ownership.clone(),
            None,
        ))
    } else {
        None
    };
    // Compaction owns the persistence loop too, so roles that do not compact
    // still need one: block metadata adopted from the catalog or written by a
    // local flush must reach the sidecar or a restart re-reads a stale index.
    let mut metrics_persist = None;
    let mut logs_persist = None;
    if metrics_maintenance.is_none() {
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        metrics_persist = Some((
            shutdown_tx,
            tokio::spawn(parqtel_core::storage::run_index_persist_loop(
                index.clone(),
                index_store.clone(),
                std::time::Duration::from_secs(persist_interval_secs.max(1)),
                shutdown_rx,
            )),
        ));
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        logs_persist = Some((
            shutdown_tx,
            tokio::spawn(parqtel_core::storage::run_index_persist_loop(
                log_index.clone(),
                log_index_store.clone(),
                std::time::Duration::from_secs(persist_interval_secs.max(1)),
                shutdown_rx,
            )),
        ));
    }
    // Traces compact on the same loop as the other signals, with the trace
    // block directory as the config's data dir. The loop also persists nothing:
    // the trace index has its own persist loop below, because `start_maintenance`
    // owns that loop for metrics and logs only. Without it the sidecar was only
    // written on the shutdown path, and a slow shutdown meant orphaned trace
    // blocks that reconcile cannot adopt, since trace blocks are written to the
    // index's parent directory.
    //
    // Persist the trace index continuously, like every other signal.
    let (trace_persist_shutdown_tx, trace_persist_shutdown_rx) = tokio::sync::watch::channel(false);
    let trace_persist_task = tokio::spawn(parqtel_core::storage::run_index_persist_loop(
        trace_index.clone(),
        trace_index_store.clone(),
        std::time::Duration::from_secs(config.server.index_persist_interval_secs.max(1)),
        trace_persist_shutdown_rx,
    ));

    let (trace_shutdown_tx, trace_shutdown_rx) = tokio::sync::watch::channel(false);
    let trace_compactor = role.runs_compaction().then(|| {
        let trace_config = config.trace_storage();
        tokio::spawn(parqtel_core::storage::Compactor::run_loop_scoped(
            trace_index.clone(),
            trace_index_store.clone(),
            trace_config,
            trace_shutdown_rx.clone(),
            ownership.clone(),
        ))
    });
    let trace_retention = if role.runs_retention() {
        Some(tokio::spawn(RetentionPolicy::run_loop_scoped(
            trace_index.clone(),
            trace_index_store.clone(),
            config.trace_storage(),
            retention_interval_secs,
            trace_shutdown_rx,
            ownership.clone(),
            None,
        )))
    } else {
        None
    };

    let state = AppState::new(
        ingestion_service,
        log_ingestion_service,
        trace_ingestion_service,
        pipeline_registry,
        query_executor,
        index.clone(),
        config.clone(),
        ui_content,
        ui_etag,
        contention,
        [
            index_store.clone(),
            log_index_store.clone(),
            trace_index_store.clone(),
        ],
        object_catalog,
    )
    .await?;
    tracing::debug!(
        signals = "metrics, logs, traces",
        "parqtel application state initialized"
    );

    // Shared object-storage catalog: publish our blocks and adopt others'.
    // Readers only read the manifest; they must never claim a cached block.
    if let Some(catalog) = state.inner.object_catalog.clone() {
        spawn_catalog_sync_task(
            catalog,
            [index.clone(), log_index.clone(), trace_index.clone()],
            [
                index_store.clone(),
                log_index_store.clone(),
                trace_index_store.clone(),
            ],
            [
                config.storage.data_dir.clone(),
                config.logs.data_dir.clone(),
                config.storage.data_dir.join("traces"),
            ],
            config.object_store.catalog_interval_secs,
            Some(node_id.clone()),
            role.runs_catalog_publish(),
            ownership.clone(),
            role.runs_ingest().then(|| {
                [
                    config.storage.data_dir.clone(),
                    config.storage.data_dir.clone(),
                    config.logs.data_dir.clone(),
                ]
            }),
        );
    }

    // Recording rules: evaluate on their group intervals and write results
    // through the same metrics ingestion service as live OTLP data. A role
    // without ingest has no sink, so it does not evaluate them.
    let ruler_runtime = if role.runs_ingest() && config.alerts.recording_rules_enabled {
        let sink = Arc::new(crate::ruler::IngestMetricSink::new(state.clone()));
        let query = Arc::new(crate::ruler::ServerQueryExecutor::new(state.clone()));
        let evaluator = Arc::new(RulerEvaluator::new(query, sink));
        let ruler_config = RulerConfig {
            rules_dir: format!("{}/recording", config.alerts.rules_dir),
            state_file: config
                .storage
                .data_dir
                .join("ruler/state.json")
                .to_string_lossy()
                .into_owned(),
            ..RulerConfig::default()
        };
        let scheduler = Arc::new(RulerScheduler::new(
            ruler_config,
            state.inner.pipeline_registry.clone(),
            evaluator,
        ));
        if let Err(e) = scheduler.load_state().await {
            tracing::warn!(error = %e, "failed to load ruler state");
        }
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let task_scheduler = scheduler.clone();
        let task = tokio::spawn(async move {
            task_scheduler.run(shutdown_rx).await;
        });
        Some((scheduler, shutdown_tx, task))
    } else {
        None
    };

    // Pipeline-extracted metrics enter the metrics WAL/buffer through the same
    // service OTLP metrics use. Without ingest there is no pipeline producer.
    let pipeline_metrics_task = if role.runs_ingest() {
        let state = state.clone();
        Some(tokio::spawn(async move {
            while let Some(metrics) = pipeline_metric_rx.recv().await {
                if let Err(e) = state.inner.ingestion_service.ingest_metrics(metrics).await {
                    tracing::warn!(error = %e, "failed to ingest pipeline-extracted metrics");
                }
            }
        }))
    } else {
        None
    };

    // Span-metrics RED consumer: derived metrics flow into the metrics
    // ingestion path as normal OTLP metrics would.
    let span_metrics_task = if role.runs_ingest() {
        Some(spawn_span_metrics_consumer(state.clone(), span_metrics_rx))
    } else {
        None
    };

    let preset_task = if runs_alert_evaluator {
        activate_alert_presets(&state).await
    } else {
        None
    };
    if runs_alert_evaluator {
        load_alert_rules(&state).await;
    }

    // Alert routing: consume firing/resolved events from the eval engine.
    // The Alertmanager dispatcher wins when configured; the legacy webhook
    // route table is the fallback. Delivering through both would send every
    // notification twice.
    if runs_alert_evaluator
        && state.inner.alert_dispatcher.is_some()
        && state
            .inner
            .config
            .alerts
            .notifications
            .as_ref()
            .is_some_and(|notifications| !notifications.routes.is_empty())
    {
        tracing::warn!(
            "both [alerting.routing] and legacy [alerts.notifications.routes] are configured;              the Alertmanager dispatcher wins and legacy routes are disabled"
        );
    }
    let alert_router_task = if runs_alert_evaluator {
        let router_state = state.clone();
        Some(tokio::spawn(async move {
            let rx = router_state.inner.alert_event_rx.lock().await.take();
            if let Some(mut rx) = rx {
                while let Some(event) = rx.recv().await {
                    if let Some(ref dispatcher) = router_state.inner.alert_dispatcher {
                        let silences = router_state.inner.alert_router.silences().await;
                        let active_alerts = router_state.inner.alert_store.list_active().await;
                        dispatcher
                            .ingest_event(event.instance.clone(), &silences, &active_alerts)
                            .await;
                    } else {
                        let _ = router_state.inner.alert_router.handle_event(event).await;
                    }
                }
            }
        }))
    } else {
        None
    };

    let alert_dispatcher_tick_task = if runs_alert_evaluator {
        state.inner.alert_dispatcher.as_ref().map(|d| {
            parqtel_alert::dispatcher::AlertDispatcher::spawn_tick_loop(
                d.clone(),
                std::time::Duration::from_secs(1),
            )
        })
    } else {
        None
    };

    let _kafka_task = if role.runs_ingest() {
        crate::kafka::spawn_kafka_consumer(state.clone())
    } else {
        None
    };

    let flush_task = if role.runs_ingest() {
        Some(spawn_flush_task(
            state.clone(),
            config.server.flush_interval_secs,
        ))
    } else {
        None
    };

    let alert_eval_task = if runs_alert_evaluator {
        Some(spawn_alert_eval_task(
            state.clone(),
            config.server.alert_interval_secs,
        ))
    } else {
        None
    };

    let router = build_router(state.clone());
    let addr = config.server.bind_address.clone();
    let listener = std::net::TcpListener::bind(&addr)?;
    for (signal, r) in &wal_replay {
        tracing::info!(
            signal,
            records = r.records,
            skipped = r.skipped,
            truncated_bytes = r.truncated_bytes,
            elapsed_ms = r.elapsed.as_millis(),
            "WAL replay complete"
        );
    }
    tracing::info!("parqtel server listening on {}", addr);

    // OTLP gRPC ingestion (default :4317; disabled when address is empty).
    // Only ingest roles bind it; elsewhere the port stays free.
    let grpc_addr = config.server.grpc_bind_address.clone();
    let grpc_task = if role.runs_ingest() {
        let grpc_state = state.clone();
        Some(tokio::spawn(async move {
            if let Err(e) = grpc::serve_grpc(grpc_state, &grpc_addr).await {
                if !grpc_addr.is_empty() {
                    tracing::error!("OTLP gRPC server failed: {e}");
                }
            }
        }))
    } else {
        None
    };

    let tls = config
        .server
        .tls
        .as_ref()
        .map(crate::tls::load)
        .transpose()?;
    if tls.is_some() {
        tracing::info!("HTTP listener using TLS");
    }
    let http_thread = spawn_http_server(listener, router, tls, shutdown_signal())?;
    tokio::task::spawn_blocking(move || http_thread.join())
        .await?
        .map_err(|_| anyhow::anyhow!("HTTP server thread panicked"))??;

    tracing::info!("Shutting down gracefully...");
    if let Some(task) = flush_task {
        task.abort();
    }
    if let Some(task) = alert_eval_task {
        task.abort();
        // An aborted tick may have staged changes it never wrote.
        if let Err(e) = state.inner.alert_store.flush().await {
            tracing::error!(error = %e, "alert state not persisted at shutdown");
        }
    }
    if let Some(task) = grpc_task {
        task.abort();
    }
    if let Some(task) = span_metrics_task {
        task.abort();
    }
    if let Some(task) = pipeline_metrics_task {
        task.abort();
    }
    if let Some((scheduler, shutdown_tx, mut task)) = ruler_runtime {
        let _ = shutdown_tx.send(true);
        // The scheduler finishes the evaluation it is in before it stops, so its
        // output is accepted (or refused) before progress is written. Aborting
        // first would save a timestamp for output that was never stored.
        if tokio::time::timeout(std::time::Duration::from_secs(30), &mut task)
            .await
            .is_err()
        {
            // Progress only advances after the sink accepted a group, so
            // aborting mid-evaluation is safe. The task holds app state, so it
            // must not outlive this point either way.
            task.abort();
            tracing::warn!("ruler did not stop in time; saving the progress it recorded");
        }
        if let Err(e) = scheduler.save_state().await {
            tracing::warn!(error = %e, "failed to save ruler state");
        }
    }
    if let Some(task) = alert_router_task {
        task.abort();
    }
    if let Some(task) = alert_dispatcher_tick_task {
        task.abort();
    }
    // Every task holding a clone of the app state keeps the ingestion services
    // (and so the index channels below) alive, so none may outlive this point.
    if let Some(task) = preset_task {
        task.abort();
    }

    state.inner.ingestion_service.shutdown().await?;
    state.inner.log_ingestion_service.shutdown().await?;
    state.inner.trace_ingestion_service.shutdown().await?;

    // Let the index tasks drain the block metadata the flushes above just
    // published, so the final persist pass sees every block.
    drop(state);
    let stop_timeout = std::time::Duration::from_secs(config.server.shutdown_timeout_secs.max(1));
    // Bounded: an index task only ends when every sender is gone, and a stray
    // holder must cost a timeout, not an unkillable process.
    let _ = tokio::time::timeout(stop_timeout, index_task).await;
    let _ = tokio::time::timeout(stop_timeout, log_index_task).await;
    let _ = tokio::time::timeout(stop_timeout, trace_index_task).await;

    // Maintenance tasks stop and each perform a final persist pass before
    // returning, so the sidecars are complete without anyone writing the
    // index from under a lock here. Roles without a compactor own a bare
    // persistence loop instead.
    if let Some(rollups) = rollups {
        rollups.shutdown(stop_timeout).await;
    }
    if let Some(maintenance) = metrics_maintenance {
        maintenance.shutdown(stop_timeout).await;
    } else if let Some((shutdown_tx, task)) = metrics_persist {
        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(stop_timeout, task).await;
    }
    if let Some(maintenance) = logs_maintenance {
        maintenance.shutdown(stop_timeout).await;
    } else if let Some((shutdown_tx, task)) = logs_persist {
        let _ = shutdown_tx.send(true);
        let _ = tokio::time::timeout(stop_timeout, task).await;
    }
    let _ = trace_shutdown_tx.send(true);
    if let Some(task) = trace_compactor {
        let _ = tokio::time::timeout(stop_timeout, task).await;
    }
    if let Some(task) = trace_retention {
        let _ = tokio::time::timeout(stop_timeout, task).await;
    }
    // The persist loop's final pass runs inside the await, so this explicit
    // write is now a backstop rather than the only chance.
    let _ = trace_persist_shutdown_tx.send(true);
    let _ = tokio::time::timeout(stop_timeout, trace_persist_task).await;

    if let Some(catalog) = &object_catalog_at_exit {
        catalog.release_lease().await;
    }

    // Flush any buffered OTLP spans/metrics before the process exits so the
    // final self-telemetry batch is not silently dropped.
    telemetry_guard.shutdown();
    tracing::info!("Shutdown complete");

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_row_is_reported_until_the_tick_after_its_block_is_due() {
        let mut config = Config::default();
        config.storage.block_duration_secs = 1;
        config.logs.block_duration_secs = 1;
        config.server.flush_interval_secs = 30;
        let [metrics, logs, _] = publish_periods(&config);
        assert_eq!(metrics.as_secs(), 31);
        assert_eq!(logs.as_secs(), 31);
    }

    #[test]
    fn forwarding_is_refused_rather_than_silently_ignored() {
        let mut config = Config::default();
        assert!(refuse_unbuilt(&config).is_ok());
        config.forward.enabled = true;
        assert!(refuse_unbuilt(&config).is_err());
    }
}
