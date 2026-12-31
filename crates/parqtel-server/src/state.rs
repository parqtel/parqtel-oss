use parqtel_alert::dispatcher::metrics::RoutingMetrics;
use parqtel_alert::dispatcher::AlertDispatcher;
use parqtel_alert::evaluator::engine::EvaluationEngine;
use parqtel_alert::router::AlertRouter;
use parqtel_alert::AlertRuleRegistry;
use parqtel_alert::AlertStore;
use parqtel_core::{BlockIndex, Config};
use parqtel_ingest::{IngestionService, LogIngestionService, TraceIngestionService};
use parqtel_pipeline::rule::registry::RuleRegistry as PipelineRegistry;
use parqtel_query::QueryExecutor;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Shared application state for the HTTP server.
#[derive(Clone)]
pub struct AppState {
    pub inner: Arc<AppStateInner>,
}

pub struct AppStateInner {
    pub scan_shares: crate::limits::ScanShares,
    pub query_shares: crate::limits::ScanShares,
    /// One permit a KiB of `query.max_bytes_per_principal`.
    pub memory_shares: crate::limits::ScanShares,
    pub ingestion_service: IngestionService,
    pub log_ingestion_service: LogIngestionService,
    pub trace_ingestion_service: TraceIngestionService,
    pub query_executor: QueryExecutor,
    pub index: Arc<RwLock<BlockIndex>>,
    pub config: Config,
    pub ui_content: Vec<u8>,
    pub ui_etag: String,
    pub metrics: crate::metrics::ServerMetrics,
    pub alert_registry: AlertRuleRegistry,
    pub alert_store: AlertStore,
    pub alert_engine: Arc<EvaluationEngine>,
    pub alert_router: Arc<AlertRouter>,
    pub alert_dispatcher: Option<Arc<AlertDispatcher>>,
    /// Receiver for alert firing events (consumed once by the router task).
    pub alert_event_rx: tokio::sync::Mutex<
        Option<tokio::sync::mpsc::UnboundedReceiver<parqtel_alert::AlertFiringEvent>>,
    >,
    pub pipeline_registry: PipelineRegistry,
    pub saved_searches: crate::saved_searches::SavedSearchStore,
    pub dashboards: crate::dashboards::DashboardStore,
    pub object_catalog: Option<Arc<parqtel_core::storage::ObjectCatalog>>,
    pub auth: Arc<crate::auth::AuthState>,
    pub audit: Arc<crate::audit::AuditLog>,
}

/// Resolves and installs the process-wide block store, and returns the shared
/// object catalog when the backend is remote.
///
/// This runs before startup recovery: the WAL replay decides which blocks are
/// durable, and a local-only block in a remote deployment is not durable. A
/// store resolved later would leave recovery reading the local filesystem while
/// the authoritative copy lived in the bucket.
///
/// `publish_check` runs on the catalog of an enabled remote deployment before
/// the store is installed. Roles that publish pass a probe, so a read-only
/// credential stops startup instead of the first flush.
pub(crate) fn resolve_block_store(
    config: &Config,
    publish_check: impl FnOnce(&parqtel_core::storage::ObjectCatalog) -> anyhow::Result<()>,
) -> anyhow::Result<Option<Arc<parqtel_core::storage::ObjectCatalog>>> {
    let data_dir = config.storage.data_dir.clone();
    // The server owns block I/O for the process. Absolute block paths are
    // unchanged; the store is the seam an object-store backend replaces.
    let mut object_catalog = None;
    let object_store: Arc<dyn parqtel_core::storage::BlockStore> = if config.object_store.enabled {
        let cache_dir = config
            .object_store
            .cache_dir
            .clone()
            .unwrap_or_else(|| data_dir.join("cache"));
        // An enabled remote backend must work or startup fails. A silent
        // fall back to local disk would run scoped ownership against the
        // wrong store.
        let store = parqtel_core::storage::block_store::ObjectBlockStore::connect(
            &config.object_store,
            cache_dir,
            tokio::runtime::Handle::current(),
        )
        .map_err(|e| anyhow::anyhow!("object store build failed: {e}"))?;
        use parqtel_core::storage::BlockStore as _;
        // Required read check before serving. `list` prepends the configured
        // prefix itself, so an empty path checks exactly it.
        store
            .list(std::path::Path::new(""))
            .map_err(|e| anyhow::anyhow!("object store read check failed: {e}"))?;
        let catalog = store.catalog(&config.object_store.prefix);
        publish_check(&catalog)?;
        object_catalog = Some(Arc::new(catalog));
        Arc::new(store)
    } else {
        Arc::new(parqtel_core::storage::LocalBlockStore)
    };
    // One atomic install. A remote store must be the installed one, so any
    // failure is fatal. A local store only resolves local paths, so when a
    // store is already installed in this process (tests build many states)
    // the existing one is kept.
    match parqtel_core::storage::block_store::install(object_store) {
        Ok(()) => {}
        Err(_) if !config.object_store.enabled => {}
        Err(e) => return Err(anyhow::anyhow!("block store install failed: {e}")),
    }
    Ok(object_catalog)
}

impl AppState {
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        ingestion_service: IngestionService,
        log_ingestion_service: LogIngestionService,
        trace_ingestion_service: TraceIngestionService,
        pipeline_registry: PipelineRegistry,
        query_executor: QueryExecutor,
        index: Arc<RwLock<BlockIndex>>,
        config: Config,
        ui_content: Vec<u8>,
        ui_etag: String,
        contention: Arc<parqtel_core::ContentionMetrics>,
        index_stores: [Arc<parqtel_core::BlockIndexStore>; 3],
        object_catalog: Option<Arc<parqtel_core::storage::ObjectCatalog>>,
    ) -> anyhow::Result<Self> {
        let signal_indexes = query_executor.signal_indexes();
        let data_dir = config.storage.data_dir.clone();
        let saved_search_dir = config.storage.data_dir.clone();
        let dashboard_dir = config.storage.data_dir.clone();
        let auth = Arc::new(
            crate::auth::AuthState::from_config(&config.auth, config.server.dataset.clone()).unwrap_or_else(|e| {
                tracing::error!(error = %e, "invalid auth configuration; rejecting all requests");
                crate::auth::AuthState::deny_all()
            }),
        );
        let audit = Arc::new(crate::audit::AuditLog::new(
            &config.audit,
            &config.storage.data_dir,
        ));
        let alert_registry = AlertRuleRegistry::new();
        let alert_store = AlertStore::new(Some(data_dir)).await;
        let (alert_tx, alert_event_rx) = tokio::sync::mpsc::unbounded_channel();
        let alert_engine = Arc::new(
            EvaluationEngine::new(alert_store.clone(), alert_tx)
                .with_noise_threshold(config.alerts.noise_suppression_threshold)
                .with_noise_window(config.alerts.noise_window_firings),
        );
        let alert_router = Arc::new(
            AlertRouter::new(config.alerts.notifications.clone().unwrap_or_default())
                // Persist silences alongside alerts.json (same data dir).
                .with_silence_dir(config.storage.data_dir.clone()),
        );
        let routing_metrics = Arc::new(RoutingMetrics::new());
        // A routing config that cannot be built (an unresolved `${VAR}`, a bad
        // URL scheme) must abort startup: the previous soft-fail ran the
        // evaluator with no dispatcher, so every alert fired silently and the
        // operator only found out by its absence.
        let alert_dispatcher = match config.alerting.routing.as_ref() {
            Some(routing_cfg) => {
                let dispatcher = AlertDispatcher::from_config(routing_cfg, routing_metrics.clone())
                    .map_err(|e| {
                        anyhow::anyhow!("failed to initialize the Alertmanager dispatcher: {e}")
                    })?;
                Some(Arc::new(
                    dispatcher.with_delivery_ledger(
                        parqtel_alert::dispatcher::ledger::DeliveryLedger::new(Some(
                            std::path::PathBuf::from(&config.storage.data_dir)
                                .join("alert_delivery_ledger.json"),
                        )),
                    ),
                ))
            }
            None => None,
        };

        Ok(Self {
            inner: Arc::new(AppStateInner {
                scan_shares: crate::limits::ScanShares::new(config.query.max_scans_per_principal),
                query_shares: crate::limits::ScanShares::new(
                    config.query.max_queries_per_principal,
                ),
                memory_shares: crate::limits::ScanShares::new(
                    config.query.max_bytes_per_principal.div_ceil(1024),
                ),
                ingestion_service,
                log_ingestion_service,
                trace_ingestion_service,
                query_executor,
                index,
                config,
                ui_content,
                ui_etag,
                metrics: crate::metrics::ServerMetrics::with_contention(contention)
                    .with_index_stores(index_stores)
                    .with_signal_indexes(signal_indexes)
                    .with_routing_metrics(routing_metrics.clone()),
                alert_registry,
                alert_store,
                alert_engine,
                alert_router,
                alert_dispatcher,
                alert_event_rx: tokio::sync::Mutex::new(Some(alert_event_rx)),
                pipeline_registry,
                saved_searches: crate::saved_searches::SavedSearchStore::new(saved_search_dir),
                dashboards: crate::dashboards::DashboardStore::new(dashboard_dir),
                object_catalog,
                auth: auth.clone(),
                audit,
            }),
        })
    }

    #[cfg(test)]
    #[allow(clippy::unwrap_used)]
    pub async fn default_for_tests() -> Self {
        Self::default_for_tests_with_config(Config::default()).await
    }

    #[cfg(test)]
    #[allow(clippy::unwrap_used, clippy::expect_used)]
    pub async fn default_for_tests_with_config(config: Config) -> Self {
        Self::try_for_tests_with_config(config)
            .await
            .expect("test configuration builds an app state")
    }

    /// The test builder without the panic, so a test can assert that a rejected
    /// configuration fails here instead of at the first delivery.
    #[cfg(test)]
    #[allow(clippy::unwrap_used)]
    pub async fn try_for_tests_with_config(mut config: Config) -> anyhow::Result<Self> {
        use tokio::sync::mpsc;
        // Kept for the life of the process: the services below flush from
        // background tasks and must not write into the working directory.
        let dir = tempfile::tempdir().unwrap().keep();
        config.storage.data_dir = dir.clone();
        config.logs.data_dir = dir.join("logs");
        // Blocks now carry a durability handshake, so the index task can
        // confirm the sidecar write before the flush commits its WAL.
        let (tx, mut metadata_rx) =
            mpsc::unbounded_channel::<parqtel_core::storage::PendingIndex>();
        let (ltx, _) = mpsc::unbounded_channel::<parqtel_core::storage::PendingIndex>();
        let (ttx, _) = mpsc::unbounded_channel::<parqtel_core::storage::PendingIndex>();
        let index = Arc::new(RwLock::new(BlockIndex::new(&dir)));
        let log_index = Arc::new(RwLock::new(BlockIndex::new(&dir.join("logs"))));
        let trace_dir = config.storage.data_dir.join("traces");
        let trace_index = Arc::new(RwLock::new(BlockIndex::new(&trace_dir)));
        let index_stores: [Arc<parqtel_core::BlockIndexStore>; 3] = [
            Arc::new(parqtel_core::BlockIndexStore::at_path(
                dir.join("index.json"),
            )),
            Arc::new(parqtel_core::BlockIndexStore::at_path(
                dir.join("logs/index.json"),
            )),
            Arc::new(parqtel_core::BlockIndexStore::at_path(
                dir.join("traces/index.json"),
            )),
        ];
        // Index-update task (mirrors main.rs wiring): flushed-block metadata
        // flows into the shared BlockIndex so block-backed queries work in
        // tests exactly as in production.
        {
            let idx = index.clone();
            let store = index_stores[0].clone();
            tokio::spawn(async move {
                while let Some(pending) = metadata_rx.recv().await {
                    let path = pending.meta.path.clone();
                    let wal_range = pending.meta.wal_range;
                    idx.write().await.add(pending.meta);
                    store.mark_dirty();
                    let Some(ack) = pending.durable else {
                        continue;
                    };
                    // Ack only after the sidecar write, as the production index task does.
                    let receipt = match parqtel_core::storage::persist_once(&idx, &store).await {
                        Ok(outcome) => parqtel_core::storage::IndexReceipt::Durable {
                            generation: outcome.generation(),
                            path,
                            wal_range,
                        },
                        Err(e) => parqtel_core::storage::IndexReceipt::Failed {
                            path,
                            reason: e.to_string(),
                        },
                    };
                    let _ = ack.send(receipt);
                }
            });
        }
        let executor = QueryExecutor::with_trace_index(
            index.clone(),
            log_index.clone(),
            trace_index,
            parqtel_core::MemoryBuffer::new(),
            config.storage.data_dir.join("traces"),
        );
        let memory_buffer = executor.memory_buffer();
        let contention = Arc::new(parqtel_core::ContentionMetrics::new());
        let dir = dir.to_path_buf();
        let index_stores: [Arc<parqtel_core::BlockIndexStore>; 3] = [
            Arc::new(parqtel_core::BlockIndexStore::at_path(
                dir.join("index.json"),
            )),
            Arc::new(parqtel_core::BlockIndexStore::at_path(
                dir.join("logs/index.json"),
            )),
            Arc::new(parqtel_core::BlockIndexStore::at_path(
                dir.join("traces/index.json"),
            )),
        ];

        Self::new(
            IngestionService::new(config.storage.clone(), tx)
                .with_memory_buffer(memory_buffer.clone())
                .with_contention(contention.clone()),
            LogIngestionService::new(config.logs.clone(), ltx)
                .with_memory_buffer(memory_buffer.clone())
                .with_contention(contention.clone()),
            TraceIngestionService::new(config.storage.clone(), ttx)
                .with_memory_buffer(memory_buffer)
                .with_contention(contention.clone()),
            PipelineRegistry::new(),
            executor,
            index,
            config,
            vec![],
            "".into(),
            contention,
            index_stores,
            None,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use parqtel_core::config::{AlertmanagerRoutingConfig, ReceiverConfig, WebhookReceiverConfig};

    /// An unresolved `${VAR}` used to fall back to no dispatcher at all: the
    /// evaluator kept firing alerts that nothing delivered. Startup must abort
    /// instead, so the operator sees the misconfiguration.
    #[tokio::test]
    async fn an_unresolved_receiver_secret_fails_state_construction() {
        let mut config = Config::default();
        config.alerting.routing = Some(AlertmanagerRoutingConfig {
            receivers: vec![ReceiverConfig {
                name: "ops".into(),
                webhook_configs: vec![WebhookReceiverConfig {
                    url: "${PARQTEL_TEST_UNSET_RECEIVER_SECRET}".into(),
                    ..WebhookReceiverConfig::default()
                }],
                ..ReceiverConfig::default()
            }],
            ..AlertmanagerRoutingConfig::default()
        });

        let error = AppState::try_for_tests_with_config(config)
            .await
            .err()
            .expect("an unresolved receiver secret must abort startup");
        assert!(
            error.to_string().contains("Alertmanager dispatcher"),
            "unexpected error: {error}"
        );
    }

    /// No routing section means no dispatcher, and that stays a valid state.
    #[tokio::test]
    async fn no_routing_section_builds_state_without_a_dispatcher() {
        let state = AppState::default_for_tests_with_config(Config::default()).await;
        assert!(state.inner.alert_dispatcher.is_none());
    }
}
