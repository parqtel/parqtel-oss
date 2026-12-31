pub mod attr_index;
pub mod block_file;
pub mod block_filter;
pub mod block_source;
pub mod block_store;
pub mod compactor;
pub mod forward_ledger;
mod index;
pub mod index_region;
pub mod log_index;
pub mod object_catalog;
pub mod object_io;
pub mod ownership;
pub mod persist;
mod pushdown;
pub mod retention;
pub mod rollup;
pub mod scanner;
pub mod series_index;
mod stream_compactor;
pub mod term_index;

pub use block_file::{read_compacted_sources_from, write_block_file, FooterIndex};
pub use block_store::{BlockObject, BlockStore, LocalBlockStore};
pub use compactor::Compactor;
pub use index::{
    advance_wal_commit, block_footer_wal_range, reconcile, set_catalog_interval, BlockIndex,
    BlockIndexStore, BufferedRows, DatasetStats, IndexReceipt, Listed, PendingIndex,
};
pub use index_region::{index_text, index_text_from, RegionPointer};
pub use log_index::{LogIndexBuilder, LogIndexTable, LogSkipIndex, LOG_INDEX_FOOTER_KEY};
pub use object_catalog::{
    signal_name, unsettled_keys, CatalogBlock, CatalogDelta, CatalogManifest, CatalogView,
    ObjectCatalog,
};
pub use ownership::OwnershipRegistry;
pub use persist::{persist_blocking, persist_once, run_index_persist_loop, PersistOutcome};
pub use pushdown::Pushdown;
pub use retention::{RetentionHold, RetentionPolicy};
pub use rollup::{
    read_tier, record_rollup_read, rollup_metrics_snapshot, start_rollups, Bucket, RollupHandle,
    RollupMetricsSnapshot, RollupService, Tier, TierRead,
};
pub use scanner::{
    block_level, LogColumnPrefilter, LogParts, LogRowFilter, LogScan, LogScanCost, LogScanStats,
    RowBudget, ScanMetricsSnapshot, ScanPermit, ScanRequest, Scanner, SpanColumns, SpanParts,
    SpanScan, TraceSearch, LOG_LABEL_COLUMNS, SCAN_BLOCK_LEVELS,
};
#[cfg(any(test, feature = "test-hooks"))]
pub use scanner::{set_before_read, BeforeRead};
pub use scanner::{volume_bucket, volume_width, VOLUME_BUCKETS};
pub use series_index::{
    SeriesIndex, SeriesSelector, SeriesTable, SeriesTableBuilder, SeriesTableRun, ValueTest,
    SERIES_INDEX_FOOTER_KEY,
};

use crate::config::BlockConfig;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Handle for the background maintenance tasks of one signal, so a graceful
/// shutdown can stop them and flush the index exactly once.
pub struct MaintenanceHandle {
    compactor: tokio::task::JoinHandle<()>,
    retention: tokio::task::JoinHandle<()>,
    persist: tokio::task::JoinHandle<()>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
}

impl MaintenanceHandle {
    /// Signals every task to stop.
    pub fn stop(&self) {
        let _ = self.shutdown_tx.send(true);
    }
    /// Signals every task to stop and waits for them, bounded by `timeout`.
    ///
    /// The persistence task performs a final pass before returning, so once
    /// this resolves the sidecar reflects every block that was written.
    pub async fn shutdown(self, timeout: std::time::Duration) {
        let _ = self.shutdown_tx.send(true);
        let _ = tokio::time::timeout(timeout, async {
            let _ = self.compactor.await;
            let _ = self.retention.await;
            let _ = self.persist.await;
        })
        .await;
    }
}

/// Starts background maintenance tasks for one signal.
///
/// Three tasks share one index lock and one store:
///
/// * the compactor merges small and tiered blocks,
/// * retention deletes expired blocks,
/// * the persistence loop writes the sidecar on a debounce.
///
/// All three take the index lock only for in-memory work — selection under a
/// read lock, publication as a single swap under the write lock. Every
/// filesystem and Parquet operation runs on the blocking pool, so no tokio
/// worker is parked on disk I/O while holding a lock every query needs.
///
/// `retention_interval_secs` controls the sweep cadence and
/// `persist_interval_secs` the sidecar debounce. The caller constructs the
/// `store` from the `BlockIndex` while it still holds it directly, which keeps
/// the sidecar path defined in exactly one place.
pub fn start_maintenance(
    index: Arc<RwLock<BlockIndex>>,
    store: Arc<BlockIndexStore>,
    config: BlockConfig,
    retention_interval_secs: u64,
    persist_interval_secs: u64,
) -> MaintenanceHandle {
    start_maintenance_owned(
        index,
        store,
        config,
        retention_interval_secs,
        persist_interval_secs,
        Arc::new(OwnershipRegistry::everything()),
        None,
    )
}

/// As [`start_maintenance`], but compaction and retention only retire blocks
/// this node owns. A sharded node shares the catalog with other writers; using
/// the unscoped variant there would let it delete their blocks.
#[allow(clippy::too_many_arguments)]
pub fn start_maintenance_owned(
    index: Arc<RwLock<BlockIndex>>,
    store: Arc<BlockIndexStore>,
    config: BlockConfig,
    retention_interval_secs: u64,
    persist_interval_secs: u64,
    ownership: Arc<OwnershipRegistry>,
    hold: Option<RetentionHold>,
) -> MaintenanceHandle {
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    let compactor = tokio::spawn(Compactor::run_loop_scoped(
        index.clone(),
        store.clone(),
        config.clone(),
        shutdown_rx.clone(),
        ownership.clone(),
    ));
    let retention = tokio::spawn(RetentionPolicy::run_loop_scoped(
        index.clone(),
        store.clone(),
        config,
        retention_interval_secs,
        shutdown_rx.clone(),
        ownership,
        hold,
    ));
    let persist = tokio::spawn(run_index_persist_loop(
        index,
        store,
        std::time::Duration::from_secs(persist_interval_secs.max(1)),
        shutdown_rx,
    ));

    MaintenanceHandle {
        compactor,
        retention,
        persist,
        shutdown_tx,
    }
}

/// Tests that need the process-wide compaction scan budget to themselves (the
/// compactor reserves all of it, so any concurrent reservation makes a pass
/// defer) hold this lock.
#[cfg(test)]
pub(crate) static COMPACTION_BUDGET_TEST: tokio::sync::Mutex<()> =
    tokio::sync::Mutex::const_new(());

#[cfg(test)]
mod tests;
