//! Core shared types and storage logic for parqtel.
//!
//! This crate contains the foundational data models, configuration types,
//! and storage schema definitions used across the parqtel workspace.

pub mod buffer;
pub mod config;
pub mod engine;
pub mod error;
pub mod models;
pub mod storage;
pub mod telemetry;
pub mod text;
pub mod wal;

pub use buffer::MemoryBuffer;
pub use config::{
    compression_from_name, BlockConfig, Config, LogBlockConfig, RetentionConfig, RollupConfig,
    ServerConfig, TailSamplingConfig,
};
pub use engine::StorageEngine;
pub use error::{Error, Result};
pub use models::*;
pub use storage::{
    block_level, rollup_metrics_snapshot, start_maintenance, start_maintenance_owned,
    start_rollups, BlockIndex, BlockIndexStore, MaintenanceHandle, OwnershipRegistry,
    RetentionHold, RetentionPolicy, RollupHandle, RollupMetricsSnapshot, RollupService, RowBudget,
    ScanMetricsSnapshot, Scanner, SeriesSelector, SCAN_BLOCK_LEVELS,
};
pub use telemetry::{ContentionMetrics, FlushGuard, Histogram};
