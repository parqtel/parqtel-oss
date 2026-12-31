//! `parqtel` server binary: configuration, startup and subcommand dispatch.

mod audit;
mod auth;
mod cli;
mod commands;
mod dashboards;
mod grpc;
mod handlers;
mod kafka;
mod limits;
mod metrics;
mod otel_sli;
mod recovery;
mod remote_buffer;
mod router;
mod ruler;
mod saved_searches;
mod server;
mod state;
mod tasks;
mod telemetry;
#[cfg(test)]
mod tests;
mod tls;

// glibc malloc keeps the freed memory of a block encode and a WAL replay
// resident (the process held ~4.6 GiB it no longer used after ingesting at
// Prometheus-mirror volume); jemalloc returns it to the OS.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use crate::cli::{Cli, Commands};
use crate::recovery::reconcile_and_persist;
use clap::Parser;
use figment::{
    providers::{Env, Format, Serialized, Toml},
    Figment,
};
use parqtel_core::{BlockIndex, BlockIndexStore, Config};
use std::sync::Arc;

/// Compaction budgets for `role=compactor`, which serves no ingest or queries
/// and so can spend the whole machine on merging. They sit under the file, env
/// and CLI layers: an operator's explicit value always wins.
const COMPACTOR_BUDGETS: [(&str, u64); 8] = [
    ("storage.compaction_max_rows_per_pass", 64_000_000),
    ("storage.compaction_max_level_one_merges_per_pass", 8),
    ("storage.compaction_max_tier_two_merges_per_pass", 8),
    ("storage.compaction_max_merges_per_pass", 32),
    ("logs.compaction_max_rows_per_pass", 64_000_000),
    ("logs.compaction_max_level_one_merges_per_pass", 8),
    ("logs.compaction_max_tier_two_merges_per_pass", 8),
    ("logs.compaction_max_merges_per_pass", 32),
];

/// All config layers. The role can come from the file, the environment or the
/// CLI, so it is read from the merged result and a compactor then gets its
/// larger budgets rebuilt under those same layers.
fn load_figment(cli: &Cli) -> anyhow::Result<Figment> {
    let figment = config_layers(cli, false);
    if figment.extract_inner::<parqtel_core::config::NodeRole>("server.role")?
        == parqtel_core::config::NodeRole::Compactor
    {
        return Ok(config_layers(cli, true));
    }
    Ok(figment)
}

/// Defaults, optional compactor budgets, the config file, env and CLI overrides,
/// in increasing priority.
fn config_layers(cli: &Cli, compactor: bool) -> Figment {
    let mut figment = Figment::from(Serialized::defaults(Config::default()));
    if compactor {
        for (key, value) in COMPACTOR_BUDGETS {
            figment = figment.merge(Serialized::default(key, value));
        }
    }
    if let Some(config_path) = &cli.config {
        figment = figment.merge(Toml::file(config_path));
    } else if std::path::Path::new("config/default.toml").exists() {
        figment = figment.merge(Toml::file("config/default.toml"));
    }

    // Accept both env spellings: `PARQTEL_SECTION__KEY` (what the prefix
    // strip naturally yields) and the documented `PARQTEL__SECTION__KEY`.
    // Without the second provider, the leading `__` leaves an empty first
    // key segment and the value is silently ignored (verified empirically
    // against /api/v1/stats: PARQTEL__QUERY__MAX_SERIES never applied).
    figment = figment.merge(Env::prefixed("PARQTEL_").split("__"));
    figment = figment.merge(Env::prefixed("PARQTEL__").split("__"));

    // Apply CLI overrides
    if let Some(bind) = &cli.bind {
        figment = figment.merge(Serialized::default("server.bind_address", bind));
    }
    if let Some(data_dir) = &cli.data_dir {
        figment = figment.merge(Serialized::default("storage.data_dir", data_dir.clone()));
        figment = figment.merge(Serialized::default("logs.data_dir", data_dir.join("logs")));
    }
    if let Some(language) = &cli.query_language {
        figment = figment.merge(Serialized::default("query.language", language));
    }
    if let Some(level) = &cli.log_level {
        figment = figment.merge(Serialized::default("telemetry.log_level", level));
    }
    if let Some(role) = &cli.role {
        figment = figment.merge(Serialized::default("server.role", role));
    }
    if let Some(node_id) = &cli.node_id {
        figment = figment.merge(Serialized::default("server.node_id", node_id));
    }
    figment
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Both tonic and tokio-rustls are linked; install one process-wide
    // CryptoProvider explicitly instead of relying on feature auto-detection.
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let cli = Cli::parse();

    // `translate` is pure text work: it needs no config, logging, or storage, so it runs before
    // any of them and its stdout holds only the PromQL.
    if let Some(Commands::Translate { from, to, expr }) = &cli.command {
        return commands::run_translate(from, to, expr);
    }
    if let Some(Commands::Lint { lang, expr }) = &cli.command {
        return commands::run_lint(lang, expr);
    }

    // 1. Load Configuration
    // The role is only known after every layer is merged, and a compactor starts
    // from larger compaction budgets than the other roles, so the layers are
    // built once to read the role and again with those budgets under them.
    let figment = load_figment(&cli)?;

    let mut config: Config = figment.extract()?;
    if config.server.dataset != "default" {
        // One dataset per process: every signal lives under a dataset prefix,
        // so a second instance cannot read or retain this one's blocks.
        config.storage.data_dir = config.storage.data_dir.join(&config.server.dataset);
        config.logs.data_dir = config.logs.data_dir.join(&config.server.dataset);
    }
    config.validate()?;
    tracing::debug!(
        log_level = %config.telemetry.log_level,
        log_format = %config.telemetry.log_format,
        "configuration validated"
    );

    // 2. Initialize Telemetry
    // Self-observability: leveled console logs, plus OTLP traces + SLI metrics
    // when `telemetry.otlp_enabled` (flushed on graceful shutdown below).
    let telemetry_guard = telemetry::init(&config.telemetry);
    if config.telemetry.otlp_enabled && !telemetry_guard.is_enabled() {
        eprintln!(
            "parqtel: telemetry.otlp_enabled=true but the OTLP SDK failed to \
             initialise — continuing with console logs only"
        );
    }
    otel_sli::configure_profiling(
        config.telemetry.profiling_enabled,
        config.telemetry.profiling_frequency,
    );

    tracing::info!(
        version = env!("CARGO_PKG_VERSION"),
        bind = config.server.bind_address,
        data_dir = ?config.storage.data_dir,
        logs_dir = ?config.logs.data_dir,
        log_level = %config.telemetry.log_level,
        log_format = %config.telemetry.log_format,
        otlp_enabled = config.telemetry.otlp_enabled,
        otlp_endpoint = %config.telemetry.otlp_endpoint,
        self_telemetry_active = telemetry_guard.is_enabled(),
        profiling_enabled = config.telemetry.profiling_enabled,
        "parqtel starting"
    );

    // 3. Setup Directories and Indexes
    std::fs::create_dir_all(&config.storage.data_dir)?;
    std::fs::create_dir_all(&config.logs.data_dir)?;

    // Resolve the configured backend once, before any index is loaded,
    // reconciled or dispatched on. An enabled but unreachable or unreadable
    // object store fails here for every command, including the read-only ones,
    // instead of quietly serving whatever happens to be on local disk.
    // Roles that publish into the shared catalog must be able to write it:
    // prove that now rather than on the first flush.
    let publishes = config.server.role.runs_catalog_publish()
        && matches!(cli.command, None | Some(Commands::Serve));
    let object_catalog = state::resolve_block_store(&config, |catalog| {
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current()
                .block_on(catalog.claim_dataset(&config.server.dataset, publishes))
        })
        .map_err(|e| anyhow::anyhow!("object store dataset check failed: {e}"))?;
        if !publishes {
            return Ok(());
        }
        let node_id = config.server.resolved_node_id();
        // One compactor per prefix, whatever it is called.
        let lease = match config.server.role {
            parqtel_core::config::NodeRole::Compactor => "compactor".to_string(),
            _ => format!("writer-{node_id}"),
        };
        let interval = std::time::Duration::from_secs(config.object_store.catalog_interval_secs);
        tokio::task::block_in_place(|| {
            tokio::runtime::Handle::current().block_on(async {
                catalog.check_publish(&node_id).await?;
                catalog.acquire_lease(&lease, interval).await
            })
        })
        .map_err(|e| anyhow::anyhow!("object store publish check failed: {e}"))
    })?;

    // The store is built while the index is still held directly, so the
    // sidecar path is defined in exactly one place (BlockIndex::new).
    let mut index = BlockIndex::new(&config.storage.data_dir);
    index.load().unwrap_or_default();
    let index_store = Arc::new(BlockIndexStore::new(&index));
    // The sidecar is a cache of on-disk state, so a lost, stale or
    // hand-restored index would otherwise hide blocks that are present and
    // perfectly readable. Reconcile, then persist so the repair sticks.
    reconcile_and_persist(
        &mut index,
        &index_store,
        parqtel_core::SignalType::Metrics,
        "metrics",
    );
    tracing::debug!(blocks = index.blocks.len(), "metrics block index loaded");
    let index = Arc::new(tokio::sync::RwLock::new(index));

    let mut log_index = BlockIndex::new(&config.logs.data_dir);
    log_index.load().unwrap_or_default();
    let log_index_store = Arc::new(BlockIndexStore::new(&log_index));
    reconcile_and_persist(
        &mut log_index,
        &log_index_store,
        parqtel_core::SignalType::Logs,
        "logs",
    );
    tracing::debug!(blocks = log_index.blocks.len(), "logs block index loaded");
    let log_index = Arc::new(tokio::sync::RwLock::new(log_index));

    // 4. Handle Subcommands
    match cli.command.unwrap_or(Commands::Serve) {
        Commands::Serve => {
            server::run_server(
                config,
                index,
                index_store,
                log_index,
                log_index_store,
                telemetry_guard,
                object_catalog,
            )
            .await?
        }
        Commands::Compact => commands::run_compact(config, index, log_index).await?,
        Commands::Inspect => commands::run_inspect(index, log_index).await?,
        Commands::Export {
            metric,
            start,
            end,
            output,
        } => commands::run_export(config, index, metric, start, end, output).await?,
        // Handled before config and logging load; see the early return above.
        Commands::Translate { .. } => unreachable!("translate returns before the server starts"),
        Commands::Lint { .. } => unreachable!("lint returns before the server starts"),
    }

    Ok(())
}

#[cfg(test)]
mod config_layer_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;

    fn budgets(figment: &Figment) -> (u64, usize, usize) {
        let config: Config = figment.extract().unwrap();
        (
            config.storage.compaction_max_rows_per_pass,
            config.storage.compaction_max_level_one_merges_per_pass,
            config.logs.compaction_max_level_one_merges_per_pass,
        )
    }

    fn cli(config: Option<&std::path::Path>, role: Option<&str>) -> Cli {
        Cli {
            config: config.map(Into::into),
            bind: None,
            data_dir: None,
            log_level: None,
            role: role.map(Into::into),
            query_language: None,
            node_id: None,
            command: None,
        }
    }

    fn write(dir: &tempfile::TempDir, toml: &str) -> std::path::PathBuf {
        let file = dir.path().join("parqtel.toml");
        std::fs::write(&file, toml).unwrap();
        file
    }

    /// The role comes from the config file alone, not the CLI: a compactor gets
    /// the larger budgets, any other role keeps today's.
    #[test]
    fn the_role_is_read_from_the_merged_config() {
        let dir = tempfile::tempdir().unwrap();
        let compactor = write(&dir, "[server]\nrole = \"compactor\"\n");
        assert_eq!(
            budgets(&load_figment(&cli(Some(&compactor), None)).unwrap()),
            (64_000_000, 8, 8)
        );

        let writer = write(&dir, "[server]\nrole = \"writer\"\n");
        assert_eq!(
            budgets(&load_figment(&cli(Some(&writer), None)).unwrap()),
            (16_000_000, 2, 2)
        );

        // The CLI flag wins over the file, in either direction.
        assert_eq!(
            budgets(&load_figment(&cli(Some(&writer), Some("compactor"))).unwrap()),
            (64_000_000, 8, 8)
        );
        assert_eq!(
            budgets(&load_figment(&cli(Some(&compactor), Some("all"))).unwrap()),
            (16_000_000, 2, 2)
        );
    }

    /// A value the operator sets wins over the role's, including one that equals
    /// the all-role default.
    #[test]
    fn an_explicit_budget_beats_the_compactor_default() {
        let dir = tempfile::tempdir().unwrap();
        let file = write(
            &dir,
            "[server]\nrole = \"compactor\"\n[storage]\ncompaction_max_rows_per_pass = 16000000\n",
        );
        assert_eq!(
            budgets(&load_figment(&cli(Some(&file), None)).unwrap()),
            (16_000_000, 8, 8)
        );
    }
}
