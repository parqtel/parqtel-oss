//! Command-line interface.

use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(author, version, about, long_about = None)]
pub(crate) struct Cli {
    /// Path to configuration file
    #[arg(short, long, env = "PARQTEL_CONFIG")]
    pub(crate) config: Option<PathBuf>,

    /// TCP address to bind to
    #[arg(short, long, env = "PARQTEL_BIND")]
    pub(crate) bind: Option<String>,

    /// Data directory path
    #[arg(short, long, env = "PARQTEL_DATA_DIR")]
    pub(crate) data_dir: Option<PathBuf>,

    /// Log level override
    #[arg(long, env = "RUST_LOG")]
    pub(crate) log_level: Option<String>,

    /// Node role: all | writer | reader | compactor (default: all)
    #[arg(long, global = true, env = "PARQTEL_ROLE", value_parser = ["all", "writer", "reader", "compactor"])]
    pub(crate) role: Option<String>,

    /// Default metric query language: parql | promql (overrides [query] language)
    #[arg(long, global = true, value_parser = ["parql", "promql"])]
    pub(crate) query_language: Option<String>,

    /// Cross-node identity for the shared block catalog (default: HOSTNAME)
    #[arg(long, global = true, env = "PARQTEL_NODE_ID")]
    pub(crate) node_id: Option<String>,

    #[command(subcommand)]
    pub(crate) command: Option<Commands>,
}

#[derive(Subcommand)]
pub(crate) enum Commands {
    /// Start the HTTP server (default)
    Serve,
    /// Run bounded metrics compaction passes and exit; stop serving first
    Compact,
    /// Load index and print storage summary
    Inspect,
    /// Export a metric range to CSV
    Export {
        /// Metric name
        #[arg(long)]
        metric: String,
        /// Start time (ISO 8601)
        #[arg(long)]
        start: String,
        /// End time (ISO 8601)
        #[arg(long)]
        end: String,
        /// Output file path
        #[arg(short, long)]
        output: PathBuf,
    },
    /// Rewrite a ParQL expression to PromQL where a lossless form exists. Refuses (non-zero
    /// exit, no output) constructs that have none.
    Translate {
        /// Source language; only `parql` is supported
        #[arg(long, default_value = "parql")]
        from: String,
        /// Target language; only `promql` is supported
        #[arg(long, default_value = "promql")]
        to: String,
        /// ParQL expression to translate
        expr: String,
    },
    /// Report the constructs that make an expression fail in PromQL. Exits non-zero when there
    /// are findings or a syntax error; exits zero with no output when PromQL accepts it.
    Lint {
        /// Language to lint against; only `promql` is supported
        #[arg(long, default_value = "promql")]
        lang: String,
        /// Expression to lint
        expr: String,
    },
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn role_and_node_id_parse_without_a_subcommand() {
        let cli = Cli::try_parse_from(["parqtel", "--role", "reader", "--node-id", "reader-2"])
            .expect("global role flags parse");
        assert_eq!(cli.role.as_deref(), Some("reader"));
        assert_eq!(cli.node_id.as_deref(), Some("reader-2"));
        assert!(cli.command.is_none());
    }

    #[test]
    fn role_and_node_id_parse_after_serve() {
        let cli = Cli::try_parse_from([
            "parqtel",
            "serve",
            "--role",
            "writer",
            "--node-id",
            "writer-1",
        ])
        .expect("role flags are global");
        assert_eq!(cli.role.as_deref(), Some("writer"));
        assert_eq!(cli.node_id.as_deref(), Some("writer-1"));
        assert!(matches!(cli.command, Some(Commands::Serve)));
    }

    #[test]
    fn query_language_flag_is_global_and_validated() {
        let cli = Cli::try_parse_from(["parqtel", "serve", "--query-language", "promql"])
            .expect("query language parses after serve");
        assert_eq!(cli.query_language.as_deref(), Some("promql"));
        assert!(Cli::try_parse_from(["parqtel", "--query-language", "sql", "serve"]).is_err());
    }
}
