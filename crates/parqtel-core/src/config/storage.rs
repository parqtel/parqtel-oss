use crate::error::{Error, Result};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Configuration for storage blocks (Parquet files).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockConfig {
    /// Storage backend to use (e.g. "parquet").
    #[serde(default = "default_backend")]
    pub backend: String,
    /// Path to the directory where data blocks are stored.
    pub data_dir: PathBuf,
    /// Duration of a single data block in seconds.
    pub block_duration_secs: u64,
    /// Maximum number of rows allowed in a single block.
    pub max_rows_per_block: usize,
    /// Compression codec to use for Parquet files (zstd, snappy, lz4, none).
    pub compression: String,
    /// Compression level for codecs that support tuning (e.g. zstd 1-22).
    /// `None` uses the codec's built-in default.
    #[serde(default)]
    pub compression_level: Option<i32>,
    /// Data retention in days.
    pub retention_days: u64,
    /// Interval between compaction passes in seconds; defaults to five minutes
    /// so closed metric windows do not wait an hour to roll up.
    pub compaction_interval_secs: u64,
    /// Number of rows per row group in Parquet files.
    pub row_group_size: usize,
    /// Maximum number of source blocks merged into one compacted block.
    ///
    /// Derived from block size rather than fixed: merging too few leaves the
    /// small-block population growing faster than compaction removes it, and
    /// merging too many makes one cycle's cost unbounded.
    #[serde(default = "default_compaction_max_merge_blocks")]
    pub compaction_max_merge_blocks: usize,
    /// Maximum number of merges a single compaction cycle performs.
    ///
    /// Bounds the work (and the disk I/O) one cycle can do, so compaction
    /// cannot monopolise the disk on a busy cluster.
    #[serde(default = "default_compaction_max_merges_per_pass")]
    pub compaction_max_merges_per_pass: usize,
    /// Maximum rows one compaction cycle may rewrite across both merge passes.
    #[serde(default = "default_compaction_max_rows_per_pass")]
    pub compaction_max_rows_per_pass: u64,
    /// Maximum L0 to L1 merges a single compaction cycle performs.
    #[serde(default = "default_compaction_max_level_one_merges_per_pass")]
    pub compaction_max_level_one_merges_per_pass: usize,
    /// Maximum L1 to L2 merges a single compaction cycle performs.
    #[serde(default = "default_compaction_max_tier_two_merges_per_pass")]
    pub compaction_max_tier_two_merges_per_pass: usize,
    /// Trace-only overrides of the block settings above (`[storage.traces]`).
    #[serde(default)]
    pub traces: TraceBlockConfig,
}

/// Trace block settings that differ from `[storage]`. Spans are wider than
/// metric points and are queried by trace id, so their block and row group sizes
/// are tuned separately. A key left unset inherits the `[storage]` value.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceBlockConfig {
    /// Duration of a single trace block in seconds.
    pub block_duration_secs: Option<u64>,
    /// Maximum number of spans in a single trace block.
    pub max_rows_per_block: Option<usize>,
    /// Number of spans per row group in trace blocks.
    pub row_group_size: Option<usize>,
    /// Trace retention in days.
    pub retention_days: Option<u64>,
}

fn default_backend() -> String {
    "parquet".into()
}

fn default_compaction_max_merge_blocks() -> usize {
    12
}

fn default_compaction_max_merges_per_pass() -> usize {
    8
}

fn default_compaction_max_rows_per_pass() -> u64 {
    16_000_000
}

fn default_compaction_max_level_one_merges_per_pass() -> usize {
    2
}

fn default_compaction_max_tier_two_merges_per_pass() -> usize {
    2
}

impl Default for BlockConfig {
    fn default() -> Self {
        Self {
            backend: "parquet".into(),
            data_dir: PathBuf::from("data"),
            block_duration_secs: 7200,
            max_rows_per_block: 1_000_000,
            compression: "zstd".into(),
            compression_level: None,
            retention_days: 7,
            compaction_interval_secs: 300,
            row_group_size: 100_000,
            compaction_max_merge_blocks: default_compaction_max_merge_blocks(),
            compaction_max_merges_per_pass: default_compaction_max_merges_per_pass(),
            compaction_max_rows_per_pass: default_compaction_max_rows_per_pass(),
            compaction_max_level_one_merges_per_pass:
                default_compaction_max_level_one_merges_per_pass(),
            compaction_max_tier_two_merges_per_pass:
                default_compaction_max_tier_two_merges_per_pass(),
            traces: TraceBlockConfig::default(),
        }
    }
}

impl BlockConfig {
    /// The settings trace blocks use: this config with the `[storage.traces]`
    /// overrides applied and `data_dir` pointed at the trace block directory.
    pub fn for_traces(&self, data_dir: PathBuf) -> BlockConfig {
        let overrides = &self.traces;
        BlockConfig {
            data_dir,
            block_duration_secs: overrides
                .block_duration_secs
                .unwrap_or(self.block_duration_secs),
            max_rows_per_block: overrides
                .max_rows_per_block
                .unwrap_or(self.max_rows_per_block),
            row_group_size: overrides.row_group_size.unwrap_or(self.row_group_size),
            retention_days: overrides.retention_days.unwrap_or(self.retention_days),
            traces: TraceBlockConfig::default(),
            ..self.clone()
        }
    }

    /// Validates this block config on its own.
    pub fn validate(&self) -> Result<()> {
        let mut errors = Vec::new();
        self.validate_into("storage", &mut errors);
        if errors.is_empty() {
            Ok(())
        } else {
            Err(Error::Validation(errors.join("; ")))
        }
    }

    /// Appends any problems to `errors`, prefixed with `prefix`.
    ///
    /// Shared with [`LogBlockConfig`] via a common shape so the metrics and
    /// logs blocks cannot drift: the two carry the same knobs, and only the
    /// prefix differs.
    pub(crate) fn validate_into(&self, prefix: &str, errors: &mut Vec<String>) {
        if self.data_dir.as_os_str().is_empty() {
            errors.push(format!("{prefix}.data_dir must be a non-empty path"));
        }
        if !super::VALID_COMPRESSION_CODECS.contains(&self.compression.as_str()) {
            errors.push(format!(
                "{prefix}.compression must be one of: {}",
                super::VALID_COMPRESSION_CODECS.join(", ")
            ));
        }
        if let Some(level) = self.compression_level {
            super::validate_compression_level(
                level,
                &format!("{prefix}.compression_level"),
                errors,
            );
        }
        // `row_group_size` is the knob the scanner's row-group pruning depends
        // on: a row group larger than a whole block means pruning can never
        // help, which is a silent performance regression rather than an error.
        if self.row_group_size == 0 {
            errors.push(format!("{prefix}.row_group_size must be greater than 0"));
        } else if self.row_group_size > self.max_rows_per_block {
            errors.push(format!(
                "{prefix}.row_group_size ({}) must not exceed {prefix}.max_rows_per_block ({})",
                self.row_group_size, self.max_rows_per_block
            ));
        }
        // The trace overrides resolve against this config, so they are checked
        // as the config trace blocks actually use.
        let traces = &self.traces;
        if traces.max_rows_per_block == Some(0) {
            errors.push(format!(
                "{prefix}.traces.max_rows_per_block must be greater than 0"
            ));
        }
        if traces.row_group_size == Some(0) {
            errors.push(format!(
                "{prefix}.traces.row_group_size must be greater than 0"
            ));
        }
        let resolved = self.for_traces(self.data_dir.clone());
        if resolved.row_group_size > resolved.max_rows_per_block
            && (traces.row_group_size.is_some() || traces.max_rows_per_block.is_some())
        {
            errors.push(format!(
                "{prefix}.traces.row_group_size ({}) must not exceed the trace max_rows_per_block ({})",
                resolved.row_group_size, resolved.max_rows_per_block
            ));
        }
    }
}

/// Configuration for log storage blocks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogBlockConfig {
    /// Path to the directory where log blocks are stored.
    pub data_dir: PathBuf,
    /// Duration of a single log block in seconds.
    pub block_duration_secs: u64,
    /// Maximum number of rows allowed in a single block.
    pub max_rows_per_block: usize,
    /// Compression codec to use for Parquet files (zstd, snappy, lz4, none).
    pub compression: String,
    /// Compression level for codecs that support tuning (e.g. zstd 1-22).
    /// `None` uses the codec's built-in default.
    #[serde(default)]
    pub compression_level: Option<i32>,
    /// Data retention in days.
    pub retention_days: u64,
    /// Interval between compaction passes in seconds.
    pub compaction_interval_secs: u64,
    /// Number of rows per row group in Parquet files.
    pub row_group_size: usize,
    /// Maximum number of source blocks merged into one compacted block.
    #[serde(default = "default_compaction_max_merge_blocks")]
    pub compaction_max_merge_blocks: usize,
    /// Maximum number of merges a single compaction cycle performs.
    #[serde(default = "default_compaction_max_merges_per_pass")]
    pub compaction_max_merges_per_pass: usize,
    #[serde(default = "default_compaction_max_rows_per_pass")]
    pub compaction_max_rows_per_pass: u64,
    #[serde(default = "default_compaction_max_level_one_merges_per_pass")]
    pub compaction_max_level_one_merges_per_pass: usize,
    #[serde(default = "default_compaction_max_tier_two_merges_per_pass")]
    pub compaction_max_tier_two_merges_per_pass: usize,
    /// Writes a word index beside each log block, which makes ranked search by
    /// whole words fast and costs disk. Off by default.
    #[serde(default)]
    pub term_index: bool,
}

impl Default for LogBlockConfig {
    fn default() -> Self {
        Self {
            term_index: false,
            data_dir: PathBuf::from("data/logs"),
            block_duration_secs: 1800,
            max_rows_per_block: 200_000,
            compression: "zstd".into(),
            compression_level: None,
            retention_days: 3,
            compaction_interval_secs: 3600,
            row_group_size: 20_000,
            compaction_max_merge_blocks: default_compaction_max_merge_blocks(),
            compaction_max_merges_per_pass: default_compaction_max_merges_per_pass(),
            compaction_max_rows_per_pass: default_compaction_max_rows_per_pass(),
            compaction_max_level_one_merges_per_pass:
                default_compaction_max_level_one_merges_per_pass(),
            compaction_max_tier_two_merges_per_pass:
                default_compaction_max_tier_two_merges_per_pass(),
        }
    }
}

impl From<LogBlockConfig> for BlockConfig {
    fn from(log: LogBlockConfig) -> Self {
        Self {
            backend: "parquet".into(),
            data_dir: log.data_dir,
            block_duration_secs: log.block_duration_secs,
            max_rows_per_block: log.max_rows_per_block,
            compression: log.compression,
            compression_level: log.compression_level,
            retention_days: log.retention_days,
            compaction_interval_secs: log.compaction_interval_secs,
            row_group_size: log.row_group_size,
            compaction_max_merge_blocks: log.compaction_max_merge_blocks,
            compaction_max_merges_per_pass: log.compaction_max_merges_per_pass,
            compaction_max_rows_per_pass: log.compaction_max_rows_per_pass,
            compaction_max_level_one_merges_per_pass: log.compaction_max_level_one_merges_per_pass,
            compaction_max_tier_two_merges_per_pass: log.compaction_max_tier_two_merges_per_pass,
            traces: TraceBlockConfig::default(),
        }
    }
}

impl LogBlockConfig {
    /// Validates this log block config on its own.
    pub fn validate(&self) -> Result<()> {
        let mut errors = Vec::new();
        self.validate_into("logs", &mut errors);
        if errors.is_empty() {
            Ok(())
        } else {
            Err(Error::Validation(errors.join("; ")))
        }
    }

    /// Delegates to [`BlockConfig::validate_into`] so the logs block is held
    /// to exactly the same rules as the metrics block. Only the error prefix
    /// differs.
    pub(crate) fn validate_into(&self, prefix: &str, errors: &mut Vec<String>) {
        BlockConfig::from(self.clone()).validate_into(prefix, errors)
    }
}

/// Retained for compatibility but Config should be used.
pub struct RetentionConfig;

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    #[test]
    fn defaults_are_valid() {
        assert!(BlockConfig::default().validate().is_ok());
        assert!(LogBlockConfig::default().validate().is_ok());
    }

    /// The log block config must be validated by exactly the same rules as
    /// the metrics one; these are the two places a rule could be added twice
    /// or forgotten.
    #[test]
    fn log_config_rejects_the_same_failures_as_metrics() {
        for bad in [
            LogBlockConfig {
                compression: "bogus".into(),
                ..Default::default()
            },
            LogBlockConfig {
                compression_level: Some(0),
                ..Default::default()
            },
            LogBlockConfig {
                row_group_size: 0,
                ..Default::default()
            },
            LogBlockConfig {
                row_group_size: usize::MAX,
                ..Default::default()
            },
            LogBlockConfig {
                data_dir: PathBuf::new(),
                ..Default::default()
            },
        ] {
            let err = bad.validate().unwrap_err().to_string();
            assert!(err.contains("logs."), "log error must be prefixed: {err}");
        }
    }

    #[test]
    fn log_to_block_conversion_preserves_compression_level() {
        let log = LogBlockConfig {
            compression_level: Some(3),
            ..Default::default()
        };
        assert_eq!(BlockConfig::from(log).compression_level, Some(3));
    }

    /// A key left out of `[storage.traces]` inherits the `[storage]` value, a key
    /// that is set replaces it, and the trace config gets the trace directory.
    #[test]
    fn trace_config_inherits_unset_keys_and_overrides_set_ones() {
        let storage = BlockConfig {
            block_duration_secs: 7200,
            max_rows_per_block: 1_000_000,
            row_group_size: 100_000,
            retention_days: 7,
            traces: TraceBlockConfig {
                max_rows_per_block: Some(200_000),
                row_group_size: Some(10_000),
                retention_days: Some(2),
                ..Default::default()
            },
            ..Default::default()
        };
        let traces = storage.for_traces(PathBuf::from("data/traces"));
        assert_eq!(traces.data_dir, PathBuf::from("data/traces"));
        assert_eq!(traces.block_duration_secs, 7200, "unset: inherited");
        assert_eq!(traces.max_rows_per_block, 200_000);
        assert_eq!(traces.row_group_size, 10_000);
        assert_eq!(traces.retention_days, 2);
        // Metrics blocks keep their own values.
        assert_eq!(storage.max_rows_per_block, 1_000_000);
        assert_eq!(storage.row_group_size, 100_000);
    }

    /// The overrides deserialize under the `traces` key, and a block config
    /// without one gets none.
    #[test]
    fn trace_overrides_deserialize_under_the_traces_key() {
        let base = serde_json::json!({
            "data_dir": "d", "block_duration_secs": 1, "max_rows_per_block": 1_000_000,
            "compression": "zstd", "retention_days": 7, "compaction_interval_secs": 300,
            "row_group_size": 100_000,
        });
        let plain: BlockConfig = serde_json::from_value(base.clone()).unwrap();
        assert_eq!(plain.traces, TraceBlockConfig::default());

        let mut with = base;
        with["traces"] = serde_json::json!({ "row_group_size": 5000 });
        let config: BlockConfig = serde_json::from_value(with).unwrap();
        assert_eq!(config.traces.row_group_size, Some(5000));
        assert_eq!(config.traces.max_rows_per_block, None);
    }

    /// A trace row group larger than the trace block, or a zero, is refused.
    #[test]
    fn trace_overrides_are_validated_as_the_config_traces_use() {
        let bad_group = BlockConfig {
            traces: TraceBlockConfig {
                max_rows_per_block: Some(1_000),
                ..Default::default()
            },
            ..Default::default()
        };
        // Inherits the 100K row group, which exceeds the 1K trace block.
        let err = bad_group.validate().unwrap_err().to_string();
        assert!(err.contains("storage.traces.row_group_size"), "{err}");

        let zero = BlockConfig {
            traces: TraceBlockConfig {
                row_group_size: Some(0),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(zero.validate().is_err());

        let fine = BlockConfig {
            traces: TraceBlockConfig {
                max_rows_per_block: Some(200_000),
                row_group_size: Some(20_000),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(fine.validate().is_ok());
    }
}
