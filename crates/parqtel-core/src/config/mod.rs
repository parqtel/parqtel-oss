mod alert;
mod audit;
mod auth;
mod forward;
mod ingest;
mod object_storage;
mod query;
mod rollup;
mod routing;
mod server;
mod storage;
mod telemetry;

pub use alert::{
    AlertConfig, EgressConfig, NotificationConfig, PostmortemConfig, PresetConfig, PresetMode,
    RouteConfig, SilenceConfig,
};
pub use audit::AuditConfig;
pub use auth::{AuthConfig, AuthScope, AuthTokenConfig, OidcConfig};
pub use forward::ForwardConfig;
pub use ingest::{BufferOverflowPolicy, IngestConfig, TailSamplingConfig};
pub use object_storage::{ObjectStoreConfig, ObjectStoreProvider};
pub use query::{QueryConfig, QueryLanguageSetting, UIConfig};
pub use rollup::RollupConfig;
pub use routing::{
    parse_duration, parse_matcher_str, resolve_secret, resolve_secret_with, AlertRouteConfig,
    AlertingConfig, AlertmanagerReceiverConfig, AlertmanagerRoutingConfig, InhibitRuleConfig,
    MatchOp, MatcherSpec, PagerDutyReceiverConfig, ReceiverConfig, RoutingGlobalConfig,
    SlackReceiverConfig, TeamsReceiverConfig, WebhookReceiverConfig,
};
pub use server::{NodeRole, ServerConfig, TlsConfig};
pub use storage::{BlockConfig, LogBlockConfig, RetentionConfig, TraceBlockConfig};
pub use telemetry::{K8sProviderConfig, TelemetryConfig};

use crate::error::{Error, Result};
use parquet::basic::Compression;
use serde::{Deserialize, Serialize};

/// Global configuration for parqtel.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Config {
    pub server: ServerConfig,
    pub storage: BlockConfig,
    pub logs: LogBlockConfig,
    pub ingest: IngestConfig,
    #[serde(default)]
    pub object_store: ObjectStoreConfig,
    #[serde(default)]
    pub forward: ForwardConfig,
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub audit: AuditConfig,
    pub query: QueryConfig,
    #[serde(default)]
    pub rollup: RollupConfig,
    pub ui: UIConfig,
    pub telemetry: TelemetryConfig,
    pub k8s_provider: K8sProviderConfig,
    pub alerts: AlertConfig,
    #[serde(default)]
    pub alerting: AlertingConfig,
}

impl Config {
    /// The block config trace ingest, compaction, retention and WAL replay use:
    /// `[storage]` with the `[storage.traces]` overrides applied, pointed at the
    /// trace block directory. The trace WAL stays under `storage.data_dir`.
    pub fn trace_storage(&self) -> BlockConfig {
        self.storage
            .for_traces(self.storage.data_dir.join("traces"))
    }

    /// Validates the configuration and returns all errors found.
    pub fn validate(&self) -> Result<()> {
        let mut errors = Vec::new();

        if self.server.bind_address.is_empty() {
            errors.push("server.bind_address cannot be empty".to_string());
        }
        if self.server.dataset.is_empty()
            || !self
                .server
                .dataset
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        {
            errors.push(
                "server.dataset must be non-empty and contain only letters, digits, '-', '_' or '.'"
                    .into(),
            );
        }
        if let Some(tls) = &self.server.tls {
            if tls.cert_path.trim().is_empty() || tls.key_path.trim().is_empty() {
                errors.push("server.tls.cert_path and key_path must both be set".into());
            }
        }
        // Storage and logs share one rule set (see BlockConfig::validate_into);
        // data_dir, compression, compression_level and row_group_size are all
        // covered there.
        self.storage.validate_into("storage", &mut errors);
        self.logs.validate_into("logs", &mut errors);
        self.object_store.validate_into(&mut errors);
        self.forward.validate_into(&mut errors);
        // The ledger lives in one process, and only the all-in-one role runs the retention and
        // compaction that must honour it. A split deployment would let a compactor expire an
        // un-acked block, so it is refused until the ledger state is shared through the catalog.
        if self.forward.enabled && self.server.role != NodeRole::All {
            errors.push("forward.enabled requires server.role = \"all\"".to_string());
        }
        // Forwarding registers blocks only on the WAL commit path. With the WAL off there is
        // no commit, so a block would never be registered and never be held or shipped.
        if self.forward.enabled && !self.ingest.wal_enabled {
            errors.push("forward.enabled requires ingest.wal_enabled = true".to_string());
        }
        self.rollup.validate_into(&mut errors);
        self.ingest.kafka.validate_into(&mut errors);

        let valid_formats = ["text", "json"];
        if !valid_formats.contains(&self.telemetry.log_format.as_str()) {
            errors.push("telemetry.log_format must be 'text' or 'json'".to_string());
        }

        validate_tail_sampling(
            &self.ingest.tail_sampling,
            "ingest.tail_sampling",
            &mut errors,
        );

        if let Some(ref routing) = self.alerting.routing {
            routing.validate_into("alerting.routing", &mut errors);
        }
        if let Err(e) = self.auth.validate() {
            errors.push(e);
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(Error::Validation(errors.join("; ")))
        }
    }
}

/// Validates a tail-sampling policy (and its per-service overrides):
/// ratios must be within 0.0–1.0.
fn validate_tail_sampling(policy: &TailSamplingConfig, path: &str, errors: &mut Vec<String>) {
    let check = |p: &TailSamplingConfig, label: &str, errors: &mut Vec<String>| {
        if !(0.0..=1.0).contains(&p.sampling_ratio) {
            errors.push(format!("{label}.sampling_ratio must be within [0.0, 1.0]"));
        }
    };
    check(policy, path, errors);
    for (service, override_policy) in &policy.per_service {
        check(
            override_policy,
            &format!("{path}.per_service.{service}"),
            errors,
        );
    }
}

/// Highest zstd level the underlying `zstd` crate accepts.
pub const MAX_ZSTD_LEVEL: i32 = 22;

/// Validates a compression level for codecs that take one.
///
/// Only zstd is tunable here; the level is ignored by snappy/lz4/none, which
/// is harmless but worth rejecting so a level is never silently a no-op
/// waiting to be "fixed" later.
fn validate_compression_level(level: i32, path: &str, errors: &mut Vec<String>) {
    if !(1..=MAX_ZSTD_LEVEL).contains(&level) {
        errors.push(format!(
            "{path} must be within 1..={MAX_ZSTD_LEVEL} for the zstd codec, got {level}"
        ));
    }
}

/// Codec names accepted for block compression.
pub const VALID_COMPRESSION_CODECS: [&str; 4] = ["zstd", "snappy", "lz4", "none"];

/// Resolves the codec name plus optional level into a Parquet `Compression`.
///
/// Single definition shared by the block writers and the compactor, which
/// previously each carried their own `match` over the config string. Two copies
/// meant a codec validated in one place could be written differently in the
/// other, and neither could honour a level.
///
/// `level` is applied to zstd and ignored elsewhere; callers that want the
/// codec's built-in default pass `None`.
pub fn compression_from_name(name: &str, level: Option<i32>) -> parquet::basic::Compression {
    match name {
        // An out-of-range level falls back to the codec default rather than
        // failing: config validation already rejects bad values at startup,
        // and this function is also reachable from tests and embedders.
        "zstd" => Compression::ZSTD(match level.map(|l| l.clamp(1, MAX_ZSTD_LEVEL)) {
            Some(l) => parquet::basic::ZstdLevel::try_new(l)
                .unwrap_or_else(|_| parquet::basic::ZstdLevel::default()),
            None => parquet::basic::ZstdLevel::default(),
        }),
        "snappy" => Compression::SNAPPY,
        "lz4" => Compression::LZ4_RAW,
        // "none" and anything unrecognised. Config validation rejects unknown
        // names at startup, so this arm is a defensive default rather than a
        // silent accept.
        _ => Compression::UNCOMPRESSED,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn test_config_defaults() {
        let config = Config::default();
        assert_eq!(config.server.bind_address, "0.0.0.0:8080");
        assert_eq!(config.storage.compression, "zstd");
        assert!(config.ui.enabled);
    }

    /// Forwarding is refused on every split role: the ledger would live in a process that
    /// the compactor never sees, so it could expire un-acked blocks.
    #[test]
    fn test_forward_requires_the_all_in_one_role() {
        for role in [NodeRole::Writer, NodeRole::Reader, NodeRole::Compactor] {
            let mut config = Config::default();
            config.server.role = role;
            config.forward.enabled = true;
            config.forward.endpoint = "https://parqtel.example.com".into();
            config.forward.api_key = Some("pqt_ing_example".into());
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("forward.enabled requires server.role"),
                "role {role:?} must be refused, got: {err}"
            );
        }
    }

    /// Forwarding is refused with the WAL off: no commit means no block is ever registered.
    #[test]
    fn test_forward_requires_the_wal() {
        let mut config = Config::default();
        config.ingest.wal_enabled = false;
        config.forward.enabled = true;
        config.forward.endpoint = "https://parqtel.example.com".into();
        config.forward.api_key = Some("pqt_ing_example".into());
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("forward.enabled requires ingest.wal_enabled"),
            "got: {err}"
        );
    }

    /// The all-in-one role with a complete forward section validates, and forwarding
    /// off validates for any role.
    #[test]
    fn test_forward_is_accepted_on_all_and_ignored_when_disabled() {
        let mut config = Config::default();
        config.forward.enabled = true;
        config.forward.endpoint = "https://parqtel.example.com".into();
        config.forward.api_key = Some("pqt_ing_example".into());
        assert!(config.validate().is_ok());

        let mut config = Config::default();
        config.server.role = NodeRole::Compactor;
        config.forward.enabled = false;
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_config_validation_success() {
        let config = Config::default();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn test_compression_level_validation() {
        // Level 0 (no compression), 23 (beyond the zstd range) and negative
        // must all be rejected at startup rather than silently falling back.
        for bad in [0, -1, 23, i32::MAX] {
            let mut config = Config::default();
            config.storage.compression_level = Some(bad);
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("storage.compression_level"),
                "level {bad} must be rejected, got: {err}"
            );
        }

        let mut config = Config::default();
        config.storage.compression_level = Some(1);
        config.logs.compression_level = Some(22);
        assert!(config.validate().is_ok(), "valid levels must be accepted");
    }

    #[test]
    fn test_compression_from_name() {
        use parquet::basic::Compression;
        assert!(matches!(
            compression_from_name("zstd", None),
            Compression::ZSTD(_)
        ));
        assert!(matches!(
            compression_from_name("zstd", Some(1)),
            Compression::ZSTD(_)
        ));
        assert!(matches!(
            compression_from_name("snappy", Some(5)),
            Compression::SNAPPY
        ));
        assert!(matches!(
            compression_from_name("lz4", None),
            Compression::LZ4_RAW
        ));
        assert!(matches!(
            compression_from_name("none", None),
            Compression::UNCOMPRESSED
        ));
        // Unknown names must not resolve to a compressing codec.
        assert!(matches!(
            compression_from_name("bogus", None),
            Compression::UNCOMPRESSED
        ));
        // Out-of-range levels clamp rather than panic on the write path.
        assert!(matches!(
            compression_from_name("zstd", Some(999)),
            Compression::ZSTD(_)
        ));
    }

    /// `row_group_size` is what the scanner's row-group pruning depends on.
    /// A value of 0, or one larger than the whole block, silently disables
    /// pruning rather than erroring — so it must be rejected at startup.
    #[test]
    fn test_row_group_size_validation() {
        let mut config = Config::default();
        config.storage.row_group_size = 0;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("storage.row_group_size"), "got: {err}");

        let mut config = Config::default();
        config.storage.row_group_size = config.storage.max_rows_per_block + 1;
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("storage.row_group_size"),
            "row group larger than a block disables pruning: {err}"
        );

        let mut config = Config::default();
        config.logs.row_group_size = config.logs.max_rows_per_block + 1;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("logs.row_group_size"), "got: {err}");

        // Equal to max_rows_per_block is the boundary and must be allowed.
        let mut config = Config::default();
        config.storage.row_group_size = config.storage.max_rows_per_block;
        assert!(config.validate().is_ok());
    }

    /// A config file written before these knobs existed must still load, with
    /// the previous hardcoded values reproduced by the defaults. Only the
    /// blocks under test are supplied; the rest of `Config` keeps its
    /// required-field contract, which is unchanged by this series.
    #[test]
    fn test_storage_and_server_blocks_deserialise_without_new_fields() {
        let json = r#"{
            "server": {"bind_address":"0.0.0.0:8080","max_connections":1024,"shutdown_timeout_secs":30},
            "storage": {
                "data_dir":"/tmp/pq","block_duration_secs":7200,"max_rows_per_block":1000000,
                "compression":"zstd","retention_days":7,"compaction_interval_secs":3600,
                "row_group_size":100000
            },
            "logs": {
                "data_dir":"/tmp/pq/logs","block_duration_secs":1800,"max_rows_per_block":200000,
                "compression":"zstd","retention_days":3,"compaction_interval_secs":3600,
                "row_group_size":20000
            }
        }"#;
        #[derive(serde::Deserialize)]
        struct Partial {
            server: ServerConfig,
            storage: BlockConfig,
            logs: LogBlockConfig,
        }
        let partial: Partial = serde_json::from_str(json).unwrap();
        assert_eq!(partial.storage.compression_level, None);
        assert_eq!(partial.logs.compression_level, None);
        assert_eq!(partial.server.flush_interval_secs, 5);
        assert_eq!(partial.server.alert_interval_secs, 15);
        assert_eq!(partial.server.retention_interval_secs, 3600);
        assert_eq!(partial.server.grpc_concurrency_limit, 64);
        assert!(partial.storage.validate().is_ok());
        assert!(partial.logs.validate().is_ok());
    }

    #[test]
    fn test_config_validation_failures() {
        let mut config = Config::default();
        config.server.bind_address = "".into();
        config.storage.data_dir = "".into();
        config.logs.data_dir = "".into();
        config.storage.compression = "invalid".into();
        config.logs.compression = "invalid".into();
        config.telemetry.log_format = "invalid".into();

        let res = config.validate();
        assert!(res.is_err());
        let err = res.unwrap_err().to_string();
        assert!(err.contains("server.bind_address"));
        assert!(err.contains("storage.data_dir"));
        assert!(err.contains("logs.data_dir"));
        assert!(err.contains("storage.compression"));
        assert!(err.contains("logs.compression"));
        assert!(err.contains("telemetry.log_format"));
    }

    #[test]
    fn test_log_block_config_conversion() {
        let log_config = LogBlockConfig::default();
        let block_config: BlockConfig = log_config.into();
        assert_eq!(block_config.data_dir, PathBuf::from("data/logs"));
    }

    #[test]
    fn test_postmortem_config_defaults() {
        let config = PostmortemConfig::default();
        assert!(config.enabled);
        assert!(config.auto_draft);
        assert_eq!(config.postmortem_delay_minutes, 5);
        assert_eq!(config.min_duration_minutes, 5);
        assert_eq!(config.min_severity, "warning");
    }

    #[test]
    fn test_ingest_config_defaults() {
        let config = IngestConfig::default();
        assert_eq!(config.max_body_size, 10 * 1024 * 1024);
        // The WAL is on by default now that it is implemented: it bounds crash
        // loss to the sync interval rather than to the whole block window.
        assert!(config.wal_enabled);
        assert!(config.log_wal_enabled);
        assert_eq!(config.wal_sync_mode, crate::wal::WalSyncMode::Interval);
        assert_eq!(config.wal_sync_interval_ms, 1000);
        assert_eq!(
            config.wal_max_segment_bytes,
            crate::wal::DEFAULT_MAX_SEGMENT_BYTES
        );
        assert_eq!(config.label_interner_capacity, 1 << 20);
    }

    /// A config file written before the WAL knobs existed must still load,
    /// and must pick up the new defaults rather than failing.
    #[test]
    fn test_ingest_config_deserialises_without_wal_knobs() {
        let json = r#"{
            "max_body_size": 10485760,
            "wal_enabled": true,
            "log_wal_enabled": true
        }"#;
        let c: IngestConfig = serde_json::from_str(json).unwrap();
        assert_eq!(c.wal_sync_mode, crate::wal::WalSyncMode::Interval);
        assert_eq!(c.wal_sync_interval_ms, 1000);
        assert_eq!(
            c.wal_max_segment_bytes,
            crate::wal::DEFAULT_MAX_SEGMENT_BYTES
        );
        assert_eq!(c.label_interner_capacity, 1 << 20);
    }

    #[test]
    fn test_query_config_defaults() {
        let config = QueryConfig::default();
        assert_eq!(config.max_series, 1000);
        assert_eq!(config.max_samples_per_series, 10000);
        assert_eq!(config.timeout_secs, 30);
    }

    #[test]
    fn test_telemetry_config_defaults() {
        let config = TelemetryConfig::default();
        assert_eq!(config.log_level, "info");
        assert_eq!(config.log_format, "text");
    }

    #[test]
    fn test_k8s_provider_config_defaults() {
        let config = K8sProviderConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.bind_address, "0.0.0.0:6443");
        assert_eq!(config.cache_expiry_secs, 30);
    }

    #[test]
    fn test_alert_config_defaults() {
        let config = AlertConfig::default();
        assert_eq!(config.rules_dir, "rules");
        assert_eq!(config.noise_window_firings, 30);
        assert!(config.refinement_enabled);
        // Built-in packs auto-activate unless the operator narrows them.
        assert_eq!(config.presets.mode, PresetMode::Auto);
        assert!(config.presets.include.is_empty());
        assert!(config.presets.exclude.is_empty());
    }

    #[test]
    fn test_preset_config_serde_defaults() {
        let config: PresetConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(config.mode, PresetMode::Auto);
        assert!(config.include.is_empty());
        assert!(config.exclude.is_empty());
    }

    #[test]
    fn test_preset_config_mode_off_roundtrip() {
        let config: PresetConfig = serde_json::from_str(r#"{"mode":"off"}"#).unwrap();
        assert_eq!(config.mode, PresetMode::Off);
        let config: PresetConfig = serde_json::from_str(r#"{"mode":"all"}"#).unwrap();
        assert_eq!(config.mode, PresetMode::All);
    }

    #[test]
    fn test_preset_config_include_accepts_string_or_seq() {
        // Figment env values arrive as plain strings: "kafka,redis".
        let config: PresetConfig =
            serde_json::from_str(r#"{"include": "kafka, redis", "exclude": ["java"]}"#).unwrap();
        assert_eq!(
            config.include,
            vec!["kafka".to_string(), "redis".to_string()]
        );
        assert_eq!(config.exclude, vec!["java".to_string()]);
        // Empty segments from trailing commas are dropped.
        let config: PresetConfig = serde_json::from_str(r#"{"include": "kafka,,redis,"}"#).unwrap();
        assert_eq!(config.include.len(), 2);
    }

    #[test]
    fn test_notification_config_defaults() {
        let config = NotificationConfig::default();
        assert_eq!(config.max_concurrent_sends, 0);
    }

    #[test]
    fn test_config_serialization_roundtrip() {
        let config = Config::default();
        let json = serde_json::to_string(&config).unwrap();
        let decoded: Config = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.server.bind_address, "0.0.0.0:8080");
    }

    #[test]
    fn test_server_config_defaults() {
        let config = ServerConfig::default();
        assert_eq!(config.max_connections, 1024);
        assert_eq!(config.shutdown_timeout_secs, 30);
    }

    /// Every trace consumer reads `trace_storage()`: the trace retention and the
    /// WAL replay cap follow `[storage.traces]`, the block directory is the trace
    /// one, and the metrics config is untouched.
    #[test]
    fn trace_storage_applies_the_overrides_for_every_trace_consumer() {
        let mut config = Config::default();
        config.storage.data_dir = "root".into();
        config.storage.retention_days = 7;
        config.storage.max_rows_per_block = 1_000_000;
        config.storage.traces.retention_days = Some(2);
        config.storage.traces.max_rows_per_block = Some(200_000);
        config.storage.traces.row_group_size = Some(10_000);

        let traces = config.trace_storage();
        assert_eq!(traces.data_dir, std::path::PathBuf::from("root/traces"));
        assert_eq!(traces.retention_days, 2);
        assert_eq!(traces.max_rows_per_block, 200_000);
        assert_eq!(traces.row_group_size, 10_000);
        assert_eq!(config.storage.retention_days, 7);
        assert_eq!(config.storage.max_rows_per_block, 1_000_000);
        assert!(config.validate().is_ok());

        // A trace row group larger than the trace block is refused.
        config.storage.traces.row_group_size = Some(300_000);
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("storage.traces.row_group_size"), "{err}");
    }

    #[test]
    fn test_block_config_defaults() {
        let config = BlockConfig::default();
        assert_eq!(config.backend, "parquet");
        assert_eq!(config.block_duration_secs, 7200);
        assert_eq!(config.max_rows_per_block, 1_000_000);
        assert_eq!(config.retention_days, 7);
        assert_eq!(config.compaction_interval_secs, 300);
        assert_eq!(config.row_group_size, 100_000);
    }

    #[test]
    fn test_notification_config_serde_defaults() {
        let json = r#"{}"#;
        let config: NotificationConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.dedup_flush_interval_secs, 300);
        assert_eq!(config.max_concurrent_sends, 10);
        assert_eq!(config.send_timeout_secs, 30);
        assert_eq!(config.self_monitoring_failure_threshold, 0.5);
    }

    #[test]
    fn test_postmortem_config_serde_defaults() {
        let json = r#"{"enabled": true, "auto_draft": true}"#;
        let config: PostmortemConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.postmortem_delay_minutes, 5);
        assert!(config.auto_publish_slack);
        assert_eq!(config.min_duration_minutes, 5);
        assert_eq!(config.min_severity, "warning");
        assert_eq!(config.max_knowledge_entries, 1000);
    }

    #[test]
    fn test_block_config_serde_backend_default() {
        let json = r#"{"data_dir": "/tmp", "block_duration_secs": 60, "max_rows_per_block": 100, "compression": "zstd", "retention_days": 1, "compaction_interval_secs": 60, "row_group_size": 10}"#;
        let config: BlockConfig = serde_json::from_str(json).unwrap();
        assert_eq!(config.backend, "parquet");
    }

    #[test]
    fn test_log_block_config_defaults() {
        let config = LogBlockConfig::default();
        assert_eq!(config.data_dir, PathBuf::from("data/logs"));
        assert_eq!(config.block_duration_secs, 1800);
        assert_eq!(config.max_rows_per_block, 200_000);
        assert_eq!(config.retention_days, 3);
    }
}
