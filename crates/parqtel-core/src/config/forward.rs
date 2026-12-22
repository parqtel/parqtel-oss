//! Forwarding of flushed metric blocks to a Parqtel Enterprise tenant (ADR 0003).

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Ships each committed L0 metric block to enterprise by reference. Off by default:
/// while enabled, the forward ledger holds blocks against retention until enterprise
/// acknowledges them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ForwardConfig {
    /// Turns forwarding on. Off leaves retention and compaction exactly as before.
    pub enabled: bool,
    /// Base URL of the enterprise server, for example `https://parqtel.example.com`.
    pub endpoint: String,
    /// Ingest API key (`pqt_ing_…`) for the destination tenant.
    pub api_key: Option<String>,
    /// Stable identity of this node in the ledger and at enterprise. Generated and
    /// persisted on first start when unset.
    pub source_id: Option<String>,
    /// Upper bound on bytes held un-acked. Beyond it, the oldest held blocks are dropped.
    pub max_held_bytes: u64,
    /// Upper bound on the age, in seconds, of an un-acked block. Older blocks are dropped.
    pub max_held_age_secs: u64,
    /// Ledger directory; defaults to `<storage.data_dir>/forward` when unset.
    pub ledger_dir: Option<PathBuf>,
}

impl Default for ForwardConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: String::new(),
            api_key: None,
            source_id: None,
            max_held_bytes: 10 << 30,
            max_held_age_secs: 24 * 3600,
            ledger_dir: None,
        }
    }
}

impl ForwardConfig {
    /// Appends a problem for each invalid setting when forwarding is enabled.
    pub fn validate_into(&self, errors: &mut Vec<String>) {
        if !self.enabled {
            return;
        }
        if self.endpoint.is_empty() {
            errors.push("forward.endpoint is required when forward.enabled is true".into());
        }
        if self.api_key.as_deref().is_none_or(str::is_empty) {
            errors.push("forward.api_key is required when forward.enabled is true".into());
        }
        if self.max_held_bytes == 0 {
            errors.push("forward.max_held_bytes must be greater than zero".into());
        }
        if self.max_held_age_secs == 0 {
            errors.push("forward.max_held_age_secs must be greater than zero".into());
        }
    }
}
