use serde::{Deserialize, Serialize};

/// Numeric metric rollup tiers: 5-minute and 1-hour aggregates kept after the
/// raw samples expire.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RollupConfig {
    /// Build and keep rollups. Honoured only for `server.role = "all"` with
    /// local storage; other layouts log a warning and run without rollups.
    pub enabled: bool,
    /// Days the 5-minute tier is kept.
    pub retention_5m_days: u64,
    /// Days the 1-hour tier is kept.
    pub retention_1h_days: u64,
    /// Seconds between build passes.
    pub interval_secs: u64,
    /// Minimum age, in seconds, of a window before it is built. The effective
    /// value is never below `storage.block_duration_secs` plus five minutes,
    /// so every sample still buffered for a block is in a block first.
    pub settle_secs: u64,
    /// Most raw samples one hourly build may hold in memory. A larger hour is
    /// skipped (counted in `parqtel_rollup_deferred_total`) and stays served
    /// from raw data.
    pub max_points_per_build: usize,
}

impl RollupConfig {
    pub fn validate_into(&self, errors: &mut Vec<String>) {
        if self.retention_5m_days == 0 {
            errors.push("rollup.retention_5m_days must be greater than 0".into());
        }
        if self.retention_1h_days < self.retention_5m_days {
            errors
                .push("rollup.retention_1h_days must be at least rollup.retention_5m_days".into());
        }
        if self.interval_secs < 10 {
            errors.push("rollup.interval_secs must be at least 10".into());
        }
        if self.max_points_per_build == 0 {
            errors.push("rollup.max_points_per_build must be greater than 0".into());
        }
    }
}

impl Default for RollupConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            retention_5m_days: 14,
            retention_1h_days: 90,
            interval_secs: 600,
            settle_secs: 900,
            max_points_per_build: 20_000_000,
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn defaults_validate_and_bad_values_are_reported() {
        let mut errors = Vec::new();
        RollupConfig::default().validate_into(&mut errors);
        assert!(errors.is_empty(), "{errors:?}");

        let bad = RollupConfig {
            retention_5m_days: 0,
            retention_1h_days: 0,
            interval_secs: 1,
            max_points_per_build: 0,
            ..Default::default()
        };
        bad.validate_into(&mut errors);
        assert_eq!(errors.len(), 3, "{errors:?}");

        let parsed: RollupConfig = serde_json::from_str(r#"{"retention_5m_days":3}"#).unwrap();
        assert_eq!(parsed.retention_5m_days, 3);
        assert_eq!(parsed.retention_1h_days, 90);
    }
}
