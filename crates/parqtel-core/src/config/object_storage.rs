//! Optional object-storage backend configuration.

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Which object storage service holds the bucket.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ObjectStoreProvider {
    /// Amazon S3 and S3-compatible services (MinIO, Ceph RGW).
    #[default]
    S3,
    /// Azure Blob Storage. `bucket` names the container.
    Azure,
    /// Google Cloud Storage.
    Gcs,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ObjectStoreConfig {
    pub provider: ObjectStoreProvider,
    /// Upload blocks to the configured bucket. Local files remain the read
    /// cache and WAL staging area.
    pub enabled: bool,
    pub bucket: String,
    pub region: String,
    /// Custom endpoint: an S3-compatible service, Azurite or a private Azure
    /// endpoint, or a GCS emulator.
    pub endpoint: Option<String>,
    /// S3 access key id, or the Azure storage account name. Unset means the
    /// provider's environment variables and workload identity.
    pub access_key: Option<String>,
    /// S3 secret key, or the Azure account key.
    pub secret_key: Option<String>,
    /// Key prefix inside the bucket.
    pub prefix: String,
    /// Cache directory; defaults to `<storage.data_dir>/cache` when unset.
    pub cache_dir: Option<PathBuf>,
    /// Cache byte quota. Least-recently-used files are evicted first.
    pub cache_bytes: u64,
    /// How often the shared manifest is published and polled.
    pub catalog_interval_secs: u64,
    /// Longest one request to the store may take, its response body included.
    pub request_timeout_secs: u64,
    /// Longest a request and its retries may take together.
    pub retry_timeout_secs: u64,
    /// Retries of one failed request; `0` for none.
    pub max_retries: usize,
}

impl Default for ObjectStoreConfig {
    fn default() -> Self {
        Self {
            provider: ObjectStoreProvider::S3,
            enabled: false,
            bucket: String::new(),
            region: "us-east-1".into(),
            endpoint: None,
            access_key: None,
            secret_key: None,
            prefix: "parqtel".into(),
            cache_dir: None,
            cache_bytes: 1 << 30,
            catalog_interval_secs: 5,
            request_timeout_secs: 30,
            retry_timeout_secs: 180,
            max_retries: 10,
        }
    }
}

impl ObjectStoreConfig {
    /// `endpoint` safe to report: without user info or a query string, either of
    /// which can carry a credential.
    pub fn public_endpoint(&self) -> Option<String> {
        let endpoint = self.endpoint.as_deref()?;
        let endpoint = endpoint.split(['?', '#']).next().unwrap_or_default();
        let (scheme, rest) = endpoint
            .split_once("://")
            .map_or(("", endpoint), |(s, r)| (s, r));
        let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let host = authority.rsplit('@').next().unwrap_or_default();
        let separator = if scheme.is_empty() { "" } else { "://" };
        Some(format!("{scheme}{separator}{host}{path}"))
    }

    pub fn validate_into(&self, errors: &mut Vec<String>) {
        if !self.enabled {
            return;
        }
        if self.bucket.trim().is_empty() {
            errors.push("object_store.bucket is required when enabled".into());
        }
        if self.provider == ObjectStoreProvider::S3 && self.region.trim().is_empty() {
            errors.push("object_store.region is required when enabled".into());
        }
        if self.provider == ObjectStoreProvider::Gcs
            && (self.access_key.is_some() || self.secret_key.is_some())
        {
            errors.push(
                "object_store.access_key and secret_key are not used by gcs; set \
                 GOOGLE_APPLICATION_CREDENTIALS or use workload identity"
                    .into(),
            );
        }
        if self.cache_bytes == 0 {
            errors.push("object_store.cache_bytes must be greater than 0".into());
        }
        if self.prefix.trim().is_empty() {
            errors.push("object_store.prefix cannot be empty".into());
        }
        if self.catalog_interval_secs == 0 {
            errors.push("object_store.catalog_interval_secs must be greater than 0".into());
        }
        if self.request_timeout_secs == 0 || self.retry_timeout_secs == 0 {
            errors.push("object_store request and retry timeouts must be greater than 0".into());
        }
        if self.retry_timeout_secs < self.request_timeout_secs {
            errors.push(
                "object_store.retry_timeout_secs must be at least request_timeout_secs, or a \
                 slow failed request is never retried"
                    .into(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn disabled_config_needs_no_bucket() {
        let cfg = ObjectStoreConfig::default();
        let mut errors = Vec::new();
        cfg.validate_into(&mut errors);
        assert!(errors.is_empty());
    }

    #[test]
    fn enabled_config_validates_required_fields() {
        let cfg = ObjectStoreConfig {
            enabled: true,
            bucket: String::new(),
            region: String::new(),
            cache_bytes: 0,
            prefix: String::new(),
            ..Default::default()
        };
        let mut errors = Vec::new();
        cfg.validate_into(&mut errors);
        assert_eq!(errors.len(), 4);
    }

    #[test]
    fn the_reported_endpoint_carries_no_credential() {
        let report = |endpoint: &str| {
            ObjectStoreConfig {
                endpoint: Some(endpoint.into()),
                ..Default::default()
            }
            .public_endpoint()
            .unwrap()
        };
        assert_eq!(report("http://minio:9000"), "http://minio:9000");
        assert_eq!(
            report("https://user:p@ss@host:1/a?sig=s"),
            "https://host:1/a"
        );
        assert_eq!(report("user:secret@host"), "host");
    }

    #[test]
    fn a_retry_budget_shorter_than_one_request_is_refused() {
        let cfg = ObjectStoreConfig {
            enabled: true,
            bucket: "b".into(),
            request_timeout_secs: 600,
            ..Default::default()
        };
        let mut errors = Vec::new();
        cfg.validate_into(&mut errors);
        assert!(errors.iter().any(|e| e.contains("retry_timeout_secs")));
    }
}
