//! Process-wide counters for object-store traffic and catalog CAS activity,
//! exported at `/metrics`. Relaxed atomics: these are gauges for sizing, not
//! accounting.

use std::sync::atomic::{AtomicU64, Ordering};

static GET_REQUESTS: AtomicU64 = AtomicU64::new(0);
static GET_BYTES: AtomicU64 = AtomicU64::new(0);
static PUT_REQUESTS: AtomicU64 = AtomicU64::new(0);
static PUT_BYTES: AtomicU64 = AtomicU64::new(0);
static CATALOG_MANIFEST_BYTES: AtomicU64 = AtomicU64::new(0);
static CATALOG_READS: AtomicU64 = AtomicU64::new(0);
static CATALOG_NOT_MODIFIED: AtomicU64 = AtomicU64::new(0);
static CATALOG_PUBLISH_RETRIES: AtomicU64 = AtomicU64::new(0);
static CATALOG_FOLD_RETRIES: AtomicU64 = AtomicU64::new(0);
static CATALOG_SYNC_NANOS: AtomicU64 = AtomicU64::new(0);
static CATALOG_SYNC_COUNT: AtomicU64 = AtomicU64::new(0);

/// Records one object GET of `bytes` (whole-object fills count the full size).
pub fn record_get(bytes: u64) {
    GET_REQUESTS.fetch_add(1, Ordering::Relaxed);
    GET_BYTES.fetch_add(bytes, Ordering::Relaxed);
}

/// Records one object PUT of `bytes`.
pub fn record_put(bytes: u64) {
    PUT_REQUESTS.fetch_add(1, Ordering::Relaxed);
    PUT_BYTES.fetch_add(bytes, Ordering::Relaxed);
}

/// Records one catalog manifest read of `bytes`.
pub fn record_catalog_read(bytes: u64) {
    CATALOG_READS.fetch_add(1, Ordering::Relaxed);
    CATALOG_MANIFEST_BYTES.store(bytes, Ordering::Relaxed);
}

/// Records the wall time of one catalog sync round trip (manifest read).
pub fn record_catalog_sync(elapsed: std::time::Duration) {
    CATALOG_SYNC_COUNT.fetch_add(1, Ordering::Relaxed);
    CATALOG_SYNC_NANOS.fetch_add(
        u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
        Ordering::Relaxed,
    );
}

/// Records one conditional manifest read answered "not modified": no body moved.
pub fn record_catalog_not_modified() {
    CATALOG_NOT_MODIFIED.fetch_add(1, Ordering::Relaxed);
}

/// Records one refused conditional create while appending a catalog delta.
pub fn record_catalog_publish_retry() {
    CATALOG_PUBLISH_RETRIES.fetch_add(1, Ordering::Relaxed);
}

/// Records one lost snapshot swap while folding catalog deltas.
pub fn record_catalog_fold_retry() {
    CATALOG_FOLD_RETRIES.fetch_add(1, Ordering::Relaxed);
}

/// Snapshot of the object I/O counters.
#[derive(Debug, Clone, Copy, Default)]
pub struct ObjectIoSnapshot {
    pub get_requests: u64,
    pub get_bytes: u64,
    pub put_requests: u64,
    pub put_bytes: u64,
    /// Size of the most recently read catalog manifest.
    pub catalog_manifest_bytes: u64,
    pub catalog_reads: u64,
    /// Conditional manifest reads that found it unchanged.
    pub catalog_not_modified: u64,
    pub catalog_publish_retries: u64,
    /// Snapshot swaps a fold lost to another folder.
    pub catalog_fold_retries: u64,
    /// Total seconds spent in catalog sync reads, and how many reads ran.
    pub catalog_sync_seconds: f64,
    pub catalog_syncs: u64,
}

pub fn snapshot() -> ObjectIoSnapshot {
    ObjectIoSnapshot {
        get_requests: GET_REQUESTS.load(Ordering::Relaxed),
        get_bytes: GET_BYTES.load(Ordering::Relaxed),
        put_requests: PUT_REQUESTS.load(Ordering::Relaxed),
        put_bytes: PUT_BYTES.load(Ordering::Relaxed),
        catalog_manifest_bytes: CATALOG_MANIFEST_BYTES.load(Ordering::Relaxed),
        catalog_reads: CATALOG_READS.load(Ordering::Relaxed),
        catalog_not_modified: CATALOG_NOT_MODIFIED.load(Ordering::Relaxed),
        catalog_publish_retries: CATALOG_PUBLISH_RETRIES.load(Ordering::Relaxed),
        catalog_fold_retries: CATALOG_FOLD_RETRIES.load(Ordering::Relaxed),
        catalog_sync_seconds: CATALOG_SYNC_NANOS.load(Ordering::Relaxed) as f64 / 1e9,
        catalog_syncs: CATALOG_SYNC_COUNT.load(Ordering::Relaxed),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    // Counters are process-wide and other tests in this binary may record
    // concurrently, so each assertion checks the delta is at least what this
    // test added, never an exact absolute value.
    #[test]
    fn counters_advance_by_what_was_recorded() {
        let before = snapshot();
        record_get(7);
        record_put(11);
        record_catalog_read(42);
        record_catalog_not_modified();
        record_catalog_publish_retry();
        record_catalog_fold_retry();
        record_catalog_sync(Duration::from_millis(250));
        let after = snapshot();

        assert!(after.get_requests - before.get_requests >= 1);
        assert!(after.get_bytes - before.get_bytes >= 7);
        assert!(after.put_requests - before.put_requests >= 1);
        assert!(after.put_bytes - before.put_bytes >= 11);
        assert!(after.catalog_reads - before.catalog_reads >= 1);
        assert!(after.catalog_not_modified - before.catalog_not_modified >= 1);
        assert!(after.catalog_publish_retries - before.catalog_publish_retries >= 1);
        assert!(after.catalog_fold_retries - before.catalog_fold_retries >= 1);
        assert!(after.catalog_syncs - before.catalog_syncs >= 1);
        assert!(after.catalog_sync_seconds - before.catalog_sync_seconds >= 0.25 - 1e-9);
    }
}
