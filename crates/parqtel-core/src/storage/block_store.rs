//! The seam between block I/O and the storage location.
//!
//! The live path uses this trait for reads, deletes, and metadata so a future
//! object-store backend can populate a local cache and hand the scanner a
//! file, without teaching the scanner about a bucket SDK. Local mode keeps
//! every key as a filesystem path and is byte-for-byte the previous behavior.

use crate::config::{ObjectStoreConfig, ObjectStoreProvider};
use crate::error::{Error, Result};
use crate::storage::block_source::{BlockSource, ChunkCache, RemoteBlock, RANGE_READ_MIN_BYTES};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

/// Prefix of a download in progress inside the cache directory. Eviction never
/// treats such a file as a cache entry.
const FILL_PREFIX: &str = ".fill-";
/// A download that has not finished in this long was left by a crash.
const STALE_FILL: Duration = Duration::from_secs(60 * 60);

/// Blocks at or above this size upload in parts instead of one PUT, so peak
/// memory is bounded by the part size and a block can pass the 5 GB single-PUT
/// limit.
const MULTIPART_THRESHOLD: u64 = 64 * 1024 * 1024;
/// Part size. Above S3's 5 MiB minimum, and the same for every part but the last
/// (some stores require it).
const MULTIPART_PART_BYTES: usize = 8 * 1024 * 1024;
/// Parts in flight at once, so memory is at most this many parts.
const MULTIPART_IN_FLIGHT: usize = 2;

/// Metadata a store can answer without opening the block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockObject {
    pub key: PathBuf,
    pub size_bytes: u64,
}

/// Block I/O used by the scanner, compaction, and retention.
///
/// Keys are paths in local mode. An object-store implementation maps the same
/// key into its bucket and materialises a cache file for [`Self::open`].
pub trait BlockStore: Send + Sync + std::fmt::Debug {
    /// Opens a block for Parquet reading. The returned file must support
    /// `Seek`; object stores satisfy this with a local cache file.
    fn open(&self, key: &Path) -> Result<File>;

    /// Opens a block for a scan that may read only part of it.
    ///
    /// `size_hint` is the block's size from the index. A store that can read by
    /// range returns a ranged source for a block big enough to be worth it,
    /// where the scan then fetches only the footer, index and pages it selects.
    /// Everything else, and every local store, returns the file as [`Self::open`]
    /// does. A hint of 0 means "unknown" and takes the file.
    fn open_source(&self, key: &Path, _size_hint: u64) -> Result<BlockSource> {
        Ok(BlockSource::local(self.open(key)?))
    }

    /// Deletes a block. `Ok(false)` means it was already absent.
    fn delete(&self, key: &Path) -> Result<bool>;

    /// Size and key, or `None` when the block is absent.
    fn head(&self, key: &Path) -> Result<Option<BlockObject>>;

    /// Lists immediate block files under `prefix`.
    fn list(&self, prefix: &Path) -> Result<Vec<BlockObject>>;

    /// Called after a writer closes a local block. Local mode is a no-op;
    /// object storage uploads here.
    fn publish(&self, _key: &Path) -> Result<()> {
        Ok(())
    }

    /// Shares a block's index file at `path`, if the store is shared.
    fn publish_sidecar(&self, _path: &Path) -> Result<()> {
        Ok(())
    }

    /// Brings the index files of a block another node wrote to beside `key`.
    /// Those the block does not have are left out.
    fn fetch_sidecars(&self, _key: &Path) -> Result<()> {
        Ok(())
    }

    /// Makes [`Self::delete`] keep shared objects until
    /// [`Self::delete_deferred`], for a node whose catalog is shared.
    fn defer_deletes(&self) {}

    /// Names of the objects waiting for [`Self::delete_deferred`].
    fn deferred_deletes(&self) -> Vec<String> {
        Vec::new()
    }

    /// Deletes a deferred object once the catalog has not listed it for
    /// `grace`, so a query on another node can finish reading it. `listed` says
    /// whether the catalog lists it now, which starts the wait over.
    fn delete_deferred(&self, _name: &str, _listed: bool, _grace: Duration) -> Result<()> {
        Ok(())
    }

    /// Drops this node's local copy of a block — the staged file and the read
    /// cache — without touching the bucket.
    ///
    /// A writer or reader that only observed a block leave the manifest must
    /// not delete the object: another pod may still be scanning it from an
    /// older catalog snapshot. Source deletion belongs to the compactor, which
    /// waits out its grace period, and to retention.
    fn discard_local(&self, _key: &Path) -> Result<()> {
        Ok(())
    }

    /// Whether this node produced the block at `key`.
    ///
    /// The catalog sync task publishes only blocks this node produced. An
    /// adopted block must never be re-published under this node's writer tag:
    /// path existence alone is not enough once a read cache materialises a
    /// copy, so each backend answers for its own layout.
    fn is_locally_produced(&self, key: &Path) -> bool {
        key.exists()
    }
}

/// Local filesystem store. A key is the block's path as the index records it,
/// already including the data directory, so it is used as-is: a relative key
/// resolves against the working directory, like the write that created it.
#[derive(Debug, Clone, Copy)]
pub struct LocalBlockStore;

impl BlockStore for LocalBlockStore {
    fn open(&self, key: &Path) -> Result<File> {
        File::open(key).map_err(Error::Io)
    }

    fn delete(&self, key: &Path) -> Result<bool> {
        for sidecar in crate::storage::block_filter::sidecars_of(key) {
            let _ = fs::remove_file(sidecar);
        }
        match fs::remove_file(key) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(Error::Io(e)),
        }
    }

    fn discard_local(&self, key: &Path) -> Result<()> {
        // Local mode has no bucket: the file is the only copy, and a caller
        // only discards a block it already dropped from its index.
        for sidecar in crate::storage::block_filter::sidecars_of(key) {
            let _ = fs::remove_file(sidecar);
        }
        match fs::remove_file(key) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::Io(e)),
        }
    }

    fn head(&self, key: &Path) -> Result<Option<BlockObject>> {
        match fs::metadata(key) {
            Ok(meta) if meta.is_file() => Ok(Some(BlockObject {
                key: key.to_path_buf(),
                size_bytes: meta.len(),
            })),
            Ok(_) => Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }
    fn list(&self, prefix: &Path) -> Result<Vec<BlockObject>> {
        let entries = match fs::read_dir(prefix) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(Error::Io(e)),
        };
        let mut out = Vec::new();
        for entry in entries {
            let entry = entry.map_err(Error::Io)?;
            let meta = entry.metadata().map_err(Error::Io)?;
            if meta.is_file() && entry.path().extension().is_some_and(|ext| ext == "parquet") {
                out.push(BlockObject {
                    key: entry.path(),
                    size_bytes: meta.len(),
                });
            }
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    fn is_locally_produced(&self, key: &Path) -> bool {
        // Local mode has no remote blocks and `publish` is a no-op, so every
        // block this node can see was produced here.
        self.head(key).map(|found| found.is_some()).unwrap_or(false)
    }
}

static BLOCK_STORE: OnceLock<Arc<dyn BlockStore>> = OnceLock::new();

/// Installs the process-wide store. Called once by the server; tests that do
/// not install one use [`LocalBlockStore`].
pub fn install(store: Arc<dyn BlockStore>) -> Result<()> {
    BLOCK_STORE
        .set(store)
        .map_err(|_| Error::Validation("block store is already installed".into()))
}

/// The process-wide store.
pub fn store() -> &'static Arc<dyn BlockStore> {
    BLOCK_STORE.get_or_init(|| Arc::new(LocalBlockStore))
}

/// Opens a block through the configured store.
pub fn open(key: &Path) -> Result<File> {
    store().open(key)
}

/// Opens a block for a scan that may read only part of it. See
/// [`BlockStore::open_source`].
pub fn open_source(key: &Path, size_hint: u64) -> Result<BlockSource> {
    store().open_source(key, size_hint)
}

/// Deletes a block through the configured store.
pub fn delete(key: &Path) -> Result<bool> {
    store().delete(key)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn local_store_roundtrip_and_parity() {
        let dir = tempfile::tempdir().unwrap();
        let store = LocalBlockStore;
        let key = dir.path().join("block.parquet");
        let mut file = File::create(&key).unwrap();
        file.write_all(b"parquet").unwrap();

        let mut via_store = store.open(&key).unwrap();
        let mut bytes = String::new();
        via_store.read_to_string(&mut bytes).unwrap();
        assert_eq!(bytes, "parquet");
        assert_eq!(store.head(&key).unwrap().unwrap().size_bytes, 7);
        assert_eq!(store.list(dir.path()).unwrap().len(), 1);
        assert!(store.delete(&key).unwrap());
        assert!(!store.delete(&key).unwrap());
        assert!(store.head(&key).unwrap().is_none());
    }

    /// The default data dir is relative, so indexed paths are too.
    #[test]
    fn relative_keys_are_not_rebased() {
        let cwd = std::env::current_dir().unwrap();
        let dir = tempfile::tempdir_in(&cwd).unwrap();
        let key = dir.path().strip_prefix(&cwd).unwrap().join("block.parquet");
        File::create(&key).unwrap();
        assert!(LocalBlockStore.open(&key).is_ok());
        assert!(LocalBlockStore.head(&key).unwrap().is_some());
        assert!(LocalBlockStore.delete(&key).unwrap());
    }
}

/// The `object_store` client for the configured provider.
pub fn client(config: &ObjectStoreConfig) -> Result<Arc<dyn object_store::ObjectStore>> {
    use object_store::aws::AmazonS3ConfigKey;
    use object_store::azure::AzureConfigKey;
    use object_store::gcp::GoogleConfigKey;
    use object_store::ClientConfigKey;

    let failed = |e: object_store::Error| Error::Internal(format!("object store client: {e}"));
    let endpoint = config.endpoint.as_deref();
    let plain_http = endpoint.is_some_and(|e| e.starts_with("http://"));
    let credentials = config
        .access_key
        .as_deref()
        .zip(config.secret_key.as_deref());
    // A request is abandoned after `request_timeout_secs`, and it and its
    // retries together after `retry_timeout_secs`. Set key by key: replacing the
    // client options would drop what `from_env` read, such as a proxy.
    let options = [
        Some((
            ClientConfigKey::Timeout,
            format!("{}s", config.request_timeout_secs),
        )),
        Some((
            ClientConfigKey::ConnectTimeout,
            format!("{}s", CONNECT_TIMEOUT.as_secs()),
        )),
        plain_http.then(|| (ClientConfigKey::AllowHttp, "true".to_string())),
    ]
    .into_iter()
    .flatten();
    let retry = object_store::RetryConfig {
        max_retries: config.max_retries,
        retry_timeout: Duration::from_secs(config.retry_timeout_secs),
        ..Default::default()
    };
    Ok(match config.provider {
        ObjectStoreProvider::S3 => {
            let mut builder = object_store::aws::AmazonS3Builder::from_env()
                .with_bucket_name(&config.bucket)
                .with_region(&config.region)
                .with_retry(retry);
            for (key, value) in options {
                builder = builder.with_config(AmazonS3ConfigKey::Client(key), value);
            }
            if let Some(endpoint) = endpoint {
                builder = builder.with_endpoint(endpoint);
            }
            if let Some((access, secret)) = credentials {
                builder = builder
                    .with_access_key_id(access)
                    .with_secret_access_key(secret);
            }
            Arc::new(builder.build().map_err(failed)?)
        }
        ObjectStoreProvider::Azure => {
            let mut builder = object_store::azure::MicrosoftAzureBuilder::from_env()
                .with_container_name(&config.bucket)
                .with_retry(retry);
            for (key, value) in options {
                builder = builder.with_config(AzureConfigKey::Client(key), value);
            }
            if let Some(endpoint) = endpoint {
                builder = builder.with_endpoint(endpoint.to_string());
            }
            // Separately: managed identity needs the account name and no key.
            if let Some(account) = config.access_key.as_deref() {
                builder = builder.with_account(account);
            }
            if let Some(key) = config.secret_key.as_deref() {
                builder = builder.with_access_key(key);
            }
            Arc::new(builder.build().map_err(failed)?)
        }
        ObjectStoreProvider::Gcs => {
            let mut builder = object_store::gcp::GoogleCloudStorageBuilder::from_env()
                .with_bucket_name(&config.bucket)
                .with_retry(retry);
            for (key, value) in options {
                builder = builder.with_config(GoogleConfigKey::Client(key), value);
            }
            if let Some(endpoint) = endpoint {
                builder = builder.with_base_url(endpoint);
            }
            Arc::new(builder.build().map_err(failed)?)
        }
    })
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Under the cache directory; eviction looks at files only, not directories.
const DEFERRED_DIR: &str = "deferred";
/// How long a retired block stays readable for queries already planned on it.
pub const DELETE_GRACE: Duration = Duration::from_secs(5 * 60);

/// Object-storage store backed by `object_store`, with a bounded local read
/// cache. `open` materialises a cache file because Parquet reading needs
/// `Seek`; `publish` uploads a locally closed block.
#[derive(Debug)]
pub struct ObjectBlockStore {
    store: Arc<dyn object_store::ObjectStore>,
    prefix: object_store::path::Path,
    cache_dir: PathBuf,
    cache_bytes: u64,
    /// Bytes in the cache directory. Seeded by one scan at construction, grown by
    /// each fill, and reset to the measured total whenever an eviction scan runs,
    /// so drift from files removed outside the store corrects itself.
    cached_bytes: AtomicU64,
    /// Eviction scans run, so a test can show an under-quota fill does none.
    evict_scans: AtomicU64,
    handle: tokio::runtime::Handle,
    /// Chunks fetched by range reads, shared by every ranged block of this store.
    chunks: Arc<ChunkCache>,
    /// Object length by key, from the first HEAD. A block key embeds a ULID, so
    /// the bytes behind it never change and the length is asked for once.
    lengths: Mutex<HashMap<object_store::path::Path, u64>>,
    /// HEADs sent for lengths, so a test can show a warm open sends none.
    length_heads: AtomicU64,
    /// Whether deletes wait for [`BlockStore::delete_deferred`]. What waits is
    /// one empty file per object under [`DEFERRED_DIR`], so it survives a
    /// restart: a retired object left behind could be published again.
    defer: AtomicBool,
    /// Blocks under this size are downloaded whole; larger ones are read by range.
    range_read_min_bytes: u64,
    /// Size from which `publish` uploads in parts.
    multipart_threshold: u64,
    multipart_part_bytes: usize,
    /// One gate per cache entry being filled, so concurrent opens of the same
    /// cold key share one download.
    fills: Mutex<HashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>>,
}

impl ObjectBlockStore {
    /// Changes when a block is read by range and how large a range chunk is, for a
    /// measurement that compares settings. Production keeps the defaults
    /// ([`RANGE_READ_MIN_BYTES`], [`crate::storage::block_source::CHUNK_BYTES`]).
    pub fn with_range_read(mut self, min_bytes: u64, chunk_bytes: u64) -> Self {
        self.range_read_min_bytes = min_bytes;
        self.chunks = Arc::new(ChunkCache::with_chunk_bytes(
            usize::try_from(self.cache_bytes / 4)
                .unwrap_or(usize::MAX)
                .min(256 << 20),
            chunk_bytes,
        ));
        self
    }

    pub fn new(
        store: Arc<dyn object_store::ObjectStore>,
        prefix: &str,
        cache_dir: PathBuf,
        cache_bytes: u64,
        handle: tokio::runtime::Handle,
    ) -> Result<Self> {
        fs::create_dir_all(&cache_dir)?;
        let cached_bytes = AtomicU64::new(Self::scan_cache(&cache_dir).1);
        Ok(Self {
            store,
            prefix: object_store::path::Path::from(prefix),
            cache_dir,
            cache_bytes,
            cached_bytes,
            evict_scans: AtomicU64::new(0),
            handle,
            // shortcut: a quarter of the disk cache budget, capped, since no
            // separate setting exists yet; give it its own key if it needs tuning.
            chunks: Arc::new(ChunkCache::new(
                usize::try_from(cache_bytes / 4)
                    .unwrap_or(usize::MAX)
                    .min(256 << 20),
            )),
            lengths: Mutex::new(HashMap::new()),
            length_heads: AtomicU64::new(0),
            defer: AtomicBool::new(false),
            range_read_min_bytes: RANGE_READ_MIN_BYTES,
            multipart_threshold: MULTIPART_THRESHOLD,
            multipart_part_bytes: MULTIPART_PART_BYTES,
            fills: Mutex::new(HashMap::new()),
        })
    }

    /// Uploads `key`'s file in parts of `multipart_part_bytes`, never holding more
    /// than `MULTIPART_IN_FLIGHT` of them.
    ///
    /// `object_store` 0.14 has no create-only mode for completing a multipart
    /// upload, so no-overwrite rests on the key being immutable: it embeds a ULID,
    /// so an object already there is this same block from an earlier attempt, and
    /// a `HEAD` first adopts it. A multipart upload that never completes leaves no
    /// object, so a crash mid-upload is retried from the start.
    fn publish_multipart(&self, key: &Path, len: u64) -> Result<()> {
        if let Some(existing) = self.head(key)? {
            if existing.size_bytes == len {
                return Ok(());
            }
            return Err(Error::Io(std::io::Error::other(format!(
                "block {} already exists with {} bytes, local file has {len}",
                key.display(),
                existing.size_bytes
            ))));
        }
        let object_key = self.key(key);
        let mut file = File::open(key)?;
        let part_bytes = self.multipart_part_bytes;
        let outcome = self.block_on(async {
            let upload = self
                .store
                .put_multipart(&object_key)
                .await
                .map_err(|e| Error::Io(std::io::Error::other(e.to_string())))?;
            let mut writer = object_store::WriteMultipart::new_with_chunk_size(upload, part_bytes);
            let mut buf = vec![0u8; part_bytes];
            let sent: Result<()> = async {
                loop {
                    let n = read_full(&mut file, &mut buf)?;
                    if n == 0 {
                        return Ok(());
                    }
                    writer
                        .wait_for_capacity(MULTIPART_IN_FLIGHT)
                        .await
                        .map_err(|e| Error::Io(std::io::Error::other(e.to_string())))?;
                    writer.write(&buf[..n]);
                    if n < buf.len() {
                        return Ok(());
                    }
                }
            }
            .await;
            match sent {
                Ok(()) => writer
                    .finish()
                    .await
                    .map(|_| ())
                    .map_err(|e| Error::Io(std::io::Error::other(e.to_string()))),
                Err(e) => {
                    let _ = writer.abort().await;
                    Err(e)
                }
            }
        })?;
        outcome?;
        crate::storage::object_io::record_put(len);
        Ok(())
    }

    /// Builds the configured provider's client and a store over it. Credentials
    /// not named in the configuration come from the provider's environment
    /// variables or workload identity.
    pub fn connect(
        config: &ObjectStoreConfig,
        cache_dir: PathBuf,
        handle: tokio::runtime::Handle,
    ) -> Result<Self> {
        Self::new(
            client(config)?,
            &config.prefix,
            cache_dir,
            config.cache_bytes,
            handle,
        )
    }

    /// Catalog over the same bucket and prefix.
    pub fn catalog(&self, prefix: &str) -> crate::storage::ObjectCatalog {
        crate::storage::ObjectCatalog::new(self.store.clone(), prefix)
    }

    fn key(&self, key: &Path) -> object_store::path::Path {
        let name = key
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| key.to_string_lossy().into_owned());
        self.prefix.clone().join(name)
    }

    fn cache_path(&self, key: &Path) -> PathBuf {
        let name = key
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "block.parquet".into());
        self.cache_dir.join(name)
    }

    /// Best effort: an orphaned index file costs space and matches nothing.
    fn delete_sidecar_objects(&self, block: &Path) {
        for path in crate::storage::block_filter::sidecars_of(block) {
            let object_key = self.key(&path);
            let deleted = self.block_on(async { self.store.delete(&object_key).await });
            if let Ok(Err(e)) = deleted {
                if !matches!(e, object_store::Error::NotFound { .. }) {
                    tracing::debug!(key = %object_key, error = %e, "index file not deleted");
                }
            }
        }
    }

    fn block_on<F: std::future::Future>(&self, future: F) -> Result<F::Output> {
        if tokio::runtime::Handle::try_current().is_ok() {
            // Only legal on a multi-thread runtime; the server and scans are.
            Ok(tokio::task::block_in_place(|| self.handle.block_on(future)))
        } else {
            Ok(self.handle.block_on(future))
        }
    }

    /// Lists the cache entries and their total size, removing downloads a crash abandoned.
    fn scan_cache(cache_dir: &Path) -> (Vec<(PathBuf, u64, std::time::SystemTime)>, u64) {
        let mut entries: Vec<(PathBuf, u64, std::time::SystemTime)> = Vec::new();
        let Ok(dir) = fs::read_dir(cache_dir) else {
            return (entries, 0);
        };
        for entry in dir.flatten() {
            let Ok(meta) = entry.metadata() else { continue };
            if !meta.is_file() {
                continue;
            }
            let used = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
            // A download in progress is not a cache entry: removing it would
            // fail the fill that owns it. Only one a crash abandoned goes.
            if entry.file_name().to_string_lossy().starts_with(FILL_PREFIX) {
                let abandoned = used.elapsed().is_ok_and(|age| age > STALE_FILL);
                if abandoned {
                    let _ = fs::remove_file(entry.path());
                }
                continue;
            }
            entries.push((entry.path(), meta.len(), used));
        }
        let total = entries.iter().map(|(_, size, _)| *size).sum();
        (entries, total)
    }

    /// HEAD requests sent to learn a block's length. A warm open sends none.
    pub fn length_heads(&self) -> u64 {
        self.length_heads.load(Ordering::Relaxed)
    }

    /// Drops the remembered length of a block that is gone or no longer wanted.
    fn forget_length(&self, key: &Path) {
        self.lengths
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.key(key));
    }

    /// Removes a cache entry and takes its size off the running total.
    fn remove_cached(&self, cached: &Path) {
        let size = fs::metadata(cached).map(|m| m.len()).unwrap_or(0);
        if fs::remove_file(cached).is_ok() {
            // Compare-exchange loop: `fetch_update` is deprecated on current
            // toolchains.
            let mut current = self.cached_bytes.load(Ordering::Relaxed);
            while let Err(seen) = self.cached_bytes.compare_exchange_weak(
                current,
                current.saturating_sub(size),
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                current = seen;
            }
        }
    }

    /// Frees space once the running total passes the quota, down to a low
    /// watermark so one scan makes room for many fills. A fill under quota does
    /// not touch the directory.
    fn evict(&self, keep: &Path, added: u64) {
        let running = self
            .cached_bytes
            .fetch_add(added, Ordering::Relaxed)
            .saturating_add(added);
        if running <= self.cache_bytes {
            return;
        }
        self.evict_scans.fetch_add(1, Ordering::Relaxed);
        let (mut entries, mut total) = Self::scan_cache(&self.cache_dir);
        self.cached_bytes.store(total, Ordering::Relaxed);
        if total <= self.cache_bytes {
            return;
        }
        entries.sort_by_key(|(_, _, used)| *used);
        let target = self.cache_bytes / 10 * 9;
        for (path, size, _) in entries {
            if total <= target {
                break;
            }
            // Never evict the block this call is about to open. A cache quota
            // smaller than one block is a misconfiguration, but it must fail
            // the quota, not the query.
            if path == keep {
                continue;
            }
            if fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(size);
            }
        }
        self.cached_bytes.store(total, Ordering::Relaxed);
    }
}

/// Opens a cache entry; `None` when it is not there or is not a regular file.
fn open_cached(cached: &Path) -> Result<Option<File>> {
    match File::open(cached) {
        Ok(file) if file.metadata().is_ok_and(|m| m.is_file()) => Ok(Some(file)),
        Ok(_) => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::Io(e)),
    }
}

impl ObjectBlockStore {
    /// Downloads `key` into the cache and returns a read handle on it.
    ///
    /// The object streams into a temporary file of its own, which is checked
    /// against the size the store reported, synced, and only then renamed into
    /// place, so a reader never sees a partial entry. The handle is opened
    /// before the rename: an eviction that removes the entry afterwards cannot
    /// take the file away from the caller.
    ///
    /// A failure here is a failure to fill the cache, never a missing block, so
    /// every error other than a genuinely absent object is `ErrorKind::Other`.
    async fn fill(&self, key: &Path, cached: &Path) -> Result<File> {
        use futures::StreamExt;
        let object_key = self.key(key);
        let got = match self.store.get(&object_key).await {
            Ok(got) => got,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("S3 object not found: {object_key}"),
                )));
            }
            Err(e) => return Err(Error::Io(std::io::Error::other(e.to_string()))),
        };
        let expected = got.meta.size;
        crate::storage::object_io::record_get(expected);
        let tmp = self.cache_dir.join(format!(
            "{FILL_PREFIX}{}.tmp",
            uuid::Uuid::new_v4().simple()
        ));
        let failed = |stage: &str, e: &dyn std::fmt::Display| {
            Error::Io(std::io::Error::other(format!(
                "cache fill of {object_key} failed at {stage}: {e}"
            )))
        };

        let written = async {
            let mut file = File::create(&tmp).map_err(|e| failed("create", &e))?;
            let mut stream = got.into_stream();
            let mut total = 0u64;
            while let Some(chunk) = stream.next().await {
                let chunk = chunk.map_err(|e| failed("read", &e))?;
                file.write_all(&chunk).map_err(|e| failed("write", &e))?;
                total += chunk.len() as u64;
            }
            if total != expected {
                return Err(failed(
                    "length check",
                    &format!("got {total} of {expected} bytes"),
                ));
            }
            file.sync_all().map_err(|e| failed("sync", &e))?;
            let reader = File::open(&tmp).map_err(|e| failed("reopen", &e))?;
            fs::rename(&tmp, cached).map_err(|e| failed("publish", &e))?;
            Ok(reader)
        }
        .await;
        match written {
            Ok(reader) => {
                self.evict(cached, expected);
                Ok(reader)
            }
            Err(e) => {
                let _ = fs::remove_file(&tmp);
                Err(e)
            }
        }
    }
}

impl BlockStore for ObjectBlockStore {
    fn open_source(&self, key: &Path, size_hint: u64) -> Result<BlockSource> {
        // A block already whole in the cache is read from it. A small block is
        // cheaper to download whole than to read in pieces.
        if size_hint < self.range_read_min_bytes {
            return Ok(BlockSource::local(self.open(key)?));
        }
        if let Some(file) = open_cached(&self.cache_path(key))? {
            return Ok(BlockSource::local(file));
        }
        // The hint comes from the index, which can be stale; reading a footer at
        // the wrong end of the object would fail to decode. One HEAD settles the
        // real length, once per key, and an object that is gone reads as a
        // missing block.
        let object_key = self.key(key);
        let known = self
            .lengths
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&object_key)
            .copied();
        let length = match known {
            Some(length) => length,
            None => {
                self.length_heads.fetch_add(1, Ordering::Relaxed);
                let length = match self.block_on(async { self.store.head(&object_key).await })? {
                    Ok(meta) => meta.size,
                    Err(object_store::Error::NotFound { .. }) => {
                        return Err(Error::Io(std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            format!("S3 object not found: {object_key}"),
                        )));
                    }
                    Err(e) => return Err(Error::Io(std::io::Error::other(e.to_string()))),
                };
                self.lengths
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(object_key.clone(), length);
                length
            }
        };
        Ok(BlockSource::Remote(Arc::new(RemoteBlock::new(
            self.store.clone(),
            object_key,
            length,
            self.handle.clone(),
            self.chunks.clone(),
        ))))
    }

    fn open(&self, key: &Path) -> Result<File> {
        let cached = self.cache_path(key);
        // Opening is the check: a separate `exists()` could be overtaken by an
        // eviction, and a vanished entry must mean "fetch it", not "missing".
        if let Some(file) = open_cached(&cached)? {
            return Ok(file);
        }
        let gate = Arc::clone(
            self.fills
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(cached.clone())
                .or_default(),
        );
        let filled = self.block_on(async {
            // Callers of one cold key take turns; the first downloads and the
            // rest find the finished entry.
            let _turn = gate.lock().await;
            if let Some(file) = open_cached(&cached)? {
                return Ok(file);
            }
            self.fill(key, &cached).await
        })?;
        drop(gate);
        let mut fills = self.fills.lock().unwrap_or_else(|e| e.into_inner());
        if fills
            .get(&cached)
            .is_some_and(|g| Arc::strong_count(g) == 1)
        {
            fills.remove(&cached);
        }
        drop(fills);
        filled
    }

    fn delete(&self, key: &Path) -> Result<bool> {
        self.forget_length(key);
        self.remove_cached(&self.cache_path(key));
        // The local file is the WAL staging copy, not a permanent second copy.
        // Leaving it behind lets startup reconciliation adopt a block that was
        // compacted or expired, resurrecting an index entry with no object.
        let _ = fs::remove_file(key);
        for sidecar in crate::storage::block_filter::sidecars_of(key) {
            let _ = fs::remove_file(sidecar);
        }
        // A node that lost its lease may not have committed the retirement of
        // this object, so the catalog decides when it may go.
        if let (true, Some(name)) = (self.defer.load(Ordering::Relaxed), key.file_name()) {
            let dir = self.cache_dir.join(DEFERRED_DIR);
            fs::create_dir_all(&dir)?;
            File::create(dir.join(name))?;
            return Ok(true);
        }
        let object_key = self.key(key);
        self.delete_sidecar_objects(key);
        match self.block_on(async { self.store.delete(&object_key).await })? {
            Ok(()) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(Error::Io(std::io::Error::other(e.to_string()))),
        }
    }

    fn publish_sidecar(&self, path: &Path) -> Result<()> {
        let bytes = fs::read(path)?;
        let object_key = self.key(path);
        let len = bytes.len() as u64;
        self.block_on(async {
            self.store
                .put(&object_key, bytes::Bytes::from(bytes).into())
                .await
        })?
        .map_err(|e| Error::Io(std::io::Error::other(e.to_string())))?;
        crate::storage::object_io::record_put(len);
        Ok(())
    }

    fn fetch_sidecars(&self, key: &Path) -> Result<()> {
        for path in crate::storage::block_filter::sidecars_of(key) {
            let object_key = self.key(&path);
            let fetched =
                self.block_on(async { self.store.get(&object_key).await?.bytes().await })?;
            let bytes = match fetched {
                Ok(bytes) => bytes,
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(e) => return Err(Error::Io(std::io::Error::other(e.to_string()))),
            };
            if let Some(dir) = path.parent() {
                fs::create_dir_all(dir)?;
            }
            let mut tmp = path.as_os_str().to_os_string();
            tmp.push(".tmp");
            fs::write(&tmp, &bytes)?;
            fs::rename(&tmp, &path)?;
        }
        Ok(())
    }

    fn defer_deletes(&self) {
        self.defer.store(true, Ordering::Relaxed);
    }

    fn deferred_deletes(&self) -> Vec<String> {
        let Ok(dir) = fs::read_dir(self.cache_dir.join(DEFERRED_DIR)) else {
            return Vec::new();
        };
        dir.flatten()
            .filter_map(|entry| entry.file_name().into_string().ok())
            .collect()
    }

    fn delete_deferred(&self, name: &str, listed: bool, grace: Duration) -> Result<()> {
        // An empty marker has not been seen unlisted yet. The first sweep that
        // sees it unlisted writes to it, and its modification time then counts
        // the grace period, across restarts too. Time spent before that, when
        // sweeps may have been skipped, does not count.
        let marker = self.cache_dir.join(DEFERRED_DIR).join(name);
        let state = fs::metadata(&marker)?;
        if listed || state.len() == 0 {
            let mut file = File::options().write(true).truncate(true).open(&marker)?;
            if !listed {
                file.write_all(b"1")?;
            }
            return Ok(());
        }
        if state.modified()?.elapsed().unwrap_or_default() < grace {
            return Ok(());
        }
        let object_key = self.key(Path::new(name));
        self.delete_sidecar_objects(Path::new(name));
        match self.block_on(async { self.store.delete(&object_key).await })? {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(e) => return Err(Error::Io(std::io::Error::other(e.to_string()))),
        }
        match fs::remove_file(marker) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::Io(e)),
        }
        Ok(())
    }

    fn discard_local(&self, key: &Path) -> Result<()> {
        self.forget_length(key);
        self.remove_cached(&self.cache_path(key));
        for sidecar in crate::storage::block_filter::sidecars_of(key) {
            let _ = fs::remove_file(sidecar);
        }
        match fs::remove_file(key) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(Error::Io(e)),
        }
    }

    fn head(&self, key: &Path) -> Result<Option<BlockObject>> {
        let object_key = self.key(key);
        match self.block_on(async { self.store.head(&object_key).await })? {
            Ok(meta) => Ok(Some(BlockObject {
                key: key.to_path_buf(),
                size_bytes: meta.size,
            })),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(Error::Io(std::io::Error::other(e.to_string()))),
        }
    }

    fn list(&self, prefix: &Path) -> Result<Vec<BlockObject>> {
        let list_prefix = if prefix.as_os_str().is_empty() {
            self.prefix.clone()
        } else {
            self.prefix
                .clone()
                .join(prefix.to_string_lossy().into_owned())
        };
        let listed = self.block_on(async {
            use futures::StreamExt;
            let mut stream = self.store.list(Some(&list_prefix));
            let mut out = Vec::new();
            while let Some(item) = stream.next().await {
                out.push(item);
            }
            out
        })?;
        let mut out = Vec::new();
        for item in listed {
            let item = item.map_err(|e| Error::Io(std::io::Error::other(e.to_string())))?;
            let name = item.location.filename().unwrap_or_default();
            if !name.ends_with(".parquet") {
                continue;
            }
            out.push(BlockObject {
                key: PathBuf::from(name),
                size_bytes: item.size,
            });
        }
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    fn is_locally_produced(&self, key: &Path) -> bool {
        // Only the writer stages a block under its data-dir key. Adopted blocks
        // live in the read cache, whose path is `cache_path`, never `key`.
        key.exists()
    }

    fn publish(&self, key: &Path) -> Result<()> {
        let len = fs::metadata(key)?.len();
        if len >= self.multipart_threshold {
            return self.publish_multipart(key, len);
        }
        let bytes = fs::read(key)?;
        let object_key = self.key(key);
        let options = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        let outcome = self.block_on(async {
            self.store
                .put_opts(&object_key, bytes::Bytes::from(bytes).into(), options)
                .await
        })?;
        match outcome {
            Ok(_) => {
                crate::storage::object_io::record_put(len);
                Ok(())
            }
            // Block keys embed an immutable ULID, so an existing object is the
            // same block uploaded by an earlier attempt. Never overwrite it;
            // report success only when the key is really there.
            Err(err @ object_store::Error::AlreadyExists { .. }) => match self.head(key)? {
                Some(_) => Ok(()),
                None => Err(Error::Io(std::io::Error::other(err.to_string()))),
            },
            Err(e) => Err(Error::Io(std::io::Error::other(e.to_string()))),
        }
    }
}

/// Fills `buf` from `file`, short only at the end of the file.
fn read_full(file: &mut File, buf: &mut [u8]) -> std::io::Result<usize> {
    use std::io::Read;
    let mut filled = 0;
    while filled < buf.len() {
        match file.read(&mut buf[filled..])? {
            0 => break,
            n => filled += n,
        }
    }
    Ok(filled)
}

#[cfg(test)]
mod object_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use std::io::{Read, Write};

    #[tokio::test(flavor = "multi_thread")]
    async fn cache_does_not_evict_the_block_it_is_opening() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let local = ObjectBlockStore::new(
            store,
            "blocks",
            dir.path().join("cache"),
            1,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let src = dir.path().join("block.parquet");
        File::create(&src).unwrap().write_all(b"parquet").unwrap();
        local.publish(&src).unwrap();
        fs::remove_file(&src).unwrap();
        assert!(
            local.open(&src).is_ok(),
            "active cache file must survive eviction"
        );
    }

    async fn published(local: &ObjectBlockStore, dir: &Path, name: &str, bytes: &[u8]) -> PathBuf {
        let src = dir.join(name);
        File::create(&src).unwrap().write_all(bytes).unwrap();
        local.publish(&src).unwrap();
        fs::remove_file(&src).unwrap();
        src
    }

    /// A block above the range-read threshold is opened by range and never lands
    /// in the whole-block cache, while a small one still downloads whole.
    #[tokio::test(flavor = "multi_thread")]
    async fn large_blocks_open_by_range_and_small_ones_whole() {
        use parquet::file::reader::{ChunkReader, Length};
        let dir = tempfile::tempdir().unwrap();
        let local = ObjectBlockStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "blocks",
            dir.path().join("cache"),
            1 << 30,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let big_body: Vec<u8> = (0..(6 << 20)).map(|i: usize| (i % 253) as u8).collect();
        let big = published(&local, dir.path(), "big.parquet", &big_body).await;
        let small = published(&local, dir.path(), "small.parquet", b"tiny").await;

        let ranged = local.open_source(&big, big_body.len() as u64).unwrap();
        assert!(matches!(ranged, BlockSource::Remote(_)));
        assert_eq!(ranged.len(), big_body.len() as u64);
        let got = ranged.get_bytes(3 << 20, 1000).unwrap();
        assert_eq!(got.as_ref(), &big_body[3 << 20..(3 << 20) + 1000]);
        assert!(ranged.fetched_bytes() < (big_body.len() as u64) / 2);
        assert!(
            !local.cache_path(&big).exists(),
            "a ranged read must not materialise the whole block"
        );

        let whole = local.open_source(&small, 4).unwrap();
        assert!(matches!(whole, BlockSource::Local(_)));
        assert!(local.cache_path(&small).exists());

        // A stale hint does not matter: the length comes from the store, and it
        // is asked for once per key.
        let heads = local.length_heads.load(Ordering::Relaxed);
        let stale = local.open_source(&big, 5 << 20).unwrap();
        assert_eq!(stale.len(), big_body.len() as u64);
        for _ in 0..5 {
            local.open_source(&big, 5 << 20).unwrap();
        }
        assert_eq!(
            local.length_heads.load(Ordering::Relaxed),
            heads,
            "a block whose length is known sends no HEAD"
        );
        // Forgetting the block (delete or discard) makes the next open ask again.
        local.forget_length(&big);
        local.open_source(&big, 5 << 20).unwrap();
        assert_eq!(local.length_heads.load(Ordering::Relaxed), heads + 1);
        // An object that is gone is a missing block, not a decode error.
        let gone = dir.path().join("gone.parquet");
        let err = local.open_source(&gone, 8 << 20).err().unwrap();
        assert!(matches!(&err, Error::Io(e) if e.kind() == std::io::ErrorKind::NotFound));

        // Size unknown (0) takes the file, as does a block already cached whole.
        assert!(matches!(
            local.open_source(&big, 0).unwrap(),
            BlockSource::Local(_)
        ));
        assert!(local.cache_path(&big).exists());
        assert!(matches!(
            local.open_source(&big, big_body.len() as u64).unwrap(),
            BlockSource::Local(_)
        ));
    }

    /// `with_range_read` changes both knobs: a block under the default threshold
    /// opens whole until the threshold is lowered, and a smaller chunk fetches
    /// less for the same read.
    #[tokio::test(flavor = "multi_thread")]
    async fn range_read_settings_change_threshold_and_chunk_size() {
        use parquet::file::reader::{ChunkReader, Length};
        let dir = tempfile::tempdir().unwrap();
        let build = |cache: &str| {
            ObjectBlockStore::new(
                Arc::new(object_store::memory::InMemory::new()),
                "blocks",
                dir.path().join(cache),
                1 << 30,
                tokio::runtime::Handle::current(),
            )
            .unwrap()
        };
        // 3 MiB: under the 4 MiB default, over a 256 KiB threshold.
        let body: Vec<u8> = (0..(3 << 20)).map(|i: usize| (i % 251) as u8).collect();

        let default = build("c-default");
        let key = published(&default, dir.path(), "mid.parquet", &body).await;
        assert!(
            matches!(
                default.open_source(&key, body.len() as u64).unwrap(),
                BlockSource::Local(_)
            ),
            "a 3 MiB block opens whole by default"
        );

        // Same object, lowered threshold, 64 KiB chunks.
        let tuned = build("c-tuned").with_range_read(256 * 1024, 64 * 1024);
        let key = published(&tuned, dir.path(), "mid.parquet", &body).await;
        let ranged = tuned.open_source(&key, body.len() as u64).unwrap();
        assert!(matches!(ranged, BlockSource::Remote(_)));
        assert_eq!(ranged.len(), body.len() as u64);
        let got = ranged.get_bytes(1 << 20, 100).unwrap();
        assert_eq!(got.as_ref(), &body[1 << 20..(1 << 20) + 100]);
        assert_eq!(
            ranged.fetched_bytes(),
            64 * 1024,
            "a 100 byte read fetches one 64 KiB chunk"
        );
        assert!(!tuned.cache_path(&key).exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn fills_under_quota_do_not_scan_the_cache_directory() {
        let dir = tempfile::tempdir().unwrap();
        let local = ObjectBlockStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "blocks",
            dir.path().join("cache"),
            1024,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        for i in 0..5 {
            let src = published(&local, dir.path(), &format!("b{i}.parquet"), b"12345678").await;
            drop(local.open(&src).unwrap());
        }
        assert_eq!(local.evict_scans.load(Ordering::Relaxed), 0);
        assert_eq!(local.cached_bytes.load(Ordering::Relaxed), 40);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn going_over_quota_evicts_the_oldest_and_resets_the_total() {
        let dir = tempfile::tempdir().unwrap();
        let local = ObjectBlockStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "blocks",
            dir.path().join("cache"),
            16,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let mut sources = Vec::new();
        for i in 0..3 {
            let src = published(&local, dir.path(), &format!("b{i}.parquet"), b"12345678").await;
            drop(local.open(&src).unwrap());
            sources.push(src);
            // Distinct mtimes, so "oldest" is well defined.
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(local.evict_scans.load(Ordering::Relaxed) >= 1);
        assert!(local.cached_bytes.load(Ordering::Relaxed) <= 16);
        let cache = dir.path().join("cache");
        assert!(
            !cache.join("b0.parquet").exists(),
            "oldest entry is evicted"
        );
        assert!(cache.join("b2.parquet").exists(), "newest entry is kept");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn one_eviction_scan_makes_room_for_several_more_fills() {
        let dir = tempfile::tempdir().unwrap();
        // Quota of 160 bytes holds 20 blocks of 8; the scan trims to 144, so two more fit.
        let local = ObjectBlockStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "blocks",
            dir.path().join("cache"),
            160,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        for i in 0..21 {
            let src = published(&local, dir.path(), &format!("b{i:02}.parquet"), b"12345678").await;
            drop(local.open(&src).unwrap());
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let after_first = local.evict_scans.load(Ordering::Relaxed);
        assert_eq!(after_first, 1, "the 21st fill crosses the quota once");
        assert!(local.cached_bytes.load(Ordering::Relaxed) <= 144);
        // Room for a few more before the next scan.
        for i in 21..23 {
            let src = published(&local, dir.path(), &format!("b{i:02}.parquet"), b"12345678").await;
            drop(local.open(&src).unwrap());
        }
        assert_eq!(local.evict_scans.load(Ordering::Relaxed), after_first);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn delete_and_discard_take_their_bytes_off_the_total() {
        let dir = tempfile::tempdir().unwrap();
        let local = ObjectBlockStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "blocks",
            dir.path().join("cache"),
            1024,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let a = published(&local, dir.path(), "a.parquet", b"12345678").await;
        let b = published(&local, dir.path(), "b.parquet", b"12345678").await;
        drop(local.open(&a).unwrap());
        drop(local.open(&b).unwrap());
        assert_eq!(local.cached_bytes.load(Ordering::Relaxed), 16);
        local.delete(&a).unwrap();
        assert_eq!(local.cached_bytes.load(Ordering::Relaxed), 8);
        local.discard_local(&b).unwrap();
        assert_eq!(local.cached_bytes.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_new_store_counts_files_already_in_the_cache() {
        let dir = tempfile::tempdir().unwrap();
        let cache = dir.path().join("cache");
        fs::create_dir_all(&cache).unwrap();
        fs::write(cache.join("old.parquet"), b"123456789012").unwrap();
        let local = ObjectBlockStore::new(
            Arc::new(object_store::memory::InMemory::new()),
            "blocks",
            cache,
            1024,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        assert_eq!(local.cached_bytes.load(Ordering::Relaxed), 12);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn object_store_roundtrip_and_bounded_cache() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let local = ObjectBlockStore::new(
            store,
            "blocks",
            dir.path().join("cache"),
            8,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let src = dir.path().join("block.parquet");
        let mut file = File::create(&src).unwrap();
        file.write_all(b"parquet").unwrap();
        local.publish(&src).unwrap();
        assert!(local.head(&src).unwrap().is_some());

        fs::remove_file(&src).unwrap();
        let mut opened = local.open(&src).unwrap();
        let mut got = String::new();
        opened.read_to_string(&mut got).unwrap();
        assert_eq!(got, "parquet");
        assert_eq!(local.list(Path::new("")).unwrap().len(), 1);
        assert!(local.delete(&src).unwrap());
        assert!(local.head(&src).unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_deferred_delete_keeps_the_object_until_asked_again() {
        let dir = tempfile::tempdir().unwrap();
        let bucket = Arc::new(object_store::memory::InMemory::new());
        let open = || {
            ObjectBlockStore::new(
                bucket.clone(),
                "blocks",
                dir.path().join("cache"),
                1024,
                tokio::runtime::Handle::current(),
            )
            .unwrap()
        };
        let store = open();
        let src = dir.path().join("block.parquet");
        File::create(&src).unwrap().write_all(b"parquet").unwrap();
        store.publish(&src).unwrap();
        store.defer_deletes();

        store.delete(&src).unwrap();
        assert!(!src.exists(), "the local copy goes at once");
        assert!(store.head(&src).unwrap().is_some());
        assert_eq!(store.deferred_deletes(), ["block.parquet"]);

        let store = open();
        assert_eq!(
            store.deferred_deletes(),
            ["block.parquet"],
            "after a restart"
        );
        let grace = Duration::from_secs(60);
        let marker = dir.path().join("cache/deferred/block.parquet");
        let age = || {
            File::options()
                .write(true)
                .open(&marker)
                .unwrap()
                .set_modified(std::time::SystemTime::now() - grace * 2)
                .unwrap()
        };
        let sweep = |listed| {
            store
                .delete_deferred("block.parquet", listed, grace)
                .unwrap()
        };
        age();
        sweep(false);
        assert!(
            store.head(&src).unwrap().is_some(),
            "time before the first unlisted sweep does not count"
        );
        sweep(false);
        assert!(
            store.head(&src).unwrap().is_some(),
            "inside the grace period"
        );
        age();
        sweep(true);
        sweep(false);
        assert!(
            store.head(&src).unwrap().is_some(),
            "listing restarts the wait"
        );
        age();
        sweep(false);
        assert!(store.head(&src).unwrap().is_none());
        assert!(store.deferred_deletes().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_filter_reaches_another_node_and_goes_with_its_block() {
        let (writer_dir, reader_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let bucket = Arc::new(object_store::memory::InMemory::new());
        let open = |dir: &Path| {
            ObjectBlockStore::new(
                bucket.clone(),
                "blocks",
                dir.join("cache"),
                1024,
                tokio::runtime::Handle::current(),
            )
            .unwrap()
        };
        let (writer, reader) = (open(writer_dir.path()), open(reader_dir.path()));
        let src = writer_dir.path().join("b.parquet");
        File::create(&src).unwrap().write_all(b"parquet").unwrap();
        let filter = crate::storage::block_filter::path_of(&src);
        fs::write(&filter, b"bits").unwrap();
        writer.publish(&src).unwrap();
        writer.publish_sidecar(&filter).unwrap();

        let adopted = reader_dir.path().join("b.parquet");
        reader.fetch_sidecars(&adopted).unwrap();
        let copy = crate::storage::block_filter::path_of(&adopted);
        assert_eq!(fs::read(&copy).unwrap(), b"bits");
        assert_eq!(reader.list(Path::new("")).unwrap().len(), 1);

        writer.delete(&src).unwrap();
        fs::remove_file(&copy).unwrap();
        reader.fetch_sidecars(&adopted).unwrap();
        assert!(!copy.exists() && !filter.exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn discard_local_drops_the_staging_and_cache_copy_but_keeps_the_object() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let local = ObjectBlockStore::new(
            store,
            "blocks",
            dir.path().join("cache"),
            8,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let src = dir.path().join("block.parquet");
        File::create(&src).unwrap().write_all(b"parquet").unwrap();
        local.publish(&src).unwrap();
        // Materialise the read cache, then drop this node's copies.
        drop(local.open(&src).unwrap());
        local.discard_local(&src).unwrap();

        assert!(!src.exists(), "the staged file is gone");
        assert!(
            !dir.path().join("cache").join("block.parquet").exists(),
            "the read cache copy is gone"
        );
        assert!(
            local.head(&src).unwrap().is_some(),
            "another reader's snapshot must still find the object in the bucket"
        );
        assert!(
            local.open(&src).is_ok(),
            "the object re-materialises on demand"
        );
    }

    /// Crash after the remote upload but before the index or catalog records
    /// the block. The object stays in the store. The retry after restart must
    /// adopt that object as success and keep its original bytes, not fail and
    /// not write a second copy.
    #[tokio::test(flavor = "multi_thread")]
    async fn publish_retry_after_a_crash_adopts_the_uploaded_block() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let src = dir.path().join("block.parquet");
        File::create(&src).unwrap().write_all(b"uploaded").unwrap();

        // Before the crash: the upload lands and the process dies.
        let before = ObjectBlockStore::new(
            store.clone(),
            "blocks",
            dir.path().join("cache-before"),
            8,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        before.publish(&src).unwrap();
        drop(before);

        // After restart: a fresh store over the same object store, retrying the
        // publish for the block the crashed process never recorded.
        let after = ObjectBlockStore::new(
            store,
            "blocks",
            dir.path().join("cache-after"),
            8,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        after
            .publish(&src)
            .expect("retry must adopt the uploaded object as success");

        fs::remove_file(&src).unwrap();
        let mut opened = after.open(&src).unwrap();
        let mut got = String::new();
        opened.read_to_string(&mut got).unwrap();
        assert_eq!(got, "uploaded", "the retry keeps the first upload's bytes");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn publish_never_overwrites_an_existing_block() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let local = ObjectBlockStore::new(
            store,
            "blocks",
            dir.path().join("cache"),
            8,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let src = dir.path().join("block.parquet");
        File::create(&src).unwrap().write_all(b"first").unwrap();
        local.publish(&src).unwrap();
        // Re-uploading the same immutable key is reported as success, not an
        // error, but the stored bytes stay the first upload.
        File::create(&src).unwrap().write_all(b"second").unwrap();
        local.publish(&src).unwrap();

        fs::remove_file(&src).unwrap();
        let mut opened = local.open(&src).unwrap();
        let mut got = String::new();
        opened.read_to_string(&mut got).unwrap();
        assert_eq!(got, "first", "second upload must not overwrite the block");
    }

    fn multipart_store(dir: &Path, store: Arc<dyn ObjectStore>, cache: &str) -> ObjectBlockStore {
        let mut local = ObjectBlockStore::new(
            store,
            "blocks",
            dir.join(cache),
            1 << 20,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        // Parts of 5 bytes and a threshold of 10, so a 23-byte block is four
        // parts and an 8-byte one is a single PUT.
        local.multipart_threshold = 10;
        local.multipart_part_bytes = 5;
        local
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn large_block_uploads_in_parts_and_reads_back_identically() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let local = multipart_store(dir.path(), store.clone(), "cache");
        let src = dir.path().join("big.parquet");
        let body: Vec<u8> = (0u8..23).collect();
        File::create(&src).unwrap().write_all(&body).unwrap();

        let before = crate::storage::object_io::snapshot();
        local.publish(&src).unwrap();
        let after = crate::storage::object_io::snapshot();
        assert!(after.put_bytes >= before.put_bytes + 23);

        let got = store
            .get(&local.key(&src))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(got.as_ref(), body.as_slice());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn multipart_retry_adopts_the_uploaded_block_and_never_overwrites() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(object_store::memory::InMemory::new());
        let src = dir.path().join("big.parquet");
        File::create(&src)
            .unwrap()
            .write_all(b"0123456789abcdefghijklm")
            .unwrap();
        multipart_store(dir.path(), store.clone(), "before")
            .publish(&src)
            .unwrap();

        // A fresh store retrying after a crash adopts the object.
        let after = multipart_store(dir.path(), store.clone(), "after");
        after.publish(&src).unwrap();

        // A local file of a different length under the same key is an error, and
        // the stored bytes stay the first upload's.
        File::create(&src)
            .unwrap()
            .write_all(b"0123456789abcdefghijklmNOPQRS")
            .unwrap();
        assert!(after.publish(&src).is_err());
        let got = store
            .get(&after.key(&src))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(got.as_ref(), b"0123456789abcdefghijklm");
    }

    /// Delegates to an in-memory store, counting `get`s and optionally holding
    /// each one open or cutting its body short.
    #[derive(Debug)]
    struct ProbeStore {
        inner: Arc<object_store::memory::InMemory>,
        gets: std::sync::atomic::AtomicUsize,
        delay: Duration,
        /// Deliver only this many bytes, then end the stream cleanly.
        truncate_to: Option<usize>,
        /// Deliver this many bytes, then fail the stream.
        fail_after: Option<usize>,
    }

    impl ProbeStore {
        fn new(delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(object_store::memory::InMemory::new()),
                gets: std::sync::atomic::AtomicUsize::new(0),
                delay,
                truncate_to: None,
                fail_after: None,
            })
        }

        fn gets(&self) -> usize {
            self.gets.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl std::fmt::Display for ProbeStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "probe({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for ProbeStore {
        async fn put_opts(
            &self,
            location: &object_store::path::Path,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &object_store::path::Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &object_store::path::Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.gets.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            let mut got = self.inner.get_opts(location, options).await?;
            if self.truncate_to.is_none() && self.fail_after.is_none() {
                return Ok(got);
            }
            let body = got.bytes_for_test().await?;
            let chunks: Vec<object_store::Result<bytes::Bytes>> =
                match (self.truncate_to, self.fail_after) {
                    (Some(n), _) => vec![Ok(body.slice(..n))],
                    (_, Some(n)) => vec![
                        Ok(body.slice(..n)),
                        Err(object_store::Error::Generic {
                            store: "probe",
                            source: "connection reset".into(),
                        }),
                    ],
                    _ => unreachable!(),
                };
            got.payload =
                object_store::GetResultPayload::Stream(Box::pin(futures::stream::iter(chunks)));
            Ok(got)
        }

        fn delete_stream(
            &self,
            locations: futures::stream::BoxStream<
                'static,
                object_store::Result<object_store::path::Path>,
            >,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>
        {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&object_store::path::Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &object_store::path::Path,
            to: &object_store::path::Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    trait BodyForTest {
        async fn bytes_for_test(&mut self) -> object_store::Result<bytes::Bytes>;
    }

    impl BodyForTest for object_store::GetResult {
        /// Reads the whole body and leaves a one-shot stream of it behind.
        async fn bytes_for_test(&mut self) -> object_store::Result<bytes::Bytes> {
            use futures::StreamExt;
            let payload = std::mem::replace(
                &mut self.payload,
                object_store::GetResultPayload::Stream(Box::pin(futures::stream::empty())),
            );
            let mut stream = object_store::GetResult {
                payload,
                meta: self.meta.clone(),
                range: self.range.clone(),
                attributes: self.attributes.clone(),
                extensions: self.extensions.clone(),
            }
            .into_stream();
            let mut out = Vec::new();
            while let Some(chunk) = stream.next().await {
                out.extend_from_slice(&chunk?);
            }
            Ok(bytes::Bytes::from(out))
        }
    }

    fn payload() -> Vec<u8> {
        (0..64 * 1024u32).map(|i| (i % 251) as u8).collect()
    }

    /// Stages `payload()` under `blocks/block.parquet` in `probe` and returns the
    /// store over a cache directory plus the key it serves.
    fn cold_store(
        probe: Arc<ProbeStore>,
        dir: &std::path::Path,
    ) -> (Arc<ObjectBlockStore>, PathBuf) {
        let src = dir.join("block.parquet");
        fs::write(&src, payload()).unwrap();
        let writer = ObjectBlockStore::new(
            probe.inner.clone(),
            "blocks",
            dir.join("writer-cache"),
            u64::MAX / 4,
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        writer.publish(&src).unwrap();
        fs::remove_file(&src).unwrap();
        let reader = Arc::new(
            ObjectBlockStore::new(
                probe,
                "blocks",
                dir.join("cache"),
                u64::MAX / 4,
                tokio::runtime::Handle::current(),
            )
            .unwrap(),
        );
        (reader, src)
    }

    fn cache_files(dir: &std::path::Path) -> Vec<String> {
        let mut names: Vec<String> = fs::read_dir(dir.join("cache"))
            .unwrap()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    /// Many readers of one cold key: one download, and every reader gets the
    /// whole object. Before, each fetched it into the same temporary path and
    /// the loser of the rename saw a missing block.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_opens_of_one_cold_key_share_one_fetch() {
        let dir = tempfile::tempdir().unwrap();
        let probe = ProbeStore::new(Duration::from_millis(100));
        let (store, key) = cold_store(probe.clone(), dir.path());

        let readers: Vec<_> = (0..16)
            .map(|_| {
                let (store, key) = (store.clone(), key.clone());
                tokio::task::spawn_blocking(move || {
                    let mut got = Vec::new();
                    store.open(&key).unwrap().read_to_end(&mut got).unwrap();
                    got
                })
            })
            .collect();
        for reader in readers {
            assert_eq!(
                reader.await.unwrap(),
                payload(),
                "every caller reads every byte"
            );
        }
        assert_eq!(probe.gets(), 1, "one download for sixteen callers");
        assert_eq!(
            cache_files(dir.path()),
            ["block.parquet"],
            "no temporary left behind"
        );
    }

    /// A body cut short, or a stream that fails, is an error to the caller and
    /// leaves nothing a later open could mistake for the block.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_partial_download_is_an_error_not_a_cache_hit() {
        for (truncate_to, fail_after) in [(Some(1000), None), (None, Some(1000))] {
            let dir = tempfile::tempdir().unwrap();
            let probe = Arc::new(ProbeStore {
                inner: Arc::new(object_store::memory::InMemory::new()),
                gets: std::sync::atomic::AtomicUsize::new(0),
                delay: Duration::ZERO,
                truncate_to,
                fail_after,
            });
            let (store, key) = cold_store(probe.clone(), dir.path());

            let err = store.open(&key).unwrap_err();
            let Error::Io(io) = &err else {
                unreachable!("{err}")
            };
            assert_ne!(
                io.kind(),
                std::io::ErrorKind::NotFound,
                "a failed fill is not a missing block: {err}"
            );
            assert!(
                cache_files(dir.path()).is_empty(),
                "no partial entry: {:?}",
                cache_files(dir.path())
            );

            // The next open starts over and gets the same answer, not a stale file.
            assert!(store.open(&key).is_err());
            assert_eq!(probe.gets(), 2);
        }
    }

    /// A download a crash left behind is neither served nor allowed to stop the
    /// next open from filling the entry.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_abandoned_partial_file_is_never_served() {
        let dir = tempfile::tempdir().unwrap();
        let probe = ProbeStore::new(Duration::ZERO);
        let (store, key) = cold_store(probe.clone(), dir.path());
        fs::write(
            dir.path().join("cache").join(".fill-dead.tmp"),
            b"half a blo",
        )
        .unwrap();

        let mut got = Vec::new();
        store.open(&key).unwrap().read_to_end(&mut got).unwrap();
        assert_eq!(got, payload());
        assert_eq!(probe.gets(), 1);
    }

    /// Losing the final rename is reported as a fill failure and cleans up, and
    /// a retry can succeed.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_lost_rename_is_an_error_and_leaves_no_temporary() {
        let dir = tempfile::tempdir().unwrap();
        let probe = ProbeStore::new(Duration::ZERO);
        let (store, key) = cold_store(probe.clone(), dir.path());
        // A non-empty directory at the entry's path makes the rename fail.
        let entry = dir.path().join("cache").join("block.parquet");
        fs::create_dir_all(entry.join("blocker")).unwrap();

        let err = store.open(&key).unwrap_err();
        let Error::Io(io) = &err else {
            unreachable!("{err}")
        };
        assert_ne!(io.kind(), std::io::ErrorKind::NotFound, "{err}");
        assert!(err.to_string().contains("publish"), "{err}");
        let leftovers: Vec<_> = cache_files(dir.path())
            .into_iter()
            .filter(|n| n.starts_with(".fill-"))
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");

        fs::remove_dir_all(&entry).unwrap();
        let mut got = Vec::new();
        store.open(&key).unwrap().read_to_end(&mut got).unwrap();
        assert_eq!(got, payload(), "a retry fills the entry");
    }

    /// An object that is not in the bucket is still reported as missing.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_absent_object_is_still_not_found() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = cold_store(ProbeStore::new(Duration::ZERO), dir.path());
        let err = store.open(Path::new("nope.parquet")).unwrap_err();
        let Error::Io(io) = &err else {
            unreachable!("{err}")
        };
        assert_eq!(io.kind(), std::io::ErrorKind::NotFound);
    }
}
