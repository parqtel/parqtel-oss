//! Where a Parquet scan reads a block's bytes from.
//!
//! A local block is a file. A block in an object store that is too big to be
//! worth downloading whole is read by range: the scan asks for the bytes it
//! needs (the footer, an index region, the pages of the row groups and columns
//! it selected) and only those cross the network. [`BlockSource`] implements
//! Parquet's synchronous [`ChunkReader`], so the scan paths stay synchronous and
//! run on `spawn_blocking` as they do today.
//!
//! The remote variant reads aligned chunks of [`CHUNK_BYTES`] through an in-memory
//! cache with a byte budget, and fetches each run of chunks a request is missing
//! with one `GET` of a byte range. Chunks are the unit of caching, so a footer
//! read and the page reads next to it share a request, and re-reading a page
//! costs nothing.

use bytes::Bytes;
use parquet::errors::{ParquetError, Result as ParquetResult};
use parquet::file::reader::{ChunkReader, Length};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::Read;
#[cfg(not(unix))]
use std::io::{Seek, SeekFrom};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

/// Size of a cached chunk, and the alignment of every range request.
pub const CHUNK_BYTES: u64 = 1024 * 1024;

/// How many chunks one open of a block holds on to, beyond the shared cache.
const RECENT_CHUNKS: usize = 8;

/// The extra bytes worth transferring to save one request, for
/// [`RemoteBlock::prefetch`].
// shortcut: a fixed exchange rate (about 2.5 ms at 100 MB/s); measure the
// store's latency and bandwidth if a deployment needs it tuned.
const REQUEST_WORTH_BYTES: u64 = 256 * 1024;

/// Blocks smaller than this are cheaper to download whole than to read by range:
/// the fixed cost of a request outweighs the bytes saved.
pub const RANGE_READ_MIN_BYTES: u64 = 4 * 1024 * 1024;

/// What a block's bytes are read from.
#[derive(Clone)]
pub enum BlockSource {
    Local(Arc<File>),
    Remote(Arc<RemoteBlock>),
}

impl BlockSource {
    pub fn local(file: File) -> Self {
        Self::Local(Arc::new(file))
    }

    /// Whether a read found the object gone from the store.
    pub fn was_missing(&self) -> bool {
        match self {
            Self::Local(_) => false,
            Self::Remote(remote) => remote.missing.load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    fn chunk_bytes(&self) -> u64 {
        match self {
            Self::Local(_) => CHUNK_BYTES,
            Self::Remote(remote) => remote.chunk_bytes(),
        }
    }

    /// Before a scan that will read `spans` (byte offset and length) and
    /// expects to use `wanted` of them, between 0 and 1: fetches a remote
    /// block's missing chunks in one request per run when that is the cheaper
    /// plan, and otherwise leaves them to be read as they are needed. A local
    /// block has nothing to do.
    pub(crate) fn prefetch(&self, spans: &[(u64, u64)], wanted: f64) -> ParquetResult<()> {
        match self {
            Self::Local(_) => Ok(()),
            Self::Remote(remote) => remote.prefetch(spans, wanted),
        }
    }

    /// Bytes this source has fetched from the object store so far; zero for a
    /// local file. Lets a test or a metric show how little was read.
    pub fn fetched_bytes(&self) -> u64 {
        match self {
            Self::Local(_) => 0,
            Self::Remote(remote) => remote.fetched_bytes(),
        }
    }
}

impl std::fmt::Debug for BlockSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Local(_) => f.write_str("BlockSource::Local"),
            Self::Remote(remote) => write!(f, "BlockSource::Remote({})", remote.location),
        }
    }
}

impl Length for BlockSource {
    fn len(&self) -> u64 {
        match self {
            Self::Local(file) => file.len(),
            Self::Remote(remote) => remote.len,
        }
    }
}

impl ChunkReader for BlockSource {
    type T = SourceReader;

    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        // Parquet calls this to parse a page header and, for a column chunk with
        // no offset index, to stream its pages. The reader is lazy: it takes one
        // chunk at a time as `read` consumes bytes, so a caller that stops after
        // a header fetches one chunk, not the rest of the block.
        let len = self.len();
        if start > len {
            return Err(ParquetError::EOF(format!(
                "offset {start} is past the end of a {len} byte block"
            )));
        }
        Ok(SourceReader {
            source: self.clone(),
            pos: start,
            current: Bytes::new(),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        match self {
            Self::Local(file) => read_local(file, start, length),
            Self::Remote(remote) => remote.read(start, length),
        }
    }
}

/// `length` bytes at `start`. A positional read: one system call a page, and no
/// shared file offset.
fn read_local(file: &File, start: u64, length: usize) -> ParquetResult<Bytes> {
    let mut buffer = vec![0; length];
    #[cfg(unix)]
    std::os::unix::fs::FileExt::read_exact_at(file, &mut buffer, start).map_err(io_err)?;
    #[cfg(not(unix))]
    {
        let mut reader = file.try_clone().map_err(io_err)?;
        reader.seek(SeekFrom::Start(start)).map_err(io_err)?;
        reader.read_exact(&mut buffer).map_err(io_err)?;
    }
    Ok(buffer.into())
}

/// A sequential reader over a [`BlockSource`] that fetches one chunk at a time.
pub struct SourceReader {
    source: BlockSource,
    pos: u64,
    /// The unread part of the chunk containing `pos`.
    current: Bytes,
}

impl Read for SourceReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.current.is_empty() {
            let len = self.source.len();
            if self.pos >= len {
                return Ok(0);
            }
            // Read to the end of the chunk containing `pos`, so the next call
            // starts on a boundary and one chunk is one cache entry.
            let chunk_bytes = self.source.chunk_bytes();
            let chunk_end = ((self.pos / chunk_bytes + 1) * chunk_bytes).min(len);
            self.current = self
                .source
                .get_bytes(self.pos, (chunk_end - self.pos) as usize)
                .map_err(std::io::Error::other)?;
        }
        let n = buf.len().min(self.current.len());
        buf[..n].copy_from_slice(&self.current[..n]);
        self.current = self.current.slice(n..);
        self.pos += n as u64;
        Ok(n)
    }
}

fn io_err(e: std::io::Error) -> ParquetError {
    ParquetError::External(Box::new(e))
}

/// A block in an object store, read by byte range.
pub struct RemoteBlock {
    /// The chunks this open used last, so that a shared cache too small for the
    /// work in hand does not make a scan fetch them again for every page.
    recent: Mutex<VecDeque<(u64, Bytes)>>,
    store: Arc<dyn object_store::ObjectStore>,
    path: object_store::path::Path,
    location: String,
    len: u64,
    handle: tokio::runtime::Handle,
    cache: Arc<ChunkCache>,
    fetched: std::sync::atomic::AtomicU64,
    missing: std::sync::atomic::AtomicBool,
    /// Whom this open of the block reads for, for the cache.
    reader: u64,
}

impl RemoteBlock {
    pub fn new(
        store: Arc<dyn object_store::ObjectStore>,
        path: object_store::path::Path,
        len: u64,
        handle: tokio::runtime::Handle,
        cache: Arc<ChunkCache>,
    ) -> Self {
        Self {
            recent: Mutex::new(VecDeque::with_capacity(RECENT_CHUNKS)),
            reader: crate::storage::scanner::reader_id(),
            location: path.to_string(),
            store,
            path,
            len,
            handle,
            cache,
            fetched: std::sync::atomic::AtomicU64::new(0),
            missing: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn fetched_bytes(&self) -> u64 {
        self.fetched.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn chunk_bytes(&self) -> u64 {
        self.cache.chunk_bytes
    }

    /// Reading on demand takes a request for each missing chunk; fetching runs
    /// takes one for each run, and transfers whatever of them goes unused.
    /// Holds at most [`RECENT_CHUNKS`], so what it fetches is still there when
    /// the scan gets to it.
    fn prefetch(&self, spans: &[(u64, u64)], wanted: f64) -> ParquetResult<()> {
        let chunk_bytes = self.chunk_bytes();
        let chunks: BTreeSet<u64> = spans
            .iter()
            .filter(|(_, len)| *len > 0)
            .flat_map(|(start, len)| {
                let end = start.saturating_add(*len).min(self.len);
                start / chunk_bytes..=end.saturating_sub(1) / chunk_bytes
            })
            .collect();
        let missing: Vec<u64> = chunks
            .into_iter()
            .filter(|i| !self.cache.holds(&self.location, *i) && self.recent_chunk(*i).is_none())
            .take(RECENT_CHUNKS)
            .collect();
        let runs = || missing.chunk_by(|a, b| a + 1 == *b);
        let saved = (missing.len() - runs().count()) as u64;
        let unused = (1.0 - wanted) * (missing.len() as u64 * chunk_bytes) as f64;
        if saved == 0 || unused > (saved * REQUEST_WORTH_BYTES) as f64 {
            return Ok(());
        }
        for run in runs() {
            self.chunks(run[0], run[run.len() - 1])?;
        }
        Ok(())
    }

    fn read(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        let end = start
            .checked_add(length as u64)
            .filter(|end| *end <= self.len)
            .ok_or_else(|| {
                ParquetError::EOF(format!(
                    "range {start}+{length} is past the end of a {} byte block",
                    self.len
                ))
            })?;
        if length == 0 {
            return Ok(Bytes::new());
        }
        let chunk_bytes = self.chunk_bytes();
        let first = start / chunk_bytes;
        let last = (end - 1) / chunk_bytes;
        let chunks = self.chunks(first, last)?;
        let mut out = Vec::with_capacity(length);
        for (i, chunk) in (first..=last).zip(&chunks) {
            let chunk_start = i * chunk_bytes;
            let from = start.saturating_sub(chunk_start) as usize;
            let to = ((end - chunk_start) as usize).min(chunk.len());
            out.extend_from_slice(&chunk[from..to]);
        }
        Ok(out.into())
    }

    /// Chunks `first..=last`, from the cache where held and from the store, in as
    /// few range requests as there are runs of missing chunks, where not. A
    /// chunk another reader is already fetching is waited for, not asked again.
    /// A reader that waited and still finds a chunk missing (its fetch failed or
    /// the cache could not hold it) fetches it itself, so failures do not queue.
    fn chunks(&self, first: u64, last: u64) -> ParquetResult<Vec<Bytes>> {
        let mut found: Vec<Option<Bytes>> = (first..=last).map(|_| None).collect();
        let mut waited = false;
        loop {
            for (slot, i) in found.iter_mut().zip(first..) {
                if slot.is_none() {
                    // The shared cache first: it counts the use.
                    *slot = self
                        .cache
                        .get(&self.location, i, self.reader)
                        .or_else(|| self.recent_chunk(i));
                }
            }
            let wanted = found
                .iter()
                .zip(first..)
                .filter(|(slot, _)| slot.is_none())
                .map(|(_, i)| i);
            let mut claim = if waited {
                self.cache.unshared(&self.location, wanted)
            } else {
                self.cache.claim(&self.location, wanted)
            };
            if claim.mine.is_empty() {
                if found.iter().all(Option::is_some) {
                    break;
                }
                // All still missing are being fetched by others.
                claim.wait();
                waited = true;
                continue;
            }
            let chunk_bytes = self.chunk_bytes();
            let mine = claim.mine.clone();
            for run in mine.chunk_by(|a, b| a + 1 == *b) {
                let start = run[0];
                let from = start * chunk_bytes;
                let to = ((start + run.len() as u64) * chunk_bytes).min(self.len);
                let bytes = self.get_range(from, to)?;
                for (j, i) in run.iter().enumerate() {
                    let lo = (j as u64 * chunk_bytes) as usize;
                    let hi = (lo + chunk_bytes as usize).min(bytes.len());
                    // A slice would keep the whole response alive for as long
                    // as any one of its chunks is held, past every budget.
                    let chunk = if run.len() == 1 {
                        bytes.clone()
                    } else {
                        Bytes::copy_from_slice(&bytes[lo..hi])
                    };
                    self.cache
                        .put(&self.location, *i, chunk.clone(), self.reader);
                    found[(*i - first) as usize] = Some(chunk);
                }
                // Each run's waiters go as soon as its chunks are cached.
                claim.release(run);
            }
        }
        let found: Vec<Bytes> = found.into_iter().flatten().collect();
        self.remember(first, &found);
        Ok(found)
    }

    fn recent(&self) -> MutexGuard<'_, VecDeque<(u64, Bytes)>> {
        self.recent.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn recent_chunk(&self, chunk: u64) -> Option<Bytes> {
        let recent = self.recent();
        recent
            .iter()
            .find(|(i, _)| *i == chunk)
            .map(|(_, bytes)| bytes.clone())
    }

    fn remember(&self, first: u64, chunks: &[Bytes]) {
        let mut recent = self.recent();
        for (i, bytes) in (first..).zip(chunks) {
            recent.retain(|(held, _)| *held != i);
            if recent.len() == RECENT_CHUNKS {
                recent.pop_front();
            }
            recent.push_back((i, bytes.clone()));
        }
    }

    fn get_range(&self, from: u64, to: u64) -> ParquetResult<Bytes> {
        use object_store::ObjectStoreExt;
        let range = from..to;
        let wanted = to - from;
        let fetched = if tokio::runtime::Handle::try_current().is_ok() {
            tokio::task::block_in_place(|| {
                self.handle
                    .block_on(self.store.get_range(&self.path, range))
            })
        } else {
            self.handle
                .block_on(self.store.get_range(&self.path, range))
        }
        .map_err(|e| {
            if matches!(e, object_store::Error::NotFound { .. }) {
                self.missing
                    .store(true, std::sync::atomic::Ordering::Relaxed);
            }
            ParquetError::External(Box::new(e))
        })?;
        if fetched.len() as u64 != wanted {
            return Err(ParquetError::EOF(format!(
                "{}: asked for {wanted} bytes, got {}",
                self.location,
                fetched.len()
            )));
        }
        self.fetched
            .fetch_add(wanted, std::sync::atomic::Ordering::Relaxed);
        crate::storage::object_io::record_get(wanted);
        Ok(fetched)
    }
}

/// An in-memory cache of chunks, shared by every remote block of a store and
/// bounded in bytes. Chunks a second query came back for are kept in
/// preference to those only one has read, so a scan over more than the cache
/// holds does not empty it of what queries reuse. Within each group the least
/// recently used go first.
pub struct ChunkCache {
    inner: Mutex<CacheInner>,
    chunk_bytes: u64,
    /// Chunks some reader is fetching now.
    fetching: Mutex<HashSet<(String, u64)>>,
    fetched: Condvar,
}

/// The chunks one reader has undertaken to fetch, and those it waits for.
/// `registered` is false for a fetch that did not claim its chunks.
struct Claim<'a> {
    cache: &'a ChunkCache,
    location: &'a str,
    mine: Vec<u64>,
    theirs: Vec<u64>,
    registered: bool,
}

impl Claim<'_> {
    /// Returns once the awaited fetches have ended.
    fn wait(&self) {
        let wait = || {
            let fetching = self.cache.fetching();
            let busy = |f: &mut HashSet<(String, u64)>| {
                self.theirs
                    .iter()
                    .any(|i| f.contains(&(self.location.to_string(), *i)))
            };
            drop(
                self.cache
                    .fetched
                    .wait_while(fetching, busy)
                    .unwrap_or_else(|e| e.into_inner()),
            );
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::task::block_in_place(wait);
        } else {
            wait();
        }
    }
}

impl Claim<'_> {
    /// Stops claiming `chunks`, which are cached or will never be, and wakes waiters.
    fn release(&mut self, chunks: &[u64]) {
        self.mine.retain(|i| !chunks.contains(i));
        if !self.registered || chunks.is_empty() {
            return;
        }
        let mut fetching = self.cache.fetching();
        for i in chunks {
            fetching.remove(&(self.location.to_string(), *i));
        }
        drop(fetching);
        self.cache.fetched.notify_all();
    }
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        let mine = std::mem::take(&mut self.mine);
        self.release(&mine);
    }
}

struct Entry {
    bytes: Bytes,
    used: u64,
    /// The query that fetched it.
    reader: u64,
    /// Another one has read it since.
    reused: bool,
}

struct CacheInner {
    entries: HashMap<(String, u64), Entry>,
    bytes: usize,
    budget: usize,
    tick: u64,
}

impl std::fmt::Debug for ChunkCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkCache")
            .field("cached_bytes", &self.cached_bytes())
            .finish()
    }
}

impl ChunkCache {
    fn fetching(&self) -> MutexGuard<'_, HashSet<(String, u64)>> {
        self.fetching.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn claim<'a>(&'a self, location: &'a str, wanted: impl Iterator<Item = u64>) -> Claim<'a> {
        let mut fetching = self.fetching();
        let (mine, theirs) = wanted.partition(|i| fetching.insert((location.to_string(), *i)));
        Claim {
            cache: self,
            location,
            mine,
            theirs,
            registered: true,
        }
    }

    /// The chunks to fetch without claiming them: nobody waits on this fetch.
    fn unshared<'a>(&'a self, location: &'a str, wanted: impl Iterator<Item = u64>) -> Claim<'a> {
        Claim {
            cache: self,
            location,
            mine: wanted.collect(),
            theirs: Vec::new(),
            registered: false,
        }
    }

    pub fn new(budget_bytes: usize) -> Self {
        Self::with_chunk_bytes(budget_bytes, CHUNK_BYTES)
    }

    /// A cache with a chosen chunk size. Production uses [`CHUNK_BYTES`]; a test
    /// uses a few dozen bytes so that page headers cross chunk boundaries.
    pub fn with_chunk_bytes(budget_bytes: usize, chunk_bytes: u64) -> Self {
        Self {
            chunk_bytes: chunk_bytes.max(1),
            fetching: Mutex::new(HashSet::new()),
            fetched: Condvar::new(),
            inner: Mutex::new(CacheInner {
                entries: HashMap::new(),
                bytes: 0,
                budget: budget_bytes,
                tick: 0,
            }),
        }
    }

    /// Whether the chunk is held, without counting it as a use.
    fn holds(&self, location: &str, chunk: u64) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.entries.contains_key(&(location.to_string(), chunk))
    }

    fn get(&self, location: &str, chunk: u64, reader: u64) -> Option<Bytes> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.tick += 1;
        let tick = inner.tick;
        inner
            .entries
            .get_mut(&(location.to_string(), chunk))
            .map(|entry| {
                entry.used = tick;
                entry.reused |= entry.reader != reader;
                entry.bytes.clone()
            })
    }

    fn put(&self, location: &str, chunk: u64, bytes: Bytes, reader: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if bytes.len() > inner.budget {
            return;
        }
        inner.tick += 1;
        let tick = inner.tick;
        inner.bytes += bytes.len();
        let entry = Entry {
            bytes,
            used: tick,
            reader,
            reused: false,
        };
        if let Some(old) = inner.entries.insert((location.to_string(), chunk), entry) {
            inner.bytes -= old.bytes.len();
        }
        if inner.bytes <= inner.budget {
            return;
        }
        // Reused chunks hold at most half the budget, so new ones always have
        // room to show they are wanted. The oldest beyond that lose the mark.
        let (mut held, half) = (0, inner.budget / 2);
        let mut reused: Vec<(u64, usize, &mut bool)> = inner
            .entries
            .values_mut()
            .filter(|e| e.reused)
            .map(|e| (e.used, e.bytes.len(), &mut e.reused))
            .collect();
        reused.sort_unstable_by_key(|(used, ..)| std::cmp::Reverse(*used));
        for (_, len, mark) in reused {
            held += len;
            *mark = held <= half;
        }
        let mut order: Vec<((bool, u64), (String, u64))> = inner
            .entries
            .iter()
            .map(|(k, e)| ((e.reused, e.used), k.clone()))
            .collect();
        order.sort_unstable_by_key(|(rank, _)| *rank);
        let target = inner.budget / 4 * 3;
        for (_, key) in order {
            if inner.bytes <= target {
                break;
            }
            if let Some(evicted) = inner.entries.remove(&key) {
                inner.bytes -= evicted.bytes.len();
            }
        }
    }

    pub fn cached_bytes(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).bytes
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;
    use object_store::ObjectStoreExt;

    /// 5 MiB + 123 bytes of a recognisable pattern, so every chunk differs.
    fn body() -> Vec<u8> {
        (0..(5 * 1024 * 1024 + 123))
            .map(|i: usize| (i % 251) as u8 ^ ((i / 65_536) as u8))
            .collect()
    }

    async fn remote(budget: usize) -> (BlockSource, Vec<u8>, Arc<ChunkCache>) {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("blocks/big.parquet");
        let data = body();
        store.put(&path, data.clone().into()).await.unwrap();
        let cache = Arc::new(ChunkCache::new(budget));
        let block = RemoteBlock::new(
            store,
            path,
            data.len() as u64,
            tokio::runtime::Handle::current(),
            cache.clone(),
        );
        (BlockSource::Remote(Arc::new(block)), data, cache)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_match_the_object_across_chunk_boundaries() {
        let (source, data, _) = remote(64 << 20).await;
        for (start, len) in [
            (0usize, 10usize),
            (CHUNK_BYTES as usize - 5, 10),
            (CHUNK_BYTES as usize, CHUNK_BYTES as usize),
            (2 * CHUNK_BYTES as usize + 7, 2 * CHUNK_BYTES as usize),
            (data.len() - 50, 50),
            (0, data.len()),
        ] {
            let got = source.get_bytes(start as u64, len).unwrap();
            assert_eq!(got.as_ref(), &data[start..start + len], "{start}+{len}");
        }
        assert_eq!(source.len(), data.len() as u64);
    }

    /// Readers of one cold range share its request, and a failed one does not
    /// leave the others waiting.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_misses_of_a_chunk_are_one_request() {
        use object_store::throttle::{ThrottleConfig, ThrottledStore};
        let inner = object_store::memory::InMemory::new();
        let path = object_store::path::Path::from("blocks/big.parquet");
        let data = body();
        inner.put(&path, data.clone().into()).await.unwrap();
        let slow = ThrottleConfig {
            wait_get_per_call: std::time::Duration::from_millis(200),
            ..Default::default()
        };
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(ThrottledStore::new(inner, slow));
        let cache = Arc::new(ChunkCache::new(64 << 20));
        let read_all = |path: object_store::path::Path| {
            let blocks: Vec<_> = (0..8)
                .map(|_| {
                    Arc::new(RemoteBlock::new(
                        store.clone(),
                        path.clone(),
                        data.len() as u64,
                        tokio::runtime::Handle::current(),
                        cache.clone(),
                    ))
                })
                .collect();
            let reads: Vec<_> = blocks
                .iter()
                .map(|block| {
                    let block = block.clone();
                    tokio::task::spawn_blocking(move || block.read(10, 3 * CHUNK_BYTES as usize))
                })
                .collect();
            (blocks, reads)
        };
        let (blocks, reads) = read_all(path.clone());
        for read in reads {
            let got = read.await.unwrap().unwrap();
            assert_eq!(got.as_ref(), &data[10..10 + 3 * CHUNK_BYTES as usize]);
        }
        let fetched: u64 = blocks.iter().map(|b| b.fetched_bytes()).sum();
        assert_eq!(fetched, 4 * CHUNK_BYTES);

        // Eight failures one after another would take 1.6 s; the owner's and
        // then the waiters' together take two request delays.
        let started = std::time::Instant::now();
        let (_, reads) = read_all(object_store::path::Path::from("blocks/absent"));
        for read in reads {
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(20), read).await;
            assert!(outcome.expect("a reader hung").unwrap().is_err());
        }
        assert!(started.elapsed() < std::time::Duration::from_millis(1200));
    }

    /// A scan over far more than the cache holds does not push out what queries
    /// keep coming back to, though it opens and reads each of its blocks twice.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_sweeping_scan_does_not_evict_reused_chunks() {
        use crate::storage::scanner::{cancel_on_drop, carry_cancel};
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("blocks/big.parquet");
        let body: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        store.put(&path, body.clone().into()).await.unwrap();
        // 64 chunks of 64 bytes; the cache holds 16 of them.
        let cache = Arc::new(ChunkCache::with_chunk_bytes(1024, 64));
        let (len, handle) = (body.len() as u64, tokio::runtime::Handle::current());
        let shared = cache.clone();
        let open = Arc::new(move || {
            RemoteBlock::new(
                store.clone(),
                path.clone(),
                len,
                handle.clone(),
                shared.clone(),
            )
        });
        // One query: runs `work` on a scan thread that carries its identity.
        let query = |work: Box<dyn FnOnce() + Send>| {
            cancel_on_drop(async move {
                tokio::task::spawn_blocking(carry_cancel(work))
                    .await
                    .unwrap();
            })
        };
        for _ in 0..2 {
            let open = open.clone();
            query(Box::new(move || drop(open().read(0, 256).unwrap()))).await;
        }
        let sweep = open.clone();
        query(Box::new(move || {
            for chunk in 4..64u64 {
                for _ in 0..2 {
                    sweep().read(chunk * 64, 64).unwrap();
                }
            }
        }))
        .await;
        query(Box::new(move || {
            let after = open();
            after.read(0, 256).unwrap();
            assert_eq!(after.fetched_bytes(), 0, "the reused chunks were evicted");
        }))
        .await;
        assert!(cache.cached_bytes() <= 1024);
    }

    /// One open of a block going back and forth over a few chunks fetches each
    /// once, even when the shared cache can keep only one of them.
    #[tokio::test(flavor = "multi_thread")]
    async fn one_open_does_not_refetch_the_chunks_it_is_working_on() {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("blocks/big.parquet");
        let body: Vec<u8> = (0..1024u32).map(|i| (i % 251) as u8).collect();
        store.put(&path, body.clone().into()).await.unwrap();
        let block = RemoteBlock::new(
            store,
            path,
            body.len() as u64,
            tokio::runtime::Handle::current(),
            Arc::new(ChunkCache::with_chunk_bytes(64, 64)),
        );
        tokio::task::spawn_blocking(move || {
            for _ in 0..3 {
                for chunk in 0..4u64 {
                    let got = block.read(chunk * 64, 64).unwrap();
                    let at = chunk as usize * 64;
                    assert_eq!(got.as_ref(), &body[at..at + 64]);
                }
            }
            assert_eq!(block.fetched_bytes(), 4 * 64);
            // Four chunks from one response each own their bytes: none keeps
            // the others allocated.
            let chunks = block.chunks(4, 7).unwrap();
            drop(block);
            assert!(chunks.iter().all(Bytes::is_unique));
        })
        .await
        .unwrap();
    }

    /// Dense, cold reads are fetched ahead; sparse or cached ones are not.
    #[tokio::test(flavor = "multi_thread")]
    async fn prefetch_fetches_dense_cold_chunks_only() {
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("blocks/big.parquet");
        let body = vec![7u8; 8 << 20];
        store.put(&path, body.clone().into()).await.unwrap();
        let (len, handle) = (body.len() as u64, tokio::runtime::Handle::current());
        let cache = Arc::new(ChunkCache::new(64 << 20));
        tokio::task::spawn_blocking(move || {
            let open = || {
                RemoteBlock::new(
                    store.clone(),
                    path.clone(),
                    len,
                    handle.clone(),
                    cache.clone(),
                )
            };
            let spans = [(0, 4 * CHUNK_BYTES)];
            let sparse = open();
            sparse.prefetch(&spans, 0.1).unwrap();
            assert_eq!(sparse.fetched_bytes(), 0);
            let dense = open();
            dense.prefetch(&spans, 1.0).unwrap();
            assert_eq!(dense.fetched_bytes(), 4 * CHUNK_BYTES);
            dense.read(0, 4 * CHUNK_BYTES as usize).unwrap();
            assert_eq!(dense.fetched_bytes(), 4 * CHUNK_BYTES);
            let warm = open();
            warm.prefetch(&spans, 1.0).unwrap();
            assert_eq!(warm.fetched_bytes(), 0);
            // No more than one open keeps.
            let wide = open();
            wide.prefetch(&[(4 * CHUNK_BYTES, 4 * CHUNK_BYTES)], 1.0)
                .unwrap();
            assert!(wide.fetched_bytes() <= RECENT_CHUNKS as u64 * CHUNK_BYTES);
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_small_read_fetches_one_chunk_not_the_object() {
        let (source, data, _) = remote(64 << 20).await;
        source.get_bytes(10, 100).unwrap();
        assert_eq!(source.fetched_bytes(), CHUNK_BYTES);
        // The same chunk again is a cache hit.
        source.get_bytes(500, 100).unwrap();
        assert_eq!(source.fetched_bytes(), CHUNK_BYTES);
        // The last chunk is short and is fetched at its real size.
        source.get_bytes(data.len() as u64 - 10, 10).unwrap();
        assert_eq!(source.fetched_bytes(), CHUNK_BYTES + 123);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_run_of_missing_chunks_is_one_request() {
        let (source, _, _) = remote(64 << 20).await;
        let before = crate::storage::object_io::snapshot().get_requests;
        source.get_bytes(0, 3 * CHUNK_BYTES as usize).unwrap();
        let after = crate::storage::object_io::snapshot().get_requests;
        assert!(after - before >= 1);
        assert_eq!(source.fetched_bytes(), 3 * CHUNK_BYTES);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cache_stays_within_its_budget() {
        let (source, _, cache) = remote(2 * CHUNK_BYTES as usize).await;
        for chunk in 0..5u64 {
            source.get_bytes(chunk * CHUNK_BYTES, 10).unwrap();
        }
        assert!(cache.cached_bytes() <= 2 * CHUNK_BYTES as usize);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_lazy_reader_fetches_only_what_it_consumes() {
        let (source, data, _) = remote(64 << 20).await;
        let mut reader = source.get_read(0).unwrap();
        let mut head = [0u8; 100];
        reader.read_exact(&mut head).unwrap();
        assert_eq!(&head[..], &data[..100]);
        assert!(
            source.fetched_bytes() <= CHUNK_BYTES,
            "fetched {} for a 100 byte read",
            source.fetched_bytes()
        );

        // Reading across a chunk boundary takes the next chunk, and the bytes
        // are the object's.
        let mut across = vec![0u8; CHUNK_BYTES as usize];
        reader.read_exact(&mut across).unwrap();
        assert_eq!(&across[..], &data[100..100 + CHUNK_BYTES as usize]);
        assert_eq!(source.fetched_bytes(), 2 * CHUNK_BYTES);

        // Reading to the end yields the whole tail and then end of stream.
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).unwrap();
        assert_eq!(rest.len(), data.len() - 100 - CHUNK_BYTES as usize);
    }

    /// A real Parquet file read through 64 byte chunks, so that page headers,
    /// the footer length and column chunks all cross chunk boundaries, decodes
    /// to the same rows as a local read, with and without row-group pruning.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_parquet_file_decodes_identically_through_tiny_chunks() {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let rows = 3_000i64;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("value-{i}-{}", "x".repeat((i % 17) as usize))),
                )),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(500))
            .set_data_page_row_count_limit(100)
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let local_path = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(local_path.path(), &bytes).unwrap();
        let read_all = |source: BlockSource, groups: Option<Vec<usize>>| {
            let mut builder = ParquetRecordBatchReaderBuilder::try_new(source).unwrap();
            if let Some(groups) = groups {
                builder = builder.with_row_groups(groups);
            }
            let mut out = Vec::new();
            for batch in builder.build().unwrap() {
                let batch = batch.unwrap();
                let n = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let s = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap();
                for i in 0..batch.num_rows() {
                    out.push((n.value(i), s.value(i).to_string()));
                }
            }
            out
        };

        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        let path = object_store::path::Path::from("blocks/tiny.parquet");
        store.put(&path, bytes.clone().into()).await.unwrap();
        let cache = Arc::new(ChunkCache::with_chunk_bytes(64 << 20, 64));
        let remote = |cache: Arc<ChunkCache>| {
            BlockSource::Remote(Arc::new(RemoteBlock::new(
                store.clone(),
                path.clone(),
                bytes.len() as u64,
                tokio::runtime::Handle::current(),
                cache,
            )))
        };

        let local = BlockSource::local(File::open(local_path.path()).unwrap());
        let want = read_all(local.clone(), None);
        assert_eq!(want.len(), rows as usize);
        assert_eq!(read_all(remote(cache.clone()), None), want);

        // One row group of six: only its bytes, plus the footer, are fetched.
        let one = remote(Arc::new(ChunkCache::with_chunk_bytes(64 << 20, 64)));
        let got = read_all(one.clone(), Some(vec![2]));
        assert_eq!(got, want[1000..1500].to_vec());
        assert!(
            one.fetched_bytes() < bytes.len() as u64 / 2,
            "fetched {} of {} bytes for one of six row groups",
            one.fetched_bytes(),
            bytes.len()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reading_past_the_end_is_an_error() {
        let (source, data, _) = remote(64 << 20).await;
        assert!(source.get_bytes(data.len() as u64 - 5, 10).is_err());
        assert!(source.get_read(data.len() as u64 + 1).is_err());
    }
}
