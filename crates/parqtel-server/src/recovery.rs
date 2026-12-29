//! Startup recovery: opening the write-ahead logs, repairing the block indexes and
//! replaying acknowledged-but-unflushed telemetry.

use parqtel_core::{BlockIndex, BlockIndexStore, Config};
use parqtel_ingest::{IngestionService, LogIngestionService, TraceIngestionService};

/// Opens a signal's WAL, or returns `None` when the signal has it disabled.
///
/// A WAL that cannot be opened is fatal: continuing would mean accepting data
/// we cannot promise to recover, which is exactly the guarantee the WAL exists
/// to provide.
pub(crate) fn open_wal(
    config: &Config,
    signal: &str,
    data_dir: &std::path::Path,
    enabled: bool,
) -> anyhow::Result<Option<parqtel_core::wal::WalWriter>> {
    if !enabled {
        tracing::warn!(
            signal,
            "WAL is disabled for this signal; a crash can lose up to a whole block window"
        );
        return Ok(None);
    }
    let wal = parqtel_core::wal::WalWriter::open_with_segment_limit(
        data_dir,
        signal,
        config.ingest.wal_sync_mode,
        std::time::Duration::from_millis(config.ingest.wal_sync_interval_ms.max(1)),
        config.ingest.wal_max_segment_bytes,
    )?;
    Ok(Some(wal))
}

/// Reconciles a block index against its data directory and persists the repair.
///
/// No-op in the normal case, where the sidecar already matches the disk: one
/// `read_dir`, and the sidecar is only rewritten when something actually
/// changed.
pub(crate) fn reconcile_and_persist(
    index: &mut BlockIndex,
    store: &BlockIndexStore,
    signal: parqtel_core::SignalType,
    label: &str,
) {
    match parqtel_core::storage::reconcile(index, signal) {
        Ok(stats) if stats.adopted > 0 || stats.dropped > 0 => {
            tracing::warn!(
                signal = label,
                adopted = stats.adopted,
                dropped = stats.dropped,
                unreadable = stats.unreadable,
                "block index did not match the data directory; reconciled from the                  block files. Metric names may be a range until the block is                  rewritten by compaction, and recovered blocks have no label                  dictionary until then."
            );
            if let Err(e) = parqtel_core::storage::persist_blocking(index, store) {
                tracing::warn!(signal = label, error = %e, "failed to persist the reconciled index");
            }
        }
        Ok(_) => {}
        Err(e) => tracing::warn!(signal = label, error = %e, "block index reconcile failed"),
    }
}

/// Startup recovery, in the order `serve` requires: advance each WAL commit over
/// blocks already on disk, then replay the uncovered frames through the live
/// ingest entry points. Roles without ingest never opened a WAL, so there is
/// nothing to replay.
/// The three signal indexes and their ingest services, as `serve` builds them.
/// The live block index of one signal, shared with the query path.
type IndexRef = tokio::sync::RwLock<BlockIndex>;

pub(crate) struct RecoveryTargets<'a> {
    pub metrics_index: &'a tokio::sync::RwLock<BlockIndex>,
    pub trace_index: &'a tokio::sync::RwLock<BlockIndex>,
    pub log_index: &'a tokio::sync::RwLock<BlockIndex>,
    pub metrics: &'a IngestionService,
    pub logs: &'a LogIngestionService,
    pub traces: &'a TraceIngestionService,
}

pub(crate) async fn recover_wal(
    catalog: Option<&parqtel_core::storage::ObjectCatalog>,
    role: parqtel_core::config::NodeRole,
    config: &Config,
    targets: &RecoveryTargets<'_>,
) -> anyhow::Result<Vec<(&'static str, WalReplayOutcome)>> {
    let RecoveryTargets {
        metrics_index: index,
        trace_index,
        log_index,
        metrics,
        logs,
        traces,
    } = *targets;
    if !role.runs_ingest() {
        return Ok(Vec::new());
    }
    let manifest = if config.object_store.enabled {
        let catalog =
            catalog.ok_or_else(|| anyhow::anyhow!("WAL recovery requires the remote catalog"))?;
        catalog.manifest().await?
    } else {
        None
    };
    let durable = verified_recovery_spans(
        manifest.as_ref(),
        config,
        [
            (index, "metrics", &config.storage.data_dir),
            (trace_index, "traces", &config.storage.data_dir),
            (log_index, "logs", &config.logs.data_dir),
        ],
        parqtel_core::storage::block_store::store().clone(),
    )
    .await?;
    for (data_dir, signal, ranges) in [
        (&config.storage.data_dir, "metrics", &durable.metrics),
        (&config.storage.data_dir, "traces", &durable.traces),
        (&config.logs.data_dir, "logs", &durable.logs),
    ] {
        if ranges.is_empty() {
            continue;
        }
        let commit = parqtel_core::wal::read_commit(data_dir, signal);
        let through = parqtel_core::wal::covered_through(commit, ranges);
        if through > commit {
            parqtel_core::wal::commit_position(data_dir, signal, through)?;
        }
    }
    let outcomes = replay_all_wals(config, metrics, logs, traces, &durable).await;
    // Before a failed signal is reported: the others' blocks are rebuilt.
    // shortcut: a crash before this leaves the set-aside file for good.
    delete_rebuilt(&durable.set_aside);
    let outcomes = outcomes?;
    for (signal, outcome) in &outcomes {
        if outcome.records == 0 {
            continue;
        }
        let Some(signal_index) = (match *signal {
            "metrics" => Some(index),
            "traces" => Some(trace_index),
            "logs" => Some(log_index),
            _ => None,
        }) else {
            continue;
        };
        let untagged = untagged_blocks(&*signal_index.read().await);
        if untagged.is_empty() {
            continue;
        }
        // A block without a WAL range cannot prove which frames it holds, so the
        // replay above may have written rows that block already contains. Refusing
        // would also stop a legitimate upgrade, so name the blocks and carry on.
        tracing::warn!(
            signal,
            untagged_blocks = untagged.len(),
            replayed_records = outcome.records,
            blocks = %untagged.iter().take(5).cloned().collect::<Vec<_>>().join(", "),
            "replayed WAL frames while the index holds blocks with no WAL range; \
             rows those blocks already hold may be written twice. Keep the WAL and \
             the blocks and reconcile this volume by hand."
        );
    }
    Ok(outcomes)
}

/// Blocks the index holds that cannot prove which WAL frames they cover.
///
/// Written before the range footer existed, or copied in from elsewhere. They
/// contribute no coverage to the commit advance or the replay skip, so a frame
/// they already hold reads as uncovered.
fn untagged_blocks(index: &BlockIndex) -> Vec<String> {
    index
        .blocks
        .iter()
        .filter(|block| block.wal_range.is_none())
        .map(|block| {
            block
                .path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_else(|| block.path.display().to_string())
        })
        .collect()
}

/// Snapshots coverage once so checkpoint advancement and replay cannot make
/// different decisions about the same staged block.
async fn verified_recovery_spans(
    manifest: Option<&parqtel_core::storage::CatalogManifest>,
    config: &Config,
    indexes: [(&IndexRef, &'static str, &std::path::Path); 3],
    store: std::sync::Arc<dyn parqtel_core::storage::BlockStore>,
) -> anyhow::Result<DurableSpans> {
    let mut durable = DurableSpans::default();
    let cache_dir = config.object_store.enabled.then(|| {
        config
            .object_store
            .cache_dir
            .clone()
            .unwrap_or_else(|| config.storage.data_dir.join("cache"))
    });
    let node_id = config.server.resolved_node_id();
    let published: std::collections::HashMap<_, _> = manifest
        .into_iter()
        .flat_map(|manifest| &manifest.blocks)
        .map(|block| (block.key.as_str(), block))
        .collect();
    for (index, signal, data_dir) in indexes {
        let spans = match signal {
            "metrics" => &mut durable.metrics,
            "traces" => &mut durable.traces,
            "logs" => &mut durable.logs,
            _ => anyhow::bail!("unknown WAL signal {signal}"),
        };
        let wal_enabled = if signal == "logs" {
            config.ingest.log_wal_enabled
        } else {
            config.ingest.wal_enabled
        };
        if !wal_enabled {
            continue;
        }
        let Some(cache_dir) = &cache_dir else {
            *spans = DurableSpans::from_index(&*index.read().await);
            continue;
        };
        let signal_type = match signal {
            "metrics" => parqtel_core::SignalType::Metrics,
            "logs" => parqtel_core::SignalType::Logs,
            "traces" => parqtel_core::SignalType::Traces,
            _ => anyhow::bail!("unknown WAL signal {signal}"),
        };
        let commit = parqtel_core::wal::read_commit(data_dir, signal);
        let pending: Vec<_> = index
            .read()
            .await
            .blocks
            .iter()
            .filter_map(|block| {
                let range = block.wal_range?;
                (range.1 > commit.0).then_some((block, range))
            })
            .map(|(block, range)| {
                let key = block.path.file_name().and_then(|name| name.to_str());
                // This block is past the local WAL checkpoint, so it is past the
                // commit this writer published too, and no node retires a block
                // beyond that (`unsettled_keys`). The index task lists a block in
                // the catalog before the WAL may move past it. So the manifest
                // either lists the block, which must then be ours and match, or
                // never held it: the stage uploaded and the node died before the
                // listing, and the catalog task publishes it under its existing
                // identity next.
                // At or below the commit this writer published, a block may
                // have been compacted away since, even if the local commit fell
                // back behind it: treat it like a listed one.
                let listed = key.is_some_and(|key| published.contains_key(key))
                    || manifest
                        .and_then(|m| m.writer_commits.get(node_id.as_str())?.get(signal))
                        .is_some_and(|&published| range.1 <= published);
                let expected_size = match key.and_then(|key| published.get(key)) {
                    None => Some(block.size_bytes),
                    Some(entry)
                        if entry.writer.as_deref() == Some(node_id.as_str())
                            && entry.signal_type == signal_type
                            && entry.signal_type == block.signal_type
                            && entry.wal_range == Some(range)
                            && entry.size_bytes == block.size_bytes =>
                    {
                        Some(entry.size_bytes)
                    }
                    // Another writer, signal, range or size: a real conflict.
                    Some(_) => None,
                };
                (block.path.clone(), range, expected_size, listed)
            })
            .collect();
        if pending.is_empty() {
            continue;
        }
        let store = store.clone();
        let cache_dir = cache_dir.clone();
        let wal_dir = data_dir.to_path_buf();
        let (covered, unpublished) = tokio::task::spawn_blocking(move || {
            let (mut covered, mut unpublished) = (Vec::new(), Vec::new());
            pending
                .into_iter()
                .try_for_each(|(path, range, expected_size, listed)| {
                    if path.starts_with(&cache_dir) || !path.is_file() {
                        anyhow::bail!(
                            "cannot verify provenance of WAL-backed block {}",
                            path.display()
                        );
                    }
                    let Some(size) = expected_size else {
                        anyhow::bail!(
                            "cannot verify catalog ownership and coverage of WAL-backed block {}",
                            path.display()
                        );
                    };
                    let Some(object) = store.head(&path)? else {
                        // Past the writer's commit nothing retires a block, so
                        // one the catalog never listed was never uploaded and
                        // the WAL still holds its rows. A listed one that is
                        // gone was lost some other way.
                        let until = match listed {
                            true => None,
                            false => replayed_to(&wal_dir, signal, range.1)?,
                        };
                        let Some(until) = until else {
                            anyhow::bail!(
                                "WAL-backed block {} is missing from the bucket",
                                path.display()
                            );
                        };
                        unpublished.push((path, until));
                        return Ok(());
                    };
                    if object.size_bytes != size {
                        anyhow::bail!(
                            "WAL-backed block {} has a different size in the bucket",
                            path.display()
                        );
                    }
                    covered.push(range);
                    Ok(())
                })?;
            // Only now that every block has been checked: a startup that halts
            // leaves all of them in place.
            for (path, _) in &unpublished {
                let mut aside = path.clone().into_os_string();
                aside.push(SET_ASIDE_SUFFIX);
                std::fs::rename(path, &aside)?;
                // Its index files; the block itself has just moved.
                store.discard_local(path)?;
                tracing::warn!(
                    path = %path.display(),
                    "block never reached the bucket; rebuilding it from the write-ahead log"
                );
            }
            anyhow::Ok((covered, unpublished))
        })
        .await??;
        *spans = covered;
        for (path, until) in unpublished {
            index.write().await.remove(&path);
            let mut aside = path.into_os_string();
            aside.push(SET_ASIDE_SUFFIX);
            durable.set_aside.push(SetAside {
                path: aside.into(),
                data_dir: data_dir.to_path_buf(),
                signal,
                until,
            });
        }
    }
    Ok(durable)
}

/// The checkpoint a replay reaches once it has rebuilt a block ending at `to`:
/// `None` unless the frames from the checkpoint read back, unbroken, that far.
fn replayed_to(data_dir: &std::path::Path, signal: &str, to: u64) -> anyhow::Result<Option<u64>> {
    let dir = parqtel_core::wal::signal_dir(data_dir, signal);
    if !dir.exists() {
        return Ok(None);
    }
    let commit = parqtel_core::wal::read_commit(data_dir, signal);
    let mut previous = commit;
    let mut expected = None;
    for (seq, len) in parqtel_core::wal::segment_lengths(&dir)? {
        if seq < commit.0 >> 32 {
            continue;
        }
        if expected.is_some_and(|expected| seq != expected) {
            return Ok(None);
        }
        expected = Some(seq + 1);
        // A block flushed as the WAL rolled over ends where this segment starts,
        // which is no frame's end: replay stops at the last frame before it.
        if to == (seq << 32) | 1 {
            return Ok((previous > commit).then_some(previous.0));
        }
        let mut cursor = parqtel_core::wal::FrameCursor::open(&dir, seq, len, previous)?;
        while let Some(frame) = cursor.next_frame()? {
            if frame.end.0 >= to {
                return Ok((frame.end.0 == to).then_some(to));
            }
        }
        previous = cursor.previous_end();
        if cursor
            .stop()
            .is_some_and(|stop| stop != parqtel_core::wal::FrameStop::Clean)
        {
            return Ok(None);
        }
    }
    Ok(None)
}

/// What a WAL replay did, for the startup log and `/api/v1/stats`.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct WalReplayOutcome {
    pub records: u64,
    pub skipped: u64,
    pub truncated_bytes: u64,
    pub elapsed: std::time::Duration,
}

/// Shared tail of a per-signal replay: log the outcome and stamp the elapsed
/// time.
fn finish_replay(
    signal: &'static str,
    started: std::time::Instant,
    records: u64,
    skipped: u64,
    truncated_bytes: u64,
) -> WalReplayOutcome {
    if records > 0 {
        tracing::warn!(
            signal,
            records,
            "recovered telemetry from the write-ahead log"
        );
    }
    WalReplayOutcome {
        records,
        skipped,
        truncated_bytes,
        elapsed: started.elapsed(),
    }
}

/// Points a WAL record's label sets at shared instances.
///
/// Deserialising builds a fresh set for every point, so a replayed backlog held
/// one copy of the same labels per sample, and each carried its own cached JSON.
/// The live OTLP path already interns; this gives replay the same sharing.
fn intern_set(labels: &parqtel_core::LabelSet) -> parqtel_core::LabelSet {
    let interner = parqtel_core::LabelInterner::global();
    let pairs: Vec<(&str, &str)> = labels.iter().collect();
    interner.intern(&pairs).unwrap_or_else(|_| labels.clone())
}

fn intern_labels(metric: &mut parqtel_core::Metric) {
    metric.resource_attributes = intern_set(&metric.resource_attributes);
    for dp in &mut metric.data_points {
        dp.labels = intern_set(&dp.labels);
    }
}

/// One signal's recovery sink: how its frames decode, how much a frame weighs
/// against the block cap, and how a batch becomes a durable block.
///
/// The three signals differ only in these three things. The replay loop, with
/// its checkpoint seed, straddle halt, durable-island skip and checkpoint
/// advance, lives once in [`replay_signal`].
trait RecoverySink {
    /// The decoded unit a frame carries (a log, a metric, or a span).
    type Row;

    /// Name used in errors and logs.
    const SIGNAL: &'static str;

    fn decode(&self, payload: &[u8]) -> anyhow::Result<Self::Row>;

    /// Units this row counts for against the block cap: rows, points or spans.
    fn weight(row: &Self::Row) -> usize;

    /// Writes one batch as a single block covering `covers`, and waits for the
    /// index receipt.
    fn recover(
        &self,
        rows: Vec<Self::Row>,
        covers: (u64, u64),
    ) -> impl std::future::Future<
        Output = Result<parqtel_core::storage::IndexReceipt, parqtel_core::Error>,
    > + Send;
}

/// Replays one signal's WAL from its original frames.
///
/// Frames wholly inside an indexed block's span are durable islands and are
/// skipped, even beyond a gap. Frames at or below the checkpoint are covered.
/// A frame that partly overlaps an indexed span, or straddles the checkpoint,
/// halts startup: plan §1.4 rejects partial frame coverage. Contiguous uncovered
/// frames share one block while their summed weight fits `max_weight`, and a
/// frame above the cap is its own batch. A covered frame or a segment boundary
/// ends the open batch, so no block claims an island. The checkpoint moves to
/// a batch end only on a `Durable` receipt, and only over a contiguous prefix.
async fn replay_signal<S: RecoverySink>(
    data_dir: &std::path::Path,
    sink: &S,
    max_weight: usize,
    indexed: &[(u64, u64)],
) -> anyhow::Result<(u64, u64, u64)> {
    let signal = S::SIGNAL;
    let dir = parqtel_core::wal::signal_dir(data_dir, signal);
    if !dir.exists() {
        return Ok((0, 0, 0));
    }
    let commit = parqtel_core::wal::read_commit(data_dir, signal);
    let segments = parqtel_core::wal::segment_lengths(&dir)?;
    let newest = segments.last().map(|(seq, _)| *seq);
    // Segments are numbered one after another. Those at or below the checkpoint's
    // segment are covered and may be removed in any pattern (a failed delete
    // leaves holes), so only a gap from the checkpoint's segment up is lost data.
    // Replaying across it would write a block claiming coverage the WAL cannot
    // back.
    // Segments below it hold only covered frames; chaining positions through
    // them from the checkpoint would number the live frames wrongly, so skip them.
    let segments: Vec<(u64, u64)> = segments
        .into_iter()
        .filter(|(seq, _)| *seq >= commit.0 >> 32)
        .collect();
    if let Some(pair) = segments.windows(2).find(|w| w[1].0 != w[0].0 + 1) {
        anyhow::bail!(
            "{signal} WAL segment {} is missing between {} and {}; startup halted",
            pair[0].0 + 1,
            pair[0].0,
            pair[1].0
        );
    }
    // Chain from the checkpoint: the first uncovered frame starts there, so a
    // block never claims coverage back to position zero.
    let mut previous = commit;
    let mut records = 0u64;
    let mut skipped = 0u64;
    let mut truncated = 0u64;
    let mut batch = Batch::<S::Row>::default();

    for (seq, len) in segments {
        let mut cursor = parqtel_core::wal::FrameCursor::open(&dir, seq, len, previous)?;
        while let Some(frame) = cursor.next_frame()? {
            if frame.start < commit && commit < frame.end {
                anyhow::bail!(
                    "{signal} WAL frame {} straddles the checkpoint {commit}; startup halted",
                    frame.end
                );
            }
            let (fs, fe) = (frame.start.0, frame.end.0);
            let inside = indexed.iter().any(|&(a, b)| a <= fs && fe <= b);
            let overlaps = indexed.iter().any(|&(a, b)| fs < b && a < fe);
            if overlaps && !inside {
                anyhow::bail!(
                    "{signal} WAL frame {} partly overlaps an indexed block; startup halted",
                    frame.end
                );
            }
            if frame.end.is_covered_by(commit) || inside {
                // A covered or durable frame ends the open run.
                batch.flush(sink, data_dir, signal).await?;
                skipped += 1;
                continue;
            }
            let row = sink.decode(&frame.payload).map_err(|e| {
                anyhow::anyhow!("undecodable {signal} WAL frame at {}: {e}", frame.end)
            })?;
            let weight = S::weight(&row);
            if !batch.rows.is_empty() && batch.weight + weight > max_weight {
                batch.flush(sink, data_dir, signal).await?;
            }
            batch.from.get_or_insert(frame.start);
            batch.to = frame.end;
            batch.weight += weight;
            batch.rows.push(row);
            records += 1;
            if batch.weight >= max_weight {
                batch.flush(sink, data_dir, signal).await?;
            }
        }
        // A segment boundary also ends the run.
        batch.flush(sink, data_dir, signal).await?;
        previous = cursor.previous_end();
        let stop = cursor.stop().unwrap_or(parqtel_core::wal::FrameStop::Clean);
        match parqtel_core::wal::stop_action(stop, Some(seq) == newest) {
            parqtel_core::wal::StopAction::Continue => {}
            parqtel_core::wal::StopAction::TrimTo(offset) => {
                let path = parqtel_core::wal::segment_path(&dir, seq)
                    .ok_or_else(|| anyhow::anyhow!("WAL segment {seq} vanished during recovery"))?;
                let file = std::fs::OpenOptions::new().write(true).open(&path)?;
                file.set_len(offset)?;
                file.sync_all()?;
                truncated += len - offset;
            }
            parqtel_core::wal::StopAction::Halt => {
                anyhow::bail!("{signal} WAL segment {seq} is corrupt ({stop:?}); startup halted");
            }
        }
    }
    batch.flush(sink, data_dir, signal).await?;
    Ok((records, skipped, truncated))
}

/// A run of contiguous uncovered frames awaiting one block.
struct Batch<R> {
    rows: Vec<R>,
    weight: usize,
    from: Option<parqtel_core::wal::WalPosition>,
    to: parqtel_core::wal::WalPosition,
}

impl<R> Default for Batch<R> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            weight: 0,
            from: None,
            to: parqtel_core::wal::WalPosition::START,
        }
    }
}

impl<R> Batch<R> {
    /// Writes the open run as one block and advances the checkpoint on `Durable`.
    async fn flush<S: RecoverySink<Row = R>>(
        &mut self,
        sink: &S,
        data_dir: &std::path::Path,
        signal: &str,
    ) -> anyhow::Result<()> {
        let Some(from) = self.from.take() else {
            return Ok(());
        };
        let to = self.to;
        let rows = std::mem::take(&mut self.rows);
        self.weight = 0;
        let receipt = sink
            .recover(rows, (from.0, to.0))
            .await
            .map_err(|e| anyhow::anyhow!("{signal} WAL recovery block not durable: {e}"))?;
        match receipt {
            parqtel_core::storage::IndexReceipt::Durable { .. } => {
                parqtel_core::wal::commit_position(data_dir, signal, to)?;
                Ok(())
            }
            parqtel_core::storage::IndexReceipt::Failed { reason, .. } => {
                anyhow::bail!("{signal} WAL recovery block save failed: {reason}")
            }
        }
    }
}

struct LogSink<'a>(&'a LogIngestionService);
struct MetricSink<'a>(&'a IngestionService);
struct TraceSink<'a>(&'a TraceIngestionService);

impl RecoverySink for LogSink<'_> {
    type Row = parqtel_core::LogRecord;
    const SIGNAL: &'static str = "logs";
    fn decode(&self, payload: &[u8]) -> anyhow::Result<Self::Row> {
        let mut record: parqtel_core::LogRecord = serde_json::from_slice(payload)?;
        record.attributes = intern_set(&record.attributes);
        record.resource_attributes = intern_set(&record.resource_attributes);
        Ok(record)
    }
    fn weight(_row: &Self::Row) -> usize {
        1
    }
    async fn recover(
        &self,
        rows: Vec<Self::Row>,
        covers: (u64, u64),
    ) -> Result<parqtel_core::storage::IndexReceipt, parqtel_core::Error> {
        self.0.recover_span(rows, covers).await
    }
}

impl RecoverySink for MetricSink<'_> {
    type Row = parqtel_core::Metric;
    const SIGNAL: &'static str = "metrics";
    fn decode(&self, payload: &[u8]) -> anyhow::Result<Self::Row> {
        let mut metric: parqtel_core::Metric = serde_json::from_slice(payload)?;
        intern_labels(&mut metric);
        Ok(metric)
    }
    fn weight(row: &Self::Row) -> usize {
        row.data_points.len()
    }
    async fn recover(
        &self,
        rows: Vec<Self::Row>,
        covers: (u64, u64),
    ) -> Result<parqtel_core::storage::IndexReceipt, parqtel_core::Error> {
        self.0.recover_frame(rows, covers).await
    }
}

impl RecoverySink for TraceSink<'_> {
    type Row = parqtel_core::Span;
    const SIGNAL: &'static str = "traces";
    fn decode(&self, payload: &[u8]) -> anyhow::Result<Self::Row> {
        let mut span: parqtel_core::Span = serde_json::from_slice(payload)?;
        span.attributes = intern_set(&span.attributes);
        for event in &mut span.events {
            event.attributes = intern_set(&event.attributes);
        }
        for link in &mut span.links {
            link.attributes = intern_set(&link.attributes);
        }
        Ok(span)
    }
    fn weight(_row: &Self::Row) -> usize {
        1
    }
    async fn recover(
        &self,
        rows: Vec<Self::Row>,
        covers: (u64, u64),
    ) -> Result<parqtel_core::storage::IndexReceipt, parqtel_core::Error> {
        self.0.recover_spans(rows, covers).await
    }
}

/// Recovers logs with the index's durable spans, so islands beyond a gap are
/// skipped. Thin wrapper over [`replay_signal`].
async fn replay_logs(
    data_dir: &std::path::Path,
    logs: &LogIngestionService,
    max_rows: usize,
    indexed: &[(u64, u64)],
) -> anyhow::Result<(u64, u64, u64)> {
    replay_signal(data_dir, &LogSink(logs), max_rows, indexed).await
}

/// Recovers metrics. Thin wrapper over [`replay_signal`]; the cap counts points.
async fn replay_metrics(
    data_dir: &std::path::Path,
    metrics: &IngestionService,
    max_points: usize,
    indexed: &[(u64, u64)],
) -> anyhow::Result<(u64, u64, u64)> {
    replay_signal(data_dir, &MetricSink(metrics), max_points, indexed).await
}

/// Recovers traces. Thin wrapper over [`replay_signal`]; the cap counts spans.
async fn replay_traces(
    data_dir: &std::path::Path,
    traces: &TraceIngestionService,
    max_rows: usize,
    indexed: &[(u64, u64)],
) -> anyhow::Result<(u64, u64, u64)> {
    replay_signal(data_dir, &TraceSink(traces), max_rows, indexed).await
}

/// Block spans each signal's index already holds, read before replay. A frame
/// wholly inside one of these is durable and is skipped, even beyond a gap.
#[derive(Debug, Default, Clone)]
pub(crate) struct DurableSpans {
    pub logs: Vec<(u64, u64)>,
    pub metrics: Vec<(u64, u64)>,
    pub traces: Vec<(u64, u64)>,
    /// Blocks that never reached the bucket, moved out of the way for the
    /// replay to rebuild.
    set_aside: Vec<SetAside>,
}

#[derive(Debug, Clone)]
struct SetAside {
    path: std::path::PathBuf,
    data_dir: std::path::PathBuf,
    signal: &'static str,
    /// The WAL commit at which its rows are durable again.
    until: u64,
}

/// Suffix of a set-aside block; reconcile only adopts `.parquet` files.
const SET_ASIDE_SUFFIX: &str = ".unpublished";

/// Deletes the set-aside blocks the WAL commit has passed. One it has not, say
/// because the WAL no longer holds its frames, stays for a person to recover.
fn delete_rebuilt(set_aside: &[SetAside]) {
    for block in set_aside {
        let commit = parqtel_core::wal::read_commit(&block.data_dir, block.signal);
        if commit.0 < block.until {
            tracing::warn!(
                signal = block.signal,
                path = %block.path.display(),
                "block was not rebuilt from the write-ahead log; keeping it"
            );
        } else if let Err(e) = std::fs::remove_file(&block.path) {
            tracing::warn!(path = %block.path.display(), error = %e, "set-aside block not deleted");
        }
    }
}

impl DurableSpans {
    /// Collects the WAL spans of every block in an index.
    pub(crate) fn from_index(index: &BlockIndex) -> Vec<(u64, u64)> {
        index.blocks.iter().filter_map(|b| b.wal_range).collect()
    }
}

/// Replays every enabled signal's WAL, recovering from the original frames.
///
/// Runs before the listener binds, so a restart never serves queries over a
/// partially-recovered store. Each signal recovers into blocks that cover the
/// frames' original WAL spans and advances its checkpoint only once those blocks
/// are durable. A signal that cannot be recovered (corruption, an undecodable
/// payload, or a failed block) returns an error, and the caller must not start
/// serving: the live writer would otherwise append past frames it never read.
pub(crate) async fn replay_all_wals(
    config: &Config,
    metrics: &IngestionService,
    logs: &LogIngestionService,
    traces: &TraceIngestionService,
    indexed: &DurableSpans,
) -> anyhow::Result<Vec<(&'static str, WalReplayOutcome)>> {
    let mut out = Vec::new();
    let mut failures: Vec<String> = Vec::new();

    // Each signal replays on its own so one corrupt WAL cannot cost the other
    // two their recovery. The failing signal keeps its WAL and its checkpoint
    // untouched, and startup still reports the failure after the healthy
    // signals are durable.
    if config.ingest.wal_enabled {
        let started = std::time::Instant::now();
        match replay_metrics(
            &config.storage.data_dir,
            metrics,
            config.storage.max_rows_per_block,
            &indexed.metrics,
        )
        .await
        {
            Ok((records, skipped, truncated)) => out.push((
                "metrics",
                finish_replay("metrics", started, records, skipped, truncated),
            )),
            Err(e) => failures.push(format!("metrics WAL replay failed: {e}")),
        }
    }

    if config.ingest.log_wal_enabled {
        let started = std::time::Instant::now();
        match replay_logs(
            &config.logs.data_dir,
            logs,
            config.logs.max_rows_per_block,
            &indexed.logs,
        )
        .await
        {
            Ok((records, skipped, truncated)) => out.push((
                "logs",
                finish_replay("logs", started, records, skipped, truncated),
            )),
            Err(e) => failures.push(format!("logs WAL replay failed: {e}")),
        }
    }

    if config.ingest.wal_enabled {
        let started = std::time::Instant::now();
        // Trace blocks share the metrics data dir (TraceWriter is built from
        // config.storage), so the trace WAL lives there too.
        match replay_traces(
            &config.storage.data_dir,
            traces,
            config.trace_storage().max_rows_per_block,
            &indexed.traces,
        )
        .await
        {
            Ok((records, skipped, truncated)) => out.push((
                "traces",
                finish_replay("traces", started, records, skipped, truncated),
            )),
            Err(e) => failures.push(format!("traces WAL replay failed: {e}")),
        }
    }

    if !failures.is_empty() {
        anyhow::bail!("{}", failures.join("; "));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use parqtel_core::{
        BlockConfig, DataPoint, LabelSet, LogBlockConfig, LogRecord, Metric, MetricValue, Span,
        SpanEvent, SpanLink, SpanStatus,
    };
    use std::sync::Arc;
    use std::time::Duration;

    /// Collects what a test's subscriber formats, so a warning can be asserted.
    struct CapturedWriter(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A real log index for recovery tests: the production `spawn_index_task`
    /// over a fresh `BlockIndex` and `BlockIndexStore`, so each receipt is
    /// genuine. Returns the sender for the service and the index it fills.
    fn real_log_index(
        data_dir: &std::path::Path,
    ) -> (
        tokio::sync::mpsc::UnboundedSender<parqtel_core::storage::PendingIndex>,
        Arc<tokio::sync::RwLock<parqtel_core::BlockIndex>>,
    ) {
        let fresh = parqtel_core::BlockIndex::new(data_dir);
        // The store needs only the sidecar path, read before the index moves
        // behind its lock, so no blocking lock is taken inside the runtime.
        let store = Arc::new(parqtel_core::BlockIndexStore::new(&fresh));
        let index = Arc::new(tokio::sync::RwLock::new(fresh));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let contention = Arc::new(parqtel_core::ContentionMetrics::new());
        let _task = crate::tasks::spawn_index_task(rx, index.clone(), store, contention, None);
        (tx, index)
    }

    fn labels(value: &str) -> LabelSet {
        LabelSet::try_from_iter([("attribute", value)]).unwrap()
    }

    fn write_wal<T: serde::Serialize>(data_dir: &std::path::Path, signal: &str, records: &[T]) {
        let mut wal = parqtel_core::wal::WalWriter::open(
            data_dir,
            signal,
            parqtel_core::wal::WalSyncMode::None,
            Duration::ZERO,
        )
        .unwrap();
        for record in records {
            wal.append(record).unwrap();
        }
    }

    fn test_log(
        timestamp_ns: i64,
        attributes: LabelSet,
        resource_attributes: LabelSet,
    ) -> LogRecord {
        LogRecord::new(
            timestamp_ns,
            timestamp_ns + 1,
            9,
            "INFO".into(),
            format!("log-{timestamp_ns}"),
            attributes,
            resource_attributes,
            [0; 16],
            [0; 8],
            0,
            "recovery-test".into(),
            "1".into(),
        )
    }

    fn test_span(
        start_time_ns: i64,
        attributes: LabelSet,
        event_attributes: LabelSet,
        link_attributes: LabelSet,
    ) -> Span {
        Span::new(
            [0; 16],
            [0; 8],
            String::new(),
            format!("span-{start_time_ns}"),
            1,
            start_time_ns,
            start_time_ns + 10,
            attributes,
            vec![SpanEvent {
                time_ns: start_time_ns + 1,
                name: "event".into(),
                attributes: event_attributes,
            }],
            vec![SpanLink {
                trace_id: [1; 16],
                span_id: [1; 8],
                attributes: link_attributes,
            }],
            SpanStatus {
                code: 0,
                message: String::new(),
            },
            [0; 8],
            0,
        )
    }

    /// Contiguous small metric frames share one block covering their combined
    /// span: a backlog costs one block and one sidecar save, not one per frame.
    /// The checkpoint then moves to the run's last frame end.
    #[tokio::test]
    async fn replayed_metric_run_becomes_one_block_at_the_combined_span() {
        let dir = tempfile::tempdir().unwrap();
        let metric = |name: &str, ts: i64| Metric {
            name: name.into(),
            data_points: vec![DataPoint {
                timestamp_ns: ts,
                value: MetricValue::Double(1.0),
                labels: labels("pod"),
            }],
            ..Default::default()
        };
        write_wal(
            dir.path(),
            "metrics",
            &[metric("a", 10), metric("b", 20), metric("c", 30)],
        );
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "metrics");
        let wal_bytes = |d: &std::path::Path| {
            parqtel_core::wal::segment_lengths(d)
                .unwrap()
                .iter()
                .map(|(_, len)| len)
                .sum::<u64>()
        };
        let bytes_before = wal_bytes(&wal_dir);
        let (frames, _) = {
            let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
                .unwrap()
                .last()
                .unwrap();
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut frames = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                frames.push(f);
            }
            (frames, cursor.stop())
        };

        let (tx, index) = real_log_index(&dir.path().join("metric-blocks"));
        let service = IngestionService::new(
            BlockConfig {
                data_dir: dir.path().join("metric-blocks"),
                ..Default::default()
            },
            tx,
        );

        assert_eq!(
            replay_metrics(dir.path(), &service, 1_000_000, &[])
                .await
                .unwrap(),
            (3, 0, 0)
        );
        {
            let idx = index.read().await;
            assert_eq!(idx.total_blocks(), 1, "three small frames, one block");
            assert_eq!(
                idx.blocks[0].wal_range,
                Some((frames[0].start.0, frames[2].end.0)),
                "the block covers the run's combined span"
            );
            assert_eq!(idx.total_rows(), 3);
        }
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "metrics"),
            frames[2].end,
            "the checkpoint advances to the run's last frame end"
        );
        assert_eq!(wal_bytes(&wal_dir), bytes_before, "no WAL bytes appended");
        assert_eq!(
            replay_metrics(dir.path(), &service, 1_000_000, &[])
                .await
                .unwrap(),
            (0, 3, 0)
        );
        assert_eq!(index.read().await.total_blocks(), 1, "no second block");
    }

    /// A frame above the row cap is its own block, even inside a run of small
    /// frames, so the oversized frame never shares a block with its neighbours.
    #[tokio::test]
    async fn replayed_oversized_frame_is_its_own_block() {
        let dir = tempfile::tempdir().unwrap();
        let point = |ts: i64| DataPoint {
            timestamp_ns: ts,
            value: MetricValue::Double(1.0),
            labels: labels("pod"),
        };
        let small = Metric {
            name: "small".into(),
            data_points: vec![point(10)],
            ..Default::default()
        };
        let big = Metric {
            name: "big".into(),
            data_points: (0..5).map(|i| point(100 + i)).collect(),
            ..Default::default()
        };
        write_wal(dir.path(), "metrics", &[small.clone(), big, small]);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "metrics");
        // Each frame's exact span, read back from the WAL so the blocks are
        // checked against the frames themselves, not against themselves.
        let frames: Vec<_> = {
            let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
                .unwrap()
                .last()
                .unwrap();
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };

        let (tx, index) = real_log_index(&dir.path().join("metric-blocks"));
        let service = IngestionService::new(
            BlockConfig {
                data_dir: dir.path().join("metric-blocks"),
                ..Default::default()
            },
            tx,
        );

        // Cap of 3 points: the 5-point frame exceeds it on its own.
        assert_eq!(
            replay_metrics(dir.path(), &service, 3, &[]).await.unwrap(),
            (3, 0, 0)
        );
        let idx = index.read().await;
        assert_eq!(
            idx.total_blocks(),
            3,
            "small, oversized, small: three blocks"
        );
        assert_eq!(idx.total_rows(), 7, "every point survives");
        let mut spans: Vec<_> = idx.blocks.iter().filter_map(|b| b.wal_range).collect();
        spans.sort();
        let mut expected: Vec<_> = frames.iter().map(|f| (f.start.0, f.end.0)).collect();
        expected.sort();
        assert_eq!(
            spans, expected,
            "each block covers exactly one frame's span; a block claiming a neighbour's span fails here"
        );
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "metrics").0,
            (seq << 32) | (len + 1),
            "the checkpoint reaches the end of the segment"
        );
    }

    /// A segment missing between two that exist is lost data, not a clean
    /// end: replay must halt and name it, and must not write a block that
    /// claims coverage across the hole.
    #[tokio::test]
    async fn a_missing_middle_segment_halts_replay() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = parqtel_core::wal::WalWriter::open_with_segment_limit(
            dir.path(),
            "metrics",
            parqtel_core::wal::WalSyncMode::None,
            Duration::ZERO,
            1,
        )
        .unwrap();
        for i in 0..3 {
            wal.append(&Metric {
                name: format!("m{i}"),
                data_points: vec![DataPoint {
                    timestamp_ns: 10 + i,
                    value: MetricValue::Double(1.0),
                    labels: labels("pod"),
                }],
                ..Default::default()
            })
            .unwrap();
        }
        drop(wal);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "metrics");
        let segments = parqtel_core::wal::segments(&wal_dir).unwrap();
        assert!(segments.len() >= 3, "the tiny limit rolls: {segments:?}");
        std::fs::remove_file(parqtel_core::wal::segment_path(&wal_dir, segments[1]).unwrap())
            .unwrap();

        let (tx, index) = real_log_index(&dir.path().join("metric-blocks"));
        let service = IngestionService::new(
            BlockConfig {
                data_dir: dir.path().join("metric-blocks"),
                ..Default::default()
            },
            tx,
        );
        let err = replay_metrics(dir.path(), &service, 1000, &[])
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("missing") && err.contains(&segments[1].to_string()),
            "the error names the missing segment, got: {err}"
        );
        assert_eq!(
            index.read().await.total_blocks(),
            0,
            "nothing is written across the hole"
        );
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "metrics").0,
            0,
            "the checkpoint does not move"
        );
    }

    /// A hole below the checkpoint is covered data whose delete failed, not
    /// loss: startup must go on and replay only what follows the checkpoint.
    #[tokio::test]
    async fn a_missing_segment_below_the_checkpoint_does_not_halt_replay() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = parqtel_core::wal::WalWriter::open_with_segment_limit(
            dir.path(),
            "metrics",
            parqtel_core::wal::WalSyncMode::None,
            Duration::ZERO,
            1,
        )
        .unwrap();
        for i in 0..4 {
            wal.append(&Metric {
                name: format!("m{i}"),
                data_points: vec![DataPoint {
                    timestamp_ns: 10 + i,
                    value: MetricValue::Double(1.0),
                    labels: labels("pod"),
                }],
                ..Default::default()
            })
            .unwrap();
        }
        drop(wal);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "metrics");
        let segments = parqtel_core::wal::segments(&wal_dir).unwrap();
        assert!(segments.len() >= 4, "{segments:?}");
        // Checkpoint at the end of segment 1; segment 1 is gone, 0 remains.
        let lens = parqtel_core::wal::segment_lengths(&wal_dir).unwrap();
        let end_of_1 = (lens[1].0 << 32) | (lens[1].1 + 1);
        parqtel_core::wal::commit_position(
            dir.path(),
            "metrics",
            parqtel_core::wal::WalPosition(end_of_1),
        )
        .unwrap();
        std::fs::remove_file(parqtel_core::wal::segment_path(&wal_dir, segments[1]).unwrap())
            .unwrap();

        let (tx, index) = real_log_index(&dir.path().join("metric-blocks"));
        let service = IngestionService::new(
            BlockConfig {
                data_dir: dir.path().join("metric-blocks"),
                ..Default::default()
            },
            tx,
        );
        let (records, _, _) = replay_metrics(dir.path(), &service, 1000, &[])
            .await
            .unwrap();
        assert_eq!(
            records, 2,
            "only the two frames after the checkpoint replay"
        );
        assert_eq!(index.read().await.total_rows(), 2);
    }

    #[test]
    fn replayed_points_with_equal_labels_share_one_set() {
        let point = |ts| DataPoint {
            timestamp_ns: ts,
            value: MetricValue::Double(1.0),
            labels: LabelSet::try_from_iter([("pod", "recovery-test-pod")]).unwrap(),
        };
        let mut m = Metric {
            name: "m".into(),
            data_points: vec![point(1), point(2)],
            ..Default::default()
        };
        assert_ne!(
            m.data_points[0].labels.addr(),
            m.data_points[1].labels.addr()
        );
        intern_labels(&mut m);
        assert_eq!(
            m.data_points[0].labels.addr(),
            m.data_points[1].labels.addr()
        );
        assert_eq!(
            m.data_points[0].labels.get("pod"),
            Some("recovery-test-pod")
        );
    }

    /// Crash after the block rename, before its upload, on a shared bucket: the
    /// restart rebuilds the block from the WAL and drops the local file.
    #[tokio::test]
    async fn a_block_that_never_reached_the_bucket_is_rebuilt_from_the_wal() {
        let dir = tempfile::tempdir().unwrap();
        let rows = vec![
            test_log(10, labels("a"), labels("r")),
            test_log(20, labels("b"), labels("r")),
        ];
        write_wal(dir.path(), "logs", &rows);
        let log_blocks = dir.path().to_path_buf();
        let service = |tx| {
            LogIngestionService::new(
                LogBlockConfig {
                    data_dir: log_blocks.clone(),
                    ..Default::default()
                },
                tx,
            )
        };
        let (tx, index) = real_log_index(&log_blocks);
        replay_logs(dir.path(), &service(tx), 100_000, &[])
            .await
            .unwrap();
        parqtel_core::wal::commit_position(
            dir.path(),
            "logs",
            parqtel_core::wal::WalPosition::START,
        )
        .unwrap();
        let lost = index.read().await.blocks[0].path.clone();

        let mut config = parqtel_core::Config::default();
        config.logs.data_dir = log_blocks.clone();
        config.object_store.enabled = true;
        config.ingest.wal_enabled = true;
        config.ingest.log_wal_enabled = true;
        let empty = Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(
            &log_blocks,
        )));
        let durable = verified_recovery_spans(
            Some(&Default::default()),
            &config,
            [
                (&empty, "metrics", &dir.path().join("m")),
                (&empty, "traces", &dir.path().join("t")),
                (&index, "logs", &log_blocks),
            ],
            Arc::new(FakeBucket::default()),
        )
        .await
        .unwrap();
        assert!(durable.logs.is_empty());
        assert!(index.read().await.blocks.is_empty());
        assert!(!lost.exists());

        let (tx, rebuilt) = real_log_index(&log_blocks);
        assert_eq!(
            replay_logs(dir.path(), &service(tx), 100_000, &durable.logs)
                .await
                .unwrap(),
            (2, 0, 0),
            "both rows are written again"
        );
        let rebuilt = rebuilt.read().await;
        assert_eq!(rebuilt.total_blocks(), 1);
        assert_eq!(rebuilt.blocks[0].row_count, 2);
        super::delete_rebuilt(&durable.set_aside);
        assert!(std::fs::read_dir(&log_blocks).unwrap().all(|entry| !entry
            .unwrap()
            .path()
            .to_string_lossy()
            .ends_with(".unpublished")));
    }

    /// Crash after the block rename, before its sidecar and checkpoint saves.
    /// The block is on disk with its WAL span in the footer, but neither the
    /// index nor the checkpoint knows it. On restart, startup adopts the block
    /// from disk and advances the checkpoint over its span, so replay must
    /// write nothing again: one copy of every row, no new block, no WAL bytes.
    #[tokio::test]
    async fn crash_after_block_rename_is_adopted_not_written_twice() {
        let dir = tempfile::tempdir().unwrap();
        let rows = vec![
            test_log(10, labels("a"), labels("r")),
            test_log(20, labels("b"), labels("r")),
        ];
        write_wal(dir.path(), "logs", &rows);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "logs");
        let log_blocks = dir.path().join("log-blocks");
        let wal_bytes = |d: &std::path::Path| {
            parqtel_core::wal::segment_lengths(d)
                .unwrap()
                .iter()
                .map(|(_, len)| len)
                .sum::<u64>()
        };

        // First process: write the block through recovery, then "crash" before
        // the sidecar save and checkpoint advance by discarding the index.
        {
            let (tx, _index) = real_log_index(&log_blocks);
            let service = LogIngestionService::new(
                LogBlockConfig {
                    data_dir: log_blocks.clone(),
                    ..Default::default()
                },
                tx,
            );
            replay_logs(dir.path(), &service, 100_000, &[])
                .await
                .unwrap();
        }
        // Model the lost checkpoint: the block is durable but the checkpoint
        // never reached the disk.
        parqtel_core::wal::commit_position(
            dir.path(),
            "logs",
            parqtel_core::wal::WalPosition::START,
        )
        .unwrap();
        let bytes_before = wal_bytes(&wal_dir);

        // Restart: reconcile adopts the block from disk, then startup advances
        // the checkpoint over its footer span, before replay runs.
        let mut adopted = parqtel_core::BlockIndex::new(&log_blocks);
        parqtel_core::storage::reconcile(&mut adopted, parqtel_core::SignalType::Logs).unwrap();
        assert_eq!(adopted.total_blocks(), 1, "the orphaned block is adopted");
        parqtel_core::storage::advance_wal_commit(dir.path(), "logs", &adopted);

        let (tx, index) = real_log_index(&log_blocks);
        let service = LogIngestionService::new(
            LogBlockConfig {
                data_dir: log_blocks.clone(),
                ..Default::default()
            },
            tx,
        );
        assert_eq!(
            replay_logs(dir.path(), &service, 100_000, &[])
                .await
                .unwrap(),
            (0, 2, 0),
            "every frame is already covered by the adopted block"
        );
        assert_eq!(
            index.read().await.total_blocks(),
            0,
            "no second block is written"
        );
        assert_eq!(
            wal_bytes(&wal_dir),
            bytes_before,
            "no WAL bytes are appended"
        );
    }

    /// A durable block beyond a gap must not be written again. Frame 2 was
    /// made durable in an earlier run (its block exists and is indexed), but
    /// the checkpoint stayed at 0 because frame 1's block failed. Replay must
    /// write frames 1 and 3 and skip frame 2, and a second replay adds nothing.
    /// Without skipping durable islands, replay writes frame 2 a second time.
    #[tokio::test]
    async fn durable_island_beyond_a_gap_is_not_written_again() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<LogRecord> = (1..=3)
            .map(|i| test_log(i * 10, labels("a"), labels("r")))
            .collect();
        write_wal(dir.path(), "logs", &rows);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "logs");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let frames: Vec<_> = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };

        let log_blocks = dir.path().join("log-blocks");
        let (tx, index) = real_log_index(&log_blocks);
        let service = LogIngestionService::new(
            LogBlockConfig {
                data_dir: log_blocks.clone(),
                ..Default::default()
            },
            tx,
        );
        // Frame 2 alone becomes durable, with its exact span. The checkpoint
        // stays at 0: that is the gap.
        let (f2_rows, f2_span) = (vec![rows[1].clone()], (frames[1].start.0, frames[1].end.0));
        assert!(matches!(
            service.recover_span(f2_rows, f2_span).await.unwrap(),
            parqtel_core::storage::IndexReceipt::Durable { .. }
        ));
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "logs"),
            parqtel_core::wal::WalPosition::START
        );

        // Replay: frames 1 and 3 are written, frame 2 is skipped.
        let adopted = index
            .read()
            .await
            .blocks
            .iter()
            .filter_map(|b| b.wal_range)
            .collect::<Vec<_>>();
        assert_eq!(
            replay_logs(dir.path(), &service, 100_000, &adopted)
                .await
                .unwrap(),
            (2, 1, 0),
            "frames 1 and 3 written, frame 2 skipped as a durable island"
        );
        assert_eq!(
            index.read().await.total_blocks(),
            3,
            "one block for frame 2, one each for 1 and 3"
        );
        let idx = index.read().await;
        let mut spans: Vec<_> = idx.blocks.iter().filter_map(|b| b.wal_range).collect();
        spans.sort();
        let mut expected = vec![
            (frames[0].start.0, frames[0].end.0),
            (frames[1].start.0, frames[1].end.0),
            (frames[2].start.0, frames[2].end.0),
        ];
        expected.sort();
        assert_eq!(
            spans, expected,
            "every block covers exactly one frame's span"
        );
        drop(idx);

        // A second replay with the same adopted state adds nothing.
        let adopted = index
            .read()
            .await
            .blocks
            .iter()
            .filter_map(|b| b.wal_range)
            .collect::<Vec<_>>();
        assert_eq!(
            replay_logs(dir.path(), &service, 100_000, &adopted)
                .await
                .unwrap(),
            (0, 3, 0)
        );
        assert_eq!(
            index.read().await.total_blocks(),
            3,
            "no duplicate block on the second pass"
        );
    }

    /// Traces restart fixture: one block at the exact run span, the checkpoint
    /// at the last frame end, and a second replay adds nothing. Spans go through
    /// the recovery encoder, so the RED bridge and tail sampling never run.
    #[tokio::test]
    async fn replayed_traces_restart_writes_one_block_and_then_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let originals = vec![
            test_span(10, labels("a"), labels("e"), labels("l")),
            test_span(20, labels("b"), labels("e"), labels("l")),
        ];
        write_wal(dir.path(), "traces", &originals);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "traces");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let last_end = (seq << 32) | (len + 1);

        let (tx, index) = real_log_index(&dir.path().join("trace-blocks"));
        let service = TraceIngestionService::new(
            BlockConfig {
                data_dir: dir.path().join("trace-blocks"),
                ..Default::default()
            },
            tx,
        );
        assert_eq!(
            replay_traces(dir.path(), &service, 1_000_000, &[])
                .await
                .unwrap(),
            (2, 0, 0)
        );
        {
            let idx = index.read().await;
            assert_eq!(idx.total_blocks(), 1, "the run is one block");
            assert_eq!(idx.total_rows(), 2);
            assert_eq!(idx.blocks[0].wal_range, Some((0, last_end)));
        }
        // The index reads the footer back on restart, so the on-disk span must
        // be exact, not only the in-memory metadata.
        let block_path = index.read().await.blocks[0].path.clone();
        let footer = parqtel_core::storage::block_footer_wal_range(&block_path).unwrap();
        assert_eq!(
            footer,
            Some((0, last_end)),
            "the footer names the exact span"
        );
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "traces").0,
            last_end
        );
        assert_eq!(
            replay_traces(dir.path(), &service, 1_000_000, &[])
                .await
                .unwrap(),
            (0, 2, 0)
        );
        assert_eq!(index.read().await.total_blocks(), 1, "no second block");
    }

    /// A checkpoint already past frame 0 must make replay start at frame 1: the
    /// covered frame is skipped and the first block begins at frame 1's start,
    /// never at the origin.
    #[tokio::test]
    async fn replay_after_a_covered_frame_starts_its_block_at_the_next_frame() {
        let dir = tempfile::tempdir().unwrap();
        let metric = |name: &str, ts: i64| Metric {
            name: name.into(),
            data_points: vec![DataPoint {
                timestamp_ns: ts,
                value: MetricValue::Double(1.0),
                labels: labels("pod"),
            }],
            ..Default::default()
        };
        write_wal(dir.path(), "metrics", &[metric("a", 10), metric("b", 20)]);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "metrics");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let frames: Vec<_> = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };
        // Frame 0 is already durable: the checkpoint sits at its end.
        parqtel_core::wal::commit_position(dir.path(), "metrics", frames[0].end).unwrap();

        let (tx, index) = real_log_index(&dir.path().join("metric-blocks"));
        let service = IngestionService::new(
            BlockConfig {
                data_dir: dir.path().join("metric-blocks"),
                ..Default::default()
            },
            tx,
        );
        assert_eq!(
            replay_metrics(dir.path(), &service, 1_000_000, &[])
                .await
                .unwrap(),
            (1, 1, 0)
        );
        let idx = index.read().await;
        assert_eq!(idx.total_blocks(), 1);
        assert_eq!(
            idx.blocks[0].wal_range,
            Some((frames[1].start.0, frames[1].end.0)),
            "the block starts at frame 1, chained from the checkpoint"
        );
    }

    /// The replayed frame ends up in exactly one block, and the checkpoint then
    /// reaches the end of the last frame. Two frames are written, frame 0 is
    /// committed as durable, and replay recovers frame 1. The block span must
    /// cover frame 1 once and must not cover frame 0.
    #[tokio::test]
    async fn replayed_frame_is_indexed_once_and_the_checkpoint_reaches_it() {
        let dir = tempfile::tempdir().unwrap();
        let metric = |name: &str, ts: i64| Metric {
            name: name.into(),
            data_points: vec![DataPoint {
                timestamp_ns: ts,
                value: MetricValue::Double(1.0),
                labels: labels("pod"),
            }],
            ..Default::default()
        };
        write_wal(dir.path(), "metrics", &[metric("a", 10), metric("b", 20)]);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "metrics");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let frames: Vec<_> = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };
        parqtel_core::wal::commit_position(dir.path(), "metrics", frames[0].end).unwrap();

        let (tx, index) = real_log_index(&dir.path().join("metric-blocks"));
        let service = IngestionService::new(
            BlockConfig {
                data_dir: dir.path().join("metric-blocks"),
                ..Default::default()
            },
            tx,
        );
        assert_eq!(
            replay_metrics(dir.path(), &service, 1_000_000, &[])
                .await
                .unwrap(),
            (1, 1, 0)
        );
        let idx = index.read().await;
        let covering: Vec<_> = idx
            .blocks
            .iter()
            .filter_map(|b| b.wal_range)
            .filter(|&(a, z)| a <= frames[1].start.0 && frames[1].end.0 <= z)
            .collect();
        assert_eq!(
            covering.len(),
            1,
            "frame 1 must be covered by exactly one block, got {covering:?}"
        );
        assert!(
            idx.blocks
                .iter()
                .filter_map(|b| b.wal_range)
                .all(|(a, _)| a >= frames[0].end.0),
            "no block may claim the committed frame 0"
        );
    }

    /// The production entry point must skip a durable island beyond a gap.
    /// This calls `replay_all_wals` with the adopted index spans, the way
    /// `serve` does, so the wiring from startup to the island skip is covered.
    /// Frame 2 is durable in an index that holds its block; the checkpoint stays
    /// at 0 because frame 1 never recovered. Frames 1 and 3 are written, and
    /// frame 2 is not written again.
    #[tokio::test]
    async fn production_replay_entry_skips_a_durable_island() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<LogRecord> = (1..=3)
            .map(|i| test_log(i * 10, labels("a"), labels("r")))
            .collect();
        // The WAL lives under the configured logs data dir, as `serve` reads it.
        let mut config = Config::default();
        config.logs.data_dir = dir.path().join("log-blocks");
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.ingest.wal_enabled = false;
        config.ingest.log_wal_enabled = true;
        write_wal(&config.logs.data_dir, "logs", &rows);
        let wal_dir = parqtel_core::wal::signal_dir(&config.logs.data_dir, "logs");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let frames: Vec<_> = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };

        let (log_tx, log_index) = real_log_index(&config.logs.data_dir);
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        let (mt, _m) = tokio::sync::mpsc::unbounded_channel();
        let metrics = IngestionService::new(config.storage.clone(), mt);
        let (tt, _t) = tokio::sync::mpsc::unbounded_channel();
        let traces = TraceIngestionService::new(config.storage.clone(), tt);

        // Frame 2 is already durable: its block is in the log index with its span.
        let f2 = (frames[1].start.0, frames[1].end.0);
        assert!(matches!(
            logs.recover_span(vec![rows[1].clone()], f2).await.unwrap(),
            parqtel_core::storage::IndexReceipt::Durable { .. }
        ));
        assert_eq!(
            parqtel_core::wal::read_commit(&config.logs.data_dir, "logs"),
            parqtel_core::wal::WalPosition::START,
            "the checkpoint stays behind the gap"
        );

        // Exactly what `serve` passes: the spans the live index holds.
        let durable = DurableSpans {
            set_aside: Vec::new(),
            logs: DurableSpans::from_index(&*log_index.read().await),
            ..Default::default()
        };
        let outcomes = replay_all_wals(&config, &metrics, &logs, &traces, &durable)
            .await
            .unwrap();
        let logs_outcome = outcomes.iter().find(|(n, _)| *n == "logs").unwrap().1;
        assert_eq!(logs_outcome.records, 2, "frames 1 and 3 are written");
        assert_eq!(logs_outcome.skipped, 1, "frame 2 is a durable island");
        assert_eq!(
            log_index.read().await.total_blocks(),
            3,
            "one block for frame 2, one each for frames 1 and 3; no duplicate"
        );
    }

    /// Startup order as `serve` runs it: reconcile the index from disk, advance
    /// the commit over blocks already on disk, then replay. A crash after block 1
    /// became durable but before its commit must not write block 1 again, and
    /// the checkpoint must reach block 1's end.
    #[tokio::test]
    async fn startup_advances_the_commit_over_a_block_on_disk_before_replay() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<LogRecord> = (1..=3)
            .map(|i| test_log(i * 10, labels("a"), labels("r")))
            .collect();
        let mut config = Config::default();
        config.logs.data_dir = dir.path().join("log-blocks");
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.ingest.wal_enabled = false;
        config.ingest.log_wal_enabled = true;
        write_wal(&config.logs.data_dir, "logs", &rows);
        let wal_dir = parqtel_core::wal::signal_dir(&config.logs.data_dir, "logs");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let frames: Vec<_> = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };

        // Crash state: block 1 is durable on disk and in the sidecar, but the
        // commit was never written, so it still reads START.
        let (log_tx, log_index) = real_log_index(&config.logs.data_dir);
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        let f1 = (frames[0].start.0, frames[0].end.0);
        assert!(matches!(
            logs.recover_span(vec![rows[0].clone()], f1).await.unwrap(),
            parqtel_core::storage::IndexReceipt::Durable { .. }
        ));
        assert_eq!(
            parqtel_core::wal::read_commit(&config.logs.data_dir, "logs"),
            parqtel_core::wal::WalPosition::START,
        );

        // Startup: reconcile the index from disk, then the production recovery
        // entry, which advances the commit before it replays.
        {
            let mut index = log_index.write().await;
            let store = BlockIndexStore::new(&index);
            reconcile_and_persist(&mut index, &store, parqtel_core::SignalType::Logs, "logs");
        }
        let (mt, _m) = tokio::sync::mpsc::unbounded_channel();
        let metrics = IngestionService::new(config.storage.clone(), mt);
        let (tt, _t) = tokio::sync::mpsc::unbounded_channel();
        let traces = TraceIngestionService::new(config.storage.clone(), tt);
        let metric_index = tokio::sync::RwLock::new(BlockIndex::new(&config.storage.data_dir));
        let trace_index = tokio::sync::RwLock::new(BlockIndex::new(&config.storage.data_dir));

        let outcomes = recover_wal(
            None,
            parqtel_core::config::NodeRole::All,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &log_index,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await
        .unwrap();
        let logs_outcome = outcomes.iter().find(|(n, _)| *n == "logs").unwrap().1;
        assert_eq!(logs_outcome.records, 2, "blocks 2 and 3 are replayed");

        // Frames 2 and 3 are contiguous and uncovered, so they share one block.
        // Block 1 keeps its own span and nothing is written over it.
        let mut spans: Vec<(u64, u64)> = log_index
            .read()
            .await
            .blocks
            .iter()
            .filter_map(|b| b.wal_range)
            .collect();
        spans.sort();
        assert_eq!(
            spans,
            vec![f1, (frames[1].start.0, frames[2].end.0)],
            "block 1 keeps its span and frames 2-3 form one new block"
        );
        assert_eq!(
            parqtel_core::wal::read_commit(&config.logs.data_dir, "logs"),
            parqtel_core::wal::WalPosition(frames[2].end.0),
            "the checkpoint reaches the last replayed frame"
        );

        // A second restart with no new writes adds nothing.
        let outcomes = recover_wal(
            None,
            parqtel_core::config::NodeRole::All,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &log_index,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await
        .unwrap();
        let logs_outcome = outcomes.iter().find(|(n, _)| *n == "logs").unwrap().1;
        assert_eq!(
            logs_outcome.records, 0,
            "a restart with no new writes replays nothing"
        );
    }

    /// Restart with a WAL whose every frame is already durable on disk: the
    /// sidecar knows all of them, but the commit still reads START. Replay has
    /// nothing to write, so only the startup advance can move the checkpoint.
    /// It must reach the WAL end, or the next restart rereads the whole WAL.
    /// A volume that only holds old blocks and has nothing to replay boots
    /// quietly: the warning is about rows actually written twice, not about the
    /// age of the blocks.
    #[tokio::test]
    async fn a_quiet_start_over_old_blocks_warns_about_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.logs.data_dir = dir.path().join("log-blocks");
        config.ingest.wal_enabled = false;
        config.ingest.log_wal_enabled = true;

        let (log_tx, log_index) = real_log_index(&config.logs.data_dir);
        {
            let mut index = log_index.write().await;
            index.add(block_at(&config.logs.data_dir.join("logs"), None));
        }
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        let (metric_tx, metric_index) = real_log_index(&dir.path().join("metric-index"));
        let metrics = IngestionService::new(config.storage.clone(), metric_tx);
        let (trace_tx, trace_index) = real_log_index(&dir.path().join("trace-index"));
        let traces = TraceIngestionService::new(config.storage.clone(), trace_tx);

        let captured = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer({
                    let captured = Arc::clone(&captured);
                    move || CapturedWriter(Arc::clone(&captured))
                })
                .finish(),
        );
        let outcomes = recover_wal(
            None,
            parqtel_core::config::NodeRole::All,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &log_index,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await
        .unwrap();
        drop(guard);

        let text = String::from_utf8_lossy(&captured.lock().unwrap()).into_owned();
        assert_eq!(
            outcomes
                .iter()
                .find(|(n, _)| *n == "logs")
                .unwrap()
                .1
                .records,
            0
        );
        assert!(
            !text.contains("no WAL range"),
            "nothing was replayed, so there is nothing to warn about: {text}"
        );
    }

    /// Blocks without a WAL range cannot prove what they hold, so a replay over
    /// them may write rows twice. The preflight names them instead of guessing.
    #[tokio::test]
    async fn a_block_without_a_wal_range_is_named_before_rows_are_replayed() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.logs.data_dir = dir.path().join("log-blocks");
        config.ingest.wal_enabled = false;
        config.ingest.log_wal_enabled = true;

        write_wal(
            &config.logs.data_dir,
            "logs",
            &[test_log(10, labels("a"), labels("r"))],
        );
        let (log_tx, log_index) = real_log_index(&config.logs.data_dir);
        {
            let mut index = log_index.write().await;
            index.add(block_at(&config.logs.data_dir.join("logs"), None));
        }
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        let (metric_tx, metric_index) = real_log_index(&dir.path().join("metric-index"));
        let metrics = IngestionService::new(config.storage.clone(), metric_tx);
        let (trace_tx, trace_index) = real_log_index(&dir.path().join("trace-index"));
        let traces = TraceIngestionService::new(config.storage.clone(), trace_tx);

        let captured = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let guard = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer({
                    let captured = Arc::clone(&captured);
                    move || CapturedWriter(Arc::clone(&captured))
                })
                .finish(),
        );
        let outcomes = recover_wal(
            None,
            parqtel_core::config::NodeRole::All,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &log_index,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await
        .unwrap();
        drop(guard);

        let text = String::from_utf8_lossy(&captured.lock().unwrap()).into_owned();
        let rows = outcomes
            .iter()
            .find(|(n, _)| *n == "logs")
            .unwrap()
            .1
            .records;
        assert_eq!(
            rows, 1,
            "the frame is replayed: nothing proves it is covered"
        );
        assert!(
            text.contains("no WAL range"),
            "the preflight must warn: {text}"
        );
        assert!(
            text.contains("logs"),
            "the warning must name the signal and block: {text}"
        );
    }

    /// Two genuinely identical observations are two rows, not one. A replay
    /// that deduplicated on timestamp and labels would lose data that the
    /// writer accepted twice.
    #[tokio::test]
    async fn identical_observations_survive_a_restart_as_two_rows() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.logs.data_dir = dir.path().join("log-blocks");
        config.ingest.wal_enabled = false;
        config.ingest.log_wal_enabled = true;

        let one = test_log(10, labels("a"), labels("r"));
        write_wal(&config.logs.data_dir, "logs", &[one.clone(), one]);

        let (log_tx, log_index) = real_log_index(&config.logs.data_dir);
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        let (metric_tx, metric_index) = real_log_index(&dir.path().join("metric-index"));
        let metrics = IngestionService::new(config.storage.clone(), metric_tx);
        let (trace_tx, trace_index) = real_log_index(&dir.path().join("trace-index"));
        let traces = TraceIngestionService::new(config.storage.clone(), trace_tx);

        let outcomes = recover_wal(
            None,
            parqtel_core::config::NodeRole::All,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &log_index,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await
        .unwrap();
        let logs_outcome = outcomes.iter().find(|(n, _)| *n == "logs").unwrap().1;
        assert_eq!(logs_outcome.records, 2, "both observations are replayed");

        let index = log_index.read().await;
        assert_eq!(index.total_blocks(), 1, "they share one block");
        assert_eq!(
            index.blocks.iter().map(|b| b.row_count).sum::<usize>(),
            2,
            "identical observations stay two rows"
        );
    }

    /// A reader shares the bucket with the writers. It must not replay or
    /// publish into it, so its recovery step returns before touching anything.
    #[tokio::test]
    async fn a_reader_role_replays_and_publishes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.logs.data_dir = dir.path().join("log-blocks");
        config.ingest.wal_enabled = true;
        config.ingest.log_wal_enabled = true;
        config.object_store.enabled = true;
        config.object_store.bucket = "shared".into();
        config.object_store.region = "us-east-1".into();

        write_wal(
            &config.logs.data_dir,
            "logs",
            &[test_log(10, labels("a"), labels("r"))],
        );
        let wal_dir = parqtel_core::wal::signal_dir(&config.logs.data_dir, "logs");
        let bytes_before = std::fs::read(parqtel_core::wal::segment_path(&wal_dir, 0).unwrap())
            .unwrap_or_default();

        let (log_tx, log_index) = real_log_index(&config.logs.data_dir);
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        let (metric_tx, metric_index) = real_log_index(&dir.path().join("metric-index"));
        let metrics = IngestionService::new(config.storage.clone(), metric_tx);
        let (trace_tx, trace_index) = real_log_index(&dir.path().join("trace-index"));
        let traces = TraceIngestionService::new(config.storage.clone(), trace_tx);

        let outcomes = recover_wal(
            None,
            parqtel_core::config::NodeRole::Reader,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &log_index,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await
        .unwrap();

        assert!(outcomes.is_empty(), "a reader replays nothing");
        assert_eq!(
            log_index.read().await.total_blocks(),
            0,
            "a reader writes no block"
        );
        assert_eq!(
            parqtel_core::wal::read_commit(&config.logs.data_dir, "logs").0,
            0,
            "a reader never moves the writer's checkpoint"
        );
        assert_eq!(
            std::fs::read(parqtel_core::wal::segment_path(&wal_dir, 0).unwrap())
                .unwrap_or_default(),
            bytes_before,
            "a reader leaves the WAL exactly as the writer left it"
        );
    }

    /// One frame per signal, the named signal's newest segment corrupted, then
    /// the production recovery entry twice. Returns what each start saw.
    struct ThreeSignals {
        /// Held so the fixture outlives the helper.
        _dir: tempfile::TempDir,
        outcome: anyhow::Result<Vec<(&'static str, WalReplayOutcome)>>,
        second: anyhow::Result<Vec<(&'static str, WalReplayOutcome)>>,
        blocks: [usize; 3],
        blocks_after_second: [usize; 3],
        commits: [u64; 3],
        segment: std::path::PathBuf,
        corrupt_bytes: Vec<u8>,
    }

    async fn recover_three_signals(corrupt: &str) -> ThreeSignals {
        let dir = tempfile::tempdir().unwrap();
        let mut config = Config::default();
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.logs.data_dir = dir.path().join("log-blocks");
        config.ingest.wal_enabled = true;
        config.ingest.log_wal_enabled = true;

        let metric = |name: &str, ts: i64| Metric {
            name: name.into(),
            data_points: vec![DataPoint {
                timestamp_ns: ts,
                value: MetricValue::Double(1.0),
                labels: labels("pod"),
            }],
            ..Default::default()
        };
        write_wal(&config.storage.data_dir, "metrics", &[metric("a", 10)]);
        write_wal(
            &config.logs.data_dir,
            "logs",
            &[test_log(10, labels("a"), labels("r"))],
        );
        write_wal(
            &config.storage.data_dir,
            "traces",
            &[test_span(10, labels("a"), labels("e"), labels("r"))],
        );

        // A complete frame with a flipped byte is corruption, not a torn tail.
        let data_dir = if corrupt == "logs" {
            config.logs.data_dir.clone()
        } else {
            config.storage.data_dir.clone()
        };
        let wal_dir = parqtel_core::wal::signal_dir(&data_dir, corrupt);
        let (seq, _) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let segment = parqtel_core::wal::segment_path(&wal_dir, seq).unwrap();
        let mut bytes = std::fs::read(&segment).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&segment, &bytes).unwrap();
        let corrupt_bytes = std::fs::read(&segment).unwrap();

        // Every signal needs a live index task: a receipt nobody answers is a
        // timeout, not a success. Each index keeps its own sidecar.
        let (log_tx, log_index) = real_log_index(&dir.path().join("log-index"));
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        let (metric_tx, metric_index) = real_log_index(&dir.path().join("metric-index"));
        let metrics = IngestionService::new(config.storage.clone(), metric_tx);
        let (trace_tx, trace_index) = real_log_index(&dir.path().join("trace-index"));
        let traces = TraceIngestionService::new(config.storage.clone(), trace_tx);

        let outcome = recover_wal(
            None,
            parqtel_core::config::NodeRole::All,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &log_index,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await;
        let blocks = [
            metric_index.read().await.total_blocks(),
            log_index.read().await.total_blocks(),
            trace_index.read().await.total_blocks(),
        ];
        let commits = [
            parqtel_core::wal::read_commit(&config.storage.data_dir, "metrics").0,
            parqtel_core::wal::read_commit(&config.logs.data_dir, "logs").0,
            parqtel_core::wal::read_commit(&config.storage.data_dir, "traces").0,
        ];

        // A second start with the corruption still in place adds nothing.
        let second = recover_wal(
            None,
            parqtel_core::config::NodeRole::All,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &log_index,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await;
        let blocks_after_second = [
            metric_index.read().await.total_blocks(),
            log_index.read().await.total_blocks(),
            trace_index.read().await.total_blocks(),
        ];

        ThreeSignals {
            _dir: dir,
            outcome,
            second,
            blocks,
            blocks_after_second,
            commits,
            segment,
            corrupt_bytes,
        }
    }

    /// A corrupt first signal must not cost the later two their recovery. The
    /// failing signal keeps every byte of its WAL and its old checkpoint, so an
    /// operator can reconcile it, and startup still reports the failure.
    #[tokio::test]
    async fn a_corrupt_metrics_wal_leaves_logs_and_traces_recovered() {
        let run = recover_three_signals("metrics").await;
        let message = run.outcome.unwrap_err().to_string();
        assert!(
            message.contains("metrics WAL replay failed"),
            "the failure names the signal, got: {message}"
        );
        assert_eq!(
            std::fs::read(&run.segment).unwrap(),
            run.corrupt_bytes,
            "a failed replay must not rewrite or trim the corrupt segment"
        );
        assert_eq!(run.commits[0], 0, "the corrupt signal keeps its checkpoint");
        assert_eq!(run.blocks[1], 1, "logs recovered");
        assert_eq!(run.blocks[2], 1, "traces recovered");
        assert!(run.commits[1] > 0, "the log checkpoint advances");
        assert!(run.commits[2] > 0, "the trace checkpoint advances");
        assert!(run.second.is_err(), "the corruption still fails startup");
        assert_eq!(
            run.blocks_after_second, run.blocks,
            "no block is written twice"
        );
    }

    /// A corrupt middle signal must not undo the earlier one or stop the later
    /// one: the recovered signals are durable before the failure is reported.
    #[tokio::test]
    async fn a_corrupt_log_wal_still_leaves_metrics_and_traces_recovered() {
        let run = recover_three_signals("logs").await;
        let message = run.outcome.unwrap_err().to_string();
        assert!(
            message.contains("logs WAL replay failed"),
            "the failure names the signal, got: {message}"
        );
        assert_eq!(run.blocks[0], 1, "metrics recovered before the failure");
        assert!(run.commits[0] > 0, "the metric checkpoint advances");
        assert_eq!(run.commits[1], 0, "the corrupt signal keeps its checkpoint");
        assert_eq!(run.blocks[2], 1, "traces recovered after the failure");
        assert!(run.commits[2] > 0, "the trace checkpoint advances");
        assert!(run.second.is_err(), "the corruption still fails startup");
        assert_eq!(
            run.blocks_after_second, run.blocks,
            "no block is written twice"
        );
    }

    /// Restart with a WAL whose every frame is already durable on disk: the
    /// sidecar knows all of them, but the commit still reads START. Replay has
    /// nothing to write, so only the startup advance can move the checkpoint.
    /// It must reach the WAL end, or the next restart rereads the whole WAL.
    #[tokio::test]
    async fn fully_durable_wal_reaches_its_end_through_startup_advance() {
        let dir = tempfile::tempdir().unwrap();
        let rows: Vec<LogRecord> = (1..=3)
            .map(|i| test_log(i * 10, labels("a"), labels("r")))
            .collect();
        let mut config = Config::default();
        config.logs.data_dir = dir.path().join("log-blocks");
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.ingest.wal_enabled = false;
        config.ingest.log_wal_enabled = true;
        write_wal(&config.logs.data_dir, "logs", &rows);
        let wal_dir = parqtel_core::wal::signal_dir(&config.logs.data_dir, "logs");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let frames: Vec<_> = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };
        let wal_end = frames.last().unwrap().end;

        // Every frame becomes a durable block, then the process dies before any
        // commit is written.
        let (log_tx, _log_index) = real_log_index(&config.logs.data_dir);
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        for (row, frame) in rows.iter().zip(&frames) {
            assert!(matches!(
                logs.recover_span(vec![row.clone()], (frame.start.0, frame.end.0))
                    .await
                    .unwrap(),
                parqtel_core::storage::IndexReceipt::Durable { .. }
            ));
        }
        assert_eq!(
            parqtel_core::wal::read_commit(&config.logs.data_dir, "logs"),
            parqtel_core::wal::WalPosition::START,
            "the crash leaves the commit at START"
        );

        // Restart: a fresh index reopened from the sidecar, then production recovery.
        let restarted = {
            let mut idx = parqtel_core::BlockIndex::new(&config.logs.data_dir);
            idx.load().unwrap();
            tokio::sync::RwLock::new(idx)
        };
        let (mt, _m) = tokio::sync::mpsc::unbounded_channel();
        let metrics = IngestionService::new(config.storage.clone(), mt);
        let (tt, _t) = tokio::sync::mpsc::unbounded_channel();
        let traces = TraceIngestionService::new(config.storage.clone(), tt);
        let metric_index = tokio::sync::RwLock::new(BlockIndex::new(&config.storage.data_dir));
        let trace_index = tokio::sync::RwLock::new(BlockIndex::new(&config.storage.data_dir));

        let outcomes = recover_wal(
            None,
            parqtel_core::config::NodeRole::All,
            &config,
            &RecoveryTargets {
                metrics_index: &metric_index,
                trace_index: &trace_index,
                log_index: &restarted,
                metrics: &metrics,
                logs: &logs,
                traces: &traces,
            },
        )
        .await
        .unwrap();
        let logs_outcome = outcomes.iter().find(|(n, _)| *n == "logs").unwrap().1;
        assert_eq!(
            logs_outcome.records, 0,
            "every frame is durable; nothing is written"
        );
        assert_eq!(
            parqtel_core::wal::read_commit(&config.logs.data_dir, "logs"),
            parqtel_core::wal::WalPosition(wal_end.0),
            "the startup advance reaches the WAL end"
        );
    }

    /// Metrics: the production entry skips a durable island. Frame 2 is already
    /// in a durable block; the checkpoint sits behind a gap. `replay_all_wals`
    /// with the adopted spans must write frames 1 and 3 and not frame 2.
    #[tokio::test]
    async fn production_replay_entry_skips_a_durable_metrics_island() {
        let dir = tempfile::tempdir().unwrap();
        let metric = |name: &str, ts: i64| Metric {
            name: name.into(),
            data_points: vec![DataPoint {
                timestamp_ns: ts,
                value: MetricValue::Double(1.0),
                labels: labels("pod"),
            }],
            ..Default::default()
        };
        let mut config = Config::default();
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.logs.data_dir = dir.path().join("log-blocks");
        config.ingest.wal_enabled = true;
        config.ingest.log_wal_enabled = false;
        let metrics_rows = vec![metric("a", 10), metric("b", 20), metric("c", 30)];
        write_wal(&config.storage.data_dir, "metrics", &metrics_rows);
        let wal_dir = parqtel_core::wal::signal_dir(&config.storage.data_dir, "metrics");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let frames: Vec<_> = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };

        let (mtx, metric_index) = real_log_index(&config.storage.data_dir);
        let metrics = IngestionService::new(config.storage.clone(), mtx);
        let (log_tx, _l) = tokio::sync::mpsc::unbounded_channel();
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);
        let (tt, _t) = tokio::sync::mpsc::unbounded_channel();
        let traces = TraceIngestionService::new(config.storage.clone(), tt);

        // Frame 2 is already durable in the metrics index.
        let f2 = (frames[1].start.0, frames[1].end.0);
        assert!(matches!(
            metrics
                .recover_frame(vec![metrics_rows[1].clone()], f2)
                .await
                .unwrap(),
            parqtel_core::storage::IndexReceipt::Durable { .. }
        ));
        let durable = DurableSpans {
            set_aside: Vec::new(),
            metrics: DurableSpans::from_index(&*metric_index.read().await),
            ..Default::default()
        };
        let outcomes = replay_all_wals(&config, &metrics, &logs, &traces, &durable)
            .await
            .unwrap();
        let outcome = outcomes.iter().find(|(n, _)| *n == "metrics").unwrap().1;
        assert!(
            outcome.records > 0,
            "frames must be replayed, not vacuously skipped"
        );
        assert_eq!(outcome.records, 2, "frames 1 and 3 are written");
        assert_eq!(outcome.skipped, 1, "frame 2 is a durable island");
        assert_eq!(
            metric_index.read().await.total_blocks(),
            3,
            "one block for frame 2, one each for frames 1 and 3; no duplicate"
        );
    }

    /// Traces: the same production-entry island skip, through `replay_all_wals`.
    /// Spans are written by the recovery encoder, so the RED bridge and sampling
    /// do not run on the replay path.
    #[tokio::test]
    async fn production_replay_entry_skips_a_durable_trace_island() {
        let dir = tempfile::tempdir().unwrap();
        let spans = vec![
            test_span(10, labels("a"), labels("e"), labels("l")),
            test_span(20, labels("b"), labels("e"), labels("l")),
            test_span(30, labels("c"), labels("e"), labels("l")),
        ];
        let mut config = Config::default();
        config.storage.data_dir = dir.path().join("metric-blocks");
        config.logs.data_dir = dir.path().join("log-blocks");
        config.ingest.wal_enabled = true;
        config.ingest.log_wal_enabled = false;
        // The trace WAL is opened under `storage.data_dir`, as `serve` does; the
        // trace blocks and index live under `traces/`.
        write_wal(&config.storage.data_dir, "traces", &spans);
        let wal_dir = parqtel_core::wal::signal_dir(&config.storage.data_dir, "traces");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let frames: Vec<_> = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            let mut out = Vec::new();
            while let Some(f) = cursor.next_frame().unwrap() {
                out.push(f);
            }
            out
        };

        let (ttx, trace_index) = real_log_index(&config.storage.data_dir.join("traces"));
        let traces = TraceIngestionService::new(config.storage.clone(), ttx);
        let (mtx, _m) = tokio::sync::mpsc::unbounded_channel();
        let metrics = IngestionService::new(config.storage.clone(), mtx);
        let (log_tx, _l) = tokio::sync::mpsc::unbounded_channel();
        let logs = LogIngestionService::new(config.logs.clone(), log_tx);

        let f2 = (frames[1].start.0, frames[1].end.0);
        assert!(matches!(
            traces
                .recover_spans(vec![spans[1].clone()], f2)
                .await
                .unwrap(),
            parqtel_core::storage::IndexReceipt::Durable { .. }
        ));
        let durable = DurableSpans {
            set_aside: Vec::new(),
            traces: DurableSpans::from_index(&*trace_index.read().await),
            ..Default::default()
        };
        let outcomes = replay_all_wals(&config, &metrics, &logs, &traces, &durable)
            .await
            .unwrap();
        let outcome = outcomes.iter().find(|(n, _)| *n == "traces").unwrap().1;
        assert!(
            outcome.records > 0,
            "frames must be replayed, not vacuously skipped"
        );
        assert_eq!(outcome.records, 2, "frames 1 and 3 are written");
        assert_eq!(outcome.skipped, 1, "frame 2 is a durable island");
        assert_eq!(
            trace_index.read().await.total_blocks(),
            3,
            "one block for frame 2, one each for frames 1 and 3; no duplicate"
        );
    }

    /// A bad CRC in the newest segment must halt startup, and the checkpoint
    /// must not move: the live writer must never append past frames it did not
    /// read. The first frame is valid, so a partial advance would show up here.
    #[tokio::test]
    async fn corrupt_newest_frame_halts_replay_and_keeps_the_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let rows = vec![
            test_log(10, labels("a"), labels("r")),
            test_log(20, labels("b"), labels("r")),
        ];
        write_wal(dir.path(), "logs", &rows);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "logs");
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let path = parqtel_core::wal::segment_path(&wal_dir, seq).unwrap();

        // Flip one payload byte of the second frame: the frame stays complete,
        // so its CRC fails rather than reading as a torn tail.
        let mut bytes = std::fs::read(&path).unwrap();
        let second_body = (len / 2) as usize + 8;
        bytes[second_body] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();

        let (tx, index) = real_log_index(&dir.path().join("log-blocks"));
        let service = LogIngestionService::new(
            LogBlockConfig {
                data_dir: dir.path().join("log-blocks"),
                ..Default::default()
            },
            tx,
        );
        let before = parqtel_core::wal::read_commit(dir.path(), "logs");

        let result = replay_logs(dir.path(), &service, 100_000, &[]).await;
        assert!(result.is_err(), "a complete bad-CRC frame must halt replay");
        // Frame 1 is valid and was recovered into its own durable block before
        // frame 2 halted replay. The checkpoint may advance over it, and no
        // further: frame 2 and everything after it stay unrecovered.
        let frame1_end = {
            let mut cursor = parqtel_core::wal::FrameCursor::open(
                &wal_dir,
                seq,
                len,
                parqtel_core::wal::WalPosition::START,
            )
            .unwrap();
            cursor.next_frame().unwrap().unwrap().end
        };
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "logs"),
            frame1_end,
            "the checkpoint stops at the last durable frame before the corruption"
        );
        assert!(
            parqtel_core::wal::read_commit(dir.path(), "logs").0 > before.0,
            "the valid frame before the corruption was recovered"
        );
        assert_eq!(
            index.read().await.total_blocks(),
            1,
            "one block for the valid frame; none for the corrupt one"
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "a complete bad frame is evidence for the operator and must not be trimmed"
        );
    }

    /// Recovered logs land in one durable block that covers the frames' exact
    /// WAL span, and the checkpoint advances to the last frame's end.
    ///
    /// Attribute interning is not asserted here: `ptr_eq` sharing exists only
    /// in memory and cannot survive a Parquet round trip. The in-memory
    /// interning is covered by the ingest tests.
    #[tokio::test]
    async fn replayed_logs_land_in_one_durable_block_covering_the_wal_span() {
        let dir = tempfile::tempdir().unwrap();
        let attributes = labels("shared-log-attributes");
        let resource_attributes = labels("shared-log-resource");
        let originals = vec![
            test_log(10, attributes.clone(), resource_attributes.clone()),
            test_log(20, attributes.clone(), resource_attributes.clone()),
            test_log(
                30,
                labels("distinct-log-attributes"),
                resource_attributes.clone(),
            ),
        ];
        write_wal(dir.path(), "logs", &originals);
        let (tx, index) = real_log_index(&dir.path().join("log-blocks"));
        let service = LogIngestionService::new(
            LogBlockConfig {
                data_dir: dir.path().join("log-blocks"),
                ..Default::default()
            },
            tx,
        );

        assert_eq!(
            replay_logs(dir.path(), &service, 100_000, &[])
                .await
                .unwrap(),
            (3, 0, 0)
        );

        let idx = index.read().await;
        assert_eq!(idx.total_blocks(), 1, "one block for the whole span");
        assert_eq!(idx.total_rows(), 3);
        let covered = idx.blocks[0].wal_range.unwrap();
        assert_eq!(covered.0, 0, "the span starts at the checkpoint origin");
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "logs").0,
            covered.1,
            "the checkpoint advances to the block's span end"
        );
    }

    /// Recovered spans land in one durable block at the exact WAL span of the
    /// frames, and the checkpoint advances to the last frame's end. The block is
    /// written by the recovery encoder, so no RED bridge or tail sampling runs.
    ///
    /// Attribute interning is not asserted: `ptr_eq` sharing exists only in
    /// memory and cannot survive a Parquet round trip.
    #[tokio::test]
    async fn replayed_spans_land_in_one_durable_block_at_the_exact_span() {
        let dir = tempfile::tempdir().unwrap();
        let shared = labels("shared-span-attributes");
        let event_attributes = labels("shared-event-attributes");
        let link_attributes = labels("shared-link-attributes");
        let originals = vec![
            test_span(
                10,
                shared.clone(),
                event_attributes.clone(),
                link_attributes.clone(),
            ),
            test_span(
                30,
                shared.clone(),
                event_attributes.clone(),
                link_attributes.clone(),
            ),
            test_span(
                50,
                labels("distinct-span-attributes"),
                event_attributes.clone(),
                link_attributes.clone(),
            ),
        ];
        write_wal(dir.path(), "traces", &originals);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "traces");
        let wal_bytes = |d: &std::path::Path| {
            parqtel_core::wal::segment_lengths(d)
                .unwrap()
                .iter()
                .map(|(_, len)| len)
                .sum::<u64>()
        };
        let bytes_before = wal_bytes(&wal_dir);
        let (seq, len) = *parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .unwrap();
        let last_end = (seq << 32) | (len + 1);

        let (tx, index) = real_log_index(&dir.path().join("trace-blocks"));
        let service = TraceIngestionService::new(
            BlockConfig {
                data_dir: dir.path().join("trace-blocks"),
                ..Default::default()
            },
            tx,
        );

        assert_eq!(
            replay_traces(dir.path(), &service, 1_000_000, &[])
                .await
                .unwrap(),
            (3, 0, 0)
        );
        {
            let idx = index.read().await;
            assert_eq!(idx.total_blocks(), 1, "three frames, one block");
            assert_eq!(idx.total_rows(), 3);
            assert_eq!(
                idx.blocks[0].wal_range,
                Some((0, last_end)),
                "the block covers the whole run"
            );
        }
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "traces").0,
            last_end,
            "the checkpoint advances to the last frame's end"
        );
        assert_eq!(wal_bytes(&wal_dir), bytes_before, "no WAL bytes appended");
        assert_eq!(
            replay_traces(dir.path(), &service, 1_000_000, &[])
                .await
                .unwrap(),
            (0, 3, 0)
        );
        assert_eq!(index.read().await.total_blocks(), 1, "no second block");
    }

    /// Restart fixture. Two identical observations are accepted, then the
    /// process dies before any block commits. Recovery must write them once,
    /// advance the checkpoint to the last frame's end, and leave WAL bytes
    /// unchanged. A second replay must add no block and no WAL bytes.
    ///
    /// Replay through live ingest would append fresh frames, so the byte check
    /// fails on that path.
    #[tokio::test]
    async fn restart_restores_identical_logs_once_and_keeps_wal_positions() {
        let dir = tempfile::tempdir().unwrap();
        let twin = labels("identical-observation");
        let resource = labels("identical-resource");
        let originals = vec![
            test_log(10, twin.clone(), resource.clone()),
            test_log(10, twin.clone(), resource.clone()),
        ];
        write_wal(dir.path(), "logs", &originals);
        let wal_dir = parqtel_core::wal::signal_dir(dir.path(), "logs");
        let wal_bytes = |d: &std::path::Path| {
            parqtel_core::wal::segment_lengths(d)
                .unwrap()
                .iter()
                .map(|(_, len)| len)
                .sum::<u64>()
        };
        let bytes_before = wal_bytes(&wal_dir);
        let last_end = parqtel_core::wal::segment_lengths(&wal_dir)
            .unwrap()
            .last()
            .map(|(seq, len)| (seq << 32) | (len + 1))
            .unwrap();

        let (tx, index) = real_log_index(&dir.path().join("log-blocks"));
        let service = LogIngestionService::new(
            LogBlockConfig {
                data_dir: dir.path().join("log-blocks"),
                ..Default::default()
            },
            tx,
        );

        assert_eq!(
            replay_logs(dir.path(), &service, 100_000, &[])
                .await
                .unwrap(),
            (2, 0, 0)
        );
        {
            let idx = index.read().await;
            assert_eq!(idx.total_blocks(), 1);
            assert_eq!(idx.total_rows(), 2, "both identical observations, once");
        }
        assert_eq!(
            wal_bytes(&wal_dir),
            bytes_before,
            "recovery must not append fresh WAL frames"
        );
        assert_eq!(
            parqtel_core::wal::read_commit(dir.path(), "logs").0,
            last_end,
            "the checkpoint must advance to the last frame's end"
        );

        // A second restart with nothing new must not add a block or WAL bytes.
        assert_eq!(
            replay_logs(dir.path(), &service, 100_000, &[])
                .await
                .unwrap(),
            (0, 2, 0),
            "every frame is now covered and skipped"
        );
        assert_eq!(index.read().await.total_blocks(), 1, "no second block");
        assert_eq!(wal_bytes(&wal_dir), bytes_before);
    }
    /// A bucket that records what it was given, so a test can tell an upload
    /// from a block that was already there.
    #[derive(Debug, Default)]
    struct FakeBucket {
        objects: std::sync::Mutex<std::collections::HashSet<std::path::PathBuf>>,
        uploads: std::sync::Mutex<Vec<std::path::PathBuf>>,
    }

    impl parqtel_core::storage::BlockStore for FakeBucket {
        fn open(&self, key: &std::path::Path) -> parqtel_core::Result<std::fs::File> {
            Err(parqtel_core::Error::Internal(format!(
                "no read path in this fake: {}",
                key.display()
            )))
        }

        fn delete(&self, key: &std::path::Path) -> parqtel_core::Result<bool> {
            Ok(self.objects.lock().unwrap().remove(key))
        }

        fn head(
            &self,
            key: &std::path::Path,
        ) -> parqtel_core::Result<Option<parqtel_core::storage::BlockObject>> {
            Ok(self.objects.lock().unwrap().contains(key).then(|| {
                parqtel_core::storage::BlockObject {
                    key: key.to_path_buf(),
                    size_bytes: 1,
                }
            }))
        }

        fn list(
            &self,
            _prefix: &std::path::Path,
        ) -> parqtel_core::Result<Vec<parqtel_core::storage::BlockObject>> {
            Ok(Vec::new())
        }

        fn publish(&self, key: &std::path::Path) -> parqtel_core::Result<()> {
            self.uploads.lock().unwrap().push(key.to_path_buf());
            self.objects.lock().unwrap().insert(key.to_path_buf());
            Ok(())
        }
    }

    fn block_at(
        path: &std::path::Path,
        wal_range: Option<(u64, u64)>,
    ) -> parqtel_core::BlockMetadata {
        parqtel_core::BlockMetadata {
            path: path.to_path_buf(),
            start_timestamp_ns: 0,
            end_timestamp_ns: 1,
            row_count: 1,
            size_bytes: 1,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            signal_type: Default::default(),
            wal_range,
            services: None,
            log_counts: None,
            source_crc: None,
        }
    }

    fn owned_manifest(
        config: &Config,
        path: &std::path::Path,
    ) -> parqtel_core::storage::CatalogManifest {
        let mut entry =
            parqtel_core::storage::CatalogBlock::from_metadata(&block_at(path, Some((0, 100))))
                .unwrap();
        entry.writer = Some(config.server.resolved_node_id());
        parqtel_core::storage::CatalogManifest {
            blocks: vec![entry],
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_missing_remote_block_does_not_become_recovery_coverage() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        let staged = data_dir.join("m_l0_1_2_staged.parquet");
        std::fs::write(&staged, b"block").unwrap();
        let mut index = parqtel_core::BlockIndex::new(&data_dir);
        index.add(block_at(&staged, Some((0, 100))));
        let index = Arc::new(tokio::sync::RwLock::new(index));

        let mut config = parqtel_core::Config::default();
        config.storage.data_dir = data_dir.clone();
        config.object_store.enabled = true;
        config.ingest.wal_enabled = true;
        let empty = Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(
            &data_dir,
        )));

        let bucket = Arc::new(FakeBucket::default());
        let unlisted = parqtel_core::storage::CatalogManifest::default();
        let spans = |manifest| {
            verified_recovery_spans(
                Some(manifest),
                &config,
                [
                    (&index, "metrics", &data_dir),
                    (&empty, "traces", &data_dir),
                    (&empty, "logs", &data_dir),
                ],
                bucket.clone(),
            )
        };
        // Listed, then gone: not something a crash before the upload does.
        let owned = owned_manifest(&config, &staged);
        let error = spans(&owned).await.unwrap_err();
        assert!(
            error.to_string().contains("is missing from the bucket"),
            "{error}"
        );
        assert!(staged.is_file());

        // Nor is one at or below the commit this writer published: it may
        // have been compacted away.
        let mut settled = parqtel_core::storage::CatalogManifest::default();
        settled
            .writer_commits
            .entry(config.server.resolved_node_id())
            .or_default()
            .insert("metrics".into(), 100);
        assert!(spans(&settled).await.is_err());
        // Nor when the WAL cannot rebuild it.
        assert!(spans(&unlisted).await.is_err());
        assert!(staged.is_file());
        write_wal(&data_dir, "metrics", &["frame"]);
        let wal_dir = parqtel_core::wal::signal_dir(&data_dir, "metrics");
        let (seq, len) = parqtel_core::wal::segment_lengths(&wal_dir).unwrap()[0];
        let end = parqtel_core::wal::FrameCursor::open(
            &wal_dir,
            seq,
            len,
            parqtel_core::wal::WalPosition::START,
        )
        .unwrap()
        .next_frame()
        .unwrap()
        .unwrap()
        .end;
        let mut index_guard = index.write().await;
        *index_guard = parqtel_core::BlockIndex::new(&data_dir);
        index_guard.add(block_at(&staged, Some((0, end.0))));
        drop(index_guard);

        // No entry and no object: the upload never happened, so the block is
        // set aside and its frames are left uncovered for the replay.
        let durable = spans(&unlisted).await.unwrap();
        assert!(durable.metrics.is_empty());
        assert!(index.read().await.blocks.is_empty());
        assert!(!staged.exists());
        let aside = data_dir.join("m_l0_1_2_staged.parquet.unpublished");
        assert!(aside.is_file());
        assert!(bucket.uploads.lock().unwrap().is_empty());

        // Kept until the WAL commit passes its range.
        super::delete_rebuilt(&durable.set_aside);
        assert!(aside.is_file(), "nothing was replayed");
        parqtel_core::wal::commit_position(&data_dir, "metrics", end).unwrap();
        super::delete_rebuilt(&durable.set_aside);
        assert!(!aside.exists());
    }

    /// A block the bucket already holds is a HEAD, not an upload: the retry
    /// after a crash that had uploaded but not committed must stay cheap.
    #[tokio::test]
    async fn a_block_the_bucket_already_holds_is_not_uploaded_again() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        let staged = data_dir.join("m_l0_1_2_staged.parquet");
        std::fs::write(&staged, b"block").unwrap();
        let mut index = parqtel_core::BlockIndex::new(&data_dir);
        index.add(block_at(&staged, Some((0, 100))));
        let index = Arc::new(tokio::sync::RwLock::new(index));

        let mut config = parqtel_core::Config::default();
        config.storage.data_dir = data_dir.clone();
        config.object_store.enabled = true;
        config.ingest.wal_enabled = true;
        let empty = Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(
            &data_dir,
        )));

        let bucket = Arc::new(FakeBucket::default());
        bucket.objects.lock().unwrap().insert(staged.clone());
        let durable = verified_recovery_spans(
            Some(&owned_manifest(&config, &staged)),
            &config,
            [
                (&index, "metrics", &data_dir),
                (&empty, "traces", &data_dir),
                (&empty, "logs", &data_dir),
            ],
            bucket.clone(),
        )
        .await
        .unwrap();
        assert_eq!(durable.metrics, vec![(0, 100)]);

        assert!(
            bucket.uploads.lock().unwrap().is_empty(),
            "an uploaded block must not be uploaded again"
        );

        // Uploaded, died before the catalog listing: no entry, object present.
        // Past the writer's published commit nothing retires a block, so an
        // absent entry means it was never published, and the catalog task
        // publishes it under its existing identity next. No second upload.
        let before_listing = parqtel_core::storage::CatalogManifest::default();
        let durable = verified_recovery_spans(
            Some(&before_listing),
            &config,
            [
                (&index, "metrics", &data_dir),
                (&empty, "traces", &data_dir),
                (&empty, "logs", &data_dir),
            ],
            bucket.clone(),
        )
        .await
        .unwrap();
        assert_eq!(durable.metrics, vec![(0, 100)]);
        assert!(bucket.uploads.lock().unwrap().is_empty());

        // An entry that names another writer is a real conflict.
        let mut foreign = owned_manifest(&config, &staged);
        foreign.blocks[0].writer = Some("foreign-writer".into());
        let error = verified_recovery_spans(
            Some(&foreign),
            &config,
            [
                (&index, "metrics", &data_dir),
                (&empty, "traces", &data_dir),
                (&empty, "logs", &data_dir),
            ],
            bucket.clone(),
        )
        .await
        .unwrap_err();
        assert!(error
            .to_string()
            .contains("cannot verify catalog ownership"));
    }

    #[test]
    fn a_block_ending_at_a_segment_rollover_can_be_rebuilt() {
        let dir = tempfile::tempdir().unwrap();
        let mut wal = parqtel_core::wal::WalWriter::open_with_segment_limit(
            dir.path(),
            "metrics",
            parqtel_core::wal::WalSyncMode::None,
            std::time::Duration::ZERO,
            1,
        )
        .unwrap();
        let frame = wal.append(&"frame").unwrap().0;
        let rolled = wal.position().0;
        assert_ne!(rolled, frame);
        let reached = |to| super::replayed_to(dir.path(), "metrics", to).unwrap();
        assert_eq!(reached(rolled), Some(frame));
        assert_eq!(reached(frame), Some(frame));
        assert_eq!(reached(frame + 1), None, "past the log");
    }

    /// Local mode has no bucket to consult, so the check must cost nothing.
    #[tokio::test]
    async fn a_local_deployment_never_contacts_a_bucket() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().to_path_buf();
        let staged = data_dir.join("m_l0_1_2_staged.parquet");
        std::fs::write(&staged, b"block").unwrap();
        let mut index = parqtel_core::BlockIndex::new(&data_dir);
        index.add(block_at(&staged, Some((0, 100))));
        let index = Arc::new(tokio::sync::RwLock::new(index));

        let mut config = parqtel_core::Config::default();
        config.storage.data_dir = data_dir.clone();
        config.ingest.wal_enabled = true;
        let empty = Arc::new(tokio::sync::RwLock::new(parqtel_core::BlockIndex::new(
            &data_dir,
        )));

        let bucket = Arc::new(FakeBucket::default());
        let durable = verified_recovery_spans(
            None,
            &config,
            [
                (&index, "metrics", &data_dir),
                (&empty, "traces", &data_dir),
                (&empty, "logs", &data_dir),
            ],
            bucket.clone(),
        )
        .await
        .unwrap();
        assert_eq!(durable.metrics, vec![(0, 100)]);

        assert!(bucket.uploads.lock().unwrap().is_empty());
        assert!(bucket.objects.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_cached_or_absent_local_block_does_not_become_recovery_coverage() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path();
        let cache_dir = data_dir.join("cache");
        std::fs::create_dir_all(&cache_dir).unwrap();
        let cached = cache_dir.join("m_cached.parquet");
        std::fs::write(&cached, b"block").unwrap();
        let missing = data_dir.join("m_missing.parquet");
        let mut config = Config::default();
        config.storage.data_dir = data_dir.to_path_buf();
        config.object_store.enabled = true;
        config.ingest.wal_enabled = true;
        let empty = IndexRef::new(BlockIndex::new(data_dir));
        let bucket = Arc::new(FakeBucket::default());
        for path in [&cached, &missing] {
            let mut index = BlockIndex::new(data_dir);
            index.add(block_at(path, Some((0, 100))));
            let index = IndexRef::new(index);
            bucket.objects.lock().unwrap().insert(path.clone());
            let error = verified_recovery_spans(
                None,
                &config,
                [
                    (&index, "metrics", data_dir),
                    (&empty, "traces", data_dir),
                    (&empty, "logs", data_dir),
                ],
                bucket.clone(),
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("cannot verify provenance"));
        }
        assert!(bucket.uploads.lock().unwrap().is_empty());
    }
}
