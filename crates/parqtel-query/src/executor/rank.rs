//! BM25-ranked log search, scored exhaustively over the matching range.
//!
//! The corpus is every record in the range that meets the query's field
//! clauses. A first pass measures it, a second scores each full match against
//! those figures, so the result does not depend on how records are split into
//! blocks or shards.

// shortcut: two passes, so cost grows with the blocks that may hold a word. The
// optional word index answers whole-word queries without reading rows; its
// results must equal the scan's.

use super::QueryExecutor;
use crate::logql::{PreparedLogQuery, SearchQuery};
use crate::models::LogQueryResult;
use parqtel_core::models::storage::BlockMetadata;
use parqtel_core::storage::scanner::{check_cancelled, Count};
use parqtel_core::storage::term_index::TermIndex;
use parqtel_core::storage::{LogColumnPrefilter, LogRowFilter};
use parqtel_core::storage::{LogParts, LogScan};
use parqtel_core::{Error, LogRecord, Result, Scanner};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Instant;

const K1: f64 = 1.2;
const B: f64 = 0.75;

#[derive(Default)]
struct Corpus {
    docs: u64,
    words: u64,
    /// Documents containing each term.
    containing: Vec<u64>,
}

/// Ordered worst first, so the heap drops it: lowest score, then oldest, then by
/// content, so that the same records win whatever order they were read in.
struct Hit(f64, LogRecord);

impl Ord for Hit {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .0
            .total_cmp(&self.0)
            .then(other.1.timestamp_ns.cmp(&self.1.timestamp_ns))
            .then_with(|| {
                (&self.1.body, self.1.trace_id, self.1.span_id).cmp(&(
                    &other.1.body,
                    other.1.trace_id,
                    other.1.span_id,
                ))
            })
    }
}
impl PartialOrd for Hit {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Hit {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Hit {}

/// Cuts `best`, sorted best first, to `limit`, keeping every entry that ties
/// with the last on score and timestamp: only its record can order those.
fn keep_ties<T>(best: &mut Vec<T>, limit: usize, key: impl Fn(&T) -> (f64, i64)) {
    // shortcut: past this many ties the choice among them is arbitrary.
    const MAX_TIES: usize = 10_000;
    let Some(last) = limit.checked_sub(1).and_then(|at| best.get(at)).map(&key) else {
        best.truncate(limit);
        return;
    };
    let ties = best[limit..].iter().take_while(|c| key(c) == last);
    let ties = ties.take(MAX_TIES).count();
    best.truncate(limit + ties);
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn bm25(counts: impl Iterator<Item = f64>, idf: &[f64], length: f64, average: f64) -> f64 {
    let norm = K1 * (1.0 - B + B * length / average.max(1.0));
    counts
        .zip(idf)
        // In this form every step is monotone under rounding, so more
        // occurrences or a shorter row never score lower: see `Bound`.
        .map(|(tf, idf)| idf * (K1 + 1.0) / (1.0 + norm / tf))
        .sum()
}

/// The terms of a query a word index can answer.
struct Words {
    /// Terms every match contains, each scored.
    wanted: Arc<Vec<String>>,
    excluded: Vec<String>,
    /// Proximity conditions: words, slop, and whether it must not hold.
    near: Vec<(Vec<String>, u32, bool)>,
}

/// How often each row of the block contains `needle`. A phrase reads the bodies
/// of the rows the index cannot rule out.
// shortcut: a phrase is read once to measure and once to score.
fn frequencies(block: &BlockMetadata, index: &TermIndex, needle: &str) -> Result<Vec<u32>> {
    if !needle.contains(char::is_whitespace) {
        return index.occurrences(needle);
    }
    let rows = index.phrase_candidates(needle)?;
    let mut out = vec![0; index.timestamps.len()];
    if !rows.is_empty() {
        let counts = Scanner::count_in_bodies(block, &rows, needle)?;
        for (row, count) in rows.iter().zip(counts) {
            out[*row as usize] = count;
        }
    }
    Ok(out)
}

/// The index of a block wholly inside the range that agrees with its rows.
fn usable(block: &BlockMetadata, start_ns: i64, end_ns: i64) -> Option<TermIndex> {
    let inside = block.start_timestamp_ns >= start_ns && block.end_timestamp_ns <= end_ns;
    inside
        .then(|| TermIndex::load(&block.path, block.source(), block.row_count))
        .flatten()
}

/// A block's matching rows, and how often each row holds each wanted term.
fn matches(
    block: &BlockMetadata,
    index: &TermIndex,
    words: &Words,
) -> Result<(Vec<Vec<u32>>, Vec<usize>)> {
    let read = |terms: &[String]| {
        terms
            .iter()
            .map(|w| frequencies(block, index, w))
            .collect::<Result<Vec<_>>>()
    };
    let wanted = read(&words.wanted)?;
    let excluded = read(&words.excluded)?;
    let near = words
        .near
        .iter()
        .map(|(w, slop, negate)| Ok((index.near(w, *slop)?, *negate)))
        .collect::<Result<Vec<_>>>()?;
    let rows = (0..index.timestamps.len())
        .filter(|&row| {
            wanted.iter().all(|w| w[row] != 0)
                && excluded.iter().all(|w| w[row] == 0)
                && near.iter().all(|(holds, negate)| holds[row] != *negate)
        })
        .collect();
    Ok((wanted, rows))
}

/// What the first pass learns of a block's matches: enough to say how high any of
/// them can score.
#[derive(Clone)]
struct Bound {
    matched: usize,
    /// The most a matching row holds of each wanted term.
    most: Vec<u32>,
    /// The fewest words of a matching row.
    shortest: u32,
}

impl Bound {
    /// A score no match of the block exceeds: [`bm25`] rises with how often a
    /// row holds a term and falls with the row's length.
    fn score(&self, idf: &[f64], average: f64) -> f64 {
        let most = self.most.iter().map(|&n| f64::from(n));
        bm25(most, idf, f64::from(self.shortest), average)
    }
}

/// Adds the indexed blocks to the corpus and separates them from the rest.
fn measure_indexed(
    blocks: Vec<BlockMetadata>,
    start_ns: i64,
    end_ns: i64,
    words: &Words,
    corpus: &Mutex<Corpus>,
) -> Result<(Vec<BlockMetadata>, Vec<Bound>, Vec<BlockMetadata>)> {
    let (mut indexed, mut bounds, mut others) = (Vec::new(), Vec::new(), Vec::new());
    for block in blocks {
        check_cancelled()?;
        let Some(index) = usable(&block, start_ns, end_ns) else {
            parqtel_core::storage::scanner::count(Count::NoWordIndex, 1);
            others.push(block);
            continue;
        };
        let (wanted, rows) = matches(&block, &index, words)?;
        let containing: Vec<u64> = wanted
            .iter()
            .map(|found| found.iter().filter(|n| **n > 0).count() as u64)
            .collect();
        bounds.push(Bound {
            matched: rows.len(),
            most: wanted
                .iter()
                .map(|found| rows.iter().map(|&r| found[r]).max().unwrap_or(0))
                .collect(),
            shortest: rows.iter().map(|&r| index.lengths[r]).min().unwrap_or(0),
        });
        let mut corpus = lock(corpus);
        corpus.docs += index.lengths.len() as u64;
        corpus.words += index.lengths.iter().map(|&n| u64::from(n)).sum::<u64>();
        for (seen, more) in corpus.containing.iter_mut().zip(containing) {
            *seen += more;
        }
        indexed.push(block);
    }
    Ok((indexed, bounds, others))
}

/// Score, timestamp and, unless its record is already read, block and row.
type Candidate = (f64, i64, Option<(usize, u64)>);

/// Score, timestamp, block and row of a match in an indexed block.
type Ranked = (f64, i64, usize, u64);

/// The best `limit` matches of the indexed blocks, and how many blocks could not
/// hold one and so were not loaded again.
fn rank_indexed(
    blocks: &[BlockMetadata],
    bounds: &[Bound],
    words: &Words,
    average: f64,
    idf: &[f64],
    limit: usize,
) -> Result<(usize, Vec<Ranked>)> {
    let ceilings: Vec<f64> = bounds.iter().map(|b| b.score(idf, average)).collect();
    let mut order: Vec<usize> = (0..blocks.len())
        .filter(|&n| bounds[n].matched > 0)
        .collect();
    // The best a block can hold: its ceiling at its newest instant.
    let ceiling = |n: usize| (ceilings[n], blocks[n].end_timestamp_ns);
    let above = |a: (f64, i64), b: (f64, i64)| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1));
    order.sort_by(|&a, &b| above(ceiling(b), ceiling(a)));
    let mut read = 0;
    let mut best: Vec<Ranked> = Vec::new();
    for &number in &order {
        check_cancelled()?;
        // Later blocks are no better, and one that only ties is still read.
        let last = limit.checked_sub(1).and_then(|at| best.get(at));
        if last.is_some_and(|last| above(ceiling(number), (last.0, last.1)).is_lt()) {
            break;
        }
        read += 1;
        let block = &blocks[number];
        let Some(index) = TermIndex::load(&block.path, block.source(), block.row_count) else {
            return Err(Error::SourceChanged(format!(
                "block {:?} changed while being searched",
                block.path
            )));
        };
        let (wanted, rows) = matches(block, &index, words)?;
        for row in rows {
            let counts = wanted.iter().map(|w| f64::from(w[row]));
            let score = bm25(counts, idf, f64::from(index.lengths[row]), average);
            best.push((score, index.timestamps[row], number, row as u64));
        }
        best.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1)));
        keep_ties(&mut best, limit, |c| (c.0, c.1));
    }
    Ok((blocks.len() - read, best))
}

/// Sets aside the blocks wholly inside the range that hold no word of `terms`:
/// they add only their records and words to the corpus.
///
/// The scan reads at most `limit` of the others, the newest. A block set aside
/// that is older than all of those is outside what was searched, so it does not
/// count either.
fn split(
    blocks: Vec<BlockMetadata>,
    start_ns: i64,
    end_ns: i64,
    terms: &[String],
    limit: usize,
) -> Result<(Vec<BlockMetadata>, (u64, u64))> {
    let mut read = Vec::new();
    // Records and words of a set-aside block, and how many are read before it.
    let mut aside = Vec::new();
    for block in blocks {
        check_cancelled()?;
        let inside = block.start_timestamp_ns >= start_ns && block.end_timestamp_ns <= end_ns;
        let counted = inside
            .then(|| {
                parqtel_core::storage::block_filter::without_words(
                    &block.path,
                    block.source(),
                    terms,
                )
            })
            .flatten();
        match counted {
            Some(counts) => aside.push((read.len(), counts)),
            None => read.push(block),
        }
    }
    let dropped = read.len().saturating_sub(limit);
    let totals = aside
        .into_iter()
        .filter(|(before, _)| dropped == 0 || *before > dropped)
        .fold((0, 0), |(docs, words), (_, (d, w))| (docs + d, words + w));
    Ok((read, totals))
}

impl QueryExecutor {
    /// The `limit` best matches of an AND query by BM25 over its body terms,
    /// and the score of each.
    ///
    /// # Errors
    /// [`Error::Validation`] when the query has no plain term or phrase to rank.
    pub async fn ranked_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        query: &str,
        limit: usize,
    ) -> Result<(LogQueryResult, Vec<f64>)> {
        match self.ranked_once(start_ns, end_ns, query, limit).await {
            // Compaction or retention removed a block between the passes.
            Err(Error::SourceChanged(_)) => self.ranked_once(start_ns, end_ns, query, limit).await,
            done => done,
        }
    }

    async fn ranked_once(
        &self,
        start_ns: i64,
        end_ns: i64,
        query: &str,
        limit: usize,
    ) -> Result<(LogQueryResult, Vec<f64>)> {
        let started = Instant::now();
        let parsed = crate::logql::parse_search(query);
        parsed.check_patterns()?;
        let fold = parqtel_core::text::fold_case;
        // A proximity term is ranked by its words.
        let near_words = |text: &str| -> Vec<String> {
            fold(text).split_whitespace().map(String::from).collect()
        };
        let terms: Arc<Vec<String>> = Arc::new(
            parsed
                .terms
                .iter()
                .filter(|t| !t.negate && !t.wildcard)
                .flat_map(|t| match t.slop {
                    Some(_) => near_words(&t.text),
                    None => vec![fold(&t.text)],
                })
                .filter(|t| !t.is_empty())
                .collect(),
        );
        if terms.is_empty() {
            return Err(Error::Validation(
                "order=score needs a word or phrase in query".into(),
            ));
        }
        let full = Arc::new(PreparedLogQuery::new(&parsed));
        // Without field clauses or wildcards a block's word index can answer.
        let words = (parsed.clauses.is_empty()
            && parsed.trees.is_empty()
            && parsed
                .terms
                .iter()
                .all(|t| !t.wildcard && !t.text.trim().is_empty()))
        .then(|| {
            let plain = parsed.terms.iter().filter(|t| t.slop.is_none());
            Words {
                wanted: terms.clone(),
                excluded: plain.filter(|t| t.negate).map(|t| fold(&t.text)).collect(),
                near: parsed
                    .terms
                    .iter()
                    .filter_map(|t| Some((near_words(&t.text), t.slop?, t.negate)))
                    .collect(),
            }
        })
        .map(Arc::new);
        let clauses = Arc::new(PreparedLogQuery::new(&SearchQuery {
            clauses: parsed.clauses,
            terms: Vec::new(),
            trees: parsed.trees,
        }));
        // Only the clauses may reject a row early, and every other row must
        // reach the closure that counts it.
        let mut prefilter = clauses.column_prefilter_without_extra();
        prefilter.exact = false;
        prefilter.exact_with_lists = false;

        let corpus = Arc::new(Mutex::new(Corpus {
            containing: vec![0; terms.len()],
            ..Default::default()
        }));
        let measure: LogRowFilter = {
            let (corpus, clauses, terms) = (corpus.clone(), clauses.clone(), terms.clone());
            Arc::new(move |log| {
                if clauses.matches(log, &HashMap::new()) {
                    let body = parqtel_core::text::fold_case(&log.body);
                    let words = body.split_whitespace().count() as u64;
                    let mut corpus = lock(&corpus);
                    corpus.docs += 1;
                    corpus.words += words;
                    for (seen, term) in corpus.containing.iter_mut().zip(terms.iter()) {
                        *seen += u64::from(body.contains(term.as_str()));
                    }
                }
                false
            })
        };
        let unflushed;
        let (blocks, elsewhere) = {
            // Unflushed rows are read once, and here: a later read would miss
            // rows a flush moved into a block this list does not have.
            // shortcut: copies every buffered record the clauses allow.
            let (all, live) = self
                .logs_snapshot(start_ns, end_ns, usize::MAX, true, |log| {
                    clauses.matches(log, &HashMap::new())
                })
                .await;
            unflushed = live.logs;
            // Field clauses decide which records count, so only a block's rows
            // can answer then.
            if clauses.is_empty() {
                let terms = terms.clone();
                let limit = parqtel_core::Scanner::max_scan_blocks();
                tokio::task::spawn_blocking(parqtel_core::storage::scanner::carry_cancel(
                    move || split(all, start_ns, end_ns, &terms, limit),
                ))
                .await
                .map_err(|e| Error::Internal(e.to_string()))??
            } else {
                (all, (0, 0))
            }
        };
        // The cap covers indexed and scanned blocks alike.
        let dropped = if clauses.is_empty() {
            blocks
                .len()
                .saturating_sub(parqtel_core::Scanner::max_scan_blocks())
        } else {
            0
        };
        let mut blocks = blocks;
        blocks.drain(..dropped);
        let (indexed, bounds, blocks) = match &words {
            Some(words) => {
                let (words, corpus) = (words.clone(), corpus.clone());
                let slot = Scanner::scan_slot().await?;
                tokio::task::spawn_blocking(move || {
                    let _slot = slot.enter();
                    measure_indexed(blocks, start_ns, end_ns, &words, &corpus)
                })
                .await
                .map_err(|e| Error::Internal(e.to_string()))??
            }
            None => {
                let unsupported = blocks.len() as u64;
                parqtel_core::storage::scanner::count(
                    Count::WordIndexUnsupportedQuery,
                    unsupported,
                );
                (Vec::new(), Vec::new(), blocks)
            }
        };
        {
            let mut corpus = lock(&corpus);
            corpus.docs += elsewhere.0;
            corpus.words += elsewhere.1;
        }
        self.visit_logs(
            start_ns,
            end_ns,
            &unflushed,
            blocks.clone(),
            measure,
            prefilter.clone(),
        )
        .await?;

        let (docs, average, idf) = {
            let corpus = lock(&corpus);
            let docs = corpus.docs as f64;
            let idf: Vec<f64> = corpus
                .containing
                .iter()
                .map(|&n| (1.0 + (docs - n as f64 + 0.5) / (n as f64 + 0.5)).ln())
                .collect();
            (corpus.docs, corpus.words as f64 / docs.max(1.0), idf)
        };
        let best = Arc::new(Mutex::new((0usize, BinaryHeap::<Hit>::new())));
        let score: LogRowFilter = {
            let (best, terms, idf) = (best.clone(), terms.clone(), idf.clone());
            Arc::new(move |log| {
                if full.matches(log, &HashMap::new()) {
                    let body = parqtel_core::text::fold_case(&log.body);
                    let length = body.split_whitespace().count() as f64;
                    let counts = terms
                        .iter()
                        .map(|t| body.matches(t.as_str()).count() as f64);
                    let score = bm25(counts, &idf, length, average);
                    let hit = Hit(score, log.clone());
                    let mut best = lock(&best);
                    best.0 += 1;
                    best.1.push(hit);
                    if best.1.len() > limit {
                        best.1.pop();
                    }
                }
                false
            })
        };
        let mut stats = if docs == 0 {
            Default::default()
        } else {
            self.visit_logs(start_ns, end_ns, &unflushed, blocks, score, prefilter)
                .await?
        };
        stats.truncated_blocks += dropped;
        stats.cost.indexed_blocks = indexed.len() as u64;
        let (mut matched, mut hits) = std::mem::take(&mut *lock(&best));

        // Rows of indexed blocks are read only once they are among the best.
        if let (Some(words), false) = (words, indexed.is_empty()) {
            let slot = Scanner::scan_slot().await?;
            matched += bounds.iter().map(|b| b.matched).sum::<usize>();
            let (skipped, top, indexed) = tokio::task::spawn_blocking(move || {
                let _slot = slot.enter();
                rank_indexed(&indexed, &bounds, &words, average, &idf, limit)
                    .map(|(skipped, top)| (skipped, top, indexed))
            })
            .await
            .map_err(|e| Error::Internal(e.to_string()))??;
            stats.cost.bound_skipped_blocks = skipped as u64;
            let mut candidates: Vec<Candidate> = top
                .into_iter()
                .map(|(score, ts, block, row)| (score, ts, Some((block, row))))
                .collect();
            let mut read: Vec<Hit> = std::mem::take(&mut hits).into_vec();
            candidates.extend(read.iter().map(|h| (h.0, h.1.timestamp_ns, None)));
            candidates.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(&a.1)));
            keep_ties(&mut candidates, limit, |c| (c.0, c.1));
            let mut wanted: BTreeMap<usize, Vec<(u64, f64)>> = BTreeMap::new();
            for (score, _, at) in &candidates {
                if let Some((block, row)) = at {
                    wanted.entry(*block).or_default().push((*row, *score));
                }
            }
            for (block, mut rows) in wanted {
                rows.sort_unstable_by_key(|r| r.0);
                let numbers = rows.iter().map(|r| r.0).collect();
                let records = Scanner::read_log_rows(indexed[block].clone(), numbers).await?;
                for (record, (_, score)) in records.into_iter().zip(rows) {
                    read.push(Hit(score, record));
                }
            }
            read.sort();
            read.truncate(limit);
            hits = read.into();
        }
        let (scores, logs) = hits
            .into_sorted_vec()
            .into_iter()
            .map(|h| (h.0, h.1))
            .unzip();
        Ok((
            LogQueryResult {
                logs,
                execution_time: started.elapsed(),
                total_logs_count: matched,
                volume_summary: Vec::new(),
                scanned_blocks: stats.scanned_blocks,
                truncated_blocks: stats.truncated_blocks,
                cost: stats.cost,
            },
            scores,
        ))
    }

    /// Passes the `unflushed` rows, and every stored row the prefilter allows,
    /// to `visit`.
    async fn visit_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        unflushed: &[parqtel_core::LogRecord],
        blocks: Vec<BlockMetadata>,
        visit: LogRowFilter,
        prefilter: LogColumnPrefilter,
    ) -> Result<parqtel_core::storage::LogScanStats> {
        for log in unflushed {
            visit(log);
        }
        let (_, stats) = Scanner::scan_logs_counted_prefiltered(
            blocks,
            LogScan {
                start_ns,
                end_ns,
                limit: 0,
                signal: LogParts {
                    keep_newest: true,
                    filter: Some(visit),
                    prefilter: Some(prefilter),
                    project: None,
                },
            },
        )
        .await?;
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use parqtel_core::storage::scanner::{cancel_on_drop, carry_cancel};
    use parqtel_core::storage::LogIndexBuilder;

    #[test]
    fn a_cut_keeps_the_whole_tie() {
        let mut best = vec![(2.0, 9), (1.0, 5), (1.0, 5), (1.0, 5), (1.0, 4)];
        keep_ties(&mut best, 2, |c| *c);
        assert_eq!(best, [(2.0, 9), (1.0, 5), (1.0, 5), (1.0, 5)]);
        keep_ties(&mut best, 1, |c| *c);
        assert_eq!(best, [(2.0, 9)]);
    }

    #[test]
    fn blocks_older_than_the_searched_window_leave_the_corpus() {
        let dir = tempfile::tempdir().unwrap();
        let block = |name: &str, at: i64, body: &str| {
            let path = dir.path().join(name);
            let mut builder = LogIndexBuilder::new();
            builder.push_row(at, 9, body, &Default::default(), &Default::default());
            let source = parqtel_core::storage::block_filter::Source { size: 0, crc: None };
            parqtel_core::storage::block_filter::write(
                &path,
                source,
                &builder.finish().block_filter,
            );
            BlockMetadata {
                path,
                start_timestamp_ns: at,
                end_timestamp_ns: at,
                row_count: 1,
                size_bytes: 0,
                metric_names: Default::default(),
                label_names: Default::default(),
                label_values: Default::default(),
                signal_type: parqtel_core::models::storage::SignalType::Logs,
                wal_range: None,
                services: None,
                log_counts: None,
                source_crc: None,
            }
        };
        let blocks = vec![
            block("a", 1, "nothing here"),
            block("b", 2, "timeout"),
            block("c", 3, "one two three"),
            block("d", 4, "timeout"),
        ];
        let terms = vec!["timeout".to_string()];
        // Both matching blocks are read, so every other block counts.
        let (read, corpus) = split(blocks.clone(), 0, 10, &terms, 2).unwrap();
        assert_eq!((read.len(), corpus), (2, (2, 5)));
        // Only the newest is, so what lies before it does not.
        let (_, corpus) = split(blocks, 0, 10, &terms, 1).unwrap();
        assert_eq!(corpus, (0, 0));
    }

    /// Skipping by ceiling returns what scoring every row does.
    #[test]
    fn block_ceilings_never_change_the_best() {
        parqtel_core::storage::term_index::enable();
        let dir = tempfile::tempdir().unwrap();
        let mut seed = 7u64;
        let mut next = move |n: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) % n
        };
        let blocks: Vec<BlockMetadata> = (0..40)
            .map(|i| {
                let path = dir.path().join(format!("{i}"));
                let mut builder = LogIndexBuilder::new();
                // Blocks differ in how many terms and filler words rows hold,
                // and some repeat one line, so scores tie.
                let (repeats, filler) = (1 + next(3), next(6));
                for row in 0..30 {
                    let mut body = "timeout ".repeat(1 + next(repeats) as usize);
                    body.push_str(&"word ".repeat(filler as usize));
                    let at = i * 100 + row;
                    builder.push_row(at, 9, &body, &Default::default(), &Default::default());
                }
                let source = parqtel_core::storage::block_filter::Source { size: 0, crc: None };
                parqtel_core::storage::block_filter::write_log(&path, source, &builder.finish());
                BlockMetadata {
                    path,
                    start_timestamp_ns: i * 100,
                    end_timestamp_ns: i * 100 + 29,
                    row_count: 30,
                    size_bytes: 0,
                    metric_names: Default::default(),
                    label_names: Default::default(),
                    label_values: Default::default(),
                    signal_type: parqtel_core::models::storage::SignalType::Logs,
                    wal_range: None,
                    services: None,
                    log_counts: None,
                    source_crc: None,
                }
            })
            .collect();
        let words = Words {
            wanted: Arc::new(vec!["timeout".into()]),
            excluded: Vec::new(),
            near: Vec::new(),
        };
        let corpus = Mutex::new(Corpus {
            containing: vec![0],
            ..Default::default()
        });
        let (indexed, bounds, others) =
            measure_indexed(blocks, 0, i64::MAX, &words, &corpus).unwrap();
        assert!(others.is_empty());
        let average = {
            let corpus = lock(&corpus);
            corpus.words as f64 / corpus.docs as f64
        };
        let mut skipped_any = false;
        for limit in [1, 3, 10, 50, 200, 5_000] {
            let run = |bounds: &[Bound]| {
                rank_indexed(&indexed, bounds, &words, average, &[0.3], limit).unwrap()
            };
            // Ceilings no block can fall below: everything is read.
            let open = Bound {
                matched: 1,
                most: vec![u32::MAX],
                shortest: 0,
            };
            let (none, every) = run(&vec![open; indexed.len()]);
            let (skipped, best) = run(&bounds);
            assert_eq!(none, 0, "limit {limit}");
            assert_eq!(best, every, "limit {limit}");
            skipped_any |= skipped > 0;
        }
        assert!(skipped_any);
    }

    /// `explain` says why ranked search scanned blocks instead of using words.
    #[tokio::test]
    async fn a_block_without_a_word_index_is_reported() {
        use parqtel_core::storage::scanner::{query_cost, Count};
        let block = BlockMetadata {
            path: "no-such-block".into(),
            start_timestamp_ns: 1,
            end_timestamp_ns: 1,
            row_count: 1,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            services: Default::default(),
            signal_type: parqtel_core::models::storage::SignalType::Logs,
            wal_range: None,
            log_counts: None,
            source_crc: None,
        };
        let words = Words {
            wanted: Arc::new(vec!["x".into()]),
            excluded: Vec::new(),
            near: Vec::new(),
        };
        let cost = cancel_on_drop(async {
            let measure = carry_cancel(move || {
                measure_indexed(vec![block], 0, 2, &words, &Mutex::new(Corpus::default()))
            });
            assert_eq!(measure().unwrap().2.len(), 1);
            parqtel_core::storage::scanner::count(Count::WordIndexUnsupportedQuery, 2);
            query_cost().unwrap()
        })
        .await;
        assert_eq!(cost.fallbacks.no_word_index, 1);
        assert_eq!(cost.fallbacks.word_index_unsupported_query, 2);
    }

    /// Both passes over the word index stop once their query is gone.
    #[tokio::test]
    async fn a_dropped_query_stops_ranked_scoring() {
        let block = BlockMetadata {
            path: "no-such-block".into(),
            start_timestamp_ns: 1,
            end_timestamp_ns: 1,
            row_count: 1,
            size_bytes: 0,
            metric_names: Default::default(),
            label_names: Default::default(),
            label_values: Default::default(),
            services: Default::default(),
            signal_type: parqtel_core::models::storage::SignalType::Logs,
            wal_range: None,
            log_counts: None,
            source_crc: None,
        };
        // The flag is set as soon as this scope ends, as on a deadline.
        let (measure, rank) = cancel_on_drop(async {
            let words = Words {
                wanted: Arc::new(vec!["x".into()]),
                excluded: Vec::new(),
                near: Vec::new(),
            };
            let blocks = vec![block.clone()];
            let measure = carry_cancel(move || {
                measure_indexed(blocks, 0, 2, &words, &Mutex::new(Corpus::default()))
            });
            let blocks = vec![block.clone()];
            let words = Words {
                wanted: Arc::new(vec!["x".into()]),
                excluded: Vec::new(),
                near: Vec::new(),
            };
            let bound = Bound {
                matched: 1,
                most: vec![1],
                shortest: 1,
            };
            let rank =
                carry_cancel(move || rank_indexed(&blocks, &[bound], &words, 1.0, &[1.0], 1));
            (measure, rank)
        })
        .await;
        for error in [measure().err(), rank().err()] {
            assert!(error.unwrap().to_string().contains("query cancelled"));
        }
    }
}
