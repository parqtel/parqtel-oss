//! BM25-ranked log search, scored exhaustively over the matching range.
//!
//! The corpus is every record in the range that meets the query's field
//! clauses. A first pass measures it, a second scores each full match against
//! those figures, so the result does not depend on how records are split into
//! blocks or shards.

// shortcut: two passes and no postings, so cost grows with the blocks that may
// hold a word. A positional index replaces this; its results must equal these.

use super::QueryExecutor;
use crate::logql::{PreparedLogQuery, SearchQuery};
use crate::models::LogQueryResult;
use parqtel_core::models::storage::BlockMetadata;
use parqtel_core::storage::{LogColumnPrefilter, LogRowFilter};
use parqtel_core::{Error, LogRecord, Result, Scanner};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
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

/// Ordered worst first, so the heap drops it: lowest score, then oldest.
struct Hit(f64, LogRecord);

impl Ord for Hit {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .0
            .total_cmp(&self.0)
            .then(other.1.timestamp_ns.cmp(&self.1.timestamp_ns))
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

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// Sets aside the blocks wholly inside the range that hold no word of `terms`:
/// they add only their records and words to the corpus.
fn split(
    blocks: Vec<BlockMetadata>,
    start_ns: i64,
    end_ns: i64,
    terms: &[String],
) -> (Vec<BlockMetadata>, (u64, u64)) {
    let (mut docs, mut words) = (0, 0);
    let read = blocks
        .into_iter()
        .filter(|b| {
            let inside = b.start_timestamp_ns >= start_ns && b.end_timestamp_ns <= end_ns;
            let counted = inside
                .then(|| parqtel_core::storage::block_filter::without_words(&b.path, terms))
                .flatten();
            if let Some((records, body_words)) = counted {
                docs += records;
                words += body_words;
            }
            counted.is_none()
        })
        .collect();
    (read, (docs, words))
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
        let started = Instant::now();
        let parsed = crate::logql::parse_search(query);
        let terms: Arc<Vec<String>> = Arc::new(
            parsed
                .terms
                .iter()
                .filter(|t| !t.negate && !t.wildcard)
                .map(|t| parqtel_core::text::fold_case(&t.text))
                .filter(|t| !t.is_empty())
                .collect(),
        );
        if terms.is_empty() {
            return Err(Error::Validation(
                "order=score needs a word or phrase in query".into(),
            ));
        }
        let full = Arc::new(PreparedLogQuery::new(&parsed));
        let clauses = Arc::new(PreparedLogQuery::new(&SearchQuery {
            clauses: parsed.clauses,
            terms: Vec::new(),
        }));
        // Only the clauses may reject a row early, and every other row must
        // reach the closure that counts it.
        let mut prefilter = clauses.column_prefilter_without_extra();
        prefilter.exact = false;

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
        let (blocks, elsewhere) = {
            let all = {
                let idx = self.log_index.read().await;
                idx.query(start_ns, end_ns, None)
            };
            // Field clauses decide which records count, so only a block's rows
            // can answer then.
            if clauses.is_empty() {
                let terms = terms.clone();
                tokio::task::spawn_blocking(move || split(all, start_ns, end_ns, &terms))
                    .await
                    .map_err(|e| Error::Internal(e.to_string()))?
            } else {
                (all, (0, 0))
            }
        };
        {
            let mut corpus = lock(&corpus);
            corpus.docs += elsewhere.0;
            corpus.words += elsewhere.1;
        }
        self.visit_logs(start_ns, end_ns, blocks.clone(), measure, prefilter.clone())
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
            let (best, terms) = (best.clone(), terms.clone());
            Arc::new(move |log| {
                if full.matches(log, &HashMap::new()) {
                    let body = parqtel_core::text::fold_case(&log.body);
                    let length = body.split_whitespace().count() as f64;
                    let norm = K1 * (1.0 - B + B * length / average.max(1.0));
                    let score = terms
                        .iter()
                        .zip(&idf)
                        .map(|(term, idf)| {
                            let tf = body.matches(term.as_str()).count() as f64;
                            idf * tf * (K1 + 1.0) / (tf + norm)
                        })
                        .sum();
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
        let stats = if docs == 0 {
            Default::default()
        } else {
            self.visit_logs(start_ns, end_ns, blocks, score, prefilter)
                .await?
        };
        let (matched, hits) = std::mem::take(&mut *lock(&best));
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

    /// Passes every buffered and stored row the prefilter allows to `visit`.
    async fn visit_logs(
        &self,
        start_ns: i64,
        end_ns: i64,
        blocks: Vec<BlockMetadata>,
        visit: LogRowFilter,
        prefilter: LogColumnPrefilter,
    ) -> Result<parqtel_core::storage::LogScanStats> {
        self.live_logs(start_ns, end_ns, 0, true, |log| visit(log))
            .await;
        let (_, stats) = Scanner::scan_logs_counted_prefiltered(
            blocks,
            start_ns,
            end_ns,
            0,
            true,
            Some(visit),
            Some(prefilter),
        )
        .await?;
        Ok(stats)
    }
}
