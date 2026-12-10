use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::sync::RwLock;
use tokio::time::{interval, Duration};
use tracing::{error, info};

use crate::config::RulerConfig;
use crate::rule::RuleRegistry;

use super::evaluator::RulerEvaluator;

/// An evaluation whose output the sink refused part-way. The next attempt
/// reuses `eval_ts` and resumes at `next_rule`, so rules that already wrote are
/// not written again while the failing one is retried.
#[derive(Debug, Clone)]
struct PendingEval {
    eval_ts: i64,
    next_rule: usize,
    /// The rule's name, to notice that the group changed before the retry.
    record: String,
}

/// Schedules recording rule evaluations at their configured intervals.
///
/// A group's `last_eval` advances only when the whole group was accepted by the
/// sink. Delivery is at-least-once: a crash after a rule's output was accepted
/// but before progress is saved evaluates the interval again on restart.
pub struct RulerScheduler {
    config: RulerConfig,
    registry: RuleRegistry,
    evaluator: Arc<RulerEvaluator>,
    /// Tracks last evaluation time per group (ns).
    last_eval: Arc<RwLock<BTreeMap<String, i64>>>,
    /// In-memory only: lost on restart, which at worst repeats a rule's output.
    pending: Arc<RwLock<BTreeMap<String, PendingEval>>>,
}

impl RulerScheduler {
    pub fn new(
        config: RulerConfig,
        registry: RuleRegistry,
        evaluator: Arc<RulerEvaluator>,
    ) -> Self {
        Self {
            config,
            registry,
            evaluator,
            last_eval: Arc::new(RwLock::new(BTreeMap::new())),
            pending: Arc::new(RwLock::new(BTreeMap::new())),
        }
    }

    /// Run the scheduler loop. Call this in a tokio::spawn.
    pub async fn run(&self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut tick = interval(Duration::from_secs(1));
        info!("Ruler scheduler started");

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    self.evaluate_due_groups().await;
                }
                _ = shutdown.changed() => {
                    // A closed channel (sender dropped during shutdown) also
                    // ends the loop; `changed()` returns Err in that case.
                    info!("Ruler scheduler shutting down");
                    break;
                }
            }
        }
    }

    pub(crate) async fn evaluate_due_groups(&self) {
        let now_ns = chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let groups = self.registry.get_groups();

        for group in &groups {
            let interval_secs =
                crate::rule::validator::parse_duration(&group.interval).unwrap_or(60);
            let interval_ns = interval_secs as i64 * 1_000_000_000;

            let last = {
                let state = self.last_eval.read().await;
                state.get(&group.name).copied().unwrap_or(0)
            };

            if now_ns - last >= interval_ns {
                // A refused evaluation is retried at its own timestamp, from the
                // rule that failed; otherwise truncate to the interval boundary.
                let retry = self.pending.read().await.get(&group.name).cloned();
                let (eval_ts, start_rule) = match retry {
                    Some(p)
                        if group.rules.get(p.next_rule).map(|r| r.record.as_str())
                            == Some(p.record.as_str()) =>
                    {
                        (p.eval_ts, p.next_rule)
                    }
                    Some(p) => (p.eval_ts, 0),
                    None => ((now_ns / interval_ns) * interval_ns, 0),
                };
                tracing::debug!(group = %group.name, "recording rule group evaluation due");
                match self
                    .evaluator
                    .evaluate_group_from(group, eval_ts, start_rule)
                    .await
                {
                    Ok(()) => {
                        self.pending.write().await.remove(&group.name);
                        let mut state = self.last_eval.write().await;
                        state.insert(group.name.clone(), eval_ts);
                    }
                    Err(failure) => {
                        error!(
                            "Group '{}' not advanced, retrying from rule {}: {}",
                            group.name, failure.next_rule, failure.error
                        );
                        let record = group
                            .rules
                            .get(failure.next_rule)
                            .map(|r| r.record.clone())
                            .unwrap_or_default();
                        self.pending.write().await.insert(
                            group.name.clone(),
                            PendingEval {
                                eval_ts,
                                next_rule: failure.next_rule,
                                record,
                            },
                        );
                    }
                }
            } else {
                tracing::debug!(group = %group.name, "recording rule group not yet due");
            }
        }
    }

    /// Get last evaluation timestamps (for API).
    pub async fn get_state(&self) -> BTreeMap<String, i64> {
        self.last_eval.read().await.clone()
    }

    /// Persist state to disk.
    pub async fn save_state(&self) -> crate::Result<()> {
        let state = self.last_eval.read().await;
        let json =
            serde_json::to_string_pretty(&*state).map_err(|e| crate::Error::Io(e.to_string()))?;
        if let Some(parent) = std::path::Path::new(&self.config.state_file).parent() {
            std::fs::create_dir_all(parent).map_err(|e| crate::Error::Io(e.to_string()))?;
        }
        std::fs::write(&self.config.state_file, json)
            .map_err(|e| crate::Error::Io(e.to_string()))?;
        Ok(())
    }

    /// Load state from disk.
    pub async fn load_state(&self) -> crate::Result<()> {
        let path = std::path::Path::new(&self.config.state_file);
        if !path.exists() {
            return Ok(());
        }
        let content = std::fs::read_to_string(path).map_err(|e| crate::Error::Io(e.to_string()))?;
        let loaded: BTreeMap<String, i64> =
            serde_json::from_str(&content).map_err(|e| crate::Error::Parse(e.to_string()))?;
        let mut state = self.last_eval.write().await;
        *state = loaded;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::rule::schema::{RecordingRule, RecordingRuleGroup};
    use crate::ruler::evaluator::{MetricSink, QueryExecutor};
    use async_trait::async_trait;
    use parqtel_core::{LabelSet, Metric};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    struct OneSeries;

    #[async_trait]
    impl QueryExecutor for OneSeries {
        async fn instant_query(&self, _: &str, _: i64) -> crate::Result<Vec<(LabelSet, f64)>> {
            Ok(vec![(LabelSet::default(), 1.0)])
        }
    }

    /// Accepts every rule's output except `bad`'s while `fail` is set, and
    /// records each accepted write as (metric, timestamp).
    struct FlakySink {
        bad: &'static str,
        fail: AtomicBool,
        stored: Mutex<Vec<(String, i64)>>,
    }

    #[async_trait]
    impl MetricSink for FlakySink {
        async fn write_metrics(&self, metrics: Vec<Metric>) -> crate::Result<()> {
            let name = metrics[0].name.clone();
            if name == self.bad && self.fail.load(Ordering::SeqCst) {
                return Err(crate::Error::Storage("sink refused".into()));
            }
            let ts = metrics[0].data_points[0].timestamp_ns;
            self.stored.lock().unwrap().push((name, ts));
            Ok(())
        }
    }

    fn group() -> RecordingRuleGroup {
        let rule = |record: &str| RecordingRule {
            record: record.into(),
            expr: "sum(x)".into(),
            labels: Default::default(),
            description: None,
            retention_override_days: None,
            for_duration: None,
        };
        RecordingRuleGroup {
            name: "g".into(),
            interval: "1m".into(),
            rules: vec![rule("first"), rule("second"), rule("third")],
        }
    }

    fn scheduler(sink: Arc<FlakySink>) -> RulerScheduler {
        let registry = RuleRegistry::new();
        registry.add_group(group()).unwrap();
        RulerScheduler::new(
            RulerConfig {
                enabled: true,
                evaluation_concurrency: 1,
                max_backfill_intervals: 1,
                state_file: String::new(),
                rules_dir: String::new(),
            },
            registry,
            Arc::new(RulerEvaluator::new(Arc::new(OneSeries), sink)),
        )
    }

    /// A refused output must not advance progress, and the retry must reuse the
    /// timestamp and resume at the failed rule, so the rule before it is stored
    /// once and the ones after it are stored once the sink recovers.
    #[tokio::test]
    async fn a_refused_rule_holds_progress_and_the_retry_resumes_at_it() {
        let sink = Arc::new(FlakySink {
            bad: "second",
            fail: AtomicBool::new(true),
            stored: Mutex::new(Vec::new()),
        });
        let scheduler = scheduler(sink.clone());

        scheduler.evaluate_due_groups().await;
        assert!(
            scheduler.get_state().await.is_empty(),
            "progress must not advance past a refused rule"
        );
        let stored = sink.stored.lock().unwrap().clone();
        assert_eq!(
            stored.len(),
            1,
            "only the rule before the failure was stored"
        );
        let ts = stored[0].1;

        sink.fail.store(false, Ordering::SeqCst);
        scheduler.evaluate_due_groups().await;

        let stored = sink.stored.lock().unwrap().clone();
        let names: Vec<&str> = stored.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(
            names,
            ["first", "second", "third"],
            "each rule stored exactly once"
        );
        assert!(
            stored.iter().all(|(_, t)| *t == ts),
            "the retry reuses the timestamp"
        );
        assert_eq!(scheduler.get_state().await.get("g"), Some(&ts));
    }

    /// Mutation guard for the test above: with the sink healthy the group
    /// advances on the first pass.
    #[tokio::test]
    async fn an_accepted_group_advances_progress() {
        let sink = Arc::new(FlakySink {
            bad: "none",
            fail: AtomicBool::new(false),
            stored: Mutex::new(Vec::new()),
        });
        let scheduler = scheduler(sink.clone());
        scheduler.evaluate_due_groups().await;
        assert_eq!(sink.stored.lock().unwrap().len(), 3);
        assert!(scheduler.get_state().await.contains_key("g"));
    }
}
