use parqtel_core::Metric;

use crate::expr::CompiledCondition;
use crate::rule::schema::StageType;

use super::stage::{SignalRecord, Stage, StageResult};

/// Drops the records its condition matches.
pub struct Router {
    pub name: String,
    pub condition: CompiledCondition,
    pub action: RouterAction,
}

#[derive(Debug, Clone)]
pub enum RouterAction {
    Drop,
}

impl Stage for Router {
    fn stage_name(&self) -> &str {
        &self.name
    }

    fn stage_type(&self) -> StageType {
        StageType::Router
    }

    fn process(&self, record: SignalRecord, _extracted: &mut Vec<Metric>) -> StageResult {
        if self.condition.evaluate(&record.fields) {
            match &self.action {
                RouterAction::Drop => StageResult::Drop,
            }
        } else {
            StageResult::Continue(record)
        }
    }
}
