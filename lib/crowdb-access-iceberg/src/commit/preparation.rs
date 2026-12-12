use super::{CommitRequestLimits, EvaluationLimits};

#[derive(Clone, Copy, Debug)]
pub struct CommitPreparationLimits {
    pub request: CommitRequestLimits,
    pub evaluation: EvaluationLimits,
}
