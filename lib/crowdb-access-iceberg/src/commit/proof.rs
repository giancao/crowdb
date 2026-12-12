use super::{
    CandidateAuxiliaryLimits, CandidateSnapshotLimits, CommitPreparationLimits, PriorManifestLimits,
};

#[derive(Clone, Copy, Debug)]
pub struct CommitProofLimits {
    pub preparation: CommitPreparationLimits,
    pub prior: PriorManifestLimits,
    pub snapshots: CandidateSnapshotLimits,
    pub auxiliary: CandidateAuxiliaryLimits,
}
