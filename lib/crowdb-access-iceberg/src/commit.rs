//! Bounded candidate evaluation and checks, separate from file proofs and publication.

mod create;
mod direct;
mod evaluator;
mod files;
mod preparation;
mod proof;
mod provenance;
mod publication;
mod request;
mod requirement;
mod transition;
mod update;

pub use create::{evaluate_table_creation, CreateTableRequest, InitialTableMetadata};
pub use create::{
    StagedCommitLimits, StagedCommitRequest, TableCreationOutcome, TableCreationRequest, TableCreator,
};
pub use direct::{publish_direct_commit, DirectCommitError};
pub use evaluator::{
    evaluate_metadata_updates, evaluate_table_create_commit, EvaluatedMetadata, EvaluationError,
    EvaluationLimits,
};
pub use files::{
    CandidateAuxiliaryLimits, CandidateAuxiliarySummary, CandidateFileSource, CandidateSnapshotLimits,
    CandidateSnapshotSummary,
};
pub use preparation::CommitPreparationLimits;
pub use proof::CommitProofLimits;
pub use provenance::{PriorManifestLimits, PriorManifestSource};
pub use publication::CommitPublicationError;
pub use request::{CommitRequest, CommitRequestLimits, CommitTableIdentifier};
pub use requirement::{validate_requirements, RequirementError, RequirementLimits, TableRequirement};
pub use transition::{validate_metadata_transition, TransitionLimits};
pub use update::{MetadataObject, SnapshotRefType, TableUpdate};
