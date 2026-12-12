use crate::{catalog::CatalogError, error::ValidationError, file::FileIoError};

mod candidate;

pub(super) use candidate::{response as metadata_response, write_metadata_file};

#[derive(Debug, thiserror::Error)]
pub enum CommitPublicationError {
    #[error("namespace does not exist")]
    NamespaceMissing,
    #[error("table already exists")]
    TableExists,
    #[error("commit operation is not enabled: {0}")]
    Unsupported(&'static str),
    #[error(transparent)]
    Evaluation(#[from] super::EvaluationError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Validation(#[from] ValidationError),
    #[error(transparent)]
    Storage(#[from] FileIoError),
    #[error(transparent)]
    Metadata(#[from] crate::table::TableMetadataError),
}
