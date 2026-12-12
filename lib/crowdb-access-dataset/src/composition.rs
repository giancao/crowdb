// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Immutable composition preparation from caller-owned input.

mod input;
mod record;
mod resource;
mod state;
pub use input::SampleChange;
pub use record::CompositionSource;
pub use resource::{CompositionRequest, CompositionResult};

#[derive(Debug, thiserror::Error)]
pub enum CompositionError {
    #[error(transparent)]
    Upload(#[from] crate::UploadError),
    #[error(transparent)]
    Authority(#[from] crate::AuthorityError),
    #[error(transparent)]
    Store(#[from] crate::StoreError),
    #[error(transparent)]
    Record(#[from] crate::split::SplitError),
    #[error(transparent)]
    Split(#[from] crate::split::SplitLifecycleError),
    #[error(transparent)]
    Inspection(#[from] crate::inspection::InspectionError),
    #[error("composition was not found")]
    NotFound,
    #[error("composition precondition changed")]
    Conflict,
    #[error("composition metadata is corrupt")]
    Corrupt,
    #[error("composition exceeds its work limit")]
    Limit,
    #[error("composition is frozen")]
    Frozen,
}
