// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::SplitError;
use crate::{AuthorityError, SnapshotId, StoreError};

#[derive(Debug, thiserror::Error)]
pub enum SplitLifecycleError {
    #[error(transparent)]
    Authority(#[from] AuthorityError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Split(#[from] SplitError),
    #[error(transparent)]
    Inspection(#[from] crate::inspection::InspectionError),
    #[error("Split operation was not found")]
    NotFound,
    #[error("Split draft or publication precondition changed")]
    Conflict,
    #[error("Split head precondition changed")]
    HeadConflict {
        snapshot: SnapshotId,
        observed: Box<super::SplitReference>,
    },
    #[error("Split operation metadata is corrupt")]
    Corrupt,
    #[error("Split operation exceeded its work limit")]
    Limit,
    #[error("Split draft has no complete current evaluation")]
    NotEvaluated,
    #[error("Split overlap or coverage policy is violated")]
    PolicyViolation,
    #[error("Split draft cannot be edited in its current state")]
    Frozen,
}
