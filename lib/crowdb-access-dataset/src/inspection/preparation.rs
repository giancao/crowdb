// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{InspectionState, SnapshotSummary};
use crate::{AuthorityError, MetadataScanBudget, SnapshotId, StoreError};
use serde::{Deserialize, Serialize};
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum InspectionError {
    #[error(transparent)]
    Authority(#[from] AuthorityError),
    #[error(transparent)]
    Store(StoreError),
    #[error("inspection work exceeds its configured limit")]
    Limit,
    #[error("inspection metadata is not prepared")]
    NotPrepared,
    #[error("inspection is unsupported: {0}")]
    Unsupported(String),
    #[error("inspection metadata is malformed")]
    Corrupt,
    #[error("inspection work was cancelled")]
    Cancelled,
}

/// Bounds the immutable source read for an index rebuild from a published Manifest.
#[derive(Clone, Copy, Debug)]
pub struct InspectionPreparationLimits {
    pub source_bytes: usize,
}
impl Default for InspectionPreparationLimits {
    fn default() -> Self {
        Self {
            source_bytes: 9 * 1024 * 1024,
        }
    }
}
impl InspectionPreparationLimits {
    pub(super) fn validate(self) -> Result<(), InspectionError> {
        if self.source_bytes == 0 || self.source_bytes > 9 * 1024 * 1024 {
            return Err(InspectionError::Limit);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum PreparationState {
    Preparing,
    Ready,
    Unsupported { reason: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectionPreparation {
    pub snapshot: SnapshotId,
    pub revision: u64,
    pub rows_written: u64,
    pub state: PreparationState,
}

impl From<StoreError> for InspectionError {
    fn from(error: StoreError) -> Self {
        match error {
            StoreError::Limit => Self::Limit,
            StoreError::Invalid(crate::DatasetError::ReadCancelled) => Self::Cancelled,
            error => Self::Store(error),
        }
    }
}

pub(super) fn summary_progress(summary: &SnapshotSummary) -> InspectionPreparation {
    InspectionPreparation {
        snapshot: summary.snapshot,
        revision: 0,
        rows_written: 0,
        state: match &summary.state {
            InspectionState::Ready => PreparationState::Ready,
            InspectionState::Unsupported { reason } => PreparationState::Unsupported {
                reason: reason.clone(),
            },
        },
    }
}
pub(super) fn budget(bytes: usize) -> MetadataScanBudget {
    MetadataScanBudget {
        items: 1,
        bytes,
        timeout: Duration::from_secs(2),
    }
}
