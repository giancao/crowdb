// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::super::ApiError;
use crowdb_access_dataset::{composition::CompositionError, SnapshotReclaimError, UploadReclaimError};
use hyper::StatusCode;

impl From<CompositionError> for ApiError {
    fn from(error: CompositionError) -> Self {
        match error {
            CompositionError::Authority(error) => error.into(),
            CompositionError::Store(error) => crowdb_access_dataset::AuthorityError::Store(error).into(),
            CompositionError::Inspection(error) => error.into(),
            CompositionError::Split(error) => error.into(),
            CompositionError::Upload(error) => error.into(),
            CompositionError::NotFound => Self::not_found(),
            CompositionError::Conflict => Self::conflict(),
            CompositionError::Corrupt => Self::integrity(),
            CompositionError::Limit
            | CompositionError::Record(crowdb_access_dataset::split::SplitError::Limit) => {
                Self::new(StatusCode::PAYLOAD_TOO_LARGE, "read_limit")
            }
            CompositionError::Frozen => Self::new(StatusCode::CONFLICT, "draft_frozen"),
            CompositionError::Record(_) => Self::invalid(),
        }
    }
}
impl From<UploadReclaimError> for ApiError {
    fn from(error: UploadReclaimError) -> Self {
        match error {
            UploadReclaimError::Authority(error) => error.into(),
            UploadReclaimError::Upload(error) => error.into(),
            UploadReclaimError::Store(error) => crowdb_access_dataset::AuthorityError::Store(error).into(),
            UploadReclaimError::Corrupt => Self::integrity(),
            UploadReclaimError::Limit => Self::new(StatusCode::PAYLOAD_TOO_LARGE, "read_limit"),
        }
    }
}
impl From<SnapshotReclaimError> for ApiError {
    fn from(error: SnapshotReclaimError) -> Self {
        match error {
            SnapshotReclaimError::Authority(error) => error.into(),
            SnapshotReclaimError::Upload(error) => error.into(),
            SnapshotReclaimError::Store(error) => crowdb_access_dataset::AuthorityError::Store(error).into(),
            SnapshotReclaimError::Split(error) => error.into(),
            SnapshotReclaimError::Inspection(error) => error.into(),
            SnapshotReclaimError::Limit => Self::timeout(),
        }
    }
}
