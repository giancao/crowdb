// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{evidence::visibility_key, receipt::snapshot_commit_key};
use crate::{
    inspection::{work::InspectionWork, InspectionError},
    DatasetAuthority, DatasetIdentity, SnapshotId,
};

impl DatasetAuthority {
    pub(crate) async fn inspection_snapshot_committed(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
        work: &mut InspectionWork<'_>,
    ) -> Result<bool, InspectionError> {
        use crate::AuthorityError;
        if let Some(value) = work
            .get(
                &crate::key::read_lease(identity, snapshot).map_err(AuthorityError::from)?,
                256 * 1024,
            )
            .await?
        {
            if super::super::access::is_reclaiming(&value.bytes)? {
                return Ok(false);
            }
        }
        self.snapshot_has_commit_proof(identity, snapshot, work).await
    }
    pub(crate) async fn snapshot_has_commit_proof(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
        work: &mut InspectionWork<'_>,
    ) -> Result<bool, InspectionError> {
        use crate::AuthorityError;
        let candidate = work
            .get(
                &super::candidate::candidate_key(identity, snapshot).map_err(AuthorityError::from)?,
                4096,
            )
            .await?;
        if let Some(candidate) = candidate {
            if candidate.bytes == super::complete::RETIRED {
                return Ok(false);
            }
            let candidate = super::candidate::decode_candidate(&candidate.bytes, snapshot)?;
            return Ok(candidate.version == 2);
        }
        if work
            .get(
                &snapshot_commit_key(identity, snapshot).map_err(AuthorityError::from)?,
                8192,
            )
            .await?
            .is_some()
        {
            return Err(InspectionError::Corrupt);
        }
        if work
            .get(
                &visibility_key(identity, snapshot).map_err(AuthorityError::from)?,
                2048,
            )
            .await?
            .is_some()
        {
            return Err(InspectionError::Corrupt);
        }
        Ok(false)
    }
}

impl DatasetAuthority {
    pub(crate) async fn inspection_snapshot_operation(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
        work: &mut InspectionWork<'_>,
    ) -> Result<Option<crate::OperationId>, InspectionError> {
        let Some(value) = work
            .get(
                &super::candidate::candidate_key(identity, snapshot).map_err(crate::AuthorityError::from)?,
                4096,
            )
            .await?
        else {
            return Ok(None);
        };
        if value.bytes == super::complete::RETIRED {
            return Ok(None);
        }
        let binding = super::candidate::decode_candidate(&value.bytes, snapshot)?;
        Ok(Some(binding.operation))
    }
}
