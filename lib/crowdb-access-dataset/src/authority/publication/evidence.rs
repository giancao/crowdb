// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::{
    AuthorityError, DatasetAuthority, DatasetError, DatasetIdentity, MetadataScanBudget, ReadCancellation,
    SnapshotId,
};
use std::time::Duration;

impl DatasetAuthority {
    /// Requires a live Snapshot with a completed immutable content binding.
    /// # Errors
    /// Reports unavailable, incomplete or retired snapshots and malformed evidence.
    pub async fn require_committed_snapshot(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
    ) -> Result<(), AuthorityError> {
        self.ensure_snapshot_live(identity, snapshot).await?;
        if let Some(binding) = self.snapshot_candidate(identity, snapshot).await? {
            return if binding.version == 2 {
                Ok(())
            } else {
                Err(AuthorityError::SnapshotNotFound)
            };
        }
        if self
            .store
            .get(&super::receipt::snapshot_commit_key(identity, snapshot)?)
            .await?
            .is_some()
            || self
                .store
                .get(&visibility_key(identity, snapshot)?)
                .await?
                .is_some()
        {
            return Err(AuthorityError::Corrupt);
        }
        Err(AuthorityError::SnapshotNotFound)
    }
    /// Old anchors cannot authorize removal of a possible descendant.
    pub(in crate::authority) async fn reject_retired_snapshot_anchor(
        &self,
        identity: &DatasetIdentity,
    ) -> Result<(), AuthorityError> {
        let value = self
            .store
            .get_bounded(
                &anchor_key(identity)?,
                MetadataScanBudget {
                    items: 1,
                    bytes: 1024,
                    timeout: Duration::from_secs(2),
                },
                &ReadCancellation::new(),
            )
            .await?;
        if value.is_some() {
            return Err(AuthorityError::Corrupt);
        }
        Ok(())
    }
}
pub(super) fn anchor_key(identity: &DatasetIdentity) -> Result<Vec<u8>, DatasetError> {
    let mut key = b"DS\0LA\0".to_vec();
    key.extend_from_slice(&identity.key()?);
    Ok(key)
}
pub(crate) fn visibility_key(
    identity: &DatasetIdentity,
    snapshot: SnapshotId,
) -> Result<Vec<u8>, DatasetError> {
    let mut key = b"DS\0LC\0".to_vec();
    key.extend_from_slice(&identity.key()?);
    key.extend_from_slice(snapshot.as_bytes());
    Ok(key)
}
