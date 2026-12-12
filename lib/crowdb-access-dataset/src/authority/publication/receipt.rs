// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::{
    AuthorityError, DatasetAuthority, DatasetError, DatasetIdentity, OperationId, SnapshotId,
    SuccessfulCommit,
};

impl DatasetAuthority {
    /// Observes a commit attempt. Current conditional publications store no receipt.
    /// # Errors
    /// Rejects malformed evidence or unavailable storage.
    pub async fn commit_status(
        &self,
        identity: &DatasetIdentity,
        attempt: OperationId,
    ) -> Result<Option<SuccessfulCommit>, AuthorityError> {
        if self.store.get(&receipt_key(identity, attempt)?).await?.is_some()
            || self.store.get(&attempt_key(identity, attempt)?).await?.is_some()
        {
            return Err(AuthorityError::Corrupt);
        }
        Ok(None)
    }

    /// Checks for a retired Snapshot commit record. Current publications use the content binding.
    /// # Errors
    /// Rejects malformed evidence or unavailable storage.
    pub async fn snapshot_commit(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
    ) -> Result<Option<SuccessfulCommit>, AuthorityError> {
        if self
            .store
            .get(&snapshot_commit_key(identity, snapshot)?)
            .await?
            .is_some()
        {
            return Err(AuthorityError::Corrupt);
        }
        Ok(None)
    }
}
fn scoped(prefix: &[u8], identity: &DatasetIdentity, id: &[u8]) -> Result<Vec<u8>, DatasetError> {
    let mut key = prefix.to_vec();
    key.extend_from_slice(&identity.key()?);
    key.extend_from_slice(id);
    Ok(key)
}
pub(crate) fn snapshot_commit_key(
    identity: &DatasetIdentity,
    snapshot: SnapshotId,
) -> Result<Vec<u8>, DatasetError> {
    scoped(b"DS\0SC\0", identity, snapshot.as_bytes())
}
pub(crate) fn receipt_key(identity: &DatasetIdentity, attempt: OperationId) -> Result<Vec<u8>, DatasetError> {
    scoped(b"DS\0CR\0", identity, attempt.as_bytes())
}
fn attempt_key(identity: &DatasetIdentity, attempt: OperationId) -> Result<Vec<u8>, DatasetError> {
    scoped(b"DS\0CA\0", identity, attempt.as_bytes())
}
