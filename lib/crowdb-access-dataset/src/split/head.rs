// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{key, SplitHead, SplitLifecycleError};
use crate::{CommitGeneration, DatasetAuthority, DatasetIdentity, SnapshotId, SplitRevisionId, StoredValue};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SplitReference {
    pub revision: Option<SplitRevisionId>,
    pub generation: Option<CommitGeneration>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SplitHeadUpdate {
    pub revision: SplitRevisionId,
    pub expected_revision: Option<SplitRevisionId>,
    pub expected_head: Option<CommitGeneration>,
}
impl DatasetAuthority {
    /// Returns this Snapshot's current whole-set revision and exact CAS generation.
    /// # Errors
    /// Rejects unavailable Snapshot owners and malformed head metadata.
    pub async fn inspect_split_head(
        &self,
        identity: &DatasetIdentity,
        snapshot: SnapshotId,
    ) -> Result<SplitReference, SplitLifecycleError> {
        self.require_committed_snapshot(identity, snapshot).await?;
        let stored = self
            .split_state_get(&key::head(identity, snapshot).map_err(crate::AuthorityError::from)?)
            .await?;
        self.resolve_split_reference(identity, stored.as_ref(), snapshot)
            .await
    }
    pub(super) async fn resolve_split_reference(
        &self,
        identity: &DatasetIdentity,
        stored: Option<&StoredValue>,
        snapshot: SnapshotId,
    ) -> Result<SplitReference, SplitLifecycleError> {
        let mut observed = reference(stored, snapshot)?;
        if observed.revision.is_none() {
            observed.revision = self.initial_split_revision(identity, snapshot).await?;
        }
        Ok(observed)
    }
}
pub(super) fn reference(
    stored: Option<&StoredValue>,
    snapshot: SnapshotId,
) -> Result<SplitReference, SplitLifecycleError> {
    let Some(stored) = stored else {
        return Ok(SplitReference {
            revision: None,
            generation: None,
        });
    };
    let head = SplitHead::decode(&stored.bytes)?;
    if head.snapshot != snapshot {
        return Err(SplitLifecycleError::Corrupt);
    }
    Ok(SplitReference {
        revision: head.revision,
        generation: Some(CommitGeneration::from_head(&stored.bytes)),
    })
}
