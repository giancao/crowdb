// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{AuthorityError, VersionedRecord};
use crate::{
    key, CommitGeneration, DatasetAuthority, DatasetIdentity, HeadRecord, OperationId, SnapshotId,
    StoredValue,
};
use bincode::Options;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct HeadEnvelope {
    head: HeadRecord,
    fence: OperationId,
}

/// One consistent observation of mutable names and the exact head generation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DatasetHead {
    pub latest: Option<crate::SnapshotId>,
    pub stable: Option<crate::SnapshotId>,
    pub generation: Option<CommitGeneration>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SnapshotHeadUpdate {
    pub snapshot: SnapshotId,
    pub expected_head: Option<CommitGeneration>,
}

pub(crate) fn reference(stored: Option<&StoredValue>) -> Result<DatasetHead, AuthorityError> {
    let head = stored
        .map(|value| decode_head(&value.bytes))
        .transpose()?
        .unwrap_or(HeadRecord {
            latest: None,
            stable: None,
        });
    Ok(DatasetHead {
        latest: head.latest,
        stable: head.stable,
        generation: stored.map(|value| CommitGeneration::from_head(&value.bytes)),
    })
}

impl DatasetAuthority {
    /// # Errors
    /// Rejects missing Datasets and malformed or unavailable head records.
    pub async fn inspect_head(&self, identity: &DatasetIdentity) -> Result<DatasetHead, AuthorityError> {
        let dataset = self
            .store
            .get(&key::dataset(identity)?)
            .await?
            .ok_or(AuthorityError::NotFound)?;
        let record = super::dataset_lifecycle::DatasetEnvelope::decode(&dataset.bytes)?.active()?;
        self.check_dataset_instance(record.id)?;
        let stored = self.store.get(&key::head(identity)?).await?;
        reference(stored.as_ref())
    }
}
pub(super) fn decode_head(bytes: &[u8]) -> Result<HeadRecord, AuthorityError> {
    if bytes.get(..2) != Some(&4u16.to_le_bytes()) {
        return Err(AuthorityError::Corrupt);
    }
    let record: VersionedRecord<HeadEnvelope> = bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .deserialize(bytes)
        .map_err(|_| AuthorityError::Corrupt)?;
    Ok(record.payload.head)
}
pub(super) fn encode_head(head: HeadRecord) -> Result<Vec<u8>, AuthorityError> {
    bincode::serialize(&VersionedRecord {
        version: 4,
        payload: HeadEnvelope {
            head,
            fence: OperationId::random(),
        },
    })
    .map_err(|_| AuthorityError::Corrupt)
}
