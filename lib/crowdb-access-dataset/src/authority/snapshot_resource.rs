// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::{AuthorityError, VersionedRecord};
use crate::{SnapshotPublication, SnapshotRecord};
use bincode::Options;
use serde::{Deserialize, Serialize};

pub(super) const CANDIDATE_LIFETIME_SECONDS: u64 = 86400;

/// Internal resource metadata; the public Snapshot representation stays unchanged.
pub(crate) struct SnapshotResource {
    pub record: SnapshotRecord,
    pub gc_after: u64,
}

#[derive(Serialize, Deserialize)]
struct TimedSnapshot {
    publication: SnapshotPublication,
    gc_after: u64,
}

#[derive(Serialize)]
struct BorrowedSnapshot<'a> {
    publication: &'a SnapshotPublication,
    gc_after: u64,
}

impl SnapshotResource {
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, AuthorityError> {
        if bytes.get(..2) != Some(2_u16.to_le_bytes().as_slice()) {
            return Err(AuthorityError::Corrupt);
        }
        let stored: VersionedRecord<TimedSnapshot> = decode(bytes)?;
        if stored.payload.gc_after == 0 {
            return Err(AuthorityError::Corrupt);
        }
        Ok(Self {
            record: SnapshotRecord {
                publication: stored.payload.publication,
            },
            gc_after: stored.payload.gc_after,
        })
    }

    pub(crate) fn encode(&self) -> Result<Vec<u8>, AuthorityError> {
        encode_snapshot(&self.record.publication, self.gc_after)
    }
}

pub(crate) fn decode_snapshot(bytes: &[u8]) -> Result<SnapshotRecord, AuthorityError> {
    Ok(SnapshotResource::decode(bytes)?.record)
}

pub(super) fn encode_snapshot(
    publication: &SnapshotPublication,
    gc_after: u64,
) -> Result<Vec<u8>, AuthorityError> {
    if gc_after == 0 {
        return Err(AuthorityError::Corrupt);
    }
    bincode::serialize(&VersionedRecord {
        version: 2,
        payload: BorrowedSnapshot {
            publication,
            gc_after,
        },
    })
    .map_err(|_| AuthorityError::Corrupt)
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, AuthorityError> {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(bytes.len() as u64)
        .reject_trailing_bytes()
        .deserialize(bytes)
        .map_err(|_| AuthorityError::Corrupt)
}
