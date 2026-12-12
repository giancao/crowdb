// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Versioned durable S3 deleted-object range-cleanup records.

use bincode::Options as _;
use crowdb_protocol::chunk_bitmap::SHARED_COARSE_UNIT_BYTES;
use crowdb_protocol::chunkdb::rpc::{ChunkType, Location};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::{BucketId, MetadataKey, TenantId};

const CLEANUP_MAGIC: [u8; 5] = *b"S3CL\x01";
/// Exceeds `ObjectRecord`'s 4 MiB `MAX_REFERENCE_BYTES` with headroom for
/// record metadata and terminal `Quarantined` fields.
const MAX_CLEANUP_RECORD_BYTES: u64 = 4 * 1024 * 1024 + 64 * 1024;
const MAX_OBJECT_KEY_BYTES: usize = 1024;
const MAX_QUARANTINE_REASON_BYTES: usize = 512;
const DEFAULT_QUARANTINE_REASON: &str = "unspecified quarantine reason";

/// Lifecycle state of one durable deleted-object cleanup record.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum CleanupState {
    Pending,
    Completed { completed_at_ms: u64 },
    Quarantined { quarantined_at_ms: u64, reason: String },
}

/// Durable cleanup obligation persisted when an S3 object generation is removed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CleanupRecord {
    pub cleanup_id: [u8; 16],
    pub bucket_id: BucketId,
    pub object_key: Vec<u8>,
    pub object_revision: u64,
    pub etag: String,
    pub logical_bytes: u64,
    pub deleted_at_ms: u64,
    pub eligible_at_ms: u64,
    pub locations: Vec<Location>,
    pub next_location: u32,
    pub attempts: u32,
    pub revision: u64,
    pub state: CleanupState,
}

#[derive(Debug, Eq, PartialEq, thiserror::Error)]
pub enum CleanupRecordError {
    #[error("invalid S3 cleanup record")]
    Invalid,
    #[error("S3 cleanup record exceeds its byte limit")]
    TooLarge,
    #[error("S3 cleanup record does not match its key")]
    KeyMismatch,
}

/// Derives a deterministic 16-byte cleanup identity from `(bucket, key, revision)`
/// so concurrent deletes observing the same generation converge on one record.
#[must_use]
pub fn deterministic_cleanup_id(bucket_id: BucketId, object_key: &[u8], object_revision: u64) -> [u8; 16] {
    let mut hasher = Sha256::new();
    hasher.update(b"crowdb-s3-cleanup-v1");
    hasher.update(bucket_id.as_bytes());
    hasher.update(u64::try_from(object_key.len()).unwrap_or(u64::MAX).to_be_bytes());
    hasher.update(object_key);
    hasher.update(object_revision.to_be_bytes());
    let digest = hasher.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

/// Normalizes a quarantine reason to a valid non-empty UTF-8 string fitting
/// within `MAX_QUARANTINE_REASON_BYTES` bytes.
#[must_use]
pub fn normalize_quarantine_reason(reason: &str) -> String {
    let trimmed = reason.trim();
    if trimmed.is_empty() {
        return DEFAULT_QUARANTINE_REASON.to_owned();
    }
    if trimmed.len() <= MAX_QUARANTINE_REASON_BYTES {
        return trimmed.to_owned();
    }
    let mut end = MAX_QUARANTINE_REASON_BYTES;
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    if end == 0 {
        DEFAULT_QUARANTINE_REASON.to_owned()
    } else {
        trimmed[..end].to_owned()
    }
}

impl CleanupRecord {
    /// Builds a validated initial `Pending` cleanup record for one deleted
    /// object generation.
    #[must_use]
    pub fn new_pending(
        bucket_id: BucketId,
        object_key: Vec<u8>,
        object_revision: u64,
        etag: String,
        locations: Vec<Location>,
        deleted_at_ms: u64,
        grace_ms: u64,
    ) -> Self {
        let cleanup_id = deterministic_cleanup_id(bucket_id, &object_key, object_revision);
        let logical_bytes = locations
            .iter()
            .fold(0u64, |acc, loc| acc.saturating_add(loc.logical_length));
        Self {
            cleanup_id,
            bucket_id,
            object_key,
            object_revision,
            etag,
            logical_bytes,
            deleted_at_ms,
            eligible_at_ms: deleted_at_ms.saturating_add(grace_ms),
            locations,
            next_location: 0,
            attempts: 0,
            revision: 1,
            state: CleanupState::Pending,
        }
    }

    /// Encodes a validated cleanup record with its versioned magic header.
    ///
    /// # Errors
    /// Returns an error if validation fails or the serialized record exceeds its limit.
    pub fn encode(&self) -> Result<Vec<u8>, CleanupRecordError> {
        self.validate()?;
        let body = bincode_options()
            .serialize(self)
            .map_err(|_| CleanupRecordError::TooLarge)?;
        let mut out = Vec::with_capacity(CLEANUP_MAGIC.len() + body.len());
        out.extend_from_slice(&CLEANUP_MAGIC);
        out.extend_from_slice(&body);
        if out.len() as u64 > MAX_CLEANUP_RECORD_BYTES {
            return Err(CleanupRecordError::TooLarge);
        }
        Ok(out)
    }

    /// Decodes and validates a cleanup record without checking its KV key.
    ///
    /// # Errors
    /// Returns an error on bad magic, trailing bytes, or broken invariants.
    pub fn decode_unbound(bytes: &[u8]) -> Result<Self, CleanupRecordError> {
        let body = bytes
            .strip_prefix(&CLEANUP_MAGIC)
            .ok_or(CleanupRecordError::Invalid)?;
        let record: Self = bincode_options()
            .deserialize(body)
            .map_err(|_| CleanupRecordError::Invalid)?;
        record.validate()?;
        Ok(record)
    }

    /// Decodes and verifies that the record belongs to `(tenant, key)`.
    ///
    /// # Errors
    /// Returns an error on malformed bytes or key identity mismatch.
    pub fn decode_for_key(tenant: &TenantId, key: &[u8], bytes: &[u8]) -> Result<Self, CleanupRecordError> {
        let record = Self::decode_unbound(bytes)?;
        if MetadataKey::cleanup_record(tenant, record.bucket_id, &record.cleanup_id) != key {
            return Err(CleanupRecordError::KeyMismatch);
        }
        Ok(record)
    }

    /// Remaining logical bytes not yet accepted by `ChunkDB`.
    #[must_use]
    pub fn remaining_bytes(&self) -> u64 {
        let start = usize::try_from(self.next_location).unwrap_or(self.locations.len());
        self.locations
            .get(start..)
            .unwrap_or(&[])
            .iter()
            .fold(0u64, |acc, loc| acc.saturating_add(loc.logical_length))
    }

    fn validate(&self) -> Result<(), CleanupRecordError> {
        let Ok(next) = usize::try_from(self.next_location) else {
            return Err(CleanupRecordError::Invalid);
        };
        if self.object_key.is_empty()
            || self.object_key.len() > MAX_OBJECT_KEY_BYTES
            || self.object_revision == 0
            || self.revision == 0
            || self.locations.is_empty()
            || next > self.locations.len()
        {
            return Err(CleanupRecordError::Invalid);
        }
        match &self.state {
            CleanupState::Pending if next >= self.locations.len() => {
                return Err(CleanupRecordError::Invalid);
            }
            CleanupState::Completed { .. } if next != self.locations.len() => {
                return Err(CleanupRecordError::Invalid);
            }
            CleanupState::Quarantined { reason, .. }
                if reason.is_empty() || reason.len() > MAX_QUARANTINE_REASON_BYTES =>
            {
                return Err(CleanupRecordError::Invalid);
            }
            _ => {}
        }
        if deterministic_cleanup_id(self.bucket_id, &self.object_key, self.object_revision) != self.cleanup_id
        {
            return Err(CleanupRecordError::Invalid);
        }
        Ok(())
    }
}

/// Conservatively checks whether reclaiming any location in `right` could
/// physically affect any live location in `left`.
///
/// Fails closed on missing `chunk_id`, overflow, zero-length ranges, whole-chunk
/// `S3Dedicated` reuse, `padding_length` tails, and bitmap-unit rounding.
#[must_use]
pub fn locations_overlap(left: &[Location], right: &[Location]) -> bool {
    for a in left {
        let Some(a_chunk) = a.chunk_id else {
            return true;
        };
        for b in right {
            let Some(b_chunk) = b.chunk_id else {
                return true;
            };
            if a_chunk != b_chunk {
                continue;
            }
            let kind = ChunkType::try_from(i32::from(a_chunk.high.to_be_bytes()[0])).ok();
            if kind != Some(ChunkType::S3Shared) {
                // Dedicated chunks are deleted whole via DeleteChunk; unknown
                // chunk types fail closed.
                return true;
            }
            if a.length == 0 || b.length == 0 {
                return true;
            }
            let Some((a_start, a_end)) = conservative_shared_span(a) else {
                return true;
            };
            let Some((b_start, b_end)) = conservative_shared_span(b) else {
                return true;
            };
            if a_start < b_end && b_start < a_end {
                return true;
            }
        }
    }
    false
}

fn conservative_shared_span(location: &Location) -> Option<(u64, u64)> {
    let end = location
        .offset
        .checked_add(location.length)?
        .checked_add(u64::from(location.padding_length))?;
    // Expand conservatively to the coarsest supported shared bitmap unit (32 KiB)
    // unless explicit padding already aligned a 4 KiB unit boundary.
    let unit = u64::from(
        if location.padding_length != 0 && end % 4096 == 0 && location.offset % 4096 == 0 {
            4096
        } else {
            SHARED_COARSE_UNIT_BYTES
        },
    );
    let start = (location.offset / unit) * unit;
    let aligned_end = end.checked_add(unit - 1).map(|v| (v / unit) * unit)?;
    Some((start, aligned_end))
}

fn bincode_options() -> impl bincode::Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(MAX_CLEANUP_RECORD_BYTES)
        .reject_trailing_bytes()
}
