// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Fixed chunk-ID hash space. Never derive placement from the number of owners.

mod authority;
mod bitmap;
mod bootstrap;
mod handoff;
mod map;
mod reassignment;

pub use authority::{ChunkHashSlotAuthority, ChunkHashSlotAuthorityError, ChunkServiceIncarnation};
pub use bitmap::ChunkHashSlotBitmap;
pub use bootstrap::ChunkHashSlotBootstrap;
pub use handoff::{
    ChunkHashSlotFenceReceipt, ChunkHashSlotTransfer, ChunkServiceHandoff, ChunkServiceHandoffError,
    ChunkServiceHandoffPhase, ChunkServiceHandoffRecord,
};
pub use map::{
    ChunkHashSlotBinding, ChunkHashSlotMap, ChunkHashSlotMapHead, ChunkHashSlotOwner, ChunkStorageGroup,
};

use serde::{Deserialize, Serialize};

use crate::chunk_id::ChunkIdParts;
use crate::common::ChunkId;

pub const CHUNK_HASH_SLOT_COUNT: u16 = 1024;
pub const CHUNK_HASH_SLOT_BITMAP_BYTES: usize = 128;
/// Version 1 hashes high then low, both big endian, using xxh64 with seed zero.
pub const CHUNK_HASH_SLOT_LAYOUT_VERSION: u32 = 1;

/// A validated logical hash slot. Legacy 16-bit buckets are a different namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u16", into = "u16")]
pub struct ChunkHashSlot(u16);

impl ChunkHashSlot {
    /// Hash the canonical 16-byte chunk ID into the fixed hash slot space.
    #[must_use]
    pub fn for_chunk(id: &ChunkId) -> Self {
        let bytes = ChunkIdParts::from_proto(id).to_bytes();
        let hash = xxhash_rust::xxh64::xxh64(&bytes, 0).to_le_bytes();
        Self(u16::from_le_bytes([hash[0], hash[1]]) % CHUNK_HASH_SLOT_COUNT)
    }

    #[must_use]
    pub const fn value(self) -> u16 {
        self.0
    }

    pub fn all() -> impl ExactSizeIterator<Item = Self> {
        (0..CHUNK_HASH_SLOT_COUNT).map(Self)
    }
}

impl TryFrom<u16> for ChunkHashSlot {
    type Error = ChunkHashSlotError;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        if value >= CHUNK_HASH_SLOT_COUNT {
            return Err(ChunkHashSlotError::InvalidHashSlot(value));
        }
        Ok(Self(value))
    }
}

impl From<ChunkHashSlot> for u16 {
    fn from(hash_slot: ChunkHashSlot) -> Self {
        hash_slot.value()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ChunkHashSlotError {
    #[error("chunk hash slot {0} is outside the fixed space of 1024 hash slots")]
    InvalidHashSlot(u16),
    #[error("chunk hash slot bitmap must contain exactly 128 bytes, got {0}")]
    BitmapLength(usize),
    #[error("unsupported chunk hash slot layout or invalid map generation/count")]
    InvalidHead,
    #[error("chunk hash slot map contains an invalid or duplicate owner")]
    InvalidOwner,
    #[error("chunk hash slot binding generation differs from its map head")]
    MixedGeneration,
    #[error("chunk hash slot {0} has more than one owner")]
    Overlap(u16),
    #[error("chunk hash slot {0} has no owner")]
    Missing(u16),
}
