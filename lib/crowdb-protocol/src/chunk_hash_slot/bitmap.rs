// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};

use super::{ChunkHashSlot, ChunkHashSlotError, CHUNK_HASH_SLOT_BITMAP_BYTES};

/// Wire bit i is the low-to-high bit (i % 8) in byte (i / 8).
/// Deserialization rejects every length other than 128 bytes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "Vec<u8>", into = "Vec<u8>")]
pub struct ChunkHashSlotBitmap([u8; CHUNK_HASH_SLOT_BITMAP_BYTES]);

impl Default for ChunkHashSlotBitmap {
    fn default() -> Self {
        Self([0; CHUNK_HASH_SLOT_BITMAP_BYTES])
    }
}

impl ChunkHashSlotBitmap {
    #[must_use]
    pub fn contains(&self, hash_slot: ChunkHashSlot) -> bool {
        let index = usize::from(hash_slot.value());
        self.0[index / 8] & (1 << (index % 8)) != 0
    }

    pub fn insert(&mut self, hash_slot: ChunkHashSlot) {
        let index = usize::from(hash_slot.value());
        self.0[index / 8] |= 1 << (index % 8);
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|byte| *byte == 0)
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8; CHUNK_HASH_SLOT_BITMAP_BYTES] {
        &self.0
    }

    pub fn hash_slots(&self) -> impl Iterator<Item = ChunkHashSlot> + '_ {
        ChunkHashSlot::all().filter(|hash_slot| self.contains(*hash_slot))
    }
}

impl FromIterator<ChunkHashSlot> for ChunkHashSlotBitmap {
    fn from_iter<T: IntoIterator<Item = ChunkHashSlot>>(iter: T) -> Self {
        let mut bitmap = Self::default();
        for hash_slot in iter {
            bitmap.insert(hash_slot);
        }
        bitmap
    }
}

impl TryFrom<Vec<u8>> for ChunkHashSlotBitmap {
    type Error = ChunkHashSlotError;

    fn try_from(bytes: Vec<u8>) -> Result<Self, Self::Error> {
        let length = bytes.len();
        Ok(Self(
            bytes
                .try_into()
                .map_err(|_| ChunkHashSlotError::BitmapLength(length))?,
        ))
    }
}

impl From<ChunkHashSlotBitmap> for Vec<u8> {
    fn from(bitmap: ChunkHashSlotBitmap) -> Self {
        bitmap.0.to_vec()
    }
}
