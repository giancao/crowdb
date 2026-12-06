// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use serde::{Deserialize, Serialize};

use super::{
    ChunkHashSlot, ChunkHashSlotBinding, ChunkHashSlotBitmap, ChunkHashSlotError, ChunkHashSlotMap,
    ChunkHashSlotMapHead, ChunkHashSlotOwner, ChunkStorageGroup, CHUNK_HASH_SLOT_COUNT,
    CHUNK_HASH_SLOT_LAYOUT_VERSION,
};

/// Explicit initial owners. Existing maps must match; this never authorizes a
/// resize. Service hash slots form balanced bands and storage hash slots are interleaved,
/// ensuring the two layers are independently assigned even at equal counts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkHashSlotBootstrap {
    pub service_instances: Vec<u64>,
    pub storage_groups: Vec<ChunkStorageGroup>,
}

impl ChunkHashSlotBootstrap {
    /// Build the complete initial service map, including instances that own no hash slot.
    ///
    /// # Errors
    /// Rejects empty lists, duplicate/invalid owners and unsupported sizes.
    pub fn service_map(&self) -> Result<ChunkHashSlotMap<u64>, ChunkHashSlotError> {
        assign(&self.service_instances, false)
    }

    /// Build the complete initial storage map from explicitly selected groups.
    ///
    /// # Errors
    /// Rejects empty lists, duplicate owners and group-zero destinations.
    pub fn storage_map(&self) -> Result<ChunkHashSlotMap<ChunkStorageGroup>, ChunkHashSlotError> {
        assign(&self.storage_groups, true)
    }
}

fn assign<O: ChunkHashSlotOwner>(
    owners: &[O],
    interleaved: bool,
) -> Result<ChunkHashSlotMap<O>, ChunkHashSlotError> {
    let count = u32::try_from(owners.len()).map_err(|_| ChunkHashSlotError::InvalidHead)?;
    if count == 0 {
        return Err(ChunkHashSlotError::InvalidHead);
    }
    let mut bindings: Vec<_> = owners
        .iter()
        .map(|owner| ChunkHashSlotBinding {
            generation: 1,
            owner: *owner,
            hash_slots: ChunkHashSlotBitmap::default(),
        })
        .collect();
    for hash_slot in ChunkHashSlot::all() {
        let index = if interleaved {
            u64::from(hash_slot.value()) % u64::from(count)
        } else {
            u64::from(hash_slot.value()) * u64::from(count) / u64::from(CHUNK_HASH_SLOT_COUNT)
        };
        let index = usize::try_from(index).map_err(|_| ChunkHashSlotError::InvalidHead)?;
        bindings[index].hash_slots.insert(hash_slot);
    }
    ChunkHashSlotMap::new(
        ChunkHashSlotMapHead {
            layout_version: CHUNK_HASH_SLOT_LAYOUT_VERSION,
            generation: 1,
            owner_count: count,
        },
        bindings,
    )
}
