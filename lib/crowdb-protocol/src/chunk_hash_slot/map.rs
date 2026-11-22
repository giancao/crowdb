// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::collections::HashSet;
use std::hash::Hash;

use serde::{Deserialize, Serialize};

use super::{
    ChunkHashSlot, ChunkHashSlotBitmap, ChunkHashSlotError, CHUNK_HASH_SLOT_COUNT,
    CHUNK_HASH_SLOT_LAYOUT_VERSION,
};

/// A committed head makes the complete owner layout visible to readers.
/// Service and storage heads have independent generations and namespaces.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkHashSlotMapHead {
    pub layout_version: u32,
    pub generation: u64,
    pub owner_count: u32,
}

/// Exactly one record per owner, including service owners with no hash slots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkHashSlotBinding<O> {
    pub generation: u64,
    pub owner: O,
    pub hash_slots: ChunkHashSlotBitmap,
}

/// Service maps use instance IDs; endpoint discovery is independent of ownership.
pub trait ChunkHashSlotOwner: Copy + Eq + Hash {
    fn is_valid(self) -> bool;
}

impl ChunkHashSlotOwner for u64 {
    fn is_valid(self) -> bool {
        self != 0
    }
}

impl ChunkHashSlotOwner for super::ChunkHashSlotAuthority {
    fn is_valid(self) -> bool {
        true
    }
}

/// An explicitly eligible direct-KV destination. Group zero is never eligible.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunkStorageGroup {
    pub store_id: u64,
    pub group_id: u64,
}

impl ChunkHashSlotOwner for ChunkStorageGroup {
    fn is_valid(self) -> bool {
        self.group_id != 0
    }
}

/// Validated immutable snapshot; hash slot lookup allocates nothing and takes no lock.
#[derive(Clone, Debug)]
pub struct ChunkHashSlotMap<O> {
    head: ChunkHashSlotMapHead,
    bindings: Vec<ChunkHashSlotBinding<O>>,
    owner_indices: Box<[usize; CHUNK_HASH_SLOT_COUNT as usize]>,
}

impl<O: ChunkHashSlotOwner> ChunkHashSlotMap<O> {
    /// Build a complete generation, rejecting holes, overlaps and duplicate owners.
    ///
    /// # Errors
    /// Returns a layout, generation, identity or coverage error without a partial map.
    pub fn new(
        head: ChunkHashSlotMapHead,
        bindings: Vec<ChunkHashSlotBinding<O>>,
    ) -> Result<Self, ChunkHashSlotError> {
        if head.layout_version != CHUNK_HASH_SLOT_LAYOUT_VERSION
            || head.generation == 0
            || head.owner_count == 0
            || usize::try_from(head.owner_count).ok() != Some(bindings.len())
        {
            return Err(ChunkHashSlotError::InvalidHead);
        }
        let mut owners = HashSet::with_capacity(bindings.len());
        let mut owner_indices = Box::new([usize::MAX; CHUNK_HASH_SLOT_COUNT as usize]);
        for (index, binding) in bindings.iter().enumerate() {
            if binding.generation != head.generation {
                return Err(ChunkHashSlotError::MixedGeneration);
            }
            if !binding.owner.is_valid() || !owners.insert(binding.owner) {
                return Err(ChunkHashSlotError::InvalidOwner);
            }
            for hash_slot in binding.hash_slots.hash_slots() {
                let entry = &mut owner_indices[usize::from(hash_slot.value())];
                if *entry != usize::MAX {
                    return Err(ChunkHashSlotError::Overlap(hash_slot.value()));
                }
                *entry = index;
            }
        }
        for hash_slot in ChunkHashSlot::all() {
            if owner_indices[usize::from(hash_slot.value())] == usize::MAX {
                return Err(ChunkHashSlotError::Missing(hash_slot.value()));
            }
        }
        Ok(Self {
            head,
            bindings,
            owner_indices,
        })
    }

    #[must_use]
    pub fn head(&self) -> &ChunkHashSlotMapHead {
        &self.head
    }

    #[must_use]
    pub fn bindings(&self) -> &[ChunkHashSlotBinding<O>] {
        &self.bindings
    }

    #[must_use]
    pub fn owner(&self, hash_slot: ChunkHashSlot) -> O {
        self.bindings[self.owner_indices[usize::from(hash_slot.value())]].owner
    }
}
