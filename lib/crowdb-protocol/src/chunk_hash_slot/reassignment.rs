// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Complete epoch snapshots; every regrant advances only the affected hash slots.

use super::{
    ChunkHashSlot, ChunkHashSlotAuthority, ChunkHashSlotBinding, ChunkHashSlotBitmap, ChunkHashSlotError,
    ChunkHashSlotMap,
};
use std::collections::{HashMap, HashSet};

impl ChunkHashSlotMap<ChunkHashSlotAuthority> {
    /// Reassign or regrant hash slots, including same-instance restart. Unmoved epochs stay unchanged.
    /// Incarnation is retained as diagnostic data and never gates the reassignment.
    ///
    /// # Errors
    /// Rejects duplicate hash slots, invalid owners and exhausted publication or hash slot epochs.
    pub fn reassign(&self, assignments: &[(ChunkHashSlot, u64)]) -> Result<Self, ChunkHashSlotError> {
        let generation = self
            .head()
            .generation
            .checked_add(1)
            .ok_or(ChunkHashSlotError::InvalidHead)?;
        let mut targets = HashMap::with_capacity(assignments.len());
        let mut seen = HashSet::with_capacity(assignments.len());
        for &(hash_slot, instance_id) in assignments {
            let previous = self.owner(hash_slot);
            let epoch = previous
                .generation()
                .checked_add(1)
                .ok_or(ChunkHashSlotError::InvalidHead)?;
            if !seen.insert(hash_slot) {
                return Err(ChunkHashSlotError::InvalidOwner);
            }
            let target = ChunkHashSlotAuthority::new(instance_id, previous.incarnation(), epoch)
                .map_err(|_| ChunkHashSlotError::InvalidOwner)?;
            targets.insert(hash_slot, target);
        }
        let mut owners: HashMap<_, ChunkHashSlotBitmap> = HashMap::new();
        for hash_slot in ChunkHashSlot::all() {
            owners
                .entry(
                    targets
                        .get(&hash_slot)
                        .copied()
                        .unwrap_or_else(|| self.owner(hash_slot)),
                )
                .or_default()
                .insert(hash_slot);
        }
        let mut bindings: Vec<_> = owners
            .into_iter()
            .map(|(owner, hash_slots)| ChunkHashSlotBinding {
                generation,
                owner,
                hash_slots,
            })
            .collect();
        bindings.sort_by_key(|binding| binding.owner.to_fence_value());
        let mut head = self.head().clone();
        head.generation = generation;
        head.owner_count = u32::try_from(bindings.len()).map_err(|_| ChunkHashSlotError::InvalidHead)?;
        Self::new(head, bindings)
    }
}
