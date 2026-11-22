// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::chunk_hash_slot::{
    ChunkHashSlot, ChunkHashSlotAuthority, ChunkHashSlotBinding, ChunkHashSlotMap, ChunkHashSlotMapHead,
    ChunkServiceIncarnation,
};

pub struct TestEpochLayout;
impl TestEpochLayout {
    pub fn map(
        generation: u64,
        changed: ChunkHashSlot,
        epoch: u64,
        owner: u64,
        incarnation: u8,
    ) -> ChunkHashSlotMap<ChunkHashSlotAuthority> {
        let identity = |owner, epoch| {
            ChunkHashSlotAuthority::new(
                owner,
                ChunkServiceIncarnation::try_from([incarnation; 16]).unwrap(),
                epoch,
            )
            .unwrap()
        };
        let bindings = if owner == 1 && epoch == 1 {
            vec![ChunkHashSlotBinding {
                generation,
                owner: identity(1, 1),
                hash_slots: ChunkHashSlot::all().collect(),
            }]
        } else {
            vec![
                ChunkHashSlotBinding {
                    generation,
                    owner: identity(1, 1),
                    hash_slots: ChunkHashSlot::all()
                        .filter(|hash_slot| *hash_slot != changed)
                        .collect(),
                },
                ChunkHashSlotBinding {
                    generation,
                    owner: identity(owner, epoch),
                    hash_slots: [changed].into_iter().collect(),
                },
            ]
        };
        ChunkHashSlotMap::new(
            ChunkHashSlotMapHead {
                layout_version: 1,
                generation,
                owner_count: u32::try_from(bindings.len()).unwrap(),
            },
            bindings,
        )
        .unwrap()
    }
}
