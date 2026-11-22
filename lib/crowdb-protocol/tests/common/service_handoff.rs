// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::chunk_hash_slot::{
    ChunkHashSlot, ChunkHashSlotAuthority, ChunkHashSlotTransfer, ChunkServiceIncarnation, ChunkStorageGroup,
};

pub struct TestServiceHandoff;

impl TestServiceHandoff {
    pub fn transfers() -> Vec<ChunkHashSlotTransfer> {
        [0, 1023]
            .map(|hash_slot| ChunkHashSlotTransfer {
                hash_slot: ChunkHashSlot::try_from(hash_slot).unwrap(),
                previous: Some(
                    ChunkHashSlotAuthority::new(1, ChunkServiceIncarnation::try_from([1; 16]).unwrap(), 7)
                        .unwrap(),
                ),
                target: ChunkHashSlotAuthority::new(
                    2,
                    ChunkServiceIncarnation::try_from([2; 16]).unwrap(),
                    8,
                )
                .unwrap(),
                storage: ChunkStorageGroup {
                    store_id: 0,
                    group_id: 1,
                },
            })
            .to_vec()
    }
}
