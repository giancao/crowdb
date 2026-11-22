// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;

use crowdb_paxos_kv::cluster::{
    group::PxGroup, paxos_kv_server::PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole,
};
use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient};
use crowdb_protocol::chunk_hash_slot::{
    ChunkHashSlot, ChunkHashSlotBinding, ChunkHashSlotBitmap, ChunkHashSlotMap, ChunkHashSlotMapHead,
    CHUNK_HASH_SLOT_LAYOUT_VERSION,
};

pub struct TestHashSlotMap {
    store: Arc<PxKvStore>,
    pub kv: Arc<PaxosKvClient>,
}

impl TestHashSlotMap {
    pub async fn start() -> Self {
        let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
        store.add_group(PxGroup::new(
            0,
            PxLocalReplica::new(1, PxLocalReplicaRole::Leader),
        ));
        store.start().await.unwrap();
        let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(vec![])));
        kv.seed_leader(0, 0, store.listen_addr().unwrap().to_string());
        Self { store, kv }
    }
}

impl Drop for TestHashSlotMap {
    fn drop(&mut self) {
        self.store.stop();
    }
}

pub fn services(first: u64, count: u32) -> ChunkHashSlotMap<u64> {
    ChunkHashSlotMap::new(
        ChunkHashSlotMapHead {
            layout_version: CHUNK_HASH_SLOT_LAYOUT_VERSION,
            generation: 1,
            owner_count: count,
        },
        (first..first + u64::from(count))
            .map(|owner| ChunkHashSlotBinding {
                generation: 1,
                owner,
                hash_slots: if owner == first {
                    ChunkHashSlot::all().collect()
                } else {
                    ChunkHashSlotBitmap::default()
                },
            })
            .collect(),
    )
    .unwrap()
}
