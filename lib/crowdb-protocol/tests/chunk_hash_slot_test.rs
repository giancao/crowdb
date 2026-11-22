// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::chunk_hash_slot::{
    ChunkHashSlot, ChunkHashSlotBinding, ChunkHashSlotBitmap, ChunkHashSlotBootstrap, ChunkHashSlotError,
    ChunkHashSlotMap, ChunkHashSlotMapHead, ChunkStorageGroup, CHUNK_HASH_SLOT_LAYOUT_VERSION,
};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::key::{
    ChunkHashSlotMapHeadKey, ChunkServiceHashSlotsKey, ChunkStorageHashSlotsKey, TextKey,
};

fn head(count: u32) -> ChunkHashSlotMapHead {
    ChunkHashSlotMapHead {
        layout_version: CHUNK_HASH_SLOT_LAYOUT_VERSION,
        generation: 7,
        owner_count: count,
    }
}

#[test]
fn explicit_bootstrap_assigns_independent_balanced_maps() {
    let bootstrap = ChunkHashSlotBootstrap {
        service_instances: vec![11, 12, 13],
        storage_groups: (1..=3)
            .map(|group_id| ChunkStorageGroup {
                store_id: 0,
                group_id,
            })
            .collect(),
    };
    let service = bootstrap.service_map().unwrap();
    let storage = bootstrap.storage_map().unwrap();
    for entry in service.bindings() {
        assert!((341..=342).contains(&entry.hash_slots.hash_slots().count()));
        let groups: std::collections::HashSet<_> = entry
            .hash_slots
            .hash_slots()
            .map(|hash_slot| storage.owner(hash_slot))
            .collect();
        assert_eq!(groups.len(), 3);
    }
    for entry in storage.bindings() {
        assert!((341..=342).contains(&entry.hash_slots.hash_slots().count()));
    }
    let invalid = ChunkHashSlotBootstrap {
        service_instances: vec![11, 11],
        ..bootstrap.clone()
    };
    assert!(invalid.service_map().is_err());
    let invalid = ChunkHashSlotBootstrap {
        storage_groups: vec![ChunkStorageGroup {
            store_id: 0,
            group_id: 0,
        }],
        ..bootstrap
    };
    assert!(invalid.storage_map().is_err());
}

fn bindings() -> Vec<ChunkHashSlotBinding<u64>> {
    (1..=3)
        .map(|owner| ChunkHashSlotBinding {
            generation: 7,
            owner,
            hash_slots: ChunkHashSlot::all()
                .filter(|s| u64::from(s.value()) % 3 + 1 == owner)
                .collect(),
        })
        .collect()
}

#[test]
fn bitmap_uses_exact_wire_size_and_lsb_bit_order() {
    let hash_slots = [0, 7, 8, 1023].map(|s| ChunkHashSlot::try_from(s).unwrap());
    let bitmap: ChunkHashSlotBitmap = hash_slots.into_iter().collect();
    let bytes = bitmap.as_bytes();
    assert_eq!(bytes.len(), 128);
    assert_eq!((bytes[0], bytes[1], bytes[127]), (129, 1, 128));
    assert_eq!(bitmap.hash_slots().collect::<Vec<_>>(), hash_slots);
    let encoded = serde_json::to_vec(&bitmap).unwrap();
    assert_eq!(
        serde_json::from_slice::<ChunkHashSlotBitmap>(&encoded).unwrap(),
        bitmap
    );
    for length in [0, 127, 129, 8192] {
        let value = serde_json::to_vec(&vec![0u8; length]).unwrap();
        assert!(serde_json::from_slice::<ChunkHashSlotBitmap>(&value).is_err());
    }
    assert!(ChunkHashSlot::try_from(1024).is_err());
    assert!(serde_json::from_str::<ChunkHashSlot>("65535").is_err());
}

#[test]
fn maps_cover_disjoint_hash_slots_with_independent_owners_and_generations() {
    let mut service = bindings();
    service.push(ChunkHashSlotBinding {
        generation: 7,
        owner: 4,
        hash_slots: ChunkHashSlotBitmap::default(),
    });
    let service = ChunkHashSlotMap::new(head(4), service).unwrap();
    assert!(service.bindings()[3].hash_slots.is_empty());
    let storage: Vec<_> = (1..=3)
        .map(|group_id| ChunkHashSlotBinding {
            generation: 11,
            owner: ChunkStorageGroup {
                store_id: 0,
                group_id,
            },
            hash_slots: ChunkHashSlot::all()
                .filter(|s| u64::from(s.value() / 16) % 3 + 1 == group_id)
                .collect(),
        })
        .collect();
    let storage = ChunkHashSlotMap::new(
        ChunkHashSlotMapHead {
            generation: 11,
            ..head(3)
        },
        storage,
    )
    .unwrap();
    assert_eq!(service.bindings().len() + storage.bindings().len(), 7);
    for hash_slot in ChunkHashSlot::all() {
        assert_eq!(service.owner(hash_slot), u64::from(hash_slot.value()) % 3 + 1);
        assert_eq!(
            storage.owner(hash_slot).group_id,
            u64::from(hash_slot.value() / 16) % 3 + 1
        );
    }
}

#[test]
fn reject_incomplete_ambiguous_or_mixed_maps() {
    let mut entries = bindings();
    entries[0].hash_slots = ChunkHashSlotBitmap::default();
    assert!(matches!(
        ChunkHashSlotMap::new(head(3), entries),
        Err(ChunkHashSlotError::Missing(0))
    ));
    let mut entries = bindings();
    entries[1].hash_slots.insert(ChunkHashSlot::try_from(0).unwrap());
    assert!(matches!(
        ChunkHashSlotMap::new(head(3), entries),
        Err(ChunkHashSlotError::Overlap(0))
    ));
    let mut entries = bindings();
    entries[1].generation += 1;
    assert!(matches!(
        ChunkHashSlotMap::new(head(3), entries),
        Err(ChunkHashSlotError::MixedGeneration)
    ));
    let mut entries = bindings();
    entries[1].owner = entries[0].owner;
    assert!(matches!(
        ChunkHashSlotMap::new(head(3), entries),
        Err(ChunkHashSlotError::InvalidOwner)
    ));
    for invalid in [
        ChunkHashSlotMapHead {
            layout_version: 0,
            ..head(3)
        },
        ChunkHashSlotMapHead {
            generation: 0,
            ..head(3)
        },
        head(2),
    ] {
        assert!(matches!(
            ChunkHashSlotMap::new(invalid, bindings()),
            Err(ChunkHashSlotError::InvalidHead)
        ));
    }
    let entries = vec![ChunkHashSlotBinding {
        generation: 7,
        owner: ChunkStorageGroup {
            store_id: 1,
            group_id: 0,
        },
        hash_slots: ChunkHashSlot::all().collect(),
    }];
    assert!(matches!(
        ChunkHashSlotMap::new(head(1), entries),
        Err(ChunkHashSlotError::InvalidOwner)
    ));
}

#[test]
fn hash_has_fixed_canonical_input_independent_of_maps() {
    let id = ChunkId {
        high: 0x0102_0304_0506_0708,
        low: 0x1112_1314_1516_1718,
    };
    let expected =
        xxhash_rust::xxh64::xxh64(&[1, 2, 3, 4, 5, 6, 7, 8, 17, 18, 19, 20, 21, 22, 23, 24], 0) % 1024;
    assert_eq!(u64::from(ChunkHashSlot::for_chunk(&id).value()), expected);
    let mut seen = [false; 1024];
    for low in 0..32_768 {
        seen[usize::from(ChunkHashSlot::for_chunk(&ChunkId { high: 1 << 56, low }).value())] = true;
    }
    assert!(seen.into_iter().all(|visited| visited));
}

#[test]
fn owner_keys_and_heads_use_separate_namespaces() {
    let service = ChunkServiceHashSlotsKey { instance_id: 42 };
    let storage = ChunkStorageHashSlotsKey {
        store_id: 0,
        group_id: 3,
    };
    assert_eq!(service.to_path(), "/chunkdb/hash_slot_service/42");
    assert_eq!(storage.to_path(), "/chunkdb/hash_slot_storage/0/3");
    assert_eq!(
        ChunkServiceHashSlotsKey::from_path(&service.to_path()).unwrap(),
        service
    );
    assert_eq!(
        ChunkStorageHashSlotsKey::from_path(&storage.to_path()).unwrap(),
        storage
    );
    for key in [ChunkHashSlotMapHeadKey::Service, ChunkHashSlotMapHeadKey::Storage] {
        assert_eq!(ChunkHashSlotMapHeadKey::from_path(&key.to_path()).unwrap(), key);
        assert!(!key.to_path().starts_with(&ChunkServiceHashSlotsKey::prefix_all()));
        assert!(!key.to_path().starts_with(&ChunkStorageHashSlotsKey::prefix_all()));
    }
    for path in [
        "/chunkdb/hash_slot_service/",
        "/chunkdb/hash_slot_service/1/2",
        "/chunkdb/range_bind/1",
    ] {
        assert!(ChunkServiceHashSlotsKey::from_path(path).is_err());
    }
}
