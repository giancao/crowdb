// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::hash_slot_map::{services, TestGroup0};
use crowdb_paxos_kv_client::{ChunkHashSlotMapClient, GetOutcome, ReadMode};
use crowdb_protocol::key::{ChunkServiceHashSlotsKey, TextKey};
use std::sync::Arc;

#[tokio::test]
#[ignore = "requires the owned release-container Group-0 hash slot map profile"]
async fn corrupt_owner_and_partial_generation_fail_closed() {
    let test = TestGroup0::start().await;
    let client = ChunkHashSlotMapClient::new(Arc::clone(&test.kv));
    client.initialize_service(&services(10)).await.unwrap();
    let key = ChunkServiceHashSlotsKey { instance_id: 10 }.to_path();
    let mut binding = services(10).bindings()[0].clone();
    binding.generation = 2;
    test.kv
        .put(0, 0, key.as_bytes(), &serde_json::to_vec(&binding).unwrap(), None)
        .await
        .unwrap();
    assert!(client.read_service().await.is_err());
    binding.generation = 1;
    binding.owner = 12;
    test.kv
        .put(0, 0, key.as_bytes(), &serde_json::to_vec(&binding).unwrap(), None)
        .await
        .unwrap();
    assert!(client.read_service().await.is_err());
}

#[tokio::test]
#[ignore = "requires the owned release-container Group-0 hash slot map profile"]
async fn orphan_binding_is_preserved_without_creating_a_head() {
    let test = TestGroup0::start().await;
    let client = ChunkHashSlotMapClient::new(Arc::clone(&test.kv));
    let map = services(10);
    let key = ChunkServiceHashSlotsKey { instance_id: 10 }.to_path();
    let bytes = serde_json::to_vec(&map.bindings()[0]).unwrap();
    test.kv.put(0, 0, key.as_bytes(), &bytes, None).await.unwrap();
    assert!(client.initialize_service(&map).await.is_err());
    let GetOutcome::Found { value, .. } = test
        .kv
        .get(0, 0, key.as_bytes(), ReadMode::Linearizable, None)
        .await
        .unwrap()
    else {
        panic!("orphan record was lost");
    };
    assert_eq!(value.as_ref(), bytes.as_slice());
    assert!(client.read_service().await.is_err());
}
