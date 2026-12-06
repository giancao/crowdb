// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/chunk_hash_slot_publication.rs"]
mod fixture;
#[path = "common/publication_peer.rs"]
mod peer;

use crowdb_paxos_kv::cluster::group::PxGroup;
use crowdb_paxos_kv_client::{
    ChunkHashSlotMapClient, ChunkServiceSnapshot, ClientConfig, Error, PaxosKvClient,
};
use crowdb_protocol::{
    chunk_hash_slot::{ChunkHashSlot, ChunkHashSlotAuthority, ChunkHashSlotMap},
    key::{ChunkHashSlotMapHeadKey, TextKey},
};
use fixture::TestChunkHashSlotPublication;
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};

/// A second instance, and a restarted one, start from the same bootstrap after
/// the first has published epochs and the monitor has moved hash slots.
#[tokio::test]
async fn a_bootstrap_repeated_on_an_initialized_cluster_keeps_the_served_assignment() {
    let fixture = TestChunkHashSlotPublication::start().await;
    let maps = ChunkHashSlotMapClient::new(Arc::clone(&fixture.kv));
    let bootstrap = crowdb_protocol::chunk_hash_slot::ChunkHashSlotBootstrap {
        service_instances: vec![1, 2],
        storage_groups: vec![crowdb_protocol::chunk_hash_slot::ChunkStorageGroup {
            store_id: 0,
            group_id: 1,
        }],
    };
    assert!(
        maps.initialize_layout(&bootstrap).await.is_err(),
        "the plain layout check refuses a map whose epochs were published"
    );
    maps.initialize_dynamic_layout(&bootstrap).await.unwrap();
    let before = maps.read_service_snapshot().await.unwrap();
    let moved: Vec<_> = ChunkHashSlot::all()
        .filter(|hash_slot| before.service().owner(*hash_slot) == 1)
        .take(8)
        .map(|hash_slot| (hash_slot, 2))
        .collect();
    maps.publish_service_epochs(&before.authority().reassign(&moved).unwrap())
        .await
        .unwrap();
    let served = maps.read_service_snapshot().await.unwrap();
    maps.initialize_dynamic_layout(&bootstrap).await.unwrap();
    assert_complete(&maps.read_service_snapshot().await.unwrap(), served.authority());
}

#[tokio::test]
async fn ambiguous_publication_does_not_rebase_after_busy_reconciliation() {
    let peer = peer::TestPublicationPeer::start().await;
    let kv = Arc::new(PaxosKvClient::new(ClientConfig::new(vec![])));
    kv.seed_leader(0, 0, peer.endpoint.clone());
    let maps = ChunkHashSlotMapClient::new(kv);
    let before = maps.read_service_snapshot().await.unwrap();
    let hash_slots: Vec<_> = ChunkHashSlot::all()
        .filter(|hash_slot| before.service().owner(*hash_slot) == 1)
        .map(|hash_slot| (hash_slot, 1))
        .collect();
    let expected = before.authority().reassign(&hash_slots).unwrap();
    let result = maps.regrant_service_epochs(1).await;
    assert!(
        matches!(result, Err(Error::OutcomeUnknown)),
        "ambiguous publication must not become retryable: {result:?}; submissions={}; generation={}",
        peer.submissions.load(Ordering::Acquire),
        peer.committed_generation.load(Ordering::Acquire)
    );
    assert_eq!(peer.submissions.load(Ordering::Acquire), 1);
    assert_complete(&maps.read_service_snapshot().await.unwrap(), &expected);
}

async fn wait_for_head_admission(group: &PxGroup) {
    let key = ChunkHashSlotMapHeadKey::Service.to_path();
    tokio::time::timeout(Duration::from_secs(1), async {
        while !group.conditional_write_pending_for_tests(key.as_bytes()) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("publication must reach the held head admission");
}

fn assert_complete(actual: &ChunkServiceSnapshot, expected: &ChunkHashSlotMap<ChunkHashSlotAuthority>) {
    assert_eq!(actual.authority().head(), expected.head());
    assert_eq!(actual.service().head().generation, expected.head().generation);
    for hash_slot in ChunkHashSlot::all() {
        assert_eq!(actual.authority().owner(hash_slot), expected.owner(hash_slot));
        assert_eq!(
            actual.service().owner(hash_slot),
            expected.owner(hash_slot).instance_id()
        );
    }
}

#[tokio::test]
async fn fixed_intent_caller_observes_busy_then_reconciles_before_explicit_republication() {
    let test = TestChunkHashSlotPublication::start().await;
    let maps = ChunkHashSlotMapClient::new(Arc::clone(&test.kv));
    let before = maps.read_service_snapshot().await.unwrap();
    let storage = maps.read_storage().await.unwrap();
    let revision = test.head_revision().await;
    let next = before
        .authority()
        .reassign(&[(ChunkHashSlot::try_from(0).unwrap(), 3)])
        .unwrap();
    let group = test.store.get_group(0).unwrap();
    let permits = group.try_acquire_all_inflight_permits();
    let kv = Arc::clone(&test.kv);
    let pending = next.clone();
    let first = tokio::spawn(async move {
        ChunkHashSlotMapClient::new(kv)
            .publish_service_epochs(&pending)
            .await
    });
    wait_for_head_admission(&group).await;

    assert!(matches!(
        maps.publish_service_epochs(&next).await,
        Err(Error::CasBusy)
    ));
    assert!(!first.is_finished());
    assert_complete(&maps.read_service_snapshot().await.unwrap(), before.authority());
    assert_eq!(test.head_revision().await, revision);
    assert_eq!(maps.read_storage().await.unwrap().bindings(), storage.bindings());

    drop(permits);
    first.await.unwrap().unwrap();
    let committed = maps.read_service_snapshot().await.unwrap();
    assert_complete(&committed, &next);
    assert_eq!(maps.read_storage().await.unwrap().bindings(), storage.bindings());
    let committed_revision = test.head_revision().await;

    // The caller now has a complete committed witness for its original intent.
    maps.publish_service_epochs(&next).await.unwrap();
    assert_complete(&maps.read_service_snapshot().await.unwrap(), &next);
    assert_eq!(test.head_revision().await, committed_revision);
}

#[tokio::test]
async fn restart_regrant_exhausts_busy_policy_then_recomputes_only_current_owned_hash_slots() {
    let test = TestChunkHashSlotPublication::start().await;
    let maps = ChunkHashSlotMapClient::new(Arc::clone(&test.kv));
    let before = maps.read_service_snapshot().await.unwrap();
    let storage = maps.read_storage().await.unwrap();
    let revision = test.head_revision().await;
    let next = before
        .authority()
        .reassign(&[(ChunkHashSlot::try_from(0).unwrap(), 3)])
        .unwrap();
    let group = test.store.get_group(0).unwrap();
    let permits = group.try_acquire_all_inflight_permits();
    let kv = Arc::clone(&test.kv);
    let pending = next.clone();
    let first = tokio::spawn(async move {
        ChunkHashSlotMapClient::new(kv)
            .publish_service_epochs(&pending)
            .await
    });
    wait_for_head_admission(&group).await;

    assert!(matches!(
        maps.regrant_service_epochs(2).await,
        Err(Error::CasBusy)
    ));
    assert!(!first.is_finished());
    assert_complete(&maps.read_service_snapshot().await.unwrap(), before.authority());
    assert_eq!(test.head_revision().await, revision);
    assert_eq!(maps.read_storage().await.unwrap().bindings(), storage.bindings());

    drop(permits);
    first.await.unwrap().unwrap();
    assert_complete(&maps.read_service_snapshot().await.unwrap(), &next);
    assert_eq!(maps.read_storage().await.unwrap().bindings(), storage.bindings());
    let hash_slots: Vec<_> = ChunkHashSlot::all()
        .filter(|hash_slot| next.owner(*hash_slot).instance_id() == 2)
        .map(|hash_slot| (hash_slot, 2))
        .collect();
    let expected = next.reassign(&hash_slots).unwrap();

    // Restart intent is instance-scoped; it deliberately uses the current map.
    maps.regrant_service_epochs(2).await.unwrap();
    assert_complete(&maps.read_service_snapshot().await.unwrap(), &expected);
    assert_eq!(maps.read_storage().await.unwrap().bindings(), storage.bindings());
}
