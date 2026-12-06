// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::handoff_fixture::TestHandoffCluster;
use crowdb_paxos_kv_client::ChunkHashSlotMapClient;
use crowdb_protocol::chunk_hash_slot::{
    ChunkHashSlot, ChunkHashSlotAuthority, ChunkHashSlotBinding, ChunkHashSlotBitmap, ChunkHashSlotMap,
    ChunkServiceIncarnation,
};
use crowdb_protocol::key::{ChunkServiceAuthorityKey, TextKey};
use std::{collections::HashMap, sync::Arc};

#[tokio::test]
#[ignore = "requires the owned release-container Group0 and data-group profile"]
async fn missing_cached_endpoint_refreshes_dynamic_owner_before_routing() {
    let test = TestHandoffCluster::start().await;
    let maps = ChunkHashSlotMapClient::new(Arc::clone(&test.kv));
    maps.initialize_service_epochs().await.unwrap();
    crowdb_paxos_kv_client::ServiceRegistryClient::from_shared(Arc::clone(&test.kv))
        .register_chunkdb(2, "127.0.0.1:17002")
        .await
        .unwrap();
    let before = maps.read_service_snapshot().await.unwrap();
    let chunk = (0..1024)
        .map(|low| crowdb_protocol::common::ChunkId { high: 0, low })
        .find(|id| before.service().owner(ChunkHashSlot::for_chunk(id)) == 1)
        .unwrap();
    let hash_slot = ChunkHashSlot::for_chunk(&chunk);
    let routes = crowdb_paxos_kv_client::RangeBindingClient::from_shared(Arc::clone(&test.kv));
    routes.refresh().await.unwrap();
    assert!(matches!(
        routes.route_hash_slot(hash_slot),
        Err(crowdb_paxos_kv_client::RangeRouteError::NoEndpoint(1))
    ));
    let after = before.authority().reassign(&[(hash_slot, 2)]).unwrap();
    maps.publish_service_epochs(&after).await.unwrap();
    let actual = routes.route(&chunk).await.unwrap();
    assert_eq!(actual.instance_id, 2);
    assert_eq!(actual.rpc_endpoint, "127.0.0.1:17002");
}

#[tokio::test]
#[ignore = "requires the owned release-container Group0 and data-group profile"]
async fn stale_epoch_publications_are_conflicts_and_concurrent_regrants_preserve_all_hash_slots() {
    let test = TestHandoffCluster::start().await;
    let client = ChunkHashSlotMapClient::new(Arc::clone(&test.kv));
    client.initialize_service_epochs().await.unwrap();
    let before = client.read_service_snapshot().await.unwrap();
    let stale = before
        .authority()
        .reassign(&[(ChunkHashSlot::try_from(0).unwrap(), 3)])
        .unwrap();
    let (first, second) = tokio::join!(client.regrant_service_epochs(1), client.regrant_service_epochs(2));
    first.unwrap();
    second.unwrap();
    assert!(matches!(
        client.publish_service_epochs(&stale).await,
        Err(crowdb_paxos_kv_client::Error::CasFailed { .. })
    ));
    let after = client.read_service_snapshot().await.unwrap();
    assert_eq!(
        after.service().head().generation,
        before.service().head().generation + 2
    );
    for hash_slot in ChunkHashSlot::all() {
        assert_eq!(
            after.service().owner(hash_slot),
            before.service().owner(hash_slot)
        );
        assert_eq!(
            after.authority().owner(hash_slot).generation(),
            before.authority().owner(hash_slot).generation() + 1
        );
    }
}

fn epochs(
    service: &crowdb_protocol::chunk_hash_slot::ChunkHashSlotMap<u64>,
    generation: u64,
    moved: Option<(ChunkHashSlot, u64, u64)>,
) -> ChunkHashSlotMap<ChunkHashSlotAuthority> {
    let mut entries: HashMap<_, ChunkHashSlotBitmap> = HashMap::new();
    for hash_slot in ChunkHashSlot::all() {
        let (owner, epoch) = moved
            .filter(|(selected, _, _)| *selected == hash_slot)
            .map_or((service.owner(hash_slot), 1), |(_, owner, epoch)| (owner, epoch));
        let identity =
            ChunkHashSlotAuthority::new(owner, ChunkServiceIncarnation::try_from([1; 16]).unwrap(), epoch)
                .unwrap();
        entries.entry(identity).or_default().insert(hash_slot);
    }
    let mut bindings: Vec<_> = entries
        .into_iter()
        .map(|(owner, hash_slots)| ChunkHashSlotBinding {
            generation,
            owner,
            hash_slots,
        })
        .collect();
    bindings.sort_by_key(|binding| {
        ChunkServiceAuthorityKey {
            authority: binding.owner,
        }
        .to_path()
    });
    let mut head = service.head().clone();
    head.generation = generation;
    head.owner_count = u32::try_from(bindings.len()).unwrap();
    ChunkHashSlotMap::new(head, bindings).unwrap()
}

#[tokio::test]
#[ignore = "requires the owned release-container Group0 and data-group profile"]
async fn complete_epoch_publication_is_atomic_idempotent_and_storage_independent() {
    let test = TestHandoffCluster::start().await;
    let client = ChunkHashSlotMapClient::new(Arc::clone(&test.kv));
    let service = client.read_service().await.unwrap();
    let storage = client.read_storage().await.unwrap();
    let bootstrap = epochs(&service, 2, None);
    client.publish_service_epochs(&bootstrap).await.unwrap();
    client.publish_service_epochs(&bootstrap).await.unwrap();
    let hash_slot = ChunkHashSlot::try_from(0).unwrap();
    let transfer = epochs(&service, 3, Some((hash_slot, 3, 2)));
    let (a, b) = tokio::join!(
        client.publish_service_epochs(&transfer),
        client.publish_service_epochs(&transfer)
    );
    assert!(
        matches!(
            (&a, &b),
            (Ok(()), Ok(()) | Err(crowdb_paxos_kv_client::Error::CasBusy))
                | (Err(crowdb_paxos_kv_client::Error::CasBusy), Ok(()))
        ),
        "first: {a:?}; second: {b:?}"
    );
    let after = client.read_service_snapshot().await.unwrap();
    assert_eq!(after.authority().head(), transfer.head());
    for current in ChunkHashSlot::all() {
        assert_eq!(after.authority().owner(current), transfer.owner(current));
        assert_eq!(
            after.service().owner(current),
            transfer.owner(current).instance_id()
        );
    }
    assert_eq!(
        client.read_storage().await.unwrap().bindings(),
        storage.bindings()
    );
    // A busy caller reconciles the completed publication before submitting again.
    client.publish_service_epochs(&transfer).await.unwrap();
    let repeated = client.read_service_snapshot().await.unwrap();
    assert_eq!(repeated.authority().head(), after.authority().head());
    assert_eq!(repeated.authority().bindings(), after.authority().bindings());
    assert_eq!(repeated.service().head(), after.service().head());
    assert_eq!(repeated.service().bindings(), after.service().bindings());
    let reused = epochs(&service, 4, Some((hash_slot, 1, 2)));
    assert!(client.publish_service_epochs(&reused).await.is_err());
    let rollback = epochs(&service, 4, None);
    assert!(client.publish_service_epochs(&rollback).await.is_err());
    let restart = epochs(&service, 4, Some((hash_slot, 3, 3)));
    client.publish_service_epochs(&restart).await.unwrap();
    assert_eq!(
        client
            .read_service_snapshot()
            .await
            .unwrap()
            .authority()
            .owner(hash_slot)
            .generation(),
        3
    );
    let key = ChunkServiceAuthorityKey {
        authority: restart.owner(hash_slot),
    }
    .to_path();
    test.kv.delete(0, 0, key.as_bytes(), None).await.unwrap();
    assert!(client.read_service_snapshot().await.is_err());
}

#[tokio::test]
#[ignore = "requires the owned release-container Group0 and data-group profile"]
async fn competing_publications_choose_one_complete_epoch_map_without_changing_data_fences() {
    let test = TestHandoffCluster::start().await;
    let client = ChunkHashSlotMapClient::new(Arc::clone(&test.kv));
    let service = client.read_service().await.unwrap();
    let initial = epochs(&service, 2, None);
    client.publish_service_epochs(&initial).await.unwrap();
    let hash_slot = ChunkHashSlot::try_from(0).unwrap();
    let a = initial.reassign(&[(hash_slot, 3)]).unwrap();
    let b = initial.reassign(&[(hash_slot, 4)]).unwrap();
    let (first, second) = tokio::join!(
        client.publish_service_epochs(&a),
        client.publish_service_epochs(&b)
    );
    assert_ne!(first.is_ok(), second.is_ok());
    let snapshot = client.read_service_snapshot().await.unwrap();
    assert_eq!(
        snapshot.service().owner(hash_slot),
        if first.is_ok() { 3 } else { 4 }
    );
    let path = crowdb_protocol::key::ChunkHashSlotFenceKey { hash_slot }.to_path();
    let original = test
        .kv
        .get(
            0,
            1,
            path.as_bytes(),
            crowdb_paxos_kv_client::ReadMode::Linearizable,
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(original, crowdb_paxos_kv_client::GetOutcome::Found { value, .. } if value.as_ref() == TestHandoffCluster::plan(2).record().transfers[0].previous.unwrap().to_fence_value())
    );
}
