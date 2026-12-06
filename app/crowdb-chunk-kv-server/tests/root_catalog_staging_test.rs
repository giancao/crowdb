// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use bytes::Bytes;
use crowdb_chunk_kv_server::storage::open_root_catalog_for_tests;
use crowdb_paxos_kv_client::{BatchOp, GetOutcome, ReadMode};
use crowdb_protocol::chunk_kv::{
    ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogPartitionState, Id128, KeyRange, OwnerDescriptor,
    PartitionArtifact,
};
use crowdb_protocol::chunk_stream::StreamName;
use crowdb_tree_ffi::chunk::stage::{StageId, StagePack, StageRecord, StageState};
use crowdb_tree_ffi::{ChunkRootCatalog, CtError, RootCatalogObject};
use std::sync::Arc;
#[path = "common/metadata.rs"]
mod metadata;

fn entry(epoch: u64) -> ChunkKvRangeCatalogEntry {
    ChunkKvRangeCatalogEntry {
        partition_id: Id128 { high: 1, low: 1 },
        range: KeyRange {
            start: vec![],
            end: None,
        },
        owner: OwnerDescriptor {
            instance_id: epoch,
            rpc_endpoint: "127.0.0.1:1".into(),
        },
        owner_epoch: epoch,
        state: ChunkKvRangeCatalogPartitionState::Serving,
        artifact: PartitionArtifact {
            tree_id: 42,
            stream_name: StreamName { high: 1, low: 2 },
            tail_overlay: None,
        },
        transition_id: None,
    }
}
fn record(low: u64) -> StageRecord {
    StageRecord {
        tree_id: 42,
        id: StageId {
            owner_epoch: 1,
            operation_high: 100,
            operation_low: low,
        },
        revision: 1,
        chunk_high: 2_u64 << 56,
        chunk_low: low,
        capacity: 4096,
        offset: 0,
        purpose: 2,
        state: StageState::Reserved,
        manifest_generation: 0,
        packs: vec![],
    }
}
fn next(old: &StageRecord, state: StageState) -> StageRecord {
    let mut out = old.clone();
    out.revision += 1;
    out.state = state;
    out
}
#[tokio::test]
async fn callback_stage_roundtrip_survives_reopen_and_retries_the_same_operation() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open_root_catalog_for_tests(metadata.client.clone(), 0, 1, &entry(1))
        .await
        .unwrap();
    let catalog = ChunkRootCatalog::open_callback(Arc::clone(&store)).unwrap();
    assert!(catalog.supports_staging());
    let first = record(1);
    assert_eq!(catalog.load_stage(42, first.id), Err(CtError::NotSupported));
    catalog
        .compare_stage_async(42, 1, None, Some(&first))
        .await
        .unwrap();
    // Discarding the first result models a successful commit whose reply was lost.
    catalog
        .compare_stage_async(42, 1, None, Some(&first))
        .await
        .unwrap();
    assert_eq!(
        store.load_stage_async(42, first.id).await.unwrap(),
        Some(first.clone())
    );
    let mut writing = next(&first, StageState::Writing);
    writing.packs.push(StagePack {
        offset: 0,
        length: 4096,
        checksum: 7,
    });
    catalog
        .compare_stage_async(42, 1, Some(&first), Some(&writing))
        .await
        .unwrap();
    catalog
        .compare_stage_async(42, 1, Some(&first), Some(&writing))
        .await
        .unwrap();
    let second = record(2);
    catalog
        .compare_stage_async(42, 1, None, Some(&second))
        .await
        .unwrap();
    assert_eq!(
        store.list_stages_async(42, None, 1).await.unwrap(),
        vec![writing.clone()]
    );
    assert_eq!(
        store.list_stages_async(42, Some(first.id), 1).await.unwrap(),
        vec![second]
    );
    drop(catalog);
    drop(store);
    let reopened = open_root_catalog_for_tests(metadata.client.clone(), 0, 1, &entry(1))
        .await
        .unwrap();
    assert_eq!(
        reopened.load_stage_async(42, first.id).await.unwrap(),
        Some(writing)
    );
}
/// A writer puts its batches into one chunk one after another: each batch is
/// a stage of its own that names the same chunk and owns its own range.
#[tokio::test]
async fn one_writer_stages_several_ranges_of_a_chunk_and_no_other_writer_can() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open_root_catalog_for_tests(metadata.client.clone(), 0, 1, &entry(1))
        .await
        .unwrap();
    let catalog = ChunkRootCatalog::open_callback(Arc::clone(&store)).unwrap();
    let first = record(1);
    catalog
        .compare_stage_async(42, 1, None, Some(&first))
        .await
        .unwrap();
    // The next batch of the same writer, right behind the first in the chunk.
    let second = StageRecord {
        id: StageId {
            operation_low: 2,
            ..first.id
        },
        offset: 4096,
        ..first.clone()
    };
    catalog
        .compare_stage_async(42, 1, None, Some(&second))
        .await
        .unwrap();
    // Each stage moves on by itself.
    let writing = next(&second, StageState::Writing);
    catalog
        .compare_stage_async(42, 1, Some(&second), Some(&writing))
        .await
        .unwrap();
    assert_eq!(
        store.load_stage_async(42, first.id).await.unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        store.load_stage_async(42, second.id).await.unwrap(),
        Some(writing)
    );

    // A writer with another namespace cannot put a stage into the chunk.
    for id in [
        StageId {
            operation_high: 101,
            operation_low: 3,
            ..first.id
        },
        StageId {
            operation_low: (7 << 32) | 3,
            ..first.id
        },
    ] {
        let stranger = StageRecord {
            id,
            offset: 8192,
            ..first.clone()
        };
        assert_eq!(
            catalog.compare_stage_async(42, 1, None, Some(&stranger)).await,
            Err(CtError::Unavailable),
            "{id:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn epoch_fencing_rejects_stale_transitions_and_keeps_unresolved_allocations() {
    let metadata = metadata::TestMetadata::start().await;
    let old = open_root_catalog_for_tests(metadata.client.clone(), 0, 1, &entry(1))
        .await
        .unwrap();
    let first = record(1);
    old.compare_stage_async(42, 1, None, Some(&first)).await.unwrap();
    let writing = next(&first, StageState::Writing);
    let current = open_root_catalog_for_tests(metadata.client.clone(), 0, 1, &entry(2))
        .await
        .unwrap();
    assert_eq!(
        old.compare_stage_async(42, 1, Some(&first), Some(&writing)).await,
        Err(CtError::Unavailable)
    );
    assert_eq!(
        current
            .compare_stage_async(42, 2, Some(&first), Some(&writing))
            .await,
        Err(CtError::Unavailable)
    );
    assert_eq!(current.load_stage_async(42, first.id).await.unwrap(), Some(first));
    assert_eq!(current.list_stages_async(42, None, 64).await.unwrap().len(), 1);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_cas_and_cleanup_cannot_skip_reclamation_completion() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open_root_catalog_for_tests(metadata.client.clone(), 0, 1, &entry(1))
        .await
        .unwrap();
    let catalog = ChunkRootCatalog::open_callback(Arc::clone(&store)).unwrap();
    let first = record(1);
    catalog
        .compare_stage_async(42, 1, None, Some(&first))
        .await
        .unwrap();
    let writing = next(&first, StageState::Writing);
    catalog
        .compare_stage_async(42, 1, Some(&first), Some(&writing))
        .await
        .unwrap();
    let stale_retired = next(&first, StageState::Retired);
    assert_eq!(
        catalog
            .compare_stage_async(42, 1, Some(&first), Some(&stale_retired))
            .await,
        Err(CtError::Unavailable)
    );
    assert_eq!(
        catalog.compare_stage_async(42, 1, Some(&writing), None).await,
        Err(CtError::InvalidArgument)
    );
    let mut last = writing;
    for state in [StageState::Retired, StageState::Deleting, StageState::Reclaimed] {
        let value = next(&last, state);
        catalog
            .compare_stage_async(42, 1, Some(&last), Some(&value))
            .await
            .unwrap();
        last = value;
    }
    catalog
        .compare_stage_async(42, 1, Some(&last), None)
        .await
        .unwrap();
    catalog
        .compare_stage_async(42, 1, Some(&last), None)
        .await
        .unwrap();
    assert_eq!(store.load_stage_async(42, last.id).await.unwrap(), None);
    assert!(store.list_stages_async(42, None, 1).await.unwrap().is_empty());
}
fn key(kind: &[u8], id: u64) -> Vec<u8> {
    let mut key = b"\0crowdb/chunk-kv/root/v1/".to_vec();
    key.extend_from_slice(&42_u64.to_be_bytes());
    key.push(b'/');
    key.extend_from_slice(kind);
    key.push(b'/');
    key.extend_from_slice(&id.to_be_bytes());
    key
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pin_invalidates_a_reclamation_proof_at_the_shared_authority_key() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open_root_catalog_for_tests(metadata.client.clone(), 0, 1, &entry(1))
        .await
        .unwrap();
    for generation in 1..=4 {
        store
            .publish(42, generation - 1, 1, generation, b"manifest")
            .await
            .unwrap();
    }
    let authority = key(b"authority", 0);
    let GetOutcome::Found { value, revision } = metadata
        .client
        .get(0, 1, &authority, ReadMode::Linearizable, None)
        .await
        .unwrap()
    else {
        panic!("authority must exist");
    };
    store.pin_generation_async(42, 1, 1, 1).await.unwrap();
    let ops = [
        BatchOp::Put {
            key: Bytes::from(authority.clone()),
            value,
        },
        BatchOp::Delete {
            key: Bytes::from(key(b"manifest", 1)),
        },
    ];
    assert!(matches!(
        metadata
            .client
            .batch_write_cas(0, 1, &ops, &authority, revision)
            .await,
        Err(crowdb_paxos_kv_client::Error::CasFailed { .. } | crowdb_paxos_kv_client::Error::CasBusy)
    ));
    assert_eq!(store.reclaim_before_async(42, 4).await.unwrap(), 0);
    store.unpin_generation_async(42, 1, 1).await.unwrap();
    assert_eq!(store.reclaim_before_async(42, u64::MAX).await.unwrap(), 2);
    assert_eq!(
        store
            .load_async(42, RootCatalogObject::Manifest(1))
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store.pin_generation_async(42, 2, 2, 1).await,
        Err(CtError::NotFound)
    );
    assert!(store
        .load_async(42, RootCatalogObject::Manifest(3))
        .await
        .unwrap()
        .is_some());
}
