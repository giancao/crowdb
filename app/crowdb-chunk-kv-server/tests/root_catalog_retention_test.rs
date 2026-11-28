// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_chunk_kv_server::storage::open_root_catalog_with_retention_for_tests;
use crowdb_protocol::chunk_kv::{
    ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogPartitionState, Id128, KeyRange, OwnerDescriptor,
    PartitionArtifact,
};
use crowdb_protocol::chunk_stream::StreamName;
use crowdb_tree_ffi::{RootCatalogObject, RootCatalogStore};
use std::sync::Arc;
#[path = "common/metadata.rs"]
mod metadata;

const HOUR_MS: u64 = 3_600_000;

fn entry() -> ChunkKvRangeCatalogEntry {
    ChunkKvRangeCatalogEntry {
        partition_id: Id128 { high: 1, low: 1 },
        range: KeyRange {
            start: vec![],
            end: None,
        },
        owner: OwnerDescriptor {
            instance_id: 1,
            rpc_endpoint: "127.0.0.1:1".into(),
        },
        owner_epoch: 1,
        state: ChunkKvRangeCatalogPartitionState::Serving,
        artifact: PartitionArtifact {
            tree_id: 42,
            stream_name: StreamName { high: 1, low: 2 },
            tail_overlay: None,
        },
        transition_id: None,
    }
}

fn now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// An empty root manifest of the current format: only the fields the commit
/// time reader checks are set.
fn manifest(commit_time_ms: u64) -> Vec<u8> {
    let mut bytes = vec![0_u8; 252];
    bytes[..8].copy_from_slice(&0x3354_4F4F_524B_4843_u64.to_le_bytes());
    bytes[8..16].copy_from_slice(&4_u64.to_le_bytes());
    bytes[232..240].copy_from_slice(&commit_time_ms.to_le_bytes());
    let crc = crowdb_tree_ffi::crc32c(&bytes[..248]);
    bytes[248..].copy_from_slice(&crc.to_le_bytes());
    bytes
}

async fn open(
    metadata: &metadata::TestMetadata,
    min_retained_roots: u64,
    duration_ms: u64,
) -> Arc<dyn RootCatalogStore> {
    open_root_catalog_with_retention_for_tests(
        metadata.client.clone(),
        0,
        1,
        &entry(),
        min_retained_roots,
        duration_ms,
    )
    .await
    .unwrap()
}

async fn publish(store: &Arc<dyn RootCatalogStore>, commit_times: &[u64]) {
    for (index, time) in commit_times.iter().enumerate() {
        let generation = index as u64 + 1;
        store
            .publish(42, generation - 1, 1, generation, &manifest(*time))
            .await
            .unwrap();
    }
}

async fn retained(store: &Arc<dyn RootCatalogStore>, generations: u64) -> Vec<u64> {
    let mut found = Vec::new();
    for generation in 1..=generations {
        if store
            .load_async(42, RootCatalogObject::Manifest(generation))
            .await
            .unwrap()
            .is_some()
        {
            found.push(generation);
        }
    }
    found
}

#[test]
fn commit_time_is_read_only_from_a_verified_manifest_of_the_current_format() {
    let bytes = manifest(1_700_000_000_123);
    assert_eq!(
        crowdb_tree_ffi::chunk::chunk_root_manifest_commit_time_ms(&bytes),
        Some(1_700_000_000_123)
    );
    let mut damaged = bytes.clone();
    damaged[100] ^= 1;
    assert_eq!(
        crowdb_tree_ffi::chunk::chunk_root_manifest_commit_time_ms(&damaged),
        None
    );
    assert_eq!(
        crowdb_tree_ffi::chunk::chunk_root_manifest_commit_time_ms(b"manifest"),
        None
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reclaims_only_generations_beyond_the_count_that_are_also_older_than_the_duration() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 3, HOUR_MS).await;
    let now = now_ms();
    let old = now - 2 * HOUR_MS;
    let recent = now - 600_000;
    publish(&store, &[old, old, recent, recent, recent, recent]).await;
    // Generations 1..=3 are beyond the newest three; the third is not yet an
    // hour old, so reclamation stops there.
    assert_eq!(store.reclaim_before_async(42, 6).await.unwrap(), 2);
    assert_eq!(retained(&store, 6).await, vec![3, 4, 5, 6]);
    assert_eq!(store.reclaim_before_async(42, 6).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn expired_generations_within_the_count_stay() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 3, HOUR_MS).await;
    let old = now_ms() - 2 * HOUR_MS;
    publish(&store, &[old; 6]).await;
    assert_eq!(store.reclaim_before_async(42, 6).await.unwrap(), 3);
    assert_eq!(retained(&store, 6).await, vec![4, 5, 6]);
    assert_eq!(store.reclaim_before_async(42, 6).await.unwrap(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unknown_or_future_commit_time_never_expires() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 1, HOUR_MS).await;
    let now = now_ms();
    let old = now - 2 * HOUR_MS;
    // Generation 2 has a commit time in the future, generation 3 is not a
    // readable manifest: both stop the prefix even though later roots expired.
    store.publish(42, 0, 1, 1, &manifest(old)).await.unwrap();
    store
        .publish(42, 1, 1, 2, &manifest(now + 24 * HOUR_MS))
        .await
        .unwrap();
    store.publish(42, 2, 1, 3, b"not a manifest").await.unwrap();
    for generation in 4..=6 {
        store
            .publish(42, generation - 1, 1, generation, &manifest(old))
            .await
            .unwrap();
    }
    assert_eq!(store.reclaim_before_async(42, 6).await.unwrap(), 1);
    assert_eq!(retained(&store, 6).await, vec![2, 3, 4, 5, 6]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_duration_leaves_the_count_and_the_callers_watermark() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 4, 0).await;
    let now = now_ms();
    publish(&store, &[now; 8]).await;
    assert_eq!(store.reclaim_before_async(42, 8).await.unwrap(), 4);
    assert_eq!(retained(&store, 8).await, vec![5, 6, 7, 8]);

    // The watermark itself is the only generation it keeps, so a count of
    // one leaves a single root.
    let single = open(&metadata, 1, 0).await;
    assert_eq!(single.reclaim_before_async(42, 8).await.unwrap(), 3);
    assert_eq!(retained(&single, 8).await, vec![8]);
}
