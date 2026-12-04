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
    // A header of 240 bytes, format 5, the commit time in its last word,
    // then the checksum.
    let mut bytes = vec![0_u8; 244];
    bytes[..8].copy_from_slice(&0x3354_4F4F_524B_4843_u64.to_le_bytes());
    bytes[8..16].copy_from_slice(&5_u64.to_le_bytes());
    bytes[232..240].copy_from_slice(&commit_time_ms.to_le_bytes());
    let crc = crowdb_tree_ffi::crc32c(&bytes[..240]);
    bytes[240..].copy_from_slice(&crc.to_le_bytes());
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

/// A collection asks the catalog which roots it still keeps. The answer is
/// the generations from the reclaim floor to the current one, in order and
/// in pages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lists_the_generations_it_still_keeps_in_order_and_in_pages() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 3, 0).await;
    assert_eq!(
        store.list_generations_async(42, 0, 16).await.unwrap(),
        Vec::<u64>::new()
    );
    publish(&store, &[now_ms(); 8]).await;
    assert_eq!(
        store.list_generations_async(42, 0, 16).await.unwrap(),
        (1..=8).collect::<Vec<u64>>()
    );

    assert_eq!(store.reclaim_before_async(42, 8).await.unwrap(), 5);
    assert_eq!(
        store.list_generations_async(42, 0, 16).await.unwrap(),
        vec![6, 7, 8]
    );
    assert_eq!(retained(&store, 8).await, vec![6, 7, 8]);
    // Pages: a full page may have more behind it, a short one ends the list.
    assert_eq!(store.list_generations_async(42, 0, 2).await.unwrap(), vec![6, 7]);
    assert_eq!(store.list_generations_async(42, 7, 2).await.unwrap(), vec![8]);
    assert_eq!(
        store.list_generations_async(42, 8, 2).await.unwrap(),
        Vec::<u64>::new()
    );
    // A cursor below the floor starts at the floor.
    assert_eq!(
        store.list_generations_async(42, 2, 16).await.unwrap(),
        vec![6, 7, 8]
    );
}

/// A pinned generation stops the reclamation below it, so it and everything
/// above it stay listed until the pin goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pinned_generation_stays_listed_until_its_pin_is_released() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 3, 0).await;
    publish(&store, &[now_ms(); 8]).await;
    store.pin_generation_async(42, 7, 9, 3).await.unwrap();

    assert_eq!(store.reclaim_before_async(42, 8).await.unwrap(), 2);
    assert_eq!(
        store.list_generations_async(42, 0, 16).await.unwrap(),
        vec![3, 4, 5, 6, 7, 8]
    );

    store.unpin_generation_async(42, 7, 9).await.unwrap();
    assert_eq!(store.reclaim_before_async(42, 8).await.unwrap(), 3);
    assert_eq!(
        store.list_generations_async(42, 0, 16).await.unwrap(),
        vec![6, 7, 8]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn listing_rejects_another_tree_and_an_empty_page() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 3, 0).await;
    publish(&store, &[now_ms(); 2]).await;
    assert_eq!(
        store.list_generations_async(43, 0, 16).await,
        Err(crowdb_tree_ffi::CtError::InvalidArgument)
    );
    assert_eq!(
        store.list_generations_async(42, 0, 0).await,
        Err(crowdb_tree_ffi::CtError::InvalidArgument)
    );
}

/// Retiring a root and forgetting it are two steps: in between it cannot be
/// opened, pinned or listed, and the Tree still reads its manifest to clear
/// what it leaves behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retired_root_stays_stored_until_it_is_forgotten() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 3, 0).await;
    publish(&store, &[now_ms(); 8]).await;
    assert_eq!(store.retired_roots_async(42).await.unwrap(), (1, 1));
    assert_eq!(store.forget_roots_async(42, u64::MAX).await.unwrap(), 1);

    assert_eq!(store.reclaim_before_async(42, 8).await.unwrap(), 5);
    assert_eq!(store.retired_roots_async(42).await.unwrap(), (1, 6));
    assert_eq!(retained(&store, 8).await, vec![6, 7, 8]);
    assert_eq!(
        store.list_generations_async(42, 0, 16).await.unwrap(),
        vec![6, 7, 8]
    );
    assert_eq!(
        store.pin_generation_async(42, 1, 1, 5).await,
        Err(crowdb_tree_ffi::CtError::NotFound)
    );
    // Retired or kept, a root that is not forgotten can be read for retirement.
    for generation in 1..=8 {
        assert!(store
            .load_retiring_root_async(42, generation)
            .await
            .unwrap()
            .is_some());
    }
    assert_eq!(store.load_retiring_root_async(42, 9).await.unwrap(), None);

    // Forgetting goes as far as asked and never past the retired roots.
    assert_eq!(store.forget_roots_async(42, 3).await.unwrap(), 3);
    assert_eq!(store.retired_roots_async(42).await.unwrap(), (3, 6));
    assert_eq!(store.load_retiring_root_async(42, 2).await.unwrap(), None);
    assert!(store.load_retiring_root_async(42, 3).await.unwrap().is_some());
    assert_eq!(store.forget_roots_async(42, u64::MAX).await.unwrap(), 6);
    assert_eq!(store.retired_roots_async(42).await.unwrap(), (6, 6));
    assert!(store.load_retiring_root_async(42, 6).await.unwrap().is_some());
    assert_eq!(retained(&store, 8).await, vec![6, 7, 8]);

    // The next retirement starts where the last one stopped, whether or not
    // the earlier roots were forgotten in between.
    for generation in 9..=11 {
        store
            .publish(42, generation - 1, 1, generation, &manifest(now_ms()))
            .await
            .unwrap();
    }
    assert_eq!(store.reclaim_before_async(42, 11).await.unwrap(), 3);
    assert_eq!(store.reclaim_before_async(42, 11).await.unwrap(), 0);
    assert_eq!(store.retired_roots_async(42).await.unwrap(), (6, 9));
    assert_eq!(
        store.retired_roots_async(43).await,
        Err(crowdb_tree_ffi::CtError::InvalidArgument)
    );
}

/// A collection round through the native catalog on the real store: it
/// retires what the policy lets go, lists the rest and pins the oldest, and
/// that pin keeps later reclamation off everything the round listed until
/// the round ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_round_pins_what_it_listed_until_it_ends() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 3, 0).await;
    publish(&store, &[now_ms(); 8]).await;
    let catalog = crowdb_tree_ffi::ChunkRootCatalog::open_callback(store.clone()).unwrap();

    let roots = catalog.retain_roots(42, 8, (70, 80)).await.unwrap();
    assert_eq!(roots.retired, 5);
    assert_eq!(roots.generations, vec![6, 7, 8]);
    assert!(roots.pinned);

    // Four more roots: without the round's pin the policy would let 6..=9 go.
    for generation in 9..=12 {
        store
            .publish(42, generation - 1, 1, generation, &manifest(now_ms()))
            .await
            .unwrap();
    }
    assert_eq!(store.reclaim_before_async(42, 12).await.unwrap(), 0);
    assert_eq!(
        store.list_generations_async(42, 0, 16).await.unwrap(),
        (6..=12).collect::<Vec<u64>>()
    );

    catalog.release_roots(42, (70, 80)).await.unwrap();
    assert_eq!(store.reclaim_before_async(42, 12).await.unwrap(), 4);
    assert_eq!(
        store.list_generations_async(42, 0, 16).await.unwrap(),
        vec![10, 11, 12]
    );
}

/// A round that never ended, in a process that died for example, leaves its
/// pin behind. The next round under the same identity releases it first:
/// otherwise the host would retire nothing past the old pin, now and later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_next_round_releases_the_pin_an_unfinished_round_left() {
    let metadata = metadata::TestMetadata::start().await;
    let store = open(&metadata, 3, 0).await;
    publish(&store, &[now_ms(); 8]).await;
    let catalog = crowdb_tree_ffi::ChunkRootCatalog::open_callback(store.clone()).unwrap();
    let unfinished = catalog.retain_roots(42, 8, (70, 80)).await.unwrap();
    assert_eq!(unfinished.generations, vec![6, 7, 8]);
    for generation in 9..=12 {
        store
            .publish(42, generation - 1, 1, generation, &manifest(now_ms()))
            .await
            .unwrap();
    }

    let roots = catalog.retain_roots(42, 12, (70, 80)).await.unwrap();
    assert_eq!(roots.retired, 4);
    assert_eq!(roots.generations, vec![10, 11, 12]);
    assert!(roots.pinned);
}
