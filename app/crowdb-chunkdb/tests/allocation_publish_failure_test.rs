// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
//! What happens to the blocks of a new chunk whose publication failed: they
//! are returned at once when the chunk is known to be unpublished, and kept
//! when the outcome of the publication is unknown.
#[allow(dead_code)]
mod common;
#[path = "common/submission_epoch.rs"]
mod submission_epoch;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, DATA_GROUP_ID, STORE_ID};
use crowdb_chunkdb::allocator::ChunkAllocator;
use crowdb_chunkdb::lifecycle::{LifecycleError, LifecycleHandler};
use crowdb_chunkdb::metrics::ChunkdbMetrics;
use crowdb_chunkdb::range_guard::RangeGuard;
use crowdb_chunkdb::routing::{default_binding_table, BindingCache};
use crowdb_chunkdb::storage::{ChunkStore, StoreError};
use crowdb_common::metrics::MetricsRegistry;
use crowdb_paxos_kv_client::{ClientConfig, PaxosKvClient, RetryConfig};
use crowdb_protocol::chunk_domain::ChunkDomain;
use crowdb_protocol::chunk_hash_slot::ChunkHashSlot;
use crowdb_protocol::chunkdb::rpc::{ChunkType, StripType};
use crowdb_protocol::common::ChunkId;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use submission_epoch::TestEpochLayout;

const MIRROR_COPIES: u32 = 3;

/// Blocks `DiskDB` has recorded as freed. A free is a durable record; the busy
/// bitmap keeps the block until compaction, so usage does not show it yet.
fn freed_blocks(diskdb: &DiskdbServer) -> u32 {
    diskdb
        .container
        .disk_group_ids()
        .into_iter()
        .filter_map(|id| diskdb.container.get_disk_group(id))
        .flat_map(|group| group.disk_snapshot().iter().cloned().collect::<Vec<_>>())
        .flat_map(|disk| disk.zones.load().iter().cloned().collect::<Vec<_>>())
        .map(|zone| zone.uncompacted_free_record_count.load(Ordering::Acquire))
        .sum()
}

fn bindings() -> BindingCache {
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    bindings
}

fn counted_allocator(harness: &ChunkdbHarness) -> (Arc<ChunkAllocator>, Arc<ChunkdbMetrics>) {
    let metrics = Arc::new(ChunkdbMetrics::register(&mut MetricsRegistry::new()));
    let allocator =
        Arc::new(ChunkAllocator::new(Arc::clone(&harness.pool)).with_metrics(Arc::clone(&metrics)));
    (allocator, metrics)
}

async fn allocate(handler: &LifecycleHandler, id: Option<ChunkId>) -> Result<(), LifecycleError> {
    handler
        .allocate_chunk(
            id,
            1,
            1,
            StripType::Mirror,
            0,
            0,
            MIRROR_COPIES,
            ChunkType::S3Dedicated,
            0,
            0,
        )
        .await
        .map(|_| ())
}

#[tokio::test]
async fn a_chunk_known_to_be_unpublished_returns_its_blocks_at_once() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let (allocator, metrics) = counted_allocator(&harness);
    let id = ChunkId {
        high: (ChunkType::S3Dedicated as u64) << 56,
        low: 4201,
    };
    let hash_slot = ChunkHashSlot::for_chunk(&id);
    let guard = Arc::new(RangeGuard::new());
    let initial = TestEpochLayout::map(1, hash_slot, 1, 1, 1);
    guard.install_dynamic(&initial, 1).unwrap();
    let store = Arc::new(
        ChunkStore::new(cluster.make_crowdb_client(), bindings())
            .with_scope(Arc::clone(&guard), ChunkDomain::UserData),
    );
    let handler = LifecycleHandler::new(Arc::clone(&store), allocator, harness.topology.clone());

    // The request was admitted under an ownership epoch that is replaced
    // while it runs, so the store refuses the publication before submitting.
    let admitted = guard.capture();
    guard
        .install_dynamic(&initial.reassign(&[(hash_slot, 1)]).unwrap(), 1)
        .unwrap();
    let error = admitted.scope(allocate(&handler, Some(id))).await.unwrap_err();

    assert!(
        matches!(error, LifecycleError::Storage(StoreError::OwnershipChanged(_))),
        "{error}"
    );
    assert_eq!(
        metrics.allocate_rollback_blocks.snapshot().total,
        u64::from(MIRROR_COPIES)
    );
    assert_eq!(freed_blocks(&diskdb), MIRROR_COPIES);
    assert!(matches!(
        store.get_chunk(&id).await,
        Err(StoreError::ChunkNotFound)
    ));
}

#[tokio::test]
async fn a_chunk_whose_publication_outcome_is_unknown_keeps_its_blocks() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let (allocator, metrics) = counted_allocator(&harness);

    // Chunk metadata goes to an endpoint nobody listens on: the write is
    // dispatched and lost, and the read that would settle it fails as well.
    let unreachable = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().to_string()
    };
    let mut config = ClientConfig::new(Vec::new());
    config.retry = RetryConfig {
        max_retries: 1,
        unknown_leader_wait: Duration::from_millis(10),
        backoff_base: Duration::from_millis(10),
        backoff_max: Duration::from_millis(10),
    };
    let kv = PaxosKvClient::new(config);
    kv.seed_leader(STORE_ID, DATA_GROUP_ID, unreachable);
    let store = Arc::new(ChunkStore::new(Arc::new(kv), bindings()));
    let handler = LifecycleHandler::new(store, allocator, harness.topology.clone());

    let error = allocate(&handler, None).await.unwrap_err();

    assert!(
        matches!(error, LifecycleError::Storage(StoreError::OutcomeUnknown(_))),
        "{error}"
    );
    assert_eq!(metrics.allocate_rollback_blocks.snapshot().total, 0);
    assert_eq!(freed_blocks(&diskdb), 0);
}
