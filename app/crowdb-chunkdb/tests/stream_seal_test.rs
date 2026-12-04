// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod common;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, UNIT_SIZE_BYTES};
use crowdb_chunkdb::lifecycle::{LifecycleError, LifecycleHandler};
use crowdb_protocol::chunk_stream::StreamName;
use crowdb_protocol::chunkdb::rpc::{ChunkState, ChunkType, StripType};
use std::sync::Arc;

#[tokio::test]
async fn stream_and_wal_seal_cannot_shorten_a_persisted_byte_cursor() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    for purpose in [ChunkType::Stream, ChunkType::Wal] {
        let chunk = harness
            .handler
            .allocate_chunk_owned(
                None,
                4,
                1,
                StripType::Mirror,
                0,
                0,
                2,
                purpose,
                9,
                60_000,
                StreamName {
                    high: 7,
                    low: purpose as u64,
                }
                .chunk_owner_key(),
                0,
            )
            .await
            .unwrap();
        let id = chunk.id.unwrap();
        let advanced = harness
            .handler
            .advance_chunk_write(&id, 9, chunk.modify_ts, 17, None, 60_000)
            .await
            .unwrap();
        let error = harness.handler.seal_chunk_bytes(&id, 16).await.unwrap_err();
        assert!(
            matches!(error, LifecycleError::InvalidRequest(_)),
            "{purpose:?}: {error}"
        );
        assert_eq!(
            harness.handler.query_chunk(&id).await.unwrap(),
            advanced,
            "rejected shortening must not mutate state, version, strips or cleanup"
        );
        let sealed = harness.handler.seal_chunk_bytes(&id, 17).await.unwrap();
        assert_eq!(sealed.state, ChunkState::Sealed as i32);
        assert_eq!(sealed.acknowledged_cursor, 17);
        assert!(sealed.modify_ts > advanced.modify_ts);
    }
}

/// The persisted cursor is the valid length a reader of an unsealed chunk
/// goes by, so no seal may cut below it. Tree chunks stay open across many
/// checkpoints and are read meanwhile.
#[tokio::test]
async fn no_chunk_type_can_be_sealed_below_its_persisted_cursor() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    for purpose in [
        ChunkType::BtreePage,
        ChunkType::PageIndex,
        ChunkType::S3Shared,
        ChunkType::S3Dedicated,
    ] {
        let chunk = harness
            .handler
            .allocate_chunk(
                None,
                UNIT_SIZE_BYTES / 1024,
                1,
                StripType::Mirror,
                0,
                0,
                2,
                purpose,
                9,
                60_000,
            )
            .await
            .unwrap();
        let id = chunk.id.unwrap();
        let advanced = harness
            .handler
            .advance_chunk_write(&id, 9, chunk.modify_ts, 2 * 4096, None, 60_000)
            .await
            .unwrap();
        for below in [0, 4096, 2 * 4096 - 1] {
            let error = harness.handler.seal_chunk_bytes(&id, below).await.unwrap_err();
            assert!(
                matches!(error, LifecycleError::InvalidRequest(_)),
                "{purpose:?} at {below}: {error}"
            );
        }
        assert_eq!(
            harness.handler.query_chunk(&id).await.unwrap(),
            advanced,
            "{purpose:?}: a rejected seal must not change the chunk"
        );
        // At the cursor or above it the seal goes through.
        let sealed = harness.handler.seal_chunk_bytes(&id, 3 * 4096).await.unwrap();
        assert_eq!(sealed.state, ChunkState::Sealed as i32, "{purpose:?}");
        assert_eq!(sealed.acknowledged_cursor, 3 * 4096, "{purpose:?}");
    }
}

#[tokio::test]
async fn stream_seal_can_publish_a_newer_synchronized_byte_boundary() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let chunk = harness
        .handler
        .allocate_chunk_owned(
            None,
            4,
            1,
            StripType::Mirror,
            0,
            0,
            2,
            ChunkType::Stream,
            9,
            60_000,
            StreamName { high: 71, low: 73 }.chunk_owner_key(),
            0,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    assert_eq!(chunk.acknowledged_cursor, 0);
    let sealed = harness.handler.seal_chunk_bytes(&id, 73).await.unwrap();
    assert_eq!(sealed.acknowledged_cursor, 73);
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.sealed_length, 1);
}

#[tokio::test]
async fn exact_empty_seal_records_zero_bytes_and_zero_physical_capacity() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let chunk = harness
        .handler
        .allocate_chunk_owned(
            None,
            4,
            1,
            StripType::Mirror,
            0,
            0,
            2,
            ChunkType::Stream,
            9,
            60_000,
            StreamName { high: 79, low: 83 }.chunk_owner_key(),
            0,
        )
        .await
        .unwrap();
    let sealed = harness
        .handler
        .seal_chunk_bytes(&chunk.id.unwrap(), 0)
        .await
        .unwrap();
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, 0);
    assert_eq!(sealed.sealed_length, 0);
    assert_eq!(sealed.capacity, 0);
    assert!(sealed.strips.is_empty());
}

#[tokio::test]
async fn exact_seal_resumes_cleanup_after_block_owner_discovery_failure() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    // No reuse delay: the strips the seal trims are due at once, so the seal
    // itself comes to free them.
    let harness = ChunkdbHarness::start_with_reuse_delays(
        &cluster,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    )
    .await;
    let chunk = harness
        .handler
        .allocate_chunk_owned(
            None,
            4,
            2,
            StripType::Mirror,
            0,
            0,
            2,
            ChunkType::Wal,
            9,
            60_000,
            StreamName { high: 89, low: 97 }.chunk_owner_key(),
            0,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    harness.pool.update_disk_id_lookup(&[]);
    let sealed = harness.handler.seal_chunk_bytes(&id, 17).await.unwrap();
    assert_eq!(sealed.cleanup_intents[0].not_before_ms, 0);
    assert!(harness.handler.run_due_cleanup(&id).await.unwrap().is_some());
    let error = harness.handler.run_due_cleanup(&id).await.unwrap_err();
    assert!(matches!(error, LifecycleError::Cleanup(_)), "{error}");
    let published = harness.handler.query_chunk(&id).await.unwrap();
    assert_eq!(published.state, ChunkState::Sealed as i32);
    assert_eq!(published.acknowledged_cursor, 17);
    assert_eq!(published.cleanup_intents.len(), 1);
    assert!(!published.cleanup_intents[0].retired_segments.is_empty());

    // A changed byte boundary and a stale observed snapshot must not be accepted.
    for cursor in [16, 18] {
        assert!(harness.handler.seal_chunk_bytes(&id, cursor).await.is_err());
        assert_eq!(harness.handler.query_chunk(&id).await.unwrap(), published);
    }
    assert!(matches!(
        harness.handler.seal_observed_chunk(&chunk, 17).await,
        Err(LifecycleError::StateConflict)
    ));

    harness
        .pool
        .update_disk_id_lookup(&harness.topology.snapshot().disk_groups());
    let sealed = harness.handler.seal_chunk_bytes(&id, 17).await.unwrap();
    assert_eq!(sealed.acknowledged_cursor, 17);
    assert_eq!(sealed.strips, published.strips);
    assert_eq!(sealed.sealed_ts_ms, published.sealed_ts_ms);
    assert!(sealed.cleanup_intents.is_empty());
    assert!(sealed.modify_ts > published.modify_ts);
    assert_eq!(harness.handler.seal_chunk_bytes(&id, 17).await.unwrap(), sealed);
    let cold = LifecycleHandler::new(
        Arc::clone(&harness.store),
        Arc::clone(&harness.allocator),
        harness.topology.clone(),
    );
    assert_eq!(cold.seal_chunk_bytes(&id, 17).await.unwrap(), sealed);
}
