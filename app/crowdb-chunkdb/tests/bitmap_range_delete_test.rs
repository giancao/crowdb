// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Range deletion durably clears bitmap units and never touches other chunks.

mod common;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, UNIT_SIZE_BYTES};
use crowdb_chunkdb::lifecycle::LifecycleError;
use crowdb_protocol::chunkdb::rpc::{
    ChunkRange, ChunkType, DeleteChunkRangeRequest, StripType, MAX_DELETE_CHUNK_RANGES,
};
use crowdb_protocol::common::ChunkId;

fn range(id: ChunkId, offset: u32, size: u32) -> DeleteChunkRangeRequest {
    DeleteChunkRangeRequest::one(id, offset, size)
}

/// One request for several `(offset, size)` ranges of a chunk.
fn ranges(id: ChunkId, ranges: &[(u32, u32)]) -> DeleteChunkRangeRequest {
    DeleteChunkRangeRequest {
        chunk_id: Some(id),
        ranges: ranges
            .iter()
            .map(|&(offset, size)| ChunkRange { offset, size })
            .collect(),
        expected_modify_ts: 0,
        valid_length: 0,
    }
}

/// The owner of an open chunk keeps where it wrote in memory and persists it
/// only with an update the record gets anyway. A range deletion is one: it
/// carries the position, and the record is raised to it before the ranges are
/// checked, in the one write.
#[tokio::test]
async fn a_range_deletion_brings_the_writers_position_along_in_the_same_update() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let handler = &harness.handler;
    for purpose in [ChunkType::BtreePage, ChunkType::PageIndex] {
        let chunk = handler
            .allocate_chunk(
                None,
                UNIT_SIZE_BYTES / 1024,
                1,
                StripType::Mirror,
                0,
                0,
                3,
                purpose,
                17,
                30_000,
            )
            .await
            .unwrap();
        let id = chunk.id.unwrap();
        assert_eq!(chunk.acknowledged_cursor, 0, "{purpose:?}");
        // Without the position the range lies past everything recorded.
        assert!(
            matches!(
                handler.delete_chunk_range(&range(id, 4096, 4096)).await,
                Err(LifecycleError::StateConflict)
            ),
            "{purpose:?}"
        );
        assert_eq!(handler.query_chunk(&id).await.unwrap(), chunk, "{purpose:?}");
        // Six units are written; the second and third are retired.
        let mut request = ranges(id, &[(4096, 2 * 4096)]);
        request.valid_length = 6 * 4096;
        let cleared = handler.delete_chunk_range(&request).await.unwrap().chunk.unwrap();
        assert_eq!(cleared.acknowledged_cursor, 6 * 4096, "{purpose:?}");
        assert_eq!(cleared.strips[0].usage_bitmap[0], 0b0011_1001, "{purpose:?}");
        assert_eq!(cleared.modify_ts, chunk.modify_ts + 1, "{purpose:?}");
        assert_eq!(cleared.writer_epoch, chunk.writer_epoch, "{purpose:?}");
        assert_eq!(handler.query_chunk(&id).await.unwrap(), cleared, "{purpose:?}");
        // A request that clears nothing persists nothing, a longer position
        // included.
        let mut again = ranges(id, &[(4096, 4096)]);
        again.valid_length = 8 * 4096;
        assert_eq!(
            handler.delete_chunk_range(&again).await.unwrap().chunk.unwrap(),
            cleared,
            "{purpose:?}"
        );
        assert_eq!(handler.query_chunk(&id).await.unwrap(), cleared, "{purpose:?}");
        // What the chunk was never given cannot be written.
        let mut beyond = ranges(id, &[(0, 4096)]);
        beyond.valid_length = u64::from(cleared.capacity) * 1024 + 4096;
        assert!(
            matches!(
                handler.delete_chunk_range(&beyond).await,
                Err(LifecycleError::InvalidRequest(_))
            ),
            "{purpose:?}"
        );
        // A sealed chunk has its length: the position changes nothing.
        let sealed = handler.seal_chunk_bytes(&id, 6 * 4096).await.unwrap();
        let mut late = ranges(id, &[(5 * 4096, 4096)]);
        late.valid_length = 8 * 4096;
        let after = handler.delete_chunk_range(&late).await.unwrap().chunk.unwrap();
        assert_eq!(
            after.acknowledged_cursor, sealed.acknowledged_cursor,
            "{purpose:?}"
        );
    }
}

#[tokio::test]
async fn range_delete_clears_whole_units_of_confirmed_ranges_and_is_idempotent() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let handler = &harness.handler;
    let unit_kb = UNIT_SIZE_BYTES / 1024;
    let chunk = handler
        .allocate_chunk(
            None,
            unit_kb,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Shared,
            17,
            30_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    // Eight units are confirmed: 11111111.
    let advanced = handler
        .advance_chunk_write(&id, 17, chunk.modify_ts, 8 * 4096, None, 30_000)
        .await
        .unwrap();
    assert_eq!(advanced.strips[0].usage_bitmap[0], 0b1111_1111);

    // An object at unit 2 with a 5000-byte encoding owns units 2 and 3.
    assert!(
        !handler
            .delete_chunk_range(&range(id, 2 * 4096, 5000))
            .await
            .unwrap()
            .reclaimed
    );
    let cleared = handler.query_chunk(&id).await.unwrap();
    assert_eq!(cleared.strips[0].usage_bitmap[0], 0b1111_0011);
    assert_eq!(cleared.acknowledged_cursor, 8 * 4096);
    assert_eq!(cleared.modify_ts, advanced.modify_ts + 1);

    // Repeated and overlapping notifications change nothing further.
    handler
        .delete_chunk_range(&range(id, 2 * 4096, 5000))
        .await
        .unwrap();
    handler.delete_chunk_range(&range(id, 3 * 4096, 1)).await.unwrap();
    assert_eq!(handler.query_chunk(&id).await.unwrap(), cleared);

    // Unaligned offsets, unconfirmed ranges and empty ranges fail before any mutation.
    for request in [range(id, 100, 4096), range(id, 4096, 0)] {
        assert!(matches!(
            handler.delete_chunk_range(&request).await,
            Err(LifecycleError::InvalidRequest(_))
        ));
    }
    assert!(matches!(
        handler.delete_chunk_range(&range(id, 8 * 4096, 4096)).await,
        Err(LifecycleError::StateConflict)
    ));
    let mut stale = range(id, 0, 4096);
    stale.expected_modify_ts = advanced.modify_ts;
    assert!(matches!(
        handler.delete_chunk_range(&stale).await,
        Err(LifecycleError::StateConflict)
    ));
    assert_eq!(handler.query_chunk(&id).await.unwrap(), cleared);

    // A later cursor advance and the seal keep the clear and the seal length.
    let advanced = handler
        .advance_chunk_write(&id, 17, cleared.modify_ts, 10 * 4096, None, 30_000)
        .await
        .unwrap();
    assert_eq!(advanced.strips[0].usage_bitmap[0], 0b1111_0011);
    assert_eq!(advanced.strips[0].usage_bitmap[1], 0b0000_0011);
    let sealed = handler.seal_chunk_bytes(&id, 10 * 4096).await.unwrap();
    assert_eq!(sealed.acknowledged_cursor, 10 * 4096);
    assert_eq!(sealed.strips[0].usage_bitmap[0], 0b1111_0011);
    assert_eq!(harness.store.get_chunk(&id).await.unwrap(), sealed);

    // A sealed chunk rejects a range beyond or straddling its boundary and
    // stays unchanged; a range inside the boundary still clears.
    for request in [range(id, 12 * 4096, 5000), range(id, 9 * 4096, 2 * 4096)] {
        assert!(matches!(
            handler.delete_chunk_range(&request).await,
            Err(LifecycleError::StateConflict)
        ));
    }
    assert_eq!(harness.store.get_chunk(&id).await.unwrap(), sealed);
    handler
        .delete_chunk_range(&range(id, 9 * 4096, 4096))
        .await
        .unwrap();
    let cleared = harness.store.get_chunk(&id).await.unwrap();
    assert_eq!(cleared.strips[0].usage_bitmap[1], 0b0000_0001);
    assert_eq!(cleared.acknowledged_cursor, sealed.acknowledged_cursor);
}

/// Every call persists the chunk record, so a caller sends the ranges of one
/// chunk together.
#[tokio::test]
async fn ranges_of_one_request_are_validated_together_and_cleared_by_one_mutation() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let handler = &harness.handler;
    let chunk = handler
        .allocate_chunk(
            None,
            UNIT_SIZE_BYTES / 1024,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Shared,
            17,
            30_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    // Sixteen units are confirmed.
    let advanced = handler
        .advance_chunk_write(&id, 17, chunk.modify_ts, 16 * 4096, None, 30_000)
        .await
        .unwrap();
    assert_eq!(advanced.strips[0].usage_bitmap[..2], [0xFF, 0xFF]);

    // Units 0, 2, 3 and 9, with an overlap and a repeat: one mutation, and
    // the reply carries the record it left.
    let reply = handler
        .delete_chunk_range(&ranges(
            id,
            &[
                (0, 4096),
                (2 * 4096, 2 * 4096),
                (3 * 4096, 4096),
                (0, 4096),
                (9 * 4096, 1),
            ],
        ))
        .await
        .unwrap();
    let cleared = harness.store.get_chunk(&id).await.unwrap();
    assert_eq!(cleared.modify_ts, advanced.modify_ts + 1);
    assert_eq!(cleared.strips[0].usage_bitmap[..2], [0b1111_0010, 0b1111_1101]);
    assert_eq!(reply.chunk.as_ref(), Some(&cleared));

    // One invalid range rejects the request before any bit changes, whatever
    // the valid range next to it would have cleared.
    for bad in [(100, 4096), (5 * 4096, 0)] {
        assert!(matches!(
            handler
                .delete_chunk_range(&ranges(id, &[(5 * 4096, 4096), bad]))
                .await,
            Err(LifecycleError::InvalidRequest(_))
        ));
    }
    assert!(matches!(
        handler
            .delete_chunk_range(&ranges(id, &[(5 * 4096, 4096), (16 * 4096, 4096)]))
            .await,
        Err(LifecycleError::StateConflict)
    ));
    // So do a request without a range and one over the limit.
    assert!(matches!(
        handler.delete_chunk_range(&ranges(id, &[])).await,
        Err(LifecycleError::InvalidRequest(_))
    ));
    let too_many = vec![(5 * 4096, 4096); MAX_DELETE_CHUNK_RANGES + 1];
    assert!(matches!(
        handler.delete_chunk_range(&ranges(id, &too_many)).await,
        Err(LifecycleError::InvalidRequest(_))
    ));
    assert_eq!(harness.store.get_chunk(&id).await.unwrap(), cleared);

    // A request that changes no bit writes nothing and still returns the record.
    let reply = handler
        .delete_chunk_range(&ranges(id, &[(0, 4096), (2 * 4096, 4096)]))
        .await
        .unwrap();
    assert_eq!(reply.chunk.as_ref(), Some(&cleared));
    assert_eq!(harness.store.get_chunk(&id).await.unwrap(), cleared);

    // The layout precondition is judged once for the whole request.
    let mut fenced = ranges(id, &[(5 * 4096, 4096), (6 * 4096, 4096)]);
    fenced.expected_modify_ts = advanced.modify_ts;
    assert!(matches!(
        handler.delete_chunk_range(&fenced).await,
        Err(LifecycleError::StateConflict)
    ));
    assert_eq!(harness.store.get_chunk(&id).await.unwrap(), cleared);
    fenced.expected_modify_ts = cleared.modify_ts;
    let reply = handler.delete_chunk_range(&fenced).await.unwrap();
    let last = harness.store.get_chunk(&id).await.unwrap();
    assert_eq!(last.modify_ts, cleared.modify_ts + 1);
    assert_eq!(last.strips[0].usage_bitmap[0], 0b1001_0010);
    assert_eq!(reply.chunk, Some(last));
}

#[tokio::test]
async fn range_delete_fails_for_chunks_without_a_bitmap_and_works_for_tree_chunks() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let handler = &harness.handler;
    let unit_kb = UNIT_SIZE_BYTES / 1024;

    let dedicated = handler
        .allocate_chunk(
            None,
            unit_kb,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Dedicated,
            0,
            0,
        )
        .await
        .unwrap();
    let dedicated_id = dedicated.id.unwrap();
    let sealed = handler.seal_chunk_bytes(&dedicated_id, 8192).await.unwrap();
    assert!(matches!(
        handler.delete_chunk_range(&range(dedicated_id, 0, 8192)).await,
        Err(LifecycleError::InvalidRequest(_))
    ));
    assert_eq!(handler.query_chunk(&dedicated_id).await.unwrap(), sealed);

    for chunk_type in [ChunkType::BtreePage, ChunkType::PageIndex] {
        let chunk = handler
            .allocate_chunk(
                None,
                unit_kb,
                1,
                StripType::Mirror,
                0,
                0,
                3,
                chunk_type,
                9,
                30_000,
            )
            .await
            .unwrap();
        let id = chunk.id.unwrap();
        handler
            .advance_chunk_write(&id, 9, chunk.modify_ts, 4 * 4096, None, 30_000)
            .await
            .unwrap();
        handler.delete_chunk_range(&range(id, 4096, 8192)).await.unwrap();
        let cleared = handler.query_chunk(&id).await.unwrap();
        assert_eq!(cleared.strips[0].usage_bitmap[0], 0b0000_1001, "{chunk_type:?}");
    }
}

#[tokio::test]
async fn a_malformed_stored_bitmap_cannot_authorize_retirement() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let mut chunk = harness
        .handler
        .allocate_chunk(
            None,
            UNIT_SIZE_BYTES / 1024,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::DatasetShared,
            17,
            30_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    chunk.strips[0].usage_bitmap = vec![1];
    chunk.acknowledged_cursor = 4096;
    chunk.modify_ts += 1;
    harness.store.put_chunk(&chunk).await.unwrap();
    let restarted = ChunkdbHarness::start(&cluster).await;
    assert!(matches!(
        restarted.handler.delete_chunk_range(&range(id, 0, 4096)).await,
        Err(LifecycleError::InvalidRequest(_))
    ));
    assert_eq!(restarted.store.get_chunk(&id).await.unwrap(), chunk);
}

#[tokio::test]
async fn retirement_fences_an_inflight_mirror_replacement_and_survives_its_retry() {
    use crowdb_protocol::chunkdb::rpc::Strip;

    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let handler = &harness.handler;
    let chunk = handler
        .allocate_chunk(
            None,
            1,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::DatasetShared,
            17,
            30_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    let prefix = handler
        .advance_chunk_write(&id, 17, chunk.modify_ts, 3 * 4096, None, 30_000)
        .await
        .unwrap();
    let mut proposed = prefix.strips[0].clone();
    let Some(Strip::MirrorStrip(ref mut mirror)) = proposed.strip else {
        panic!("expected mirror")
    };
    let failed = mirror.segments[0];
    mirror.segments[0] = handler
        .allocate_replacement_segment(&id, &failed, &mirror.segments[1..], &[failed.disk_id.unwrap()])
        .await
        .unwrap();
    let operation = ChunkId { high: 11, low: 9 };
    let cleared = handler
        .delete_chunk_range(&range(id, 4096, 4096))
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert!(matches!(
        handler
            .replace_chunk_strip_range(
                &id,
                prefix.modify_ts,
                0,
                &prefix.strips,
                std::slice::from_ref(&proposed),
                operation
            )
            .await,
        Err(LifecycleError::StateConflict)
    ));
    let repaired = handler
        .replace_chunk_strip_range(
            &id,
            cleared.modify_ts,
            0,
            &cleared.strips,
            std::slice::from_ref(&proposed),
            operation,
        )
        .await
        .unwrap();
    assert_eq!(repaired.strips[0].usage_bitmap[0], 0b101);
    assert_eq!(repaired.cleanup_intents[0].retired_segments, vec![failed]);
    let restarted = ChunkdbHarness::start(&cluster).await;
    let replay = restarted
        .handler
        .replace_chunk_strip_range(&id, cleared.modify_ts, 0, &cleared.strips, &[proposed], operation)
        .await
        .unwrap();
    assert_eq!(replay, repaired);
}
