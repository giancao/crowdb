// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_chunkdb_client::{ChunkdbClient, ChunkdbClientError, ChunkdbRpcTransport};
use crowdb_diskdb_client::{DiskdbClient, DiskdbRpcTransport};
use crowdb_paxos_kv_client::{GetOutcome, ReadMode, ServiceRegistryClient};
use crowdb_protocol::chunkdb::rpc::{
    AllocateChunkRequest, Chunk, ChunkRange, ChunkState, ChunkType, DeleteChunkRangeRequest,
    DeleteChunkRequest, QueryChunkRequest, RecordChunkValidLengthRequest, SealChunkRequest, Strip, StripType,
};
use crowdb_protocol::key::{BinaryKey, FreeBlockKey};
use std::sync::Arc;

#[tokio::test]
#[ignore = "requires the owned protected Chunkdb container fixture"]
async fn allocate_seal_delete_preserves_physical_placement_and_free_facts() {
    let client = ChunkdbClient::new(
        ServiceRegistryClient::new(crate::common::hardware::kv_client()),
        Arc::new(ChunkdbRpcTransport::new()),
    );
    let disks = DiskdbClient::new(
        ServiceRegistryClient::new(crate::common::hardware::kv_client()),
        Arc::new(DiskdbRpcTransport::new()),
    );
    disks.refresh_endpoints().await.unwrap();
    let before_allocation = reusable_bytes(&disks).await;
    let chunk = allocate_protected(&client).await;
    let mut allocations = std::collections::HashSet::new();
    let mut physical_bytes = 0;
    for strip in &chunk.strips {
        let Some(Strip::MirrorStrip(mirror)) = &strip.strip else {
            panic!("expected mirrors")
        };
        for segment in &mirror.segments {
            if allocations.insert(*segment) {
                physical_bytes += u64::from(segment.unit_count) * u64::from(strip.unit_kb) * 1024;
            }
        }
    }
    assert_eq!(physical_bytes, 9 * 1024 * 1024);
    assert_eq!(before_allocation - reusable_bytes(&disks).await, physical_bytes);
    let id = chunk.id.unwrap();
    let queried = client
        .query_chunk(QueryChunkRequest { chunk_id: Some(id) })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(queried.id, chunk.id);
    assert_eq!(queried.state, ChunkState::Active as i32);
    let sealed = client
        .seal_chunk(SealChunkRequest {
            chunk_id: Some(id),
            seal_bytes: 100 * 1024 - 17,
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.sealed_length, 100);
    assert_eq!(sealed.acknowledged_cursor, 100 * 1024 - 17);
    assert_eq!(sealed.strips.len(), 1);
    assert_eq!(sealed.capacity, 1024);
    // The two strips the seal trimmed wait for their reuse time.
    assert_eq!(sealed.cleanup_intents.len(), 1);
    let trimmed = sealed.cleanup_intents[0].retired_segments.clone();
    assert_eq!(trimmed.len(), 6);
    let segments = match sealed.strips[0].strip.as_ref().unwrap() {
        Strip::MirrorStrip(mirror) => &mirror.segments,
        Strip::EcStrip(_) => panic!("expected mirror placement"),
    };
    let earliest_free_ms = wall_ms() + 7_000;
    let deleted = client
        .delete_chunk(DeleteChunkRequest { chunk_id: Some(id) })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(deleted.state, ChunkState::Deleted as i32);
    assert!(deleted.strips.is_empty());
    assert_eq!(deleted.cleanup_intents.len(), 2);
    assert_eq!(&deleted.cleanup_intents[1].retired_segments, segments);
    // The running ChunkDB frees both once the reuse time has passed: the
    // layout validity and the write age of the fixture, seven seconds.
    wait_cleaned(&client, id, segments, earliest_free_ms).await;
    assert_free_facts(segments).await;
    assert_free_facts(&trimmed).await;
    for disk_id in allocations
        .iter()
        .map(|segment| segment.disk_id.unwrap())
        .collect::<std::collections::HashSet<_>>()
    {
        let compacted = disks
            .compact_zone(crowdb_protocol::diskdb::rpc::CompactZoneRequest {
                disk_id: Some(disk_id),
                zone_indices: Vec::new(),
            })
            .await
            .unwrap();
        assert!(!compacted.zones.is_empty() && compacted.zones.iter().all(|zone| zone.success));
    }
    assert_eq!(reusable_bytes(&disks).await, before_allocation);
    let again = client
        .delete_chunk(DeleteChunkRequest { chunk_id: Some(id) })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(again.state, ChunkState::Deleted as i32);
    let queried = client
        .query_chunk(QueryChunkRequest { chunk_id: Some(id) })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(queried.state, ChunkState::Deleted as i32);
    verify_deleted_notification(&client, &queried).await;
    verify_range_notification(&client).await;
}

async fn verify_deleted_notification(client: &ChunkdbClient, deleted: &Chunk) {
    let request = DeleteChunkRangeRequest {
        chunk_id: deleted.id,
        ranges: vec![ChunkRange { offset: 0, size: 1 }],
        expected_modify_ts: deleted.modify_ts,
        valid_length: 0,
    };
    assert!(matches!(
        client
            .delete_chunk_range(DeleteChunkRangeRequest {
                ranges: vec![ChunkRange { offset: 0, size: 0 }],
                ..request.clone()
            })
            .await,
        Err(ChunkdbClientError::InvalidArgument(_))
    ));
    for _ in 0..2 {
        assert!(
            client
                .delete_chunk_range(request.clone())
                .await
                .unwrap()
                .reclaimed
        );
    }
    assert_eq!(
        client
            .query_chunk(QueryChunkRequest { chunk_id: deleted.id })
            .await
            .unwrap()
            .chunk
            .unwrap(),
        *deleted
    );
}

/// Anyone may record the valid length it found on an unsealed chunk. The
/// request names no writer, and a request made from an older record changes
/// nothing and brings the current record back.
async fn verify_valid_length_record(client: &ChunkdbClient, allocated: &Chunk, unit: u64) {
    assert_eq!(allocated.bitmap_unit_bytes, u32::try_from(unit).unwrap());
    assert!(allocated.strips[0].usage_bitmap.iter().all(|byte| *byte == 0));
    assert!(matches!(
        client
            .delete_chunk_range(DeleteChunkRangeRequest::one(allocated.id.unwrap(), 0, 1))
            .await,
        Err(ChunkdbClientError::Aborted(_))
    ));
    let record = |expected_modify_ts, valid_length| async move {
        client
            .record_chunk_valid_length(RecordChunkValidLengthRequest {
                chunk_id: allocated.id,
                expected_modify_ts,
                valid_length,
            })
            .await
            .unwrap()
            .chunk
            .unwrap()
    };
    let recorded = record(allocated.modify_ts, unit).await;
    assert_eq!(recorded.id, allocated.id);
    assert_eq!(recorded.state, ChunkState::Active as i32);
    assert_eq!(recorded.acknowledged_cursor, unit);
    assert_eq!(recorded.strips[0].usage_bitmap[0], 0b01);
    assert_eq!(recorded.modify_ts, allocated.modify_ts + 1);
    assert_eq!(recorded.writer_epoch, allocated.writer_epoch);
    assert_eq!(record(allocated.modify_ts, 2 * unit).await, recorded);
    assert_eq!(record(recorded.modify_ts, unit).await, recorded);
}

async fn verify_range_notification(client: &ChunkdbClient) {
    // Range retirement clears bitmap units, so it needs a bitmap chunk.
    let unit = ChunkType::S3Shared.bitmap_unit_bytes();
    let allocated = client
        .allocate_chunk(AllocateChunkRequest {
            write_granularity: 1,
            strip_count: 1,
            strip_type: StripType::Mirror as i32,
            copy_count: 3,
            chunk_type: ChunkType::S3Shared as i32,
            bitmap_unit_bytes: unit,
            writer_epoch: 17,
            writer_lease_ms: 60_000,
            ..Default::default()
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    let id = allocated.id.unwrap();
    verify_valid_length_record(client, &allocated, u64::from(unit)).await;
    let sealed = client
        .seal_chunk(SealChunkRequest {
            chunk_id: Some(id),
            seal_bytes: 2 * u64::from(unit),
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(sealed.strips[0].usage_bitmap[0], 0b11);
    let query = || async {
        client
            .query_chunk(QueryChunkRequest { chunk_id: Some(id) })
            .await
            .unwrap()
            .chunk
            .unwrap()
    };
    // A range that does not start on a unit boundary is rejected and changes nothing.
    assert!(matches!(
        client
            .delete_chunk_range(DeleteChunkRangeRequest {
                expected_modify_ts: sealed.modify_ts,
                ..DeleteChunkRangeRequest::one(id, 134, 234)
            })
            .await,
        Err(ChunkdbClientError::InvalidArgument(_))
    ));
    assert_eq!(query().await, sealed);
    let request = DeleteChunkRangeRequest {
        chunk_id: Some(id),
        ranges: vec![ChunkRange {
            offset: unit,
            size: 234,
        }],
        expected_modify_ts: sealed.modify_ts,
        valid_length: 0,
    };
    // Other units of the chunk stay valid: the strip is not reclaimed.
    assert!(
        !client
            .delete_chunk_range(request.clone())
            .await
            .unwrap()
            .reclaimed
    );
    let retired_range = query().await;
    assert_eq!(retired_range.modify_ts, sealed.modify_ts + 1);
    assert_eq!(retired_range.strips[0].usage_bitmap[0], 0b01);
    // Repeating the notification finds the units already clear and is a no-op.
    assert!(!client.delete_chunk_range(request).await.unwrap().reclaimed);
    assert_eq!(query().await, retired_range);
    // Two ranges of the chunk travel in one request and are cleared by one
    // mutation; the reply carries the record that mutation left. They empty
    // the last strip, so the same mutation deletes the chunk.
    let reply = client
        .delete_chunk_range(DeleteChunkRangeRequest {
            chunk_id: Some(id),
            ranges: vec![
                ChunkRange { offset: 0, size: 1 },
                ChunkRange {
                    offset: 0,
                    size: unit,
                },
            ],
            expected_modify_ts: retired_range.modify_ts,
            valid_length: 0,
        })
        .await
        .unwrap();
    let emptied = query().await;
    assert_eq!(emptied.modify_ts, retired_range.modify_ts + 1);
    assert_eq!(emptied.state, ChunkState::Deleted as i32);
    assert_eq!(reply.chunk, Some(emptied));
    let retired = client
        .delete_chunk(DeleteChunkRequest { chunk_id: Some(id) })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(retired.state, ChunkState::Deleted as i32);
}

fn wall_ms() -> u64 {
    u64::try_from(std::time::UNIX_EPOCH.elapsed().unwrap().as_millis()).unwrap()
}

/// Waits until the cleanup task of the chunk has finished every cleanup
/// intent, without a restart or another request that changes the chunk.
async fn wait_cleaned(
    client: &ChunkdbClient,
    id: crowdb_protocol::common::ChunkId,
    deleted: &[crowdb_protocol::diskdb::rpc::Segment],
    earliest_free_ms: u64,
) -> Chunk {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let chunk = client
            .query_chunk(QueryChunkRequest { chunk_id: Some(id) })
            .await
            .unwrap()
            .chunk
            .unwrap();
        if let Some(intent) = chunk
            .cleanup_intents
            .iter()
            .find(|i| i.retired_segments == deleted)
        {
            assert!(intent.not_before_ms == 0 || intent.not_before_ms >= earliest_free_ms);
        } else {
            assert!(wall_ms() >= earliest_free_ms, "deletion intent retired early");
        }
        if chunk.cleanup_intents.is_empty() {
            return chunk;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the retired segments were not freed: {chunk:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

async fn reusable_bytes(disks: &DiskdbClient) -> u64 {
    let mut bytes = 0;
    for id in disks.disk_group_ids() {
        let response = disks.query_disk_group(id).await.unwrap();
        bytes += response
            .disk_groups
            .iter()
            .map(|group| group.free_bytes)
            .sum::<u64>();
    }
    bytes
}

async fn assert_free_facts(segments: &[crowdb_protocol::diskdb::rpc::Segment]) {
    let kv = crate::common::hardware::kv_client();
    for segment in segments {
        let key = FreeBlockKey {
            disk_id: segment.disk_id.unwrap(),
            zone_index: segment.zone_index,
            unit_offset: segment.unit_offset,
            allocation_ts: segment.allocation_ts,
        }
        .to_bytes();
        assert!(
            matches!(
                kv.get(0, 1, &key, ReadMode::Linearizable, None).await.unwrap(),
                GetOutcome::Found { .. }
            ),
            "layout removal must persist exact allocation free fact: {segment:?}"
        );
    }
}

pub(super) async fn allocate_protected(client: &ChunkdbClient) -> crowdb_protocol::chunkdb::rpc::Chunk {
    let chunk = client
        .allocate_chunk(AllocateChunkRequest {
            write_granularity: 1,
            strip_count: 3,
            strip_type: StripType::Mirror as i32,
            copy_count: 3,
            chunk_type: ChunkType::S3Dedicated as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(chunk.state, ChunkState::Active as i32);
    assert_eq!(chunk.strips.len(), 3);
    for strip in &chunk.strips {
        let assessment = strip.placement_assessment.as_ref().unwrap();
        assert_eq!(assessment.loss_budget, 2);
        assert_eq!(assessment.max_fragments_per_rack, 1);
        assert_eq!(assessment.max_fragments_per_node, 1);
        assert_eq!(assessment.max_fragments_per_disk, 1);
        assert!(assessment.rack_protected && assessment.node_protected && assessment.disk_protected);
        assert!(!strip.placement_repair_required);
    }
    chunk
}
