// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod topology;

use crowdb_protocol::chunkdb::rpc::{QueryChunkRequest, ReplaceChunkStripRangeRequest, Strip};
use crowdb_protocol::common::ChunkId;
use std::time::{Duration, Instant};

#[tokio::test]
#[ignore = "requires the owned protected storage repair container fixture"]
async fn four_missing_shards_repair_partial_data_and_parity() {
    let (client, io, converted, expected) = super::conversion::converted_partial().await;
    check_four_shard_repair(&client, &io, &converted, expected, 0).await;
}

async fn check_four_shard_repair(
    client: &crowdb_chunkdb_client::ChunkdbClient,
    io: &crowdb_chunkdb::conversion::io::ConversionDiskIo,
    converted: &crowdb_protocol::chunkdb::rpc::Chunk,
    expected: Vec<Vec<u8>>,
    index: usize,
) {
    super::conversion::assert_ec_shards(io, &converted.strips[index], expected.clone(), 0).await;
    let id = converted.id.unwrap();
    let mut damaged = converted.strips[index].clone();
    let Strip::EcStrip(before) = damaged.strip.as_ref().unwrap() else {
        panic!("expected EC")
    };
    let missing: Vec<_> = [0, 7, 8, 9].map(|index| before.segments[index]).to_vec();
    damaged.unavailable_segments = missing.clone();
    let marked = client
        .replace_chunk_strip_range(ReplaceChunkStripRangeRequest {
            chunk_id: Some(id),
            expected_modify_ts: converted.modify_ts,
            start_index: u32::try_from(index).unwrap(),
            old_strips: vec![converted.strips[index].clone()],
            replacement_strips: vec![damaged],
            operation_id: Some(ChunkId {
                high: id.high ^ converted.modify_ts,
                low: id.low,
            }),
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(marked.strips[index].unavailable_segments, missing);
    let deadline = Instant::now() + Duration::from_secs(30);
    let repaired = loop {
        let current = client
            .query_chunk(QueryChunkRequest { chunk_id: Some(id) })
            .await
            .unwrap()
            .chunk
            .unwrap();
        if current.strips[index].unavailable_segments.is_empty() {
            break current;
        }
        assert!(Instant::now() < deadline, "repair did not publish: {current:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(repaired.acknowledged_cursor, converted.acknowledged_cursor);
    assert_eq!(repaired.strips.len(), converted.strips.len());
    assert_eq!(repaired.strips[..index], converted.strips[..index]);
    let Strip::EcStrip(after) = repaired.strips[index].strip.as_ref().unwrap() else {
        panic!("repair must preserve EC")
    };
    let Strip::EcStrip(before) = converted.strips[index].strip.as_ref().unwrap() else {
        unreachable!()
    };
    for (index, segment) in after.segments.iter().enumerate() {
        if [0, 7, 8, 9].contains(&index) {
            assert_eq!(segment.unit_count, before.segments[index].unit_count);
            assert_ne!(*segment, before.segments[index]);
            assert!(!missing.contains(segment));
        } else {
            assert_eq!(*segment, before.segments[index], "healthy shard {index} changed");
        }
    }
    super::conversion::assert_ec_shards(io, &repaired.strips[index], expected, 0).await;
    let tasks = super::tasks::store().await;
    let repair_tasks: Vec<_> = tasks
        .list_partition(&id)
        .await
        .unwrap()
        .into_iter()
        .filter(|task| task.kind == crowdb_protocol::chunk_task::TASK_KIND_REPAIR_STRIP)
        .collect();
    assert_eq!(repair_tasks.len(), 1);
    let task = super::tasks::completed(&tasks, id, repair_tasks[0].kind, repair_tasks[0].task_id).await;
    assert_eq!(task.state, crowdb_protocol::chunk_task::ChunkTaskState::Completed);
}

#[tokio::test]
#[ignore = "requires the owned protected storage repair container fixture"]
async fn wide_conversion_and_repair_preserve_the_adjacent_standard_mirror() {
    use crowdb_protocol::chunkdb::rpc::{
        AllocateChunkRequest, AppendChunkRequest, ChunkType, SealChunkRequest, StripType,
    };
    let (client, io) = super::conversion::clients().await;
    let chunk = client
        .allocate_chunk(AllocateChunkRequest {
            write_granularity: 1,
            strip_count: 1,
            strip_type: StripType::Mirror as i32,
            copy_count: 3,
            chunk_type: ChunkType::S3Dedicated as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    let id = chunk.id.unwrap();
    let prefix = &chunk.strips[0];
    let unit = u64::from(prefix.unit_kb) * 1024;
    let prefix_bytes = bytes::Bytes::from(vec![0x5a; usize::try_from(unit).unwrap()]);
    let Some(Strip::MirrorStrip(mirrors)) = &prefix.strip else {
        panic!("expected mirror")
    };
    for member in &mirrors.segments {
        io.write_segment(member, unit, prefix_bytes.clone())
            .await
            .unwrap();
        io.fsync_segment(member).await.unwrap();
    }
    let appended = client
        .append_chunk(AppendChunkRequest {
            chunk_id: Some(id),
            modify_ts: chunk.modify_ts,
            strip_size: 4,
            strip_count: 8,
            strip_type: StripType::Mirror as i32,
            copy_count: 3,
            ..Default::default()
        })
        .await
        .unwrap();
    for (i, strip) in appended.strips.iter().enumerate() {
        let Some(Strip::MirrorStrip(m)) = &strip.strip else {
            panic!("expected mirror")
        };
        assert_eq!(
            strip.chunk_offset,
            prefix.capacity * (1 + 4 * u32::try_from(i).unwrap())
        );
        assert_eq!(strip.capacity, 4 * prefix.capacity);
        assert_eq!(m.segments.len(), 3);
        assert!(m.segments.iter().all(|s| s.unit_count == 4));
    }
    let (expected, length) = super::conversion::write_partial(&io, &appended.strips).await;
    let length = unit + length;
    let sealed = client
        .seal_chunk(SealChunkRequest {
            chunk_id: Some(id),
            seal_bytes: length,
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    super::conversion::trigger(&id).await;
    let converted = super::conversion::wait_converted_at(&client, &id, 1).await;
    assert_eq!(converted.acknowledged_cursor, length);
    assert_eq!(converted.strips[0], sealed.strips[0]);
    let wide = &converted.strips[1];
    assert_eq!(
        (wide.chunk_offset, wide.capacity),
        (prefix.capacity, 32 * prefix.capacity)
    );
    let Some(Strip::EcStrip(ec)) = &wide.strip else {
        panic!("expected EC")
    };
    assert!(ec.segments.iter().all(|s| s.unit_count == 4));
    check_four_shard_repair(&client, &io, &converted, expected, 1).await;
    for member in &mirrors.segments {
        assert_eq!(io.read_segment(member, unit).await.unwrap(), prefix_bytes);
    }
}
