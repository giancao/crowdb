// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;

#[tokio::test]
async fn shared_objects_select_one_of_two_immutable_chunks_by_body_length() {
    for purpose in [
        ChunkType::S3Shared,
        ChunkType::IcebergTableShared,
        ChunkType::DatasetShared,
    ] {
        let (client, allocator, _) = client(SmallWritePolicy {
            chunk_type: purpose,
            ..policy()
        });
        let mut chunks = [None; 2];
        let mut ends = [0; 2];
        let mut padding = [0; 2];
        for (size, class, unit) in [
            (8192, 0, 4096),
            (36_409, 1, 32_768),
            (36_408, 0, 4096),
            (262_144, 1, 32_768),
        ] {
            let mut writer = client
                .prepare_shared_object_write_for_key(size, b"owner")
                .await
                .unwrap();
            writer.on_data(Bytes::from(vec![0x59; size])).await.unwrap();
            let loc = writer.on_finish().await.unwrap().remove(0);
            let id = loc.chunk_id.unwrap();
            let chunk = allocator
                .query_chunk(QueryChunkRequest { chunk_id: Some(id) })
                .await
                .unwrap()
                .chunk
                .unwrap();
            assert_eq!(chunk.bitmap_unit_bytes, unit);
            assert_eq!(*chunks[class].get_or_insert(id), id);
            assert_eq!(loc.offset, ends[class]);
            padding[class] += u64::from(loc.padding_length);
            ends[class] += loc.length.next_multiple_of(u64::from(unit));
            assert_eq!(
                loc.offset + loc.length + u64::from(loc.padding_length),
                ends[class]
            );
        }
        assert_ne!(chunks[0], chunks[1]);
        assert_eq!(allocator.snapshot().0, 2);
        let metrics = client.small_write_metrics();
        assert_eq!(metrics.active_pipelines, 1);
        for (index, class) in [metrics.bitmap_4k, metrics.bitmap_32k].iter().enumerate() {
            assert_eq!(class.objects, 2);
            assert_eq!(class.padding_bytes, padding[index]);
            assert_eq!(class.encoded_bytes + class.padding_bytes, ends[index]);
        }
        client.shutdown_small_writes().await.unwrap();
        assert_eq!(allocator.snapshot().3, 2);
    }
}

#[tokio::test]
async fn one_prefix_budget_rotates_classes_without_retaining_another_chunk() {
    let configured = SmallWritePolicy {
        object_limit: MAX_SMALL,
        memory_budget: 1024 * 1024 + MAX_SMALL,
        ..policy()
    };
    let (client, allocator, _) = client(configured);
    for size in [8192, 36_409, 36_408] {
        let mut writer = client.prepare_small_write(size).await.unwrap();
        writer.on_data(Bytes::from(vec![0x57; size])).await.unwrap();
        let location = writer.on_finish().await.unwrap().remove(0);
        assert_eq!(location.offset, 0);
    }
    assert_eq!((allocator.snapshot().0, allocator.snapshot().3), (3, 2));
    client.shutdown_small_writes().await.unwrap();
}
