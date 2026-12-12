// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use bytes::Bytes;
use crowdb_chunkdb::conversion::io::ConversionDiskIo;
use crowdb_chunkdb_client::{ChunkdbClient, ChunkdbRpcTransport};
use crowdb_protocol::chunkdb::rpc::{
    AllocateChunkRequest, AppendChunkRequest, Chunk, ChunkState, ChunkType, DeleteChunkRequest,
    QueryChunkRequest, SealChunkRequest, Strip, StripType,
};
use std::sync::atomic::Ordering;

async fn allocate(client: &ChunkdbClient) -> Chunk {
    let chunk = client
        .allocate_chunk(AllocateChunkRequest {
            write_granularity: 1024,
            strip_count: 1,
            strip_type: StripType::Mirror as i32,
            copy_count: 2,
            chunk_type: ChunkType::S3Dedicated as i32,
            ..Default::default()
        })
        .await
        .unwrap()
        .chunk
        .unwrap();
    let mut revision = chunk.modify_ts;
    for units in [4, 12] {
        let added = client
            .append_chunk(AppendChunkRequest {
                chunk_id: chunk.id,
                modify_ts: revision,
                strip_size: units,
                strip_count: 1,
                strip_type: StripType::Mirror as i32,
                copy_count: 2,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(added.strips.len(), 1);
        revision = added.modify_ts;
    }
    client
        .query_chunk(QueryChunkRequest { chunk_id: chunk.id })
        .await
        .unwrap()
        .chunk
        .unwrap()
}

async fn check_data(io: &ConversionDiskIo, chunk: &Chunk, write: bool) {
    assert_eq!(chunk.strips.len(), 3);
    let mut start_kb = 0;
    for (strip, units) in chunk.strips.iter().zip([1, 4, 12]) {
        assert_eq!(strip.chunk_offset, start_kb);
        assert_eq!(strip.capacity, units * strip.unit_kb);
        let unit = u64::from(strip.unit_kb) * 1024;
        let start_bytes = u64::from(start_kb) * 1024;
        let expected = Bytes::from(
            (0..u64::from(strip.capacity) * 1024)
                .map(|i| u8::try_from((start_bytes + i) % 251).unwrap())
                .collect::<Vec<_>>(),
        );
        let Some(Strip::MirrorStrip(mirror)) = &strip.strip else {
            panic!("expected mirror")
        };
        assert_eq!(mirror.segments.len(), 2);
        for segment in &mirror.segments {
            assert_eq!(segment.unit_count, units);
            if write {
                io.write_segment(segment, unit, expected.clone()).await.unwrap();
                io.fsync_segment(segment).await.unwrap();
            }
            assert_eq!(io.read_segment(segment, unit).await.unwrap(), expected);
        }
        start_kb += strip.capacity;
    }
    assert_eq!(start_kb, chunk.capacity);
}

#[tokio::test]
#[ignore = "requires the owned file-backed restart fixture"]
async fn mixed_strips_survive_restart_and_a_lost_delete_reply() {
    let (client, io) = super::conversion::clients().await;
    let path =
        std::path::PathBuf::from(std::env::var("CROWDB_E2E_ARTIFACTS").unwrap()).join("mixed-layout.json");
    if std::env::var("CROWDB_E2E_PHASE").as_deref() == Ok("write") {
        let chunk = allocate(&client).await;
        check_data(&io, &chunk, true).await;
        let sealed = client
            .seal_chunk(SealChunkRequest {
                chunk_id: chunk.id,
                seal_bytes: u64::from(chunk.capacity) * 1024,
            })
            .await
            .unwrap()
            .chunk
            .unwrap();
        assert_eq!(sealed.state, ChunkState::Sealed as i32);
        std::fs::write(path, serde_json::to_vec(&sealed).unwrap()).unwrap();
    } else {
        let before: Chunk = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let request = QueryChunkRequest { chunk_id: before.id };
        let after = client.query_chunk(request.clone()).await.unwrap().chunk.unwrap();
        assert_eq!(before, after);
        check_data(&io, &after, false).await;
        let proxy = crate::common::rpc_response_proxy::TestResponseProxy::chunkdb().await;
        proxy.armed.store(true, Ordering::SeqCst);
        let delete = DeleteChunkRequest { chunk_id: before.id };
        assert!(ChunkdbRpcTransport::new()
            .send_delete_chunk(&proxy.endpoint, &delete)
            .await
            .is_err());
        assert_eq!(proxy.dropped.load(Ordering::SeqCst), 1);
        let committed = client.query_chunk(request).await.unwrap().chunk.unwrap();
        assert_eq!(committed.state, ChunkState::Deleted as i32);
        assert!(committed.strips.is_empty());
        let retried = client.delete_chunk(delete).await.unwrap().chunk.unwrap();
        assert_eq!(committed, retried);
    }
}
