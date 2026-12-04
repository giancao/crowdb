// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use crowdb_chunk_stream::{
    memory::MemoryStreamStore, ChunkStream, StreamChunkStore, StreamConfig, StreamError, StreamName,
    StreamPurpose, StreamRecord, StreamRecordState,
};
use crowdb_protocol::frame::encode_append_group_views;

// A stream writer does not persist where it wrote on the chunk's record: the
// record's length stays where it was until the chunk is sealed, or until
// someone who had to find the chunk's data records what it found. What the
// writer appended after its last published stream record is found by its
// frames when the stream is opened again.

#[tokio::test]
async fn frames_under_a_recorded_valid_length_are_recovered_without_a_new_record_publication() {
    check_tail(true, false).await;
}

#[tokio::test]
async fn frames_written_after_the_published_record_are_recovered_though_nothing_was_recorded() {
    check_tail(false, false).await;
}

#[tokio::test]
async fn a_recorded_valid_length_does_not_authorize_corrupt_unpublished_frames() {
    check_tail(true, true).await;
}

#[tokio::test]
async fn unpublished_frames_that_do_not_match_end_the_tail_when_nothing_was_recorded() {
    check_tail(false, true).await;
}

async fn initial_stream() -> (Arc<MemoryStreamStore>, ChunkStream, StreamName) {
    let store = Arc::new(MemoryStreamStore::new(1024));
    let name = StreamName { high: 51, low: 61 };
    let config = StreamConfig::default();
    let writer = ChunkStream::create(
        StreamRecord {
            purpose: StreamPurpose::Stream,
            stream_name: name,
            metadata_group_id: 1,
            record_version: 1,
            state: StreamRecordState::Active,
            consumer_kind: Some("test".into()),
            consumer_id: None,
            created_at_ms: StreamRecord::creation_time_ms(),
        },
        9,
        config.clone(),
        store.clone(),
        store.clone(),
        store.clone(),
    )
    .await
    .unwrap();
    writer.append(&[Bytes::from_static(b"old")]).await.unwrap();
    writer.checkpoint().await.unwrap();
    (store, writer, name)
}

async fn check_tail(recorded: bool, corrupt: bool) {
    let (store, writer, name) = initial_stream().await;
    let published = store
        .load_tail_for_tests(name)
        .await
        .unwrap()
        .unwrap()
        .record()
        .clone();
    let active = &store.active_checkpoint_for_tests(name).await.unwrap();
    let publication_count = store.metadata_publish_count();
    let frames = encode_append_group_views(
        active.chunk_id,
        active.acknowledged_cursor,
        &Bytes::from_static(b"new"),
        1,
    )
    .unwrap();
    let mut staging = BytesMut::new();
    for frame in frames {
        staging.extend_from_slice(&frame);
    }
    let data = staging.freeze();
    let end = active.acknowledged_cursor + u64::try_from(data.len()).unwrap();
    store
        .write_groups_for_tests(name, 9, active.chunk_id, active.acknowledged_cursor, data.clone())
        .await
        .unwrap();
    // The writer checkpointed its stream record and persisted nothing on
    // the chunk's own record.
    assert_eq!(store.durable_cursor(active.chunk_id, 9).await.unwrap().offset, 0);
    if recorded {
        store.record_valid_length(active.chunk_id, end).await.unwrap();
    }
    if corrupt {
        store
            .flip_durable_byte(
                active.chunk_id,
                usize::try_from(active.acknowledged_cursor).unwrap()
                    + crowdb_protocol::frame::FRAME_HEADER_PREFIX_BYTES,
            )
            .await;
    }
    assert_eq!(store.metadata_publish_count(), publication_count);
    assert_eq!(
        store
            .load_tail_for_tests(name)
            .await
            .unwrap()
            .unwrap()
            .record()
            .clone(),
        published
    );
    let observed = store.durable_cursor(active.chunk_id, 9).await.unwrap();
    assert_eq!(observed.offset, if recorded { end } else { 0 });
    assert_eq!(writer.tail(), 3);

    let store_for_retention_check = store.clone();
    let retained_bytes = store.synchronized_bytes_for_tests(active.chunk_id).await;
    let reopened = ChunkStream::open(
        name,
        10,
        StreamConfig::default(),
        store.clone(),
        store.clone(),
        store,
    )
    .await;
    if corrupt && recorded {
        // Data the chunk's record covers is missing.
        assert!(matches!(reopened, Err(StreamError::Corruption(_))));
        return;
    }
    let reopened = reopened.unwrap();
    // Without a record of them, frames that do not match are not the
    // chunk's data: the stream ends before them.
    let expected = if corrupt { &b"old"[..] } else { &b"oldnew"[..] };
    assert!(!store_for_retention_check.is_released(active.chunk_id).await);
    let kept = store_for_retention_check
        .synchronized_bytes_for_tests(active.chunk_id)
        .await;
    if corrupt {
        // What did not match is gone; what the record covers is untouched.
        assert!(kept.len() < retained_bytes.len());
        assert_eq!(kept[..], retained_bytes[..kept.len()]);
    } else {
        assert_eq!(kept, retained_bytes);
    }
    assert_eq!(reopened.tail(), u64::try_from(expected.len()).unwrap());
    assert_eq!(reopened.read_at(0, expected.len()).await.unwrap(), expected);
    assert!(writer.append(&[Bytes::from_static(b"stale")]).await.is_err());
}
