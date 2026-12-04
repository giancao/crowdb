// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Anyone who finds valid data beyond the length an unsealed chunk's record
//! gives may record what it found.

mod common;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, UNIT_SIZE_BYTES};
use crowdb_chunkdb::lifecycle::{LifecycleError, LifecycleHandler};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkState, ChunkType, StripType};
use crowdb_protocol::common::ChunkId;

const UNIT: u64 = 4096;
const PURPOSES: [ChunkType; 3] = [ChunkType::BtreePage, ChunkType::PageIndex, ChunkType::S3Shared];

struct Stack {
    _cluster: KvCluster,
    _diskdb: DiskdbServer,
    harness: ChunkdbHarness,
}

async fn start() -> Stack {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    Stack {
        _cluster: cluster,
        _diskdb: diskdb,
        harness,
    }
}

/// A chunk of writer epoch 9 whose writer has confirmed two units.
async fn chunk_with_two_units(handler: &LifecycleHandler, purpose: ChunkType) -> (ChunkId, Chunk, Chunk) {
    let allocated = handler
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
    let id = allocated.id.unwrap();
    let advanced = handler
        .advance_chunk_write(&id, 9, allocated.modify_ts, 2 * UNIT, None, 60_000)
        .await
        .unwrap();
    (id, allocated, advanced)
}

fn written_units(chunk: &Chunk) -> u32 {
    chunk
        .strips
        .iter()
        .flat_map(|strip| strip.usage_bitmap.iter())
        .map(|byte| byte.count_ones())
        .sum()
}

/// The record moves only for an active chunk, a longer length, and a caller
/// that looked at the current record. Everything else leaves the chunk as it
/// is and hands back its record.
#[tokio::test]
async fn a_valid_length_that_adds_nothing_leaves_the_chunk_as_it_is() {
    let stack = start().await;
    let handler = &stack.harness.handler;
    for purpose in PURPOSES {
        let (id, allocated, advanced) = chunk_with_two_units(handler, purpose).await;
        // A reader that looked at an older record is handed the current one.
        assert_eq!(
            handler
                .record_chunk_valid_length(&id, allocated.modify_ts, 4 * UNIT)
                .await
                .unwrap(),
            advanced,
            "{purpose:?}"
        );
        // A length the record already covers.
        for covered in [UNIT, 2 * UNIT] {
            assert_eq!(
                handler
                    .record_chunk_valid_length(&id, advanced.modify_ts, covered)
                    .await
                    .unwrap(),
                advanced,
                "{purpose:?} at {covered}"
            );
        }
        // What the chunk was never given cannot be valid.
        let beyond = u64::from(advanced.capacity) * 1024 + UNIT;
        assert!(
            matches!(
                handler
                    .record_chunk_valid_length(&id, advanced.modify_ts, beyond)
                    .await,
                Err(LifecycleError::InvalidRequest(_))
            ),
            "{purpose:?}"
        );
        assert_eq!(handler.query_chunk(&id).await.unwrap(), advanced, "{purpose:?}");
        // A sealed chunk has its length; nothing more is recorded on it.
        let sealed = handler.seal_chunk_bytes(&id, 2 * UNIT).await.unwrap();
        assert_eq!(sealed.state, ChunkState::Sealed as i32, "{purpose:?}");
        assert_eq!(
            handler
                .record_chunk_valid_length(&id, sealed.modify_ts, 4 * UNIT)
                .await
                .unwrap(),
            sealed,
            "{purpose:?}"
        );
    }
}

/// A longer length is recorded without touching the writer: a later seal
/// respects it, and the writer, which had confirmed less, carries on.
#[tokio::test]
async fn a_longer_valid_length_raises_the_record_and_leaves_the_writer_alone() {
    let stack = start().await;
    let handler = &stack.harness.handler;
    for purpose in PURPOSES {
        let (id, _, advanced) = chunk_with_two_units(handler, purpose).await;
        assert_eq!(written_units(&advanced), 2, "{purpose:?}");
        let recorded = handler
            .record_chunk_valid_length(&id, advanced.modify_ts, 4 * UNIT)
            .await
            .unwrap();
        // The cursor and the version move and the newly covered units count
        // as written. The epoch, the lease and the state stay as they were.
        assert_eq!(recorded.acknowledged_cursor, 4 * UNIT, "{purpose:?}");
        assert_eq!(recorded.modify_ts, advanced.modify_ts + 1, "{purpose:?}");
        assert_eq!(written_units(&recorded), 4, "{purpose:?}");
        assert_eq!(recorded.state, ChunkState::Active as i32, "{purpose:?}");
        assert_eq!(recorded.writer_epoch, advanced.writer_epoch, "{purpose:?}");
        assert_eq!(
            recorded.writer_lease_deadline_ms, advanced.writer_lease_deadline_ms,
            "{purpose:?}"
        );
        assert_eq!(handler.query_chunk(&id).await.unwrap(), recorded, "{purpose:?}");

        // Whoever seals has to respect it.
        assert!(
            matches!(
                handler.seal_chunk_bytes(&id, 3 * UNIT).await,
                Err(LifecycleError::InvalidRequest(_))
            ),
            "{purpose:?}"
        );
        // The writer's next advance asks for less than the reader found. The
        // record does not move back, and the writer goes on from there.
        let kept = handler
            .advance_chunk_write(&id, 9, recorded.modify_ts, 3 * UNIT, None, 60_000)
            .await
            .unwrap();
        assert_eq!(kept.acknowledged_cursor, 4 * UNIT, "{purpose:?}");
        let further = handler
            .advance_chunk_write(&id, 9, kept.modify_ts, 5 * UNIT, None, 60_000)
            .await
            .unwrap();
        assert_eq!(further.acknowledged_cursor, 5 * UNIT, "{purpose:?}");
        let sealed = handler.seal_chunk_bytes(&id, 5 * UNIT).await.unwrap();
        assert_eq!(sealed.state, ChunkState::Sealed as i32, "{purpose:?}");
    }
}
