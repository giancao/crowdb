// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod common;

#[path = "finalization_test/bitmap.rs"]
mod bitmap;
#[path = "finalization_test/grouped.rs"]
mod grouped;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, DATA_GROUP_ID, STORE_ID};
use crowdb_chunkdb::{
    conversion::io::ConversionDiskIo,
    finalize::FinalizeChunkTaskHandler,
    routing::{default_binding_table, BindingCache},
    task::{TaskHandler, TaskOutcome, TaskStore},
};
use crowdb_protocol::{
    chunk_task::TASK_KIND_FINALIZE_CHUNK,
    chunkdb::rpc::{ChunkState, ChunkType, DeleteChunkRangeRequest, StripType},
};
use std::sync::Arc;

#[tokio::test]
async fn dedicated_data_recovers_complete_frames_beyond_its_last_recorded_length() {
    use crowdb_protocol::frame::{chunk_frame_type, encode_frame};

    for (kind, recorded) in [
        (ChunkType::S3Dedicated, false),
        (ChunkType::IcebergTableDedicated, true),
        (ChunkType::DatasetDedicated, false),
    ] {
        let mut test = common::finalization::TestFinalization::start(kind).await;
        let id = test.chunk.id.unwrap();
        let frame_type = chunk_frame_type(id).unwrap();
        let first = encode_frame(frame_type, id, b"first", 1).unwrap();
        let second = encode_frame(frame_type, id, b"second", 2).unwrap();
        let complete = [first.as_slice(), second.as_slice()].concat();
        let mut torn = complete.clone();
        torn.truncate(first.len() + second.len() / 2);
        test.write(0, first.clone()).await;
        test.write(1, complete.clone()).await;
        test.write(2, torn).await;
        if recorded {
            test.checkpoint(first.len() as u64).await;
        }
        let outcome = test.run().await;
        assert!(matches!(outcome, TaskOutcome::Complete), "{outcome:?}");
        let sealed = test.current().await;
        assert_eq!(sealed.acknowledged_cursor, complete.len() as u64);
        assert_eq!(sealed.strips[0].unavailable_segments.len(), 2);
    }
}

#[tokio::test]
async fn finalizer_seals_a_readable_acknowledged_tree_frame() {
    let cluster = KvCluster::start_pinned().await;
    let hardware = cluster.make_hardware_client();
    seed_hardware(&hardware).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let service = cluster.make_service_registry_client();
    let mut diskio = Vec::new();
    for index in 0..4 {
        diskio.push(
            common::diskio_stub::TestDiskio::start(
                &service,
                9000 + index,
                100 + index,
                10 + index,
                1000 + index,
            )
            .await,
        );
    }
    let harness = ChunkdbHarness::start(&cluster).await;
    let io = Arc::new(ConversionDiskIo::connect(&service, &hardware).await.unwrap());
    let chunk = harness
        .handler
        .allocate_chunk(
            None,
            1,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::PageIndex,
            1,
            60_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    let frame = crowdb_protocol::frame::encode_frame(
        crowdb_protocol::frame::FrameType::PageIndex,
        id,
        &[0x53; 1024],
        1,
    )
    .unwrap();
    let strip = &chunk.strips[0];
    let Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(mirrors)) = &strip.strip else {
        panic!("expected mirrors");
    };
    for segment in &mirrors.segments {
        io.write_segment(
            segment,
            u64::from(strip.unit_kb) * 1024,
            bytes::Bytes::from(frame.clone()),
        )
        .await
        .unwrap();
    }
    let cursor = u64::try_from(frame.len()).unwrap();
    harness
        .handler
        .advance_chunk_write(&id, 1, chunk.modify_ts, cursor, None, 60_000)
        .await
        .unwrap();
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = TaskStore::new(cluster.make_crowdb_client(), bindings);
    let mut task = tasks
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap();
    task.eligible_at_ms = 0;
    let finalizer = FinalizeChunkTaskHandler::new(Arc::clone(&harness.handler), io);
    assert!(matches!(finalizer.execute(&task).await, TaskOutcome::Complete));
    let current = harness.handler.query_chunk(&id).await.unwrap();
    assert_eq!(current.state, ChunkState::Sealed as i32);
    // The frame owns its whole 4 KiB bitmap unit; the seal covers the padding.
    assert!(cursor < 4096);
    assert_eq!(current.acknowledged_cursor, 4096);
    assert!(!current.strips.is_empty());
    assert_eq!(current.strips[0].usage_bitmap[0], 0b0000_0001);
}

#[tokio::test]
async fn finalizer_retains_unreadable_acknowledged_frames() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let mut chunk = harness
        .handler
        .allocate_chunk(
            None,
            1,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::PageIndex,
            1,
            60_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    chunk = harness
        .handler
        .advance_chunk_write(&id, 1, chunk.modify_ts, 131_174, None, 60_000)
        .await
        .unwrap();
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = TaskStore::new(cluster.make_crowdb_client(), bindings);
    let mut task = tasks
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap();
    task.eligible_at_ms = 0;
    // Missing DiskIO connectivity is an unavailable observation, never an empty tail.
    let finalizer = FinalizeChunkTaskHandler::new(
        Arc::clone(&harness.handler),
        Arc::new(ConversionDiskIo::empty_for_tests()),
    );
    let result = finalizer.execute(&task).await;
    match result {
        TaskOutcome::Retry { error, .. } => assert!(error.contains("acknowledged"), "{error}"),
        TaskOutcome::Complete => {
            panic!("finalizer completed after scanning zero readable bytes despite 131174 acknowledged bytes")
        }
        TaskOutcome::Fail { error, .. } => {
            panic!("finalizer must retain acknowledged data and report the inconsistent scan: {error}")
        }
    }
    let current = harness.handler.query_chunk(&id).await.unwrap();
    assert_eq!(current.state, ChunkState::Active as i32);
    assert_eq!(current.acknowledged_cursor, 131_174);
    assert_eq!(current.strips, chunk.strips);
}

/// Writes complete objects that the writer never confirmed, then finalizes.
#[tokio::test]
async fn finalizer_recovers_padded_shared_objects_written_after_the_persisted_cursor() {
    let cluster = KvCluster::start_pinned().await;
    let hardware = cluster.make_hardware_client();
    seed_hardware(&hardware).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let service = cluster.make_service_registry_client();
    let mut diskio = Vec::new();
    for index in 0..4 {
        diskio.push(
            common::diskio_stub::TestDiskio::start(
                &service,
                9000 + index,
                100 + index,
                10 + index,
                1000 + index,
            )
            .await,
        );
    }
    let harness = ChunkdbHarness::start(&cluster).await;
    let io = Arc::new(ConversionDiskIo::connect(&service, &hardware).await.unwrap());
    let chunk = harness
        .handler
        .allocate_chunk(
            None,
            1,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Shared,
            1,
            60_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    // Different residue in each mirror's padding must not hide the second object.
    let mut image = padded_shared_objects(id, &[(1000, 0x31), (5000, 0x32)]);
    assert_eq!(image.len(), 3 * 4096);
    let strip = &chunk.strips[0];
    let Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(mirrors)) = &strip.strip else {
        panic!("expected mirrors");
    };
    for (index, segment) in mirrors.segments.iter().enumerate() {
        let encoded = crowdb_protocol::frame::FrameLayout::Ordinary
            .physical_length(1000)
            .unwrap();
        image[usize::try_from(encoded).unwrap()..4096].fill(u8::try_from(index + 1).unwrap());
        io.write_segment(
            segment,
            u64::from(strip.unit_kb) * 1024,
            bytes::Bytes::from(image.clone()),
        )
        .await
        .unwrap();
    }
    // The first object was confirmed; the second was written but its info update was lost.
    harness
        .handler
        .advance_chunk_write(&id, 1, chunk.modify_ts, 4096, None, 60_000)
        .await
        .unwrap();
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = TaskStore::new(cluster.make_crowdb_client(), bindings);
    let mut task = tasks
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap();
    task.eligible_at_ms = 0;
    let finalizer = FinalizeChunkTaskHandler::new(Arc::clone(&harness.handler), io);
    assert!(matches!(finalizer.execute(&task).await, TaskOutcome::Complete));
    let current = harness.handler.query_chunk(&id).await.unwrap();
    assert_eq!(current.state, ChunkState::Sealed as i32);
    assert_eq!(current.acknowledged_cursor, 3 * 4096);
    assert_eq!(current.strips[0].usage_bitmap[0], 0b0000_0111);
    assert!(current.strips[0].usage_bitmap[1..].iter().all(|byte| *byte == 0));
}

/// Shared objects of `id` with the given payload sizes and fill bytes, each
/// zero-padded to its 4 KiB bitmap units.
fn padded_shared_objects(id: crowdb_protocol::common::ChunkId, objects: &[(usize, u8)]) -> Vec<u8> {
    let mut image = Vec::new();
    for (payload, fill) in objects {
        use crowdb_protocol::frame::{encode_stored_frame, FrameExtension, FrameHeader, FrameType};
        let mut header = FrameHeader::plain(FrameType::S3Shared, FrameExtension::None, *payload).unwrap();
        let encoded = header.encoded_length();
        header.padding_length = u16::try_from(encoded.next_multiple_of(4096) - encoded).unwrap();
        image.extend(encode_stored_frame(header, id, &[], &vec![*fill; *payload], 1).unwrap());
    }
    image
}

/// A range retired before the crash stays retired: Finalize marks what was
/// written after the persisted cursor and leaves the cleared units alone.
#[tokio::test]
async fn finalizer_keeps_a_retired_range_cleared_while_recovering_later_writes() {
    let cluster = KvCluster::start_pinned().await;
    let hardware = cluster.make_hardware_client();
    seed_hardware(&hardware).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let service = cluster.make_service_registry_client();
    let mut diskio = Vec::new();
    for index in 0..4 {
        diskio.push(
            common::diskio_stub::TestDiskio::start(
                &service,
                9000 + index,
                100 + index,
                10 + index,
                1000 + index,
            )
            .await,
        );
    }
    let harness = ChunkdbHarness::start(&cluster).await;
    let io = Arc::new(ConversionDiskIo::connect(&service, &hardware).await.unwrap());
    let chunk = harness
        .handler
        .allocate_chunk(
            None,
            1,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Shared,
            1,
            60_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    // Objects of one, two and one units.
    let image = padded_shared_objects(id, &[(1000, 0x41), (5000, 0x42), (2000, 0x43)]);
    assert_eq!(image.len(), 4 * 4096);
    let strip = &chunk.strips[0];
    let Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(mirrors)) = &strip.strip else {
        panic!("expected mirrors");
    };
    for segment in &mirrors.segments {
        io.write_segment(
            segment,
            u64::from(strip.unit_kb) * 1024,
            bytes::Bytes::from(image.clone()),
        )
        .await
        .unwrap();
    }
    // The first two objects were confirmed, then the first one was retired.
    // The third was written but its info update was lost.
    let confirmed = harness
        .handler
        .advance_chunk_write(&id, 1, chunk.modify_ts, 3 * 4096, None, 60_000)
        .await
        .unwrap();
    assert_eq!(confirmed.strips[0].usage_bitmap[0], 0b0000_0111);
    harness
        .handler
        .delete_chunk_range(&DeleteChunkRangeRequest::one(id, 0, 1000))
        .await
        .unwrap();
    let retired = harness.handler.query_chunk(&id).await.unwrap();
    assert_eq!(retired.strips[0].usage_bitmap[0], 0b0000_0110);
    // Old bytes from different owners in the retired unit must never enter the scan or digest.
    for (index, segment) in mirrors.segments.iter().enumerate() {
        let mut damaged = image.clone();
        damaged[..4096].fill(u8::try_from(index + 1).unwrap());
        io.write_segment(segment, u64::from(strip.unit_kb) * 1024, damaged.into())
            .await
            .unwrap();
    }
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = TaskStore::new(cluster.make_crowdb_client(), bindings);
    let mut task = tasks
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap();
    task.eligible_at_ms = 0;
    let finalizer = FinalizeChunkTaskHandler::new(Arc::clone(&harness.handler), io);
    assert!(matches!(finalizer.execute(&task).await, TaskOutcome::Complete));
    let current = harness.handler.query_chunk(&id).await.unwrap();
    assert_eq!(current.state, ChunkState::Sealed as i32);
    assert_eq!(current.acknowledged_cursor, 4 * 4096);
    // Unit 0 stays retired, units 1 and 2 stay written, unit 3 is recovered.
    assert_eq!(current.strips[0].usage_bitmap[0], 0b0000_1110);
    assert!(current.strips[0].usage_bitmap[1..].iter().all(|byte| *byte == 0));
    // The sealed record is what a restarted ChunkDB reads back.
    assert_eq!(harness.store.get_chunk(&id).await.unwrap(), current);

    // Running the task again changes nothing.
    assert!(matches!(finalizer.execute(&task).await, TaskOutcome::Complete));
    assert_eq!(harness.handler.query_chunk(&id).await.unwrap(), current);
}

/// Three Tree page frames of `id`, each zero-padded to its bitmap units: one
/// unit compressed, two units stored as written, one unit compressed.
fn compressed_tree_pack(id: crowdb_protocol::common::ChunkId) -> Vec<u8> {
    use crowdb_protocol::frame::{
        encode_frame_parts, parse_header, FrameCodec, FrameExtension, FrameType, FRAME_HEADER_BYTES,
    };

    // A body that repeats shrinks to a fraction of a unit; one without a
    // pattern does not shrink and is stored as written, on two units.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let noise: Vec<u8> = (0..5000)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[3]
        })
        .collect();
    let clear = [0x7A_u8; 16];
    let mut image = Vec::new();
    let mut codecs = Vec::new();
    for body in [vec![0x41_u8; 8000], noise, vec![0x42; 60_000]] {
        let frame = encode_frame_parts(
            FrameType::BtreePage,
            FrameExtension::None,
            id,
            &clear,
            &body,
            true,
            1,
        )
        .unwrap();
        codecs.push(parse_header(&frame[..FRAME_HEADER_BYTES]).unwrap().codec);
        image.extend_from_slice(&frame);
        image.resize(image.len().next_multiple_of(4096), 0);
    }
    assert_eq!(codecs, [FrameCodec::Lz4, FrameCodec::None, FrameCodec::Lz4]);
    assert_eq!(image.len(), 4 * 4096);
    image
}

/// Tree page frames as a pack writes them: each on its own bitmap units, some
/// compressed, with zeros up to the next unit. The scan walks them by the
/// stored length their headers give and finds the ones written after the
/// persisted cursor.
#[tokio::test]
async fn finalizer_recovers_compressed_tree_frames_and_their_padding_after_the_persisted_cursor() {
    let cluster = KvCluster::start_pinned().await;
    let hardware = cluster.make_hardware_client();
    seed_hardware(&hardware).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let service = cluster.make_service_registry_client();
    let mut diskio = Vec::new();
    for index in 0..4 {
        diskio.push(
            common::diskio_stub::TestDiskio::start(
                &service,
                9000 + index,
                100 + index,
                10 + index,
                1000 + index,
            )
            .await,
        );
    }
    let harness = ChunkdbHarness::start(&cluster).await;
    let io = Arc::new(ConversionDiskIo::connect(&service, &hardware).await.unwrap());
    let chunk = harness
        .handler
        .allocate_chunk(
            None,
            1,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::BtreePage,
            1,
            60_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();

    let image = compressed_tree_pack(id);

    let strip = &chunk.strips[0];
    let Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(mirrors)) = &strip.strip else {
        panic!("expected mirrors");
    };
    for segment in &mirrors.segments {
        io.write_segment(
            segment,
            u64::from(strip.unit_kb) * 1024,
            bytes::Bytes::from(image.clone()),
        )
        .await
        .unwrap();
    }
    // The first page was confirmed; the other two were written but their info update was lost.
    harness
        .handler
        .advance_chunk_write(&id, 1, chunk.modify_ts, 4096, None, 60_000)
        .await
        .unwrap();
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = TaskStore::new(cluster.make_crowdb_client(), bindings);
    let mut task = tasks
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap();
    task.eligible_at_ms = 0;
    let finalizer = FinalizeChunkTaskHandler::new(Arc::clone(&harness.handler), io);
    assert!(matches!(finalizer.execute(&task).await, TaskOutcome::Complete));
    let current = harness.handler.query_chunk(&id).await.unwrap();
    assert_eq!(current.state, ChunkState::Sealed as i32);
    assert_eq!(current.acknowledged_cursor, 4 * 4096);
    assert_eq!(current.strips[0].usage_bitmap[0], 0b0000_1111);
    assert!(current.strips[0].usage_bitmap[1..].iter().all(|byte| *byte == 0));
}

/// A task claimed at the writer's deadline is sent back once, until writes the
/// writer issued before that deadline can no longer land. The executor records
/// that outcome by making the task due again when the window ends. The claim
/// that follows finalizes the chunk; it does not wait for another window.
///
/// A claim takes the clock of its caller, so both claims happen at the time
/// the task is due without waiting for it.
#[tokio::test]
async fn the_wait_for_old_writes_ends_after_one_window() {
    use common::finalization::TestFinalization;
    use crowdb_chunkdb::finalize::WAITING_FOR_OLD_WRITES;
    use crowdb_chunkdb::task::{TaskExecutor, TaskManager};
    use crowdb_protocol::chunk_task::ChunkTaskState;
    use crowdb_protocol::timing::DEFAULT_FINALIZER_SCANNER_MARGIN_MS;
    // The lifecycle handler names the window; the finalizer does not wait
    // its ten-minute default.
    const STALE_WRITE_WINDOW_MS: u64 = 6_000;

    let mut test = TestFinalization::start_with_stale_write_window(
        ChunkType::S3Shared,
        std::time::Duration::from_millis(STALE_WRITE_WINDOW_MS),
    )
    .await;
    let id = test.chunk.id.unwrap();
    let image = padded_shared_objects(id, &[(1000, 0x51)]);
    for replica in 0..3 {
        test.write(replica, image.clone()).await;
    }
    test.checkpoint(4096).await;
    let tasks = test.tasks();
    let manager = Arc::new(TaskManager::new(Arc::clone(&tasks), 97, 30_000));
    let executor = TaskExecutor::new(
        Arc::clone(&manager),
        1,
        vec![Arc::new(FinalizeChunkTaskHandler::new(
            Arc::clone(&test.harness.handler),
            Arc::clone(&test.io),
        ))],
    )
    .unwrap();

    let deadline = tasks
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap()
        .eligible_at_ms;
    let due = tasks.scan_finalize_due(deadline, 16).await.unwrap();
    assert_eq!(due.len(), 1);
    let claim = manager
        .claim(&due[0], deadline)
        .await
        .unwrap()
        .expect("the task is claimed at the writer's deadline");
    executor.execute(claim).await.unwrap();
    let waiting = tasks
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(waiting.state, ChunkTaskState::RetryWait);
    assert_eq!(waiting.last_error_code, WAITING_FOR_OLD_WRITES);
    let window = STALE_WRITE_WINDOW_MS + DEFAULT_FINALIZER_SCANNER_MARGIN_MS;
    // The executor reads its clock after the handler did, so the task is due
    // at the end of the window or a moment later.
    assert!(
        (deadline + window..deadline + window + 5_000).contains(&waiting.eligible_at_ms),
        "due {} for a deadline of {deadline}",
        waiting.eligible_at_ms
    );
    assert!(tasks
        .scan_finalize_due(deadline + window - 1, 16)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(test.current().await.state, ChunkState::Active as i32);

    let due = tasks.scan_finalize_due(waiting.eligible_at_ms, 16).await.unwrap();
    assert_eq!(due.len(), 1);
    let claim = manager
        .claim(&due[0], waiting.eligible_at_ms)
        .await
        .unwrap()
        .expect("the task is claimed again when the window ends");
    executor.execute(claim).await.unwrap();
    let sealed = test.current().await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.acknowledged_cursor, 4096);
    assert!(tasks.scan_finalize_due(u64::MAX, 16).await.unwrap().is_empty());
}

/// A task whose chunk query failed has already waited and is not held back
/// again. A task whose claim expired without a recorded outcome may or may
/// not have waited, so it waits one window, here the ten-minute default.
#[tokio::test]
async fn a_failed_chunk_query_does_not_wait_again_and_an_expired_claim_does() {
    use common::finalization::TestFinalization;
    use crowdb_chunkdb::finalize::{CHUNK_QUERY_FAILED, WAITING_FOR_OLD_WRITES};
    use crowdb_chunkdb::lifecycle::DEFAULT_WRITE_REQUEST_AGE_MS;
    use crowdb_chunkdb::task::{TaskExecutor, TaskManager};
    use crowdb_protocol::chunk_task::ChunkTaskState;
    use crowdb_protocol::timing::{DEFAULT_FINALIZER_SCANNER_MARGIN_MS, MAX_WRITE_CLOCK_SKEW_MS};
    // The code the task manager records for an expired claim.
    const CLAIM_EXPIRED: u16 = 1;

    for code in [CHUNK_QUERY_FAILED, CLAIM_EXPIRED] {
        let mut test = TestFinalization::start(ChunkType::S3Shared).await;
        let id = test.chunk.id.unwrap();
        let image = padded_shared_objects(id, &[(1000, 0x51)]);
        for replica in 0..3 {
            test.write(replica, image.clone()).await;
        }
        test.checkpoint(4096).await;
        let tasks = test.tasks();
        let manager = Arc::new(TaskManager::new(Arc::clone(&tasks), 97, 30_000));
        let executor = TaskExecutor::new(
            Arc::clone(&manager),
            1,
            vec![Arc::new(FinalizeChunkTaskHandler::new(
                Arc::clone(&test.harness.handler),
                Arc::clone(&test.io),
            ))],
        )
        .unwrap();
        let deadline = tasks
            .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
            .await
            .unwrap()
            .unwrap()
            .eligible_at_ms;
        // Leave the task as that outcome leaves it: due at once, with the code.
        let due = tasks.scan_finalize_due(deadline, 16).await.unwrap();
        let claim = manager.claim(&due[0], deadline).await.unwrap().unwrap();
        manager
            .retry(&claim, deadline, deadline, code, "earlier outcome")
            .await
            .unwrap();

        let due = tasks.scan_finalize_due(deadline, 16).await.unwrap();
        assert_eq!(due.len(), 1);
        let claim = manager.claim(&due[0], deadline).await.unwrap().unwrap();
        executor.execute(claim).await.unwrap();
        if code == CHUNK_QUERY_FAILED {
            assert_eq!(test.current().await.state, ChunkState::Sealed as i32);
            continue;
        }
        assert_eq!(test.current().await.state, ChunkState::Active as i32);
        let waiting = tasks
            .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(waiting.state, ChunkTaskState::RetryWait);
        assert_eq!(waiting.last_error_code, WAITING_FOR_OLD_WRITES);
        let window =
            DEFAULT_WRITE_REQUEST_AGE_MS + MAX_WRITE_CLOCK_SKEW_MS + DEFAULT_FINALIZER_SCANNER_MARGIN_MS;
        assert!(
            (deadline + window..deadline + window + 5_000).contains(&waiting.eligible_at_ms),
            "due {} for a deadline of {deadline}",
            waiting.eligible_at_ms
        );
    }
}

#[tokio::test]
async fn restarted_handler_rejects_writer_with_an_expired_pending_finalize_task() {
    use common::finalization::TestFinalization;
    use crowdb_chunkdb::lifecycle::{LifecycleError, LifecycleHandler};

    let test = TestFinalization::start(ChunkType::S3Shared).await;
    let chunk = test.current().await;
    let id = chunk.id.unwrap();
    let tasks = test.tasks();
    let grant = tasks
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap();
    let mut expired = grant.clone();
    expired.eligible_at_ms = grant.created_at_ms;
    expired.revision += 1;
    tasks.write_transition(Some(&grant), &expired).await.unwrap();

    let restarted = LifecycleHandler::new(
        Arc::clone(&test.harness.store),
        Arc::clone(&test.harness.allocator),
        test.harness.topology.clone(),
    )
    .with_placement_tasks(Arc::clone(&tasks));
    assert!(matches!(
        restarted
            .advance_chunk_write(&id, chunk.writer_epoch, chunk.modify_ts, 0, None, 20_000)
            .await,
        Err(LifecycleError::StateConflict)
    ));
    assert_eq!(restarted.query_chunk(&id).await.unwrap(), chunk);
    assert_eq!(
        tasks.get(&id, TASK_KIND_FINALIZE_CHUNK, &id).await.unwrap(),
        Some(expired)
    );
}

/// The finalize task of a new chunk is due one writer liveness after the
/// allocation: fifteen minutes unless the handler was given another value.
#[tokio::test]
async fn the_finalize_deadline_follows_the_configured_writer_liveness() {
    use crowdb_chunkdb::lifecycle::{LifecycleHandler, DEFAULT_WRITER_LIVENESS_MS};

    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = TaskStore::new(cluster.make_crowdb_client(), bindings);
    let now_ms = || {
        u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
    };
    let short = LifecycleHandler::new(
        Arc::clone(&harness.store),
        Arc::clone(&harness.allocator),
        harness.topology.clone(),
    )
    .with_writer_liveness(std::time::Duration::from_secs(20));

    for (handler, liveness_ms) in [
        (harness.handler.as_ref(), DEFAULT_WRITER_LIVENESS_MS),
        (&short, 20_000),
    ] {
        let before = now_ms();
        let chunk = handler
            .allocate_chunk(
                None,
                1024,
                1,
                StripType::Mirror,
                0,
                0,
                3,
                ChunkType::S3Shared,
                19,
                60_000,
            )
            .await
            .unwrap();
        let after = now_ms();
        let id = chunk.id.unwrap();
        let task = tasks
            .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
            .await
            .unwrap()
            .expect("a new chunk has its finalize task");
        assert!(
            (before + liveness_ms..=after + liveness_ms).contains(&task.eligible_at_ms),
            "liveness {liveness_ms}: due {} after an allocation between {before} and {after}",
            task.eligible_at_ms
        );
    }
}

/// What a Tree chunk on reused blocks looks like to the finalizer: every
/// frame the writer confirmed is there, and the unit after the last one still
/// holds what the previous owner of the block wrote.
async fn finalize_tree_chunk_with_tail(tail: Vec<u8>) -> (TaskOutcome, crowdb_protocol::chunkdb::rpc::Chunk) {
    let cluster = KvCluster::start_pinned().await;
    let hardware = cluster.make_hardware_client();
    seed_hardware(&hardware).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let service = cluster.make_service_registry_client();
    let mut diskio = Vec::new();
    for index in 0..4 {
        diskio.push(
            common::diskio_stub::TestDiskio::start(
                &service,
                9000 + index,
                100 + index,
                10 + index,
                1000 + index,
            )
            .await,
        );
    }
    let harness = ChunkdbHarness::start(&cluster).await;
    let io = Arc::new(ConversionDiskIo::connect(&service, &hardware).await.unwrap());
    let chunk = harness
        .handler
        .allocate_chunk(
            None,
            1,
            1,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::BtreePage,
            1,
            60_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    let mut image = compressed_tree_pack(id);
    let confirmed = image.len() as u64;
    image.extend_from_slice(&tail);
    let strip = &chunk.strips[0];
    let Some(crowdb_protocol::chunkdb::rpc::Strip::MirrorStrip(mirrors)) = &strip.strip else {
        panic!("expected mirrors");
    };
    for segment in &mirrors.segments {
        io.write_segment(
            segment,
            u64::from(strip.unit_kb) * 1024,
            bytes::Bytes::from(image.clone()),
        )
        .await
        .unwrap();
    }
    harness
        .handler
        .advance_chunk_write(&id, 1, chunk.modify_ts, confirmed, None, 60_000)
        .await
        .unwrap();
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let mut task = TaskStore::new(cluster.make_crowdb_client(), bindings)
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .unwrap();
    task.eligible_at_ms = 0;
    let outcome = FinalizeChunkTaskHandler::new(Arc::clone(&harness.handler), io)
        .execute(&task)
        .await;
    (outcome, harness.handler.query_chunk(&id).await.unwrap())
}

/// A block is not cleared between owners. After the last frame its writer
/// confirmed, a Tree chunk on reused blocks still holds what the block's
/// previous owner wrote: a whole frame of another chunk, or anything at all.
/// Neither carries this chunk's id under a matching checksum, so the chunk's
/// data ends before it and the chunk is sealed there.
#[tokio::test]
async fn finalizer_seals_a_tree_chunk_before_what_a_previous_owner_left_on_its_blocks() {
    use crowdb_protocol::frame::{encode_frame_parts, FrameExtension, FrameType};
    let other = crowdb_protocol::common::ChunkId {
        high: ((ChunkType::BtreePage as u64) << 56) | 7,
        low: 9,
    };
    let mut frame = encode_frame_parts(
        FrameType::BtreePage,
        FrameExtension::None,
        other,
        &[0x7A_u8; 16],
        &[0x43_u8; 3000],
        true,
        1,
    )
    .unwrap();
    frame.resize(frame.len().next_multiple_of(4096), 0);
    for tail in [frame, vec![0xAB; 4096], vec![0; 4096]] {
        let first = tail[0];
        let (outcome, chunk) = finalize_tree_chunk_with_tail(tail).await;
        assert!(
            matches!(outcome, TaskOutcome::Complete),
            "tail {first:#x}: {outcome:?}"
        );
        assert_eq!(chunk.state, ChunkState::Sealed as i32, "tail {first:#x}");
        assert_eq!(chunk.acknowledged_cursor, 4 * 4096, "tail {first:#x}");
        assert_eq!(chunk.strips[0].usage_bitmap[0], 0b0000_1111, "tail {first:#x}");
    }
}
