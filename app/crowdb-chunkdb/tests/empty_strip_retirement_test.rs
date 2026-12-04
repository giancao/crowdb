// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A strip of a sealed bitmap chunk whose every unit has been retired leaves
//! the layout, and its blocks go to the cleanup task of the chunk.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::cluster::{
    seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, DATA_GROUP_ID, STORE_ID, UNIT_SIZE_BYTES,
};
use crowdb_chunkdb::cleanup::CleanupChunkTaskHandler;
use crowdb_chunkdb::lifecycle::{ChunkLockMap, LifecycleHandler};
use crowdb_chunkdb::metrics::LifecycleMetrics;
use crowdb_chunkdb::routing::{default_binding_table, BindingCache};
use crowdb_chunkdb::task::{TaskExecutor, TaskManager, TaskStore};
use crowdb_protocol::chunk_task::{ChunkTaskState, TASK_KIND_CLEANUP_CHUNK};
use crowdb_protocol::chunkdb::rpc::{
    Chunk, ChunkRange, ChunkState, ChunkType, DeleteChunkRangeRequest, Strip, StripType,
};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::Segment;

const WRITER_EPOCH: u64 = 17;
/// One strip is one unit of the disk groups.
const STRIP_BYTES: u32 = UNIT_SIZE_BYTES;
const STRIP_KB: u32 = STRIP_BYTES / 1024;

/// A lifecycle handler that schedules cleanup tasks. Retired blocks become
/// reusable one millisecond plus `window` after they are retired.
struct TestRetirement {
    handler: Arc<LifecycleHandler>,
    tasks: Arc<TaskStore>,
    manager: Arc<TaskManager>,
    executor: TaskExecutor,
    _harness: ChunkdbHarness,
    _diskdb: DiskdbServer,
    _cluster: KvCluster,
}

impl TestRetirement {
    async fn start(window: Duration) -> Self {
        let cluster = KvCluster::start_pinned().await;
        seed_hardware(&cluster.make_hardware_client()).await;
        let diskdb = DiskdbServer::start(&cluster).await;
        let harness = ChunkdbHarness::start(&cluster).await;
        let bindings = BindingCache::new();
        bindings
            .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
            .unwrap();
        let tasks = Arc::new(TaskStore::new(cluster.make_crowdb_client(), bindings));
        let handler = Arc::new(
            LifecycleHandler::new(
                Arc::clone(&harness.store),
                Arc::clone(&harness.allocator),
                harness.topology.clone(),
            )
            .with_layout_validity(Duration::from_millis(1))
            .with_stale_write_window(window)
            .with_placement_tasks(Arc::clone(&tasks))
            .with_locks(Arc::new(ChunkLockMap::new(
                10_000,
                Arc::new(LifecycleMetrics::new()),
                Duration::from_secs(60),
            ))),
        );
        let manager = Arc::new(TaskManager::new(Arc::clone(&tasks), 97, 30_000));
        let executor = TaskExecutor::new(
            Arc::clone(&manager),
            1,
            vec![Arc::new(CleanupChunkTaskHandler::new(Arc::clone(&handler)))],
        )
        .unwrap();
        Self {
            handler,
            tasks,
            manager,
            executor,
            _harness: harness,
            _diskdb: diskdb,
            _cluster: cluster,
        }
    }

    /// A shared chunk of `strips` strips whose every unit is confirmed.
    async fn written_chunk(&self, strips: u32) -> Chunk {
        let chunk = self
            .handler
            .allocate_chunk(
                None,
                STRIP_KB,
                strips,
                StripType::Mirror,
                0,
                0,
                3,
                ChunkType::S3Shared,
                WRITER_EPOCH,
                30_000,
            )
            .await
            .unwrap();
        let written = self
            .handler
            .advance_chunk_write(
                &chunk.id.unwrap(),
                WRITER_EPOCH,
                chunk.modify_ts,
                u64::from(strips) * u64::from(STRIP_BYTES),
                None,
                30_000,
            )
            .await
            .unwrap();
        assert_eq!(written.strips.len(), strips as usize);
        assert!(written
            .strips
            .iter()
            .all(|strip| strip.usage_bitmap.iter().all(|byte| *byte == 0xff)));
        written
    }

    async fn seal(&self, chunk: &Chunk) -> Chunk {
        self.handler
            .seal_chunk_bytes(&chunk.id.unwrap(), chunk.acknowledged_cursor)
            .await
            .unwrap()
    }

    /// Retires the logical byte range `[offset, offset + size)` and returns
    /// whether the chunk reports itself reclaimed.
    async fn retire(&self, id: ChunkId, offset: u32, size: u32) -> bool {
        self.handler
            .delete_chunk_range(&DeleteChunkRangeRequest {
                chunk_id: Some(id),
                ranges: vec![ChunkRange { offset, size }],
                expected_modify_ts: 0,
                valid_length: 0,
            })
            .await
            .unwrap()
            .reclaimed
    }

    async fn cleanup_task(&self, id: ChunkId) -> Option<crowdb_protocol::chunk_task::ChunkTaskValue> {
        self.tasks.get(&id, TASK_KIND_CLEANUP_CHUNK, &id).await.unwrap()
    }

    /// Runs the one cleanup task that is due at `now_ms`.
    async fn run_cleanup_at(&self, now_ms: u64) {
        let ready = self.tasks.scan_ready(now_ms, 16).await.unwrap();
        assert_eq!(ready.len(), 1);
        let claim = self.manager.claim(&ready[0], now_ms).await.unwrap().unwrap();
        self.executor.execute(claim).await.unwrap();
    }
}

fn wall_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

fn segments(strip: &crowdb_protocol::chunkdb::rpc::ChunkStrip) -> Vec<Segment> {
    match &strip.strip {
        Some(Strip::MirrorStrip(mirror)) => mirror.segments.clone(),
        _ => panic!("expected mirror strip"),
    }
}

fn offsets(chunk: &Chunk) -> Vec<u32> {
    chunk.strips.iter().map(|strip| strip.chunk_offset).collect()
}

/// The emptied strip leaves the layout in the mutation that clears its last
/// unit. The other strips keep their offsets and the chunk its capacity; the
/// retired segments wait in a cleanup intent that has its task. The chunk
/// that loses its last strip is Deleted, and reports itself reclaimed once
/// the cleanup task has freed everything.
#[tokio::test]
async fn an_emptied_strip_of_a_sealed_chunk_leaves_the_layout() {
    let test = TestRetirement::start(Duration::ZERO).await;
    let written = test.written_chunk(3).await;
    let id = written.id.unwrap();
    let sealed = test.seal(&written).await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(offsets(&sealed), [0, STRIP_KB, 2 * STRIP_KB]);
    let middle = segments(&sealed.strips[1]);

    // Half of the middle strip: every strip stays.
    assert!(!test.retire(id, STRIP_BYTES, STRIP_BYTES / 2).await);
    let partial = test.handler.query_chunk(&id).await.unwrap();
    assert_eq!(offsets(&partial), offsets(&sealed));
    assert!(partial.cleanup_intents.is_empty());
    assert_eq!(test.cleanup_task(id).await, None);

    // The other half: the middle strip leaves, nothing else moves.
    let before_ms = wall_ms();
    assert!(
        !test
            .retire(id, STRIP_BYTES + STRIP_BYTES / 2, STRIP_BYTES / 2)
            .await
    );
    let holed = test.handler.query_chunk(&id).await.unwrap();
    assert_eq!(holed.state, ChunkState::Sealed as i32);
    assert_eq!(offsets(&holed), [0, 2 * STRIP_KB]);
    assert_eq!(holed.strips[0], sealed.strips[0]);
    assert_eq!(holed.strips[1], sealed.strips[2]);
    assert_eq!(holed.capacity, sealed.capacity);
    assert_eq!(holed.sealed_length, sealed.sealed_length);
    assert_eq!(holed.acknowledged_cursor, sealed.acknowledged_cursor);
    assert_eq!(holed.cleanup_intents.len(), 1);
    assert_eq!(holed.cleanup_intents[0].retired_segments, middle);
    let due_ms = holed.cleanup_intents[0].not_before_ms;
    assert!((before_ms + 1..=wall_ms() + 1).contains(&due_ms));
    let task = test
        .cleanup_task(id)
        .await
        .expect("the retired strip has a cleanup task");
    assert_eq!(task.state, ChunkTaskState::Pending);
    assert_eq!(task.eligible_at_ms, due_ms);

    // The retired range has no unit left to clear: repeating it changes nothing.
    assert!(!test.retire(id, STRIP_BYTES, STRIP_BYTES).await);
    assert_eq!(test.handler.query_chunk(&id).await.unwrap(), holed);

    // A range across the hole empties the strips on both sides, and the
    // chunk that has no strip left is Deleted.
    assert!(!test.retire(id, 0, 3 * STRIP_BYTES).await);
    let deleted = test.handler.query_chunk(&id).await.unwrap();
    assert_eq!(deleted.state, ChunkState::Deleted as i32);
    assert!(deleted.strips.is_empty());
    assert_eq!(deleted.capacity, 0);
    assert_eq!(deleted.cleanup_intents.len(), 2);
    assert_eq!(deleted.cleanup_intents[0], holed.cleanup_intents[0]);
    assert_eq!(
        deleted.cleanup_intents[1].retired_segments,
        [segments(&sealed.strips[0]), segments(&sealed.strips[2])].concat()
    );
    assert!(!test.retire(id, 0, STRIP_BYTES).await);

    tokio::time::sleep(Duration::from_millis(5)).await;
    test.run_cleanup_at(wall_ms()).await;
    let cleaned = test.handler.query_chunk(&id).await.unwrap();
    assert!(cleaned.cleanup_intents.is_empty());
    assert_eq!(cleaned.state, ChunkState::Deleted as i32);
    assert_eq!(
        test.cleanup_task(id).await.unwrap().state,
        ChunkTaskState::Completed
    );
    assert!(test.retire(id, 0, STRIP_BYTES).await);
}

/// While a chunk is Active an emptied strip stays in the layout. The seal
/// takes it out; a chunk whose every strip was emptied before the seal is
/// Deleted by the seal.
#[tokio::test]
async fn a_seal_retires_the_strips_emptied_while_the_chunk_was_active() {
    // A reuse time the seal itself does not reach, so the intent is still there.
    let test = TestRetirement::start(Duration::from_secs(3_600)).await;
    let written = test.written_chunk(2).await;
    let id = written.id.unwrap();
    assert!(!test.retire(id, 0, STRIP_BYTES).await);
    let active = test.handler.query_chunk(&id).await.unwrap();
    assert_eq!(active.state, ChunkState::Active as i32);
    assert_eq!(offsets(&active), [0, STRIP_KB]);
    assert!(active.strips[0].usage_bitmap.iter().all(|byte| *byte == 0));
    assert!(active.cleanup_intents.is_empty());
    assert_eq!(test.cleanup_task(id).await, None);
    let first = segments(&active.strips[0]);

    let sealed = test.seal(&active).await;
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(offsets(&sealed), [STRIP_KB]);
    assert_eq!(sealed.capacity, active.capacity);
    assert_eq!(sealed.acknowledged_cursor, active.acknowledged_cursor);
    assert_eq!(sealed.cleanup_intents.len(), 1);
    assert_eq!(sealed.cleanup_intents[0].retired_segments, first);
    assert_eq!(
        test.cleanup_task(id).await.unwrap().eligible_at_ms,
        sealed.cleanup_intents[0].not_before_ms
    );
    assert_eq!(test.handler.query_chunk(&id).await.unwrap(), sealed);

    let written = test.written_chunk(2).await;
    let id = written.id.unwrap();
    assert!(!test.retire(id, 0, 2 * STRIP_BYTES).await);
    let emptied = test.handler.query_chunk(&id).await.unwrap();
    let all: Vec<_> = emptied.strips.iter().flat_map(segments).collect();
    let sealed = test.seal(&emptied).await;
    assert_eq!(sealed.state, ChunkState::Deleted as i32);
    assert!(sealed.strips.is_empty());
    assert_eq!(sealed.capacity, 0);
    assert_eq!(sealed.cleanup_intents.len(), 1);
    assert_eq!(sealed.cleanup_intents[0].retired_segments, all);
}
