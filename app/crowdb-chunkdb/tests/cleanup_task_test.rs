// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The cleanup task of a chunk: every published cleanup intent has a task
//! that comes for it when its reuse time has passed.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, DATA_GROUP_ID, STORE_ID};
use crowdb_chunkdb::cleanup::{CleanupChunkTaskHandler, WAITING_FOR_REUSE_TIME};
use crowdb_chunkdb::conversion::ConversionCoordinator;
use crowdb_chunkdb::lifecycle::{ChunkLockMap, LifecycleHandler};
use crowdb_chunkdb::metrics::LifecycleMetrics;
use crowdb_chunkdb::routing::{default_binding_table, BindingCache};
use crowdb_chunkdb::task::{TaskExecutor, TaskManager, TaskManagerError, TaskRegistryError, TaskStore};
use crowdb_protocol::chunk_task::{ChunkTaskState, ChunkTaskValue, TASK_KIND_CLEANUP_CHUNK};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkState, ChunkStrip, ChunkType, Strip, StripType};
use crowdb_protocol::common::ChunkId;
use crowdb_protocol::diskdb::rpc::Segment;

/// A `ChunkDB` whose lifecycle handler schedules cleanup tasks, with the task
/// manager and executor a test drives by hand. Retired blocks become
/// reusable one millisecond plus `window` after they are retired.
struct TestCleanup {
    handler: Arc<LifecycleHandler>,
    tasks: Arc<TaskStore>,
    manager: Arc<TaskManager>,
    executor: TaskExecutor,
    chunk_id: ChunkId,
    _harness: ChunkdbHarness,
    _diskdb: DiskdbServer,
    _cluster: KvCluster,
}

impl TestCleanup {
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
        let chunk = handler
            .allocate_chunk(
                None,
                1,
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
        Self {
            handler,
            tasks,
            manager,
            executor,
            chunk_id: chunk.id.unwrap(),
            _harness: harness,
            _diskdb: diskdb,
            _cluster: cluster,
        }
    }

    /// Replaces one mirror of the chunk's strip, which retires the replaced
    /// segment through a cleanup intent.
    async fn replace_mirror(&self, mirror_index: usize, operation: u64) -> Chunk {
        let chunk = self.handler.query_chunk(&self.chunk_id).await.unwrap();
        let old = chunk.strips[0].clone();
        let Some(Strip::MirrorStrip(mut mirror)) = old.strip.clone() else {
            panic!("expected mirror strip");
        };
        let failed = mirror.segments[mirror_index];
        let surviving: Vec<_> = mirror
            .segments
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != mirror_index)
            .map(|(_, segment)| *segment)
            .collect();
        let replacement = self
            .handler
            .allocate_replacement_segment(&self.chunk_id, &failed, &surviving, &[failed.disk_id.unwrap()])
            .await
            .unwrap();
        mirror.segments[mirror_index] = replacement;
        let mut installed = old.clone();
        installed.strip = Some(Strip::MirrorStrip(mirror));
        self.handler
            .replace_chunk_strip_range(
                &self.chunk_id,
                chunk.modify_ts,
                0,
                std::slice::from_ref(&old),
                std::slice::from_ref(&installed),
                ChunkId {
                    high: 31,
                    low: operation,
                },
            )
            .await
            .unwrap();
        self.handler.query_chunk(&self.chunk_id).await.unwrap()
    }

    async fn task(&self) -> Option<ChunkTaskValue> {
        self.tasks
            .get(&self.chunk_id, TASK_KIND_CLEANUP_CHUNK, &self.chunk_id)
            .await
            .unwrap()
    }

    async fn observe(&self, id: ChunkId) -> u64 {
        let before = wall_ms();
        let due = self.handler.run_due_cleanup(&id).await.unwrap().unwrap();
        let delay = self.handler.layout_validity_ms() + self.handler.stale_write_window_ms();
        assert!((before + delay..=wall_ms() + delay).contains(&due));
        due
    }

    /// Claims the cleanup task as a scanner would at `now_ms` and runs it.
    async fn run_task_at(&self, now_ms: u64) -> Result<(), TaskRegistryError> {
        let ready = self.tasks.scan_ready(now_ms, 16).await.unwrap();
        assert_eq!(ready.len(), 1, "one task is due at {now_ms}");
        let claim = self
            .manager
            .claim(&ready[0], now_ms)
            .await
            .unwrap()
            .expect("the due task is claimed");
        self.executor.execute(claim).await
    }
}

fn mirrors(strip: &ChunkStrip) -> Vec<Segment> {
    match &strip.strip {
        Some(Strip::MirrorStrip(mirror)) => mirror.segments.clone(),
        _ => panic!("expected mirror strip"),
    }
}

/// One hour of stale write window and the layout validity of one millisecond.
const LONG_REUSE_DELAY_MS: u64 = 3_600_001;

fn wall_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// A published intent has a task due at its reuse time. The task frees the
/// intent and completes, and the next intent of the chunk makes it due again.
#[tokio::test]
async fn a_cleanup_intent_has_a_task_that_frees_it_when_due() {
    let test = TestCleanup::start(Duration::ZERO).await;
    assert_eq!(test.task().await, None);

    let published = test.replace_mirror(0, 1).await;
    assert_eq!(published.cleanup_intents.len(), 1);
    assert_eq!(published.cleanup_intents[0].not_before_ms, 0);
    let scheduled = test.task().await.unwrap();
    assert_eq!(scheduled.state, ChunkTaskState::Pending);
    test.run_task_at(scheduled.eligible_at_ms).await.unwrap();
    let waiting = test.task().await.unwrap();
    assert_eq!(waiting.state, ChunkTaskState::RetryWait);
    tokio::time::sleep(Duration::from_millis(
        waiting.eligible_at_ms.saturating_sub(wall_ms()),
    ))
    .await;
    test.run_task_at(waiting.eligible_at_ms).await.unwrap();
    let cleaned = test.handler.query_chunk(&test.chunk_id).await.unwrap();
    assert!(cleaned.cleanup_intents.is_empty());
    assert_eq!(cleaned.strips, published.strips);
    let completed = test.task().await.unwrap();
    assert_eq!(completed.state, ChunkTaskState::Completed);
    assert!(test.tasks.scan_ready(u64::MAX, 16).await.unwrap().is_empty());

    // The completed task is made due again; its claim generation carries on.
    let published = test.replace_mirror(1, 2).await;
    assert_eq!(published.cleanup_intents[0].not_before_ms, 0);
    let rescheduled = test.task().await.unwrap();
    assert_eq!(rescheduled.state, ChunkTaskState::Pending);
    assert_eq!(rescheduled.claim_generation, completed.claim_generation);
    let due_ms = test.observe(test.chunk_id).await;
    tokio::time::sleep(Duration::from_millis(due_ms.saturating_sub(wall_ms()))).await;
    test.run_task_at(wall_ms()).await.unwrap();
    let cleaned = test.handler.query_chunk(&test.chunk_id).await.unwrap();
    assert!(cleaned.cleanup_intents.is_empty());
    assert_eq!(test.task().await.unwrap().state, ChunkTaskState::Completed);
}

/// A task that runs before the reuse time frees nothing and comes back at
/// that time. An intent with a later time leaves the task where it is.
#[tokio::test]
async fn a_cleanup_task_run_early_waits_for_the_reuse_time() {
    let test = TestCleanup::start(Duration::from_secs(3_600)).await;
    let published = test.replace_mirror(0, 1).await;
    assert_eq!(published.cleanup_intents[0].not_before_ms, 0);
    let due_ms = test.observe(test.chunk_id).await;
    assert!(due_ms > wall_ms() + 3_000_000);

    // The claim takes the caller's clock; the handler reads the real one.
    test.run_task_at(due_ms).await.unwrap();
    let waiting = test.task().await.unwrap();
    assert_eq!(waiting.state, ChunkTaskState::RetryWait);
    assert_eq!(waiting.last_error_code, WAITING_FOR_REUSE_TIME);
    assert!(
        (due_ms..due_ms + 5_000).contains(&waiting.eligible_at_ms),
        "due {} for an intent at {due_ms}",
        waiting.eligible_at_ms
    );
    let retained = test.handler.query_chunk(&test.chunk_id).await.unwrap();
    assert_eq!(retained.cleanup_intents[0].not_before_ms, due_ms);
    assert_eq!(
        retained.cleanup_intents[0].retired_segments,
        published.cleanup_intents[0].retired_segments
    );

    let second = test.replace_mirror(1, 2).await;
    assert_eq!(second.cleanup_intents.len(), 2);
    assert_eq!(second.cleanup_intents[1].not_before_ms, 0);
    assert_eq!(second.cleanup_intents[0].not_before_ms, due_ms);
    assert!(test.task().await.unwrap().eligible_at_ms < waiting.eligible_at_ms);
}

/// An intent published while the task is running takes the task back, so the
/// execution that may already have found nothing left cannot complete it.
#[tokio::test]
async fn an_intent_published_while_the_task_runs_takes_the_task_back() {
    let test = TestCleanup::start(Duration::ZERO).await;
    let first = test.replace_mirror(0, 1).await;
    assert_eq!(first.cleanup_intents[0].not_before_ms, 0);
    let due_ms = test.task().await.unwrap().eligible_at_ms;
    let ready = test.tasks.scan_ready(due_ms, 16).await.unwrap();
    let running = test
        .manager
        .claim(&ready[0], due_ms)
        .await
        .unwrap()
        .expect("the due task is claimed");
    assert_eq!(test.task().await.unwrap().state, ChunkTaskState::Running);

    let before_ms = wall_ms();
    let second = test.replace_mirror(1, 2).await;
    assert_eq!(second.cleanup_intents.len(), 2);
    let taken_back = test.task().await.unwrap();
    assert_eq!(taken_back.state, ChunkTaskState::RetryWait);
    assert_eq!(taken_back.claim_owner, 0);
    assert!((before_ms..=wall_ms()).contains(&taken_back.eligible_at_ms));
    assert!(matches!(
        test.executor.execute(running).await,
        Err(TaskRegistryError::Manager(TaskManagerError::StaleClaim))
    ));
    assert_eq!(test.task().await.unwrap(), taken_back);
    test.observe(test.chunk_id).await;

    tokio::time::sleep(Duration::from_millis(5)).await;
    test.run_task_at(wall_ms()).await.unwrap();
    let cleaned = test.handler.query_chunk(&test.chunk_id).await.unwrap();
    assert!(cleaned.cleanup_intents.is_empty());
    assert_eq!(test.task().await.unwrap().state, ChunkTaskState::Completed);
}

/// Converting mirrors to EC retires the mirrors through a cleanup intent,
/// and that intent has its task as well.
#[tokio::test]
async fn a_conversion_schedules_the_cleanup_of_the_retired_mirrors() {
    let test = TestCleanup::start(Duration::from_secs(3_600)).await;
    let chunk = test
        .handler
        .allocate_chunk(
            None,
            1,
            8,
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
    let chunk_id = chunk.id.unwrap();
    let chunk = test
        .handler
        .seal_chunk_bytes(&chunk_id, u64::from(chunk.capacity) * 1024)
        .await
        .unwrap();
    let coordinator = ConversionCoordinator::new(Arc::clone(&test.handler), Arc::clone(&test.tasks));
    let prepared = coordinator
        .prepare(
            chunk_id,
            chunk.modify_ts,
            0,
            chunk.strips.clone(),
            8,
            4,
            7001,
            30_000,
            100,
        )
        .await
        .unwrap();
    let converted = coordinator
        .complete(chunk_id, prepared.task_id, 7001, 101)
        .await
        .unwrap();
    assert_eq!(converted.cleanup_intents.len(), 1);

    let scheduled = test
        .tasks
        .get(&chunk_id, TASK_KIND_CLEANUP_CHUNK, &chunk_id)
        .await
        .unwrap()
        .expect("the retired mirrors have a cleanup task");
    assert_eq!(scheduled.state, ChunkTaskState::Pending);
    assert!(scheduled.eligible_at_ms <= wall_ms());
    assert_eq!(converted.cleanup_intents[0].not_before_ms, 0);
    test.observe(chunk_id).await;
}

/// A deleted chunk gives up its layout at once and its blocks at their reuse
/// time: one mutation leaves it Deleted, without strips, with every segment
/// in a cleanup intent whose task is scheduled.
#[tokio::test]
async fn a_deleted_chunk_keeps_its_segments_until_their_reuse_time() {
    let test = TestCleanup::start(Duration::from_secs(3_600)).await;
    let live = test.handler.query_chunk(&test.chunk_id).await.unwrap();
    let segments = mirrors(&live.strips[0]);
    let before_ms = wall_ms();
    let deleted = test.handler.delete_chunk(&test.chunk_id).await.unwrap();
    let after_ms = wall_ms();
    assert_eq!(deleted.state, ChunkState::Deleted as i32);
    assert!(deleted.strips.is_empty());
    assert_eq!(deleted.capacity, 0);
    assert_eq!(deleted.modify_ts, live.modify_ts + 1);
    assert_eq!(deleted.cleanup_intents.len(), 1);
    assert_eq!(deleted.cleanup_intents[0].retired_segments, segments);
    assert_eq!(deleted.cleanup_intents[0].not_before_ms, 0);
    let scheduled = test.task().await.unwrap();
    assert!((before_ms..=after_ms).contains(&scheduled.eligible_at_ms));
    assert_eq!(scheduled.state, ChunkTaskState::Pending);
    let observed = wall_ms();
    test.run_task_at(wall_ms()).await.unwrap();
    let armed = test.handler.query_chunk(&test.chunk_id).await.unwrap();
    let due = armed.cleanup_intents[0].not_before_ms;
    assert!((observed + LONG_REUSE_DELAY_MS..=wall_ms() + LONG_REUSE_DELAY_MS).contains(&due));
    assert_eq!(test.task().await.unwrap().last_error_code, WAITING_FOR_REUSE_TIME);
    assert_eq!(test.handler.delete_chunk(&test.chunk_id).await.unwrap(), armed);
}

/// With the reuse time behind it the cleanup task frees the deleted chunk.
#[tokio::test]
async fn the_cleanup_task_frees_a_deleted_chunk() {
    let test = TestCleanup::start(Duration::ZERO).await;
    let deleted = test.handler.delete_chunk(&test.chunk_id).await.unwrap();
    assert_eq!(deleted.cleanup_intents.len(), 1);
    test.observe(test.chunk_id).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    test.run_task_at(wall_ms()).await.unwrap();
    let freed = test.handler.query_chunk(&test.chunk_id).await.unwrap();
    assert_eq!(freed.state, ChunkState::Deleted as i32);
    assert!(freed.cleanup_intents.is_empty());
    assert_eq!(test.task().await.unwrap().state, ChunkTaskState::Completed);
}

/// The strips a seal trims may have received writes, so their segments wait
/// for the reuse time as well.
#[tokio::test]
async fn strips_trimmed_by_a_seal_wait_for_their_reuse_time() {
    let test = TestCleanup::start(Duration::from_secs(3_600)).await;
    let chunk = test
        .handler
        .allocate_chunk(
            None,
            1,
            2,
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
    let id = chunk.id.unwrap();
    let trimmed = mirrors(&chunk.strips[1]);
    let before_ms = wall_ms();
    let sealed = test.handler.seal_chunk_bytes(&id, 100).await.unwrap();
    let after_ms = wall_ms();
    assert_eq!(sealed.state, ChunkState::Sealed as i32);
    assert_eq!(sealed.strips.len(), 1);
    assert_eq!(mirrors(&sealed.strips[0]), mirrors(&chunk.strips[0]));
    assert_eq!(sealed.cleanup_intents.len(), 1);
    assert_eq!(sealed.cleanup_intents[0].retired_segments, trimmed);
    assert_eq!(sealed.cleanup_intents[0].not_before_ms, 0);
    test.observe(id).await;
    let scheduled = test
        .tasks
        .get(&id, TASK_KIND_CLEANUP_CHUNK, &id)
        .await
        .unwrap()
        .expect("the trimmed strips have a cleanup task");
    assert!((before_ms..=after_ms).contains(&scheduled.eligible_at_ms));
}
