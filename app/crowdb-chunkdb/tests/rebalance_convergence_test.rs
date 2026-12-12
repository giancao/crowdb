// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A disk-group whose third disk returns empty converges through the
//! production `DiskDB` planner, the `ChunkDB` relocation owner and a real
//! file-backed `DiskIO`, survives a planner restart and then stops moving data.

mod common;
#[path = "chunk_tree_runtime_test/file_disks.rs"]
mod file_disks;

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use bytes::Bytes;
use common::cluster::{ChunkdbHarness, KvCluster, DATA_GROUP_ID, STORE_ID};
use crowdb_chunkdb::conversion::io::ConversionDiskIo;
use crowdb_chunkdb::relocation::RelocationCoordinator;
use crowdb_chunkdb::routing::{default_binding_table, BindingCache};
use crowdb_chunkdb::task::{RelocateSegmentTaskHandler, TaskExecutor, TaskManager, TaskStore};
use crowdb_diskdb::bg_task::BgCtx;
use crowdb_diskdb::ddb_config::DdbConfig;
use crowdb_diskdb::metrics::DiskdbMetrics;
use crowdb_diskdb::model::disk_group::DdbDiskGroup;
use crowdb_diskdb::rebalance::{
    threshold_spread, utilization_spread, DiskLoad, DiskioRelocationIo, RebalancePlannerTask,
    RelocationOwner, RelocationWorker,
};
use crowdb_protocol::chunk_task::TASK_KIND_RELOCATE_SEGMENT;
use crowdb_protocol::chunkdb::rpc::{
    Chunk, ChunkType, RelocateSegmentHandoffRequest, RelocationHandoffDisposition, Strip, StripType,
};
use crowdb_protocol::common::{ChunkId, DiskId, HwStatus};
use crowdb_protocol::diskdb::rpc::RelocationJournalPhase;
use crowdb_protocol::key::RelocationJournalKey;

const GROUP: u64 = 1000;
const THRESHOLD_PCT: u32 = 20;
const CHUNKS: u64 = 40;
const STRIP_KIB: u32 = 2048;

fn wall_ms() -> u64 {
    u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis()).unwrap()
}

struct CoordinatorOwner(Arc<RelocationCoordinator>);

impl RelocationOwner for CoordinatorOwner {
    fn handoff<'a>(
        &'a self,
        request: RelocateSegmentHandoffRequest,
    ) -> Pin<Box<dyn Future<Output = Result<RelocationHandoffDisposition, String>> + Send + 'a>> {
        Box::pin(async move {
            self.0
                .admit(&request, wall_ms())
                .await
                .map_err(|error| error.to_string())
        })
    }
}

fn spread(dg: &DdbDiskGroup) -> u128 {
    let loads: Vec<_> = dg
        .disk_snapshot()
        .iter()
        .filter(|disk| disk.allocatable())
        .map(|disk| {
            let usage = disk.usage();
            DiskLoad {
                disk_id: disk.disk_id,
                busy_bytes: usage.busy_bytes,
                capacity_bytes: usage.capacity_bytes,
            }
        })
        .collect();
    utilization_spread(&loads).unwrap()
}

fn set_status(dg: &DdbDiskGroup, disk_id: DiskId, status: HwStatus) {
    dg.disk_snapshot()
        .iter()
        .find(|disk| disk.disk_id == disk_id)
        .unwrap()
        .set_effective_status(status);
    dg.rebuild_allocating_disks();
}

fn payload(chunk: u64) -> Bytes {
    let length = STRIP_KIB as usize * 1024;
    (0..length)
        .map(|index| u8::try_from((index / 4096 + usize::try_from(chunk).unwrap() * 7) % 251).unwrap())
        .collect::<Vec<_>>()
        .into()
}

fn mirror_segments(chunk: &Chunk) -> Vec<crowdb_protocol::diskdb::rpc::Segment> {
    let Some(Strip::MirrorStrip(mirror)) = &chunk.strips[0].strip else {
        panic!("expected a mirror strip");
    };
    mirror.segments.clone()
}

/// Publish every relocation the planner handed to `ChunkDB`.
async fn drain_relocations(tasks: &TaskStore, manager: &TaskManager, executor: &TaskExecutor) {
    for _ in 0..16 {
        let ready = tasks.scan_ready(u64::MAX, 64).await.unwrap();
        let Some(entry) = ready
            .iter()
            .find(|entry| entry.kind == TASK_KIND_RELOCATE_SEGMENT)
        else {
            return;
        };
        if let Some(claim) = manager.claim(entry, u64::MAX).await.unwrap() {
            executor.execute(claim).await.unwrap();
        }
    }
}

/// Write `CHUNKS` three-copy chunks while `spare` takes no allocation.
async fn write_without(
    harness: &ChunkdbHarness,
    io: &ConversionDiskIo,
    dg: &DdbDiskGroup,
    spare: DiskId,
) -> Vec<(ChunkId, Bytes)> {
    set_status(dg, spare, HwStatus::Offline);
    let mut written = Vec::new();
    for index in 0..CHUNKS {
        let chunk = harness
            .handler
            .allocate_chunk(
                None,
                STRIP_KIB,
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
        let data = payload(index);
        for segment in mirror_segments(&chunk) {
            io.write_segment(&segment, u64::from(chunk.strips[0].unit_kb) * 1024, data.clone())
                .await
                .unwrap();
            io.fsync_segment(&segment).await.unwrap();
        }
        written.push((chunk.id.unwrap(), data));
    }
    set_status(dg, spare, HwStatus::Up);
    written
}

/// The `ChunkDB` side that publishes relocations handed to it.
struct Owner {
    tasks: Arc<TaskStore>,
    manager: Arc<TaskManager>,
    coordinator: Arc<RelocationCoordinator>,
    executor: TaskExecutor,
}

/// Drive planner cycles until the group is below the threshold with no active
/// journal, rebuilding the planner once mid-journal. Returns the planner and
/// the number of completed moves.
async fn converge(
    ctx: &BgCtx,
    dg: &DdbDiskGroup,
    owner: &Owner,
    planner: impl Fn() -> RebalancePlannerTask,
) -> (RebalancePlannerTask, usize) {
    let threshold = threshold_spread(THRESHOLD_PCT);
    let mut current = planner();
    let mut restarted = false;
    let mut admitted: HashMap<RelocationJournalKey, u128> = HashMap::new();
    let mut freed = 0;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let before = spread(dg);
        current.run_once_for_tests(ctx).await;
        drain_relocations(&owner.tasks, &owner.manager, &owner.executor).await;
        let mut active = false;
        for (key, journal) in ctx
            .kv
            .list_relocation_journals((STORE_ID, DATA_GROUP_ID))
            .await
            .unwrap()
        {
            if journal.target_disk_group_id != GROUP {
                continue;
            }
            let at_admission = *admitted.entry(key.clone()).or_insert(before);
            match RelocationJournalPhase::try_from(journal.phase) {
                Ok(RelocationJournalPhase::SourceFreed) if at_admission != 0 => {
                    assert!(
                        spread(dg) < at_admission,
                        "a completed move did not lower the spread"
                    );
                    admitted.insert(key, 0);
                    freed += 1;
                }
                Ok(RelocationJournalPhase::SourceFreed) => {}
                Ok(RelocationJournalPhase::Discarded) => panic!("a relocation was discarded: {journal:?}"),
                _ => active = true,
            }
        }
        if active && !restarted {
            // Rebuild the planner and worker while a journal is not yet terminal.
            current = planner();
            restarted = true;
        }
        if !active && spread(dg) < threshold {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no convergence: spread {} after {freed} moves",
            spread(dg)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(restarted && freed >= 2, "{freed} moves");
    (current, freed)
}

/// Read every chunk from its current layout on every copy; returns the copies on `spare`.
async fn read_back(
    harness: &ChunkdbHarness,
    io: &ConversionDiskIo,
    written: &[(ChunkId, Bytes)],
    spare: DiskId,
) -> usize {
    let mut on_spare = 0;
    for (id, data) in written {
        let chunk = harness.handler.query_chunk(id).await.unwrap();
        for segment in mirror_segments(&chunk) {
            on_spare += usize::from(segment.disk_id == Some(spare));
            let read = io
                .read_segment_range(
                    &segment,
                    u64::from(chunk.strips[0].unit_kb) * 1024,
                    0,
                    u32::try_from(data.len()).unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(read, *data, "{id:?} {segment:?}");
        }
    }
    on_spare
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "set CROWDB_TEST_DISKIO_BINARY to the file-backed DiskIO executable"]
async fn a_returned_empty_disk_absorbs_blocks_until_the_group_is_balanced() {
    let binary = std::env::var_os("CROWDB_TEST_DISKIO_BINARY").expect("set CROWDB_TEST_DISKIO_BINARY");
    let cluster = KvCluster::start_pinned().await;
    let (diskdb, _process) = file_disks::start(&cluster, Path::new(&binary)).await;
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = Arc::new(TaskStore::new(cluster.make_crowdb_client(), bindings));
    let harness = ChunkdbHarness::start_with_reuse_delays(
        &cluster,
        Duration::from_millis(1),
        Duration::from_millis(file_disks::WRITE_AGE_MS),
    )
    .await;
    let manager = Arc::new(TaskManager::new(Arc::clone(&tasks), 8000, 30_000));
    let owner = Owner {
        executor: TaskExecutor::new(
            Arc::clone(&manager),
            1,
            vec![Arc::new(RelocateSegmentTaskHandler::new(
                Arc::clone(&harness.handler),
                Arc::clone(&manager),
            ))],
        )
        .unwrap(),
        coordinator: Arc::new(RelocationCoordinator::new(Arc::clone(&manager))),
        tasks,
        manager,
    };
    let registry = cluster.make_service_registry_client();
    let hardware = cluster.make_hardware_client();
    let io = ConversionDiskIo::connect(&registry, &hardware).await.unwrap();

    let dg = diskdb.container.get_disk_group(GROUP).unwrap();
    let spare = DiskId {
        high: 0,
        low: GROUP * 10 + 3,
    };
    let written = write_without(&harness, &io, &dg, spare).await;
    let initial = spread(&dg);
    let initial_total_busy = dg.aggregate_usage().busy_bytes;
    assert!(
        initial >= threshold_spread(THRESHOLD_PCT),
        "the written layout is not skewed: {initial}"
    );

    let mut settings = DdbConfig::default();
    settings.rebalance.imbalance_threshold_pct = THRESHOLD_PCT;
    settings.rebalance.hysteresis_secs = 0;
    // Each file disk holds 128 MiB, less than the production headroom.
    settings.rebalance.min_target_free_bytes = 0;
    settings.rebalance.zone_delay_secs = 0;
    let ctx = BgCtx {
        container: Arc::clone(&diskdb.container),
        kv: cluster.make_ddb_kv_client(),
        metrics: DiskdbMetrics::disabled(),
        config: Arc::new(ArcSwap::from_pointee(settings)),
    };
    let (current, freed) = converge(&ctx, &dg, &owner, || {
        let worker = Arc::new(RelocationWorker::new(
            Arc::new(CoordinatorOwner(Arc::clone(&owner.coordinator))),
            Arc::new(DiskioRelocationIo::new(
                registry.clone(),
                hardware.clone(),
                crowdb_diskio_client::DiskioClientConfig::default(),
            )),
        ));
        RebalancePlannerTask::new(worker, Arc::clone(&ctx.config))
    })
    .await;
    eprintln!(
        "rebalance converged: {freed} moves, spread {initial} -> {} (1e-12 units)",
        spread(&dg)
    );

    // A balanced group creates no further journal.
    let journals = ctx
        .kv
        .list_relocation_journals((STORE_ID, DATA_GROUP_ID))
        .await
        .unwrap()
        .len();
    for _ in 0..3 {
        current.run_once_for_tests(&ctx).await;
    }
    let after = ctx
        .kv
        .list_relocation_journals((STORE_ID, DATA_GROUP_ID))
        .await
        .unwrap()
        .len();
    assert_eq!(after, journals);
    assert_eq!(
        dg.aggregate_usage().busy_bytes,
        initial_total_busy,
        "source zone compaction must reclaim freed space so total busy bytes stay constant"
    );
    assert_eq!(ctx.metrics.rebalance_groups_balanced.snapshot(), 4);
    assert_eq!(ctx.metrics.rebalance_groups_moving.snapshot(), 0);
    assert_eq!(read_back(&harness, &io, &written, spare).await, freed);
}
