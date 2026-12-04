// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Production placement preserves node protection when only one rack exists.
#[allow(dead_code)]
mod common;

use std::sync::Arc;
use std::time::Duration;

use common::cluster::{seed_hardware_layout_with_zones, ChunkdbHarness, DiskdbServer, KvCluster};
use crowdb_chunkdb::chunkdb_config::DeploymentMode;
use crowdb_chunkdb::conversion::io::ConversionDiskIo;
use crowdb_chunkdb::lifecycle::{LifecycleHandler, ReservationFence, ReservationUpdate, ReserveGroupSpec};
use crowdb_chunkdb::task::{TaskExecutor, TaskManager, TaskStore};
use crowdb_protocol::chunk_task::{ChunkTaskState, TASK_KIND_MIRROR_TO_EC};
use crowdb_protocol::chunkdb::rpc::{Chunk, ChunkStrip, Strip, StripReservationGroup};
use crowdb_protocol::chunkdb::rpc::{ChunkType, StripReservationAction, StripType};
use crowdb_protocol::common::ChunkId;

#[tokio::test]
async fn production_single_rack_allocates_mirror_ec_and_publishes_conversion() {
    let cluster = KvCluster::start_pinned().await;
    let groups =
        seed_hardware_layout_with_zones(&cluster.make_hardware_client(), &[(100, vec![10, 11, 12])], 32)
            .await;
    let _diskdb = DiskdbServer::start_with_disk_groups_and_zones(&cluster, &groups, 32).await;
    let harness = ChunkdbHarness::start_with_disk_group_count(&cluster, Duration::from_secs(30), 3).await;
    let registry = cluster.make_service_registry_client();
    let mut disks = Vec::new();
    for (index, &group) in groups.iter().enumerate() {
        let index = u64::try_from(index).unwrap();
        disks.push(
            common::diskio_stub::TestDiskio::start(&registry, 9000 + index, 100, 10 + index, group).await,
        );
    }
    let io = Arc::new(
        ConversionDiskIo::connect(&registry, &cluster.make_hardware_client())
            .await
            .unwrap(),
    );
    let handler = Arc::new(
        LifecycleHandler::new(
            Arc::clone(&harness.store),
            Arc::clone(&harness.allocator),
            harness.topology.clone(),
        )
        .with_deployment_mode(DeploymentMode::Production)
        .with_locks(Arc::new(crowdb_chunkdb::lifecycle::ChunkLockMap::new(
            100,
            Arc::new(crowdb_chunkdb::metrics::LifecycleMetrics::new()),
            Duration::from_secs(60),
        ))),
    );
    for kind in [StripType::Mirror, StripType::Ec] {
        let chunk = handler
            .allocate_chunk(None, 1024, 1, kind, 2, 1, 3, ChunkType::S3Dedicated, 0, 0)
            .await
            .expect("single-rack production allocation");
        let assessment = chunk.strips[0].placement_assessment.as_ref().unwrap();
        assert!(!assessment.rack_protected);
        assert!(!chunk.strips[0].placement_repair_required);
        assert!(assessment.node_protected);
        assert!(assessment.disk_protected);
        assert_eq!(assessment.max_fragments_per_node, 1);
    }
    let ec = handler
        .allocate_chunk(
            None,
            1024,
            1,
            StripType::Ec,
            8,
            4,
            0,
            ChunkType::S3Dedicated,
            0,
            0,
        )
        .await
        .expect("three nodes support EC 8+4 within one rack");
    let assessment = ec.strips[0].placement_assessment.as_ref().unwrap();
    assert_eq!(assessment.max_fragments_per_node, 4);
    assert!(!assessment.rack_protected);
    assert!(assessment.node_protected && assessment.disk_protected);
    assert!(!ec.strips[0].placement_repair_required);
    publish_conversion(&handler).await;
    let bindings = crowdb_chunkdb::routing::BindingCache::new();
    bindings
        .replace(crowdb_chunkdb::routing::default_binding_table(
            common::cluster::STORE_ID,
            common::cluster::DATA_GROUP_ID,
        ))
        .unwrap();
    for outcome in [
        Outcome::Foreground,
        Outcome::Deferred,
        Outcome::AlreadyClosed,
        Outcome::Claimed,
    ] {
        attached_data_group(&handler, &cluster, &bindings, &io, outcome).await;
    }
}

async fn publish_conversion(handler: &LifecycleHandler) {
    let chunk = handler
        .allocate_chunk(
            None,
            1024,
            0,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Dedicated,
            1,
            30_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    let group_id = ChunkId { high: 100, low: 1 };
    let mut fence = ReservationFence {
        expected_modify_ts: chunk.modify_ts,
        writer_epoch: 1,
        lease_generation: 1,
        lease_ms: 30_000,
    };
    let reserved = handler
        .reserve_strip_group(
            &id,
            &group_id,
            fence,
            ReserveGroupSpec {
                reservation_offset_kb: None,
                strip_size: 1,
                strip_count: 2,
                copy_count: 3,
                conversion_data_num: 2,
                conversion_code_num: 1,
            },
        )
        .await
        .unwrap();
    fence.expected_modify_ts = reserved.chunk.modify_ts;
    let group = reserved.group.unwrap();
    for strip in &group.strips {
        for action in [StripReservationAction::Consume, StripReservationAction::Confirm] {
            let result = handler
                .mutate_strip_reservation(
                    &id,
                    &group_id,
                    fence,
                    ReservationUpdate {
                        failed_parity: None,
                        strip_sequence: strip.strip_sequence,
                        action,
                        acknowledged_cursor: u64::from(strip.chunk_offset + strip.capacity) * 1024,
                        closed_strip_sequence: Some(strip.strip_sequence),
                    },
                )
                .await
                .unwrap();
            fence.expected_modify_ts = result.chunk.modify_ts;
        }
    }
    let published = handler
        .mutate_strip_reservation(
            &id,
            &group_id,
            fence,
            ReservationUpdate {
                failed_parity: None,
                strip_sequence: group.strips[0].strip_sequence,
                action: StripReservationAction::Publish,
                acknowledged_cursor: 0,
                closed_strip_sequence: None,
            },
        )
        .await
        .expect("rack preference must not prevent EC publication");
    assert_eq!(published.chunk.strips.len(), 1);
    let assessment = published.chunk.strips[0].placement_assessment.as_ref().unwrap();
    assert!(!assessment.rack_protected);
    assert!(assessment.node_protected && assessment.disk_protected);
    assert!(!published.chunk.strips[0].placement_repair_required);
}

#[derive(Clone, Copy)]
enum Outcome {
    Foreground,
    Deferred,
    AlreadyClosed,
    Claimed,
}

async fn attached_data_group(
    handler: &Arc<LifecycleHandler>,
    cluster: &KvCluster,
    bindings: &crowdb_chunkdb::routing::BindingCache,
    io: &Arc<ConversionDiskIo>,
    outcome: Outcome,
) {
    let (current, group, fence) = reserve_and_replace_parity(handler).await;
    let id = current.id.unwrap();
    let group_id = group.group_id.unwrap();
    let last = group.strips.last().unwrap();
    let end = u64::from(last.chunk_offset + last.capacity) * 1024;
    // A fresh KV reader and task manager must be able to discover work after seal.
    let open_tasks = || {
        Arc::new(crowdb_chunkdb::task::TaskStore::new(
            cluster.make_crowdb_client(),
            bindings.clone(),
        ))
    };
    if matches!(outcome, Outcome::Foreground) {
        let result = handler
            .mutate_strip_reservation(
                &id,
                &group_id,
                fence,
                ReservationUpdate {
                    failed_parity: None,
                    action: StripReservationAction::Publish,
                    strip_sequence: group.strips[0].strip_sequence,
                    acknowledged_cursor: end,
                    closed_strip_sequence: Some(last.strip_sequence),
                },
            )
            .await
            .unwrap();
        assert_eq!(result.chunk.strips.len(), 1);
        assert_eq!(result.chunk.acknowledged_cursor, end);
        let Some(crowdb_protocol::chunkdb::rpc::Strip::EcStrip(ec)) = &result.chunk.strips[0].strip else {
            panic!("expected EC");
        };
        assert_eq!(ec.segments[8..], group.parity_segments);
        assert!(open_tasks()
            .list_partition(&id)
            .await
            .unwrap()
            .iter()
            .all(|task| task.kind != TASK_KIND_MIRROR_TO_EC));
    } else {
        let data = write_mirrors(io, &group.strips).await;
        if matches!(outcome, Outcome::AlreadyClosed | Outcome::Claimed) {
            handler
                .advance_chunk_write(
                    &id,
                    fence.writer_epoch,
                    fence.expected_modify_ts,
                    end,
                    Some(last.strip_sequence),
                    fence.lease_ms,
                )
                .await
                .unwrap();
        }
        let tasks = open_tasks();
        if matches!(outcome, Outcome::Claimed) {
            seal_preserves_existing_claim(handler, tasks, id, end).await;
            return;
        }
        run_delayed_conversion(handler, tasks, io, &current, end).await;
        assert_converted_data(io, &handler.query_chunk(&id).await.unwrap(), data).await;
    }
}

async fn reserve_and_replace_parity(
    handler: &LifecycleHandler,
) -> (Chunk, StripReservationGroup, ReservationFence) {
    let chunk = handler
        .allocate_chunk(
            None,
            1024,
            0,
            StripType::Mirror,
            0,
            0,
            3,
            ChunkType::S3Shared,
            1,
            30_000,
        )
        .await
        .unwrap();
    let id = chunk.id.unwrap();
    let group_id = crowdb_protocol::generate_chunk_id(1).to_proto();
    let mut fence = ReservationFence {
        expected_modify_ts: chunk.modify_ts,
        writer_epoch: 1,
        lease_generation: 1,
        lease_ms: 30_000,
    };
    let reserved = handler
        .reserve_strip_group(
            &id,
            &group_id,
            fence,
            ReserveGroupSpec {
                reservation_offset_kb: None,
                strip_size: 1,
                strip_count: 8,
                copy_count: 3,
                conversion_data_num: 8,
                conversion_code_num: 4,
            },
        )
        .await
        .unwrap();
    let group = reserved.group.unwrap();
    let current = handler.query_chunk(&id).await.unwrap();
    assert_eq!(current.strips, group.strips);
    assert_eq!(current.acknowledged_cursor, 0);
    assert_eq!(current.closed_strip_sequence, None);
    fence.expected_modify_ts = current.modify_ts;
    let old_parity = group.parity_segments[0];
    let update = ReservationUpdate {
        failed_parity: Some(old_parity),
        action: StripReservationAction::ReplaceParity,
        strip_sequence: group.strips[0].strip_sequence,
        acknowledged_cursor: 0,
        closed_strip_sequence: None,
    };
    let replaced = handler
        .mutate_strip_reservation(&id, &group_id, fence, update)
        .await
        .unwrap();
    let new_group = replaced.group.unwrap();
    assert_ne!(new_group.parity_segments[0], old_parity);
    assert_eq!(new_group.parity_segments[1..], group.parity_segments[1..]);
    assert_eq!(replaced.chunk.acknowledged_cursor, 0);
    assert!(replaced
        .chunk
        .cleanup_intents
        .iter()
        .any(|intent| intent.retired_segments.contains(&old_parity)));
    fence.expected_modify_ts = replaced.chunk.modify_ts;
    (current, new_group, fence)
}

async fn seal_preserves_existing_claim(
    handler: &Arc<LifecycleHandler>,
    tasks: Arc<TaskStore>,
    id: ChunkId,
    end: u64,
) {
    let coordinator = crowdb_chunkdb::conversion::ConversionCoordinator::new(handler.clone(), tasks.clone());
    let now = 12_000;
    assert_eq!(coordinator.trigger_chunk(id, 8, 4, now).await.unwrap(), 1);
    let ready = tasks
        .scan_ready(now, 64)
        .await
        .unwrap()
        .into_iter()
        .find(|entry| entry.partition_id == id)
        .unwrap();
    let manager = TaskManager::new(tasks.clone(), 7, 30_000);
    let running = manager.claim(&ready, now).await.unwrap().unwrap().task;
    handler.seal_chunk_bytes(&id, end).await.unwrap();
    assert_eq!(
        tasks
            .get(&id, TASK_KIND_MIRROR_TO_EC, &running.task_id)
            .await
            .unwrap(),
        Some(running)
    );
    assert!(tasks
        .scan_ready(now, 64)
        .await
        .unwrap()
        .iter()
        .all(|entry| entry.partition_id != id));
}

async fn write_mirrors(io: &ConversionDiskIo, strips: &[ChunkStrip]) -> Vec<bytes::Bytes> {
    let mut data = Vec::new();
    for (index, strip) in strips.iter().enumerate() {
        let Some(Strip::MirrorStrip(mirror)) = &strip.strip else {
            panic!("expected mirror")
        };
        let shard = bytes::Bytes::from(vec![
            u8::try_from(index + 1).unwrap();
            strip.capacity as usize * 1024
        ]);
        for replica in &mirror.segments {
            io.write_segment(replica, u64::from(strip.unit_kb) * 1024, shard.clone())
                .await
                .unwrap();
            io.fsync_segment(replica).await.unwrap();
        }
        data.push(shard);
    }
    data
}

async fn run_delayed_conversion(
    handler: &Arc<LifecycleHandler>,
    tasks: Arc<TaskStore>,
    io: &Arc<ConversionDiskIo>,
    current: &Chunk,
    end: u64,
) {
    let id = current.id.unwrap();
    for _ in 0..2 {
        handler.seal_chunk_bytes(&id, end).await.unwrap();
    }
    let stored: Vec<_> = tasks
        .list_partition(&id)
        .await
        .unwrap()
        .into_iter()
        .filter(|task| task.kind == TASK_KIND_MIRROR_TO_EC)
        .collect();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].state, ChunkTaskState::Pending);
    let payload = crowdb_chunkdb::conversion::decode_payload(&stored[0].payload).unwrap();
    assert_eq!(payload.old_strips.len(), 8);
    assert_eq!(payload.chunk_id, id);
    assert_eq!(handler.query_chunk(&id).await.unwrap().strips.len(), 8);
    let bitmap_unit = current.bitmap_unit_bytes;
    handler
        .delete_chunk_range(&crowdb_protocol::chunkdb::rpc::DeleteChunkRangeRequest::one(
            id,
            0,
            bitmap_unit,
        ))
        .await
        .unwrap();
    let later = stored[0].eligible_at_ms + 86_400_000;
    let ready = tasks
        .scan_ready(later, 64)
        .await
        .unwrap()
        .into_iter()
        .find(|entry| entry.partition_id == id && entry.kind == TASK_KIND_MIRROR_TO_EC)
        .expect("seal persisted the ready index");
    let manager = Arc::new(TaskManager::new(tasks.clone(), 7, 30_000));
    let claim = manager
        .claim(&ready, later)
        .await
        .unwrap()
        .expect("later worker can claim");
    assert_eq!(claim.task.task_id, stored[0].task_id);
    assert!(manager.claim(&ready, later).await.unwrap().is_none());
    let metrics = crowdb_chunkdb::metrics::ChunkdbMetrics::register(
        &mut crowdb_common::metrics::MetricsRegistry::new(),
    )
    .conversion;
    let worker = crowdb_chunkdb::conversion::MirrorToEcTaskHandler::new(
        handler.clone(),
        tasks.clone(),
        io.clone(),
        metrics,
        100,
        1,
    );
    TaskExecutor::new(manager, 1, vec![Arc::new(worker)])
        .unwrap()
        .execute(claim)
        .await
        .unwrap();
    let finished = tasks
        .get(&id, TASK_KIND_MIRROR_TO_EC, &stored[0].task_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(finished.state, ChunkTaskState::Completed, "{finished:?}");
}

async fn assert_converted_data(io: &ConversionDiskIo, chunk: &Chunk, mut data: Vec<bytes::Bytes>) {
    assert_eq!(chunk.strips.len(), 1);
    assert_eq!(chunk.strips[0].usage_bitmap[0] & 3, 2);
    let Some(Strip::EcStrip(ec)) = &chunk.strips[0].strip else {
        panic!("expected converted group")
    };
    let views: Vec<_> = data.iter().map(bytes::Bytes::as_ref).collect();
    let parity =
        crowdb_common::ec::encode_parity_from_shards(crowdb_common::ec::EcScheme::new(8, 4), &views).unwrap();
    data.extend(parity.into_iter().map(bytes::Bytes::from));
    assert_eq!(ec.segments.len(), data.len());
    for (segment, expected) in ec.segments.iter().zip(data) {
        let actual = io
            .read_segment_range(
                segment,
                u64::from(chunk.strips[0].unit_kb) * 1024,
                0,
                u32::try_from(expected.len()).unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(actual, expected);
    }
}
