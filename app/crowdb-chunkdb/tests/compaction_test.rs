// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Unit and component integration tests for sealed shared-chunk compaction,
//! boundary Write Frame CRC32C checks, concurrent `DeleteChunkRange` merge,
//! crash recovery, `MirrorToEc` isolation, and unified chunk maintenance scan.

mod common;

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use common::cluster::{
    seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster, DATA_GROUP_ID, STORE_ID, UNIT_SIZE_BYTES,
};
use crowdb_chunkdb::chunkdb_config::{CompactionConfig, DeploymentMode};
use crowdb_chunkdb::compaction::{
    admit_chunk_if_eligible, decode_payload, encode_payload, plan_compaction, verify_live_run_frames,
    CompactChunkTaskHandler, CompactionCoordinator, CompactionIo, CompactionKind, CompactionPhase,
    CompactionTargetLayout,
};
use crowdb_chunkdb::conversion::{io::ConversionIoError, ConversionCoordinator};
use crowdb_chunkdb::lifecycle::LifecycleError;
use crowdb_chunkdb::metrics::ChunkdbMetrics;
use crowdb_chunkdb::placement_repair::PlacementRepairCoordinator;
use crowdb_chunkdb::repair::RepairCoordinator;
use crowdb_chunkdb::routing::{default_binding_table, BindingCache};
use crowdb_chunkdb::runtime::scanner::ChunkMaintenanceScanner;
use crowdb_chunkdb::task::{SegmentOwnerResolver, TaskHandler, TaskOutcome, TaskStore};
use crowdb_common::ec::{encode, EcScheme};
use crowdb_common::metrics::MetricsRegistry;
use crowdb_protocol::chunk_bitmap::{
    self, bit_is_set, popcount, zeroed, BITMAP_UNIT_BYTES, SHARED_COARSE_UNIT_BYTES,
};
use crowdb_protocol::chunk_task::{ChunkTaskState, TASK_KIND_COMPACT_CHUNK};
use crowdb_protocol::chunkdb::rpc::{
    Chunk, ChunkState, ChunkStrip, ChunkType, DeleteChunkRangeRequest, EcState, EcStrip, PlacementAssessment,
    SegmentOwnerDisposition, Strip, StripType,
};
use crowdb_protocol::common::{ChunkId, DiskId};
use crowdb_protocol::diskdb::rpc::Segment;
use crowdb_protocol::frame::{encode_frame_views_with_padding, FrameType, MAX_FRAME_PAYLOAD_BYTES};

#[derive(Default)]
struct MemoryCompactionIo {
    segments: Mutex<HashMap<(u64, u64, u32, u64), Bytes>>,
}

impl MemoryCompactionIo {
    fn put(&self, segment: &Segment, data: Bytes) {
        let disk = segment.disk_id.unwrap_or_default();
        self.segments.lock().unwrap().insert(
            (disk.high, disk.low, segment.zone_index, segment.unit_offset),
            data,
        );
    }

    fn get(&self, segment: &Segment) -> Option<Bytes> {
        let disk = segment.disk_id.unwrap_or_default();
        self.segments
            .lock()
            .unwrap()
            .get(&(disk.high, disk.low, segment.zone_index, segment.unit_offset))
            .cloned()
    }
}

impl CompactionIo for MemoryCompactionIo {
    fn read_range<'a>(
        &'a self,
        segment: &'a Segment,
        _unit_bytes: u64,
        offset: u64,
        length: u32,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, ConversionIoError>> + Send + 'a>> {
        let res = self
            .get(segment)
            .ok_or_else(|| ConversionIoError::Io("missing test segment".into()))
            .and_then(|bytes| {
                let start = usize::try_from(offset).unwrap();
                let end = start + usize::try_from(length).unwrap();
                if end > bytes.len() {
                    Err(ConversionIoError::Io("short test segment".into()))
                } else {
                    Ok(bytes.slice(start..end))
                }
            });
        Box::pin(async move { res })
    }

    fn write_and_sync<'a>(
        &'a self,
        segment: &'a Segment,
        _unit_bytes: u64,
        data: Bytes,
    ) -> Pin<Box<dyn Future<Output = Result<(), ConversionIoError>> + Send + 'a>> {
        self.put(segment, data);
        Box::pin(async { Ok(()) })
    }
}

fn encode_unit_frame(chunk_id: ChunkId, payload: &[u8], unit_bytes: usize) -> Vec<u8> {
    let encoded_len = 11 + payload.len() + 26;
    let allocated = encoded_len.div_ceil(unit_bytes) * unit_bytes;
    let padding = u16::try_from(allocated - encoded_len).unwrap();
    let views = encode_frame_views_with_padding(
        FrameType::S3Shared,
        chunk_id,
        vec![Bytes::copy_from_slice(payload)],
        1_700_000_000_000,
        padding,
    )
    .unwrap();
    let mut out = Vec::with_capacity(allocated);
    for view in views {
        out.extend_from_slice(&view);
    }
    out.resize(allocated, 0x5A);
    out
}

fn encode_multiframe_object(chunk_id: ChunkId, payload: &[u8], unit_bytes: usize) -> Vec<u8> {
    let mut out = Vec::new();
    let mut rem = payload;
    while !rem.is_empty() {
        let take = rem.len().min(MAX_FRAME_PAYLOAD_BYTES);
        let part = &rem[..take];
        rem = &rem[take..];
        let padding = if rem.is_empty() {
            let encoded = 11 + part.len() + 26;
            let aligned = encoded.div_ceil(unit_bytes) * unit_bytes;
            u16::try_from(aligned - encoded).unwrap()
        } else {
            0
        };
        let views = encode_frame_views_with_padding(
            FrameType::S3Shared,
            chunk_id,
            vec![Bytes::copy_from_slice(part)],
            1_700_000_000_000,
            padding,
        )
        .unwrap();
        for view in views {
            out.extend_from_slice(&view);
        }
        if padding > 0 {
            out.resize(out.len() + usize::from(padding), 0x3C);
        }
    }
    out
}

fn fake_ec_strip(
    chunk_id: ChunkId,
    seq: u16,
    offset_kb: u32,
    ec_shape: (u32, u32),
    unit_bytes: u32,
    live_units: u32,
    max_per_node: u32,
) -> ChunkStrip {
    let (data_num, code_num) = ec_shape;
    let cap_kb = data_num * 1024;
    let mut usage = zeroed(cap_kb, unit_bytes).unwrap();
    for bit in 0..live_units {
        usage[(bit / 8) as usize] |= 1_u8 << (bit % 8);
    }
    let segments = (0..data_num + code_num)
        .map(|i| Segment {
            disk_id: Some(DiskId {
                high: 1,
                low: u64::from(seq) * 100 + u64::from(i) + 1,
            }),
            owner_chunk: Some(chunk_id),
            unit_offset: u64::from(i),
            zone_index: 0,
            unit_count: 1,
            allocation_ts: 1,
        })
        .collect();
    ChunkStrip {
        chunk_offset: offset_kb,
        strip_sequence: seq,
        unit_kb: 1024,
        capacity: cap_kb,
        sealed_length: cap_kb,
        strip_type: StripType::Ec as i32,
        strip: Some(Strip::EcStrip(EcStrip {
            data_num,
            code_num,
            ec_state: EcState::Parity as i32,
            segments,
        })),
        usage_bitmap: usage,
        placement_assessment: Some(PlacementAssessment {
            loss_budget: code_num,
            max_fragments_per_rack: max_per_node,
            max_fragments_per_node: max_per_node,
            max_fragments_per_disk: 1,
            rack_protected: true,
            node_protected: true,
            disk_protected: true,
            topology_generation: 1,
            usage_fresh: true,
        }),
        ..ChunkStrip::default()
    }
}

#[test]
fn verify_live_run_frames_handles_4k_and_32k_strip_boundary_crossings_and_detects_corruption() {
    let chunk_id = ChunkId {
        high: (u64::from(ChunkType::S3Shared as u8) << 56) | 9,
        low: 11,
    };

    // 4 KiB class: 64 KiB frame starting 60 KiB (15 units) before strip boundary,
    // followed by a second frame crossing 8 KiB past the tail boundary.
    let unit4 = BITMAP_UNIT_BYTES as usize;
    let payload_multi = vec![0x77_u8; 70_000]; // 64 KiB first frame + 8 KiB final frame
    let obj1 = encode_multiframe_object(chunk_id, &payload_multi, unit4);
    let obj2 = encode_unit_frame(chunk_id, &vec![0x88_u8; 10_000], unit4); // 12 KiB
    let mut stream = Vec::new();
    stream.extend_from_slice(&obj1);
    stream.extend_from_slice(&obj2);
    // Split so strip starts at byte 60 KiB (15 units into obj1's first 64 KiB frame!)
    // and ends 4 KiB before obj2's end (crossing tail boundary by 4 KiB).
    let prefix = &stream[..15 * unit4];
    let run = &stream[15 * unit4..stream.len() - unit4];
    let suffix = &stream[stream.len() - unit4..];
    assert!(verify_live_run_frames(chunk_id, unit4, prefix, run, suffix).is_ok());

    // Corrupting a single byte inside the crossing start frame is caught.
    let mut corrupt_run = run.to_vec();
    corrupt_run[100] ^= 0x01;
    assert!(verify_live_run_frames(chunk_id, unit4, prefix, &corrupt_run, suffix).is_err());

    // 32 KiB class: 64 KiB frame starting 32 KiB (1 unit) before strip boundary.
    let unit32 = SHARED_COARSE_UNIT_BYTES as usize;
    let coarse_obj = encode_multiframe_object(chunk_id, &vec![0x55_u8; 70_000], unit32);
    assert!(verify_live_run_frames(
        chunk_id,
        unit32,
        &coarse_obj[..unit32],
        &coarse_obj[unit32..],
        &[]
    )
    .is_ok());
}

#[tokio::test]
async fn planner_handles_isolated_ec_collapse_mirror_switch_and_adjacent_merge() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let snap = harness.handler.topology_snapshot();
    let cfg = CompactionConfig::default();

    let chunk_id = ChunkId {
        high: (u64::from(ChunkType::S3Shared as u8) << 56) | 3,
        low: 1,
    };
    // Full (0) - Sparse 40% (1, 3.2 MiB = 820 units @ 4 KiB) - Full (2)
    let chunk = Chunk {
        id: Some(chunk_id),
        state: ChunkState::Sealed as i32,
        chunk_type: ChunkType::S3Shared as i32,
        bitmap_unit_bytes: BITMAP_UNIT_BYTES,
        capacity: 24 * 1024,
        strips: vec![
            fake_ec_strip(chunk_id, 0, 0, (8, 4), BITMAP_UNIT_BYTES, 2048, 4),
            fake_ec_strip(chunk_id, 1, 8192, (8, 4), BITMAP_UNIT_BYTES, 820, 4),
            fake_ec_strip(chunk_id, 2, 16384, (8, 4), BITMAP_UNIT_BYTES, 2048, 4),
        ],
        ..Chunk::default()
    };
    let plan = plan_compaction(
        &chunk,
        Some(DeploymentMode::Production),
        1,
        8,
        4,
        &cfg,
        |strip_type, unit_count| harness.handler.can_place_strip(&snap, strip_type, unit_count),
    )
    .unwrap();
    assert_eq!(plan.kind, CompactionKind::CollapseStrip);
    assert_eq!(plan.source_sequences, vec![1]);
    assert_eq!(plan.targets.len(), 1);
    assert_eq!(
        plan.targets[0].layout,
        CompactionTargetLayout::Ec {
            data_num: 4,
            code_num: 4
        }
    );
    assert_eq!((plan.old_blocks, plan.new_blocks), (12, 8));

    // When only 0.5 MiB (128 units @ 4 KiB) survives on a 4-node cluster (2-copy Mirror
    // satisfies max_node_failures = 1), k*C = 2 < 1+4 = 5 -> Mirror.
    let tiny = Chunk {
        id: Some(chunk_id),
        state: ChunkState::Sealed as i32,
        chunk_type: ChunkType::S3Shared as i32,
        bitmap_unit_bytes: BITMAP_UNIT_BYTES,
        capacity: 8 * 1024,
        strips: vec![fake_ec_strip(chunk_id, 0, 0, (8, 4), BITMAP_UNIT_BYTES, 128, 4)],
        ..Chunk::default()
    };
    let tiny_plan = plan_compaction(
        &tiny,
        Some(DeploymentMode::Production),
        1,
        8,
        4,
        &cfg,
        |strip_type, unit_count| harness.handler.can_place_strip(&snap, strip_type, unit_count),
    )
    .unwrap();
    assert_eq!(tiny_plan.targets.len(), 1);
    assert_eq!(
        tiny_plan.targets[0].layout,
        CompactionTargetLayout::Mirror { copy_count: 2 }
    );
    assert_eq!((tiny_plan.old_blocks, tiny_plan.new_blocks), (12, 2));

    // Two adjacent sparse 4+4 strips (each 3.5 MiB = 896 units, separated by a deleted hole
    // between 8 MiB and 16 MiB) merge into one 7+4 EC strip saving 5 physical blocks!
    let adjacent = Chunk {
        id: Some(chunk_id),
        state: ChunkState::Sealed as i32,
        chunk_type: ChunkType::S3Shared as i32,
        bitmap_unit_bytes: BITMAP_UNIT_BYTES,
        capacity: 32 * 1024,
        strips: vec![
            fake_ec_strip(chunk_id, 0, 0, (4, 4), BITMAP_UNIT_BYTES, 400, 4),
            fake_ec_strip(chunk_id, 2, 16384, (4, 4), BITMAP_UNIT_BYTES, 400, 4),
        ],
        ..Chunk::default()
    };
    let merge_plan = plan_compaction(
        &adjacent,
        Some(DeploymentMode::Production),
        1,
        8,
        4,
        &cfg,
        |strip_type, unit_count| harness.handler.can_place_strip(&snap, strip_type, unit_count),
    )
    .unwrap();
    assert_eq!(merge_plan.kind, CompactionKind::MergeStrips);
    assert_eq!(merge_plan.source_sequences, vec![0, 2]);
    assert_eq!(merge_plan.old_blocks, 16);
    assert!(merge_plan.new_blocks <= 8);
}

#[tokio::test]
async fn shared_chunk_capacity_cap_rejects_oversized_4k_and_32k_allocations() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let handler = &harness.handler;

    // 4 KiB class cap = 32 MiB (32 strips of 1 MiB). 33 strips must fail.
    assert!(matches!(
        handler
            .allocate_chunk_owned(
                None,
                UNIT_SIZE_BYTES / 1024,
                33,
                StripType::Mirror,
                0,
                0,
                2,
                ChunkType::S3Shared,
                1,
                30_000,
                Vec::new(),
                BITMAP_UNIT_BYTES,
            )
            .await,
        Err(LifecycleError::InvalidRequest(_))
    ));

    // Appending past 32 MiB on a 4 KiB shared chunk must fail.
    let c4 = handler
        .allocate_chunk_owned(
            None,
            UNIT_SIZE_BYTES / 1024,
            32,
            StripType::Mirror,
            0,
            0,
            2,
            ChunkType::S3Shared,
            1,
            30_000,
            Vec::new(),
            BITMAP_UNIT_BYTES,
        )
        .await
        .unwrap();
    assert!(matches!(
        handler
            .append_chunk(&c4.id.unwrap(), c4.modify_ts, 1, StripType::Mirror, 0, 0, 2, 1)
            .await,
        Err(LifecycleError::InvalidRequest(_))
    ));

    // 32 KiB class cap = 256 MiB: 40 MiB initial allocation succeeds (while 257 fails).
    let c32 = handler
        .allocate_chunk_owned(
            None,
            UNIT_SIZE_BYTES / 1024,
            33,
            StripType::Mirror,
            0,
            0,
            2,
            ChunkType::S3Shared,
            1,
            30_000,
            Vec::new(),
            SHARED_COARSE_UNIT_BYTES,
        )
        .await;
    assert!(c32.is_ok());
    assert!(matches!(
        handler
            .allocate_chunk_owned(
                None,
                UNIT_SIZE_BYTES / 1024,
                257,
                StripType::Mirror,
                0,
                0,
                2,
                ChunkType::S3Shared,
                1,
                30_000,
                Vec::new(),
                SHARED_COARSE_UNIT_BYTES,
            )
            .await,
        Err(LifecycleError::InvalidRequest(_))
    ));
}

async fn seed_sealed_8_plus_4_shared_chunk(
    harness: &ChunkdbHarness,
    handler: &crowdb_chunkdb::lifecycle::LifecycleHandler,
    io: &MemoryCompactionIo,
) -> ChunkId {
    let chunk = handler
        .allocate_chunk_owned(
            None,
            UNIT_SIZE_BYTES / 1024,
            1,
            StripType::Ec,
            8,
            4,
            0,
            ChunkType::S3Shared,
            1,
            30_000,
            Vec::new(),
            BITMAP_UNIT_BYTES,
        )
        .await
        .unwrap();
    let chunk_id = chunk.id.unwrap();
    let shard_bytes = UNIT_SIZE_BYTES as usize;
    let unit = BITMAP_UNIT_BYTES as usize;
    let mut full_data = Vec::with_capacity(8 * shard_bytes);
    for u in 0..2048_u32 {
        let mut payload = vec![(u % 251) as u8; 2000];
        payload[0..4].copy_from_slice(&u.to_le_bytes());
        full_data.extend_from_slice(&encode_unit_frame(chunk_id, &payload, unit));
    }
    let shards = encode(EcScheme::new(8, 4), &full_data).unwrap();
    let Strip::EcStrip(mut ec_body) = chunk.strips[0].strip.clone().unwrap() else {
        panic!("expected EC strip");
    };
    for (seg, data) in ec_body.segments.iter().zip(shards) {
        io.put(seg, Bytes::from(data));
    }
    ec_body.ec_state = EcState::Parity as i32;
    let mut patched = chunk.clone();
    patched.strips[0].strip = Some(Strip::EcStrip(ec_body));
    patched.modify_ts += 1;
    harness.store.put_chunk(&patched).await.unwrap();
    let sealed = handler
        .seal_chunk_bytes(&chunk_id, 8 * shard_bytes as u64)
        .await
        .unwrap();
    assert_eq!(popcount(&sealed.strips[0].usage_bitmap), 2048);
    chunk_id
}

async fn verify_post_compaction_lifecycle_and_scanner(
    handler: &Arc<crowdb_chunkdb::lifecycle::LifecycleHandler>,
    tasks: &Arc<TaskStore>,
    comp_cfg: &CompactionConfig,
    chunk_id: ChunkId,
    alloc_payload: &crowdb_chunkdb::compaction::CompactionTaskV1,
    alloc_targets: &[ChunkStrip],
) {
    let compacted = handler.query_chunk(&chunk_id).await.unwrap();
    assert!(
        !compacted.cleanup_intents.is_empty(),
        "old 12 EC segments must be retired"
    );
    assert_eq!(compacted.strips.len(), 2);
    assert!(compacted.strips.iter().all(chunk_bitmap::is_compacted));
    let total_live: u32 = compacted.strips.iter().map(|s| popcount(&s.usage_bitmap)).sum();
    assert_eq!(total_live, 290);
    for bit in 10..20_u32 {
        assert!(!bit_is_set(&compacted.strips[0].usage_bitmap, bit));
    }

    let conversion = ConversionCoordinator::new(Arc::clone(handler), Arc::clone(tasks))
        .with_enabled(true)
        .with_policy(2, 1, 2, 0);
    assert!(!conversion
        .admit_configured_chunk(&compacted, true, u64::MAX)
        .await
        .unwrap());

    handler
        .delete_chunk_range(&DeleteChunkRangeRequest::one(chunk_id, 0, 5 * BITMAP_UNIT_BYTES))
        .await
        .unwrap();
    let replayed = handler
        .publish_compacted_strip_range(
            &chunk_id,
            &alloc_payload.source_sequences,
            &alloc_payload.source_strips,
            alloc_targets,
            alloc_payload.operation_id,
        )
        .await
        .unwrap();
    assert_eq!(replayed.last_strip_replacement, Some(alloc_payload.operation_id));

    let final_del = handler
        .delete_chunk_range(&DeleteChunkRangeRequest::one(
            chunk_id,
            5 * BITMAP_UNIT_BYTES,
            295 * BITMAP_UNIT_BYTES,
        ))
        .await
        .unwrap()
        .chunk
        .unwrap();
    assert_eq!(final_del.state, ChunkState::Deleted as i32);
    assert!(final_del.strips.is_empty());

    let repair = Arc::new(RepairCoordinator::new(Arc::clone(handler), Arc::clone(tasks)));
    let placement_repair = Arc::new(PlacementRepairCoordinator::new(
        Arc::clone(handler),
        Arc::clone(tasks),
    ));
    let compaction_coord = Arc::new(CompactionCoordinator::new(
        Arc::clone(handler),
        Arc::clone(tasks),
        comp_cfg.clone(),
        8,
        4,
    ));
    let scanner = ChunkMaintenanceScanner::new(Arc::clone(handler), 256)
        .with_repair(repair)
        .with_placement_repair(placement_repair)
        .with_conversion(Arc::new(conversion))
        .with_compaction(compaction_coord);
    let stats = scanner.scan_once(1_700_000_000_000).await.unwrap();
    assert!(stats.chunks_scanned >= 1);
    assert!(admit_chunk_if_eligible(
        handler,
        tasks,
        &final_del,
        8,
        4,
        &CompactionConfig::default(),
        None,
        None,
        1_700_000_000_000,
    )
    .await
    .is_ok_and(|admitted| !admitted));
}

async fn checkpoint_allocated_compaction_task(
    handler: &Arc<crowdb_chunkdb::lifecycle::LifecycleHandler>,
    tasks: &Arc<TaskStore>,
    comp_cfg: &CompactionConfig,
    chunk_id: ChunkId,
) -> (
    crowdb_protocol::chunk_task::ChunkTaskValue,
    crowdb_chunkdb::compaction::CompactionTaskV1,
    Vec<ChunkStrip>,
) {
    let admitted_task = tasks
        .get(&chunk_id, TASK_KIND_COMPACT_CHUNK, &chunk_id)
        .await
        .unwrap()
        .expect("DeleteChunkRange must admit compaction task");
    assert_eq!(admitted_task.state, ChunkTaskState::Pending);

    let mut running = admitted_task.clone();
    running.state = ChunkTaskState::Running;
    running.claim_owner = 77;
    running.claim_generation = 1;
    running.revision += 1;
    tasks
        .write_transition(Some(&admitted_task), &running)
        .await
        .unwrap();

    let current_chunk = handler.query_chunk(&chunk_id).await.unwrap();
    let snap = handler.topology_snapshot();
    let plan = plan_compaction(
        &current_chunk,
        Some(DeploymentMode::Production),
        1,
        8,
        4,
        comp_cfg,
        |strip_type, unit_count| handler.can_place_strip(&snap, strip_type, unit_count),
    )
    .unwrap();
    let alloc_targets = handler
        .allocate_compaction_strips(
            &chunk_id,
            BITMAP_UNIT_BYTES,
            UNIT_SIZE_BYTES / 1024,
            current_chunk.next_strip_sequence,
            &plan.targets,
        )
        .await
        .unwrap();
    let mut alloc_payload = decode_payload(&running.payload).unwrap();
    alloc_payload.source_sequences = plan.source_sequences;
    alloc_payload.source_strips = plan.source_strips;
    alloc_payload.replacement_strips = alloc_targets.clone();
    alloc_payload.phase = CompactionPhase::Allocated;
    let mut checkpointed = running.clone();
    checkpointed.revision += 1;
    checkpointed.payload = encode_payload(&alloc_payload).unwrap();
    tasks
        .write_transition(Some(&running), &checkpointed)
        .await
        .unwrap();
    (checkpointed, alloc_payload, alloc_targets)
}

#[tokio::test]
async fn end_to_end_compaction_concurrent_delete_merge_owner_fence_and_unified_scanner() {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let _diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = Arc::new(TaskStore::new(cluster.make_crowdb_client(), bindings));
    let mut registry = MetricsRegistry::new();
    let metrics = Arc::new(ChunkdbMetrics::register(&mut registry));
    let comp_cfg = CompactionConfig {
        enabled: true,
        max_live_ratio_percent: 50,
        min_ec_reclaim_blocks: 3,
        min_mirror_reclaim_blocks: 1,
        ..CompactionConfig::default()
    };
    let handler = Arc::new(
        crowdb_chunkdb::lifecycle::LifecycleHandler::new(
            Arc::clone(&harness.store),
            Arc::clone(&harness.allocator),
            harness.topology.clone(),
        )
        .with_deployment_mode(DeploymentMode::Production)
        .with_placement_tasks(Arc::clone(&tasks))
        .with_metrics(Arc::clone(&metrics))
        .with_compaction(comp_cfg.clone(), 8, 4, None),
    );
    let io = Arc::new(MemoryCompactionIo::default());
    let chunk_id = seed_sealed_8_plus_4_shared_chunk(&harness, &handler, &io).await;

    let resp = handler
        .delete_chunk_range(&DeleteChunkRangeRequest::one(
            chunk_id,
            300 * BITMAP_UNIT_BYTES,
            (2048 - 300) * BITMAP_UNIT_BYTES,
        ))
        .await
        .unwrap();
    assert_eq!(
        popcount(&resp.chunk.as_ref().unwrap().strips[0].usage_bitmap),
        300
    );
    let (checkpointed, alloc_payload, alloc_targets) =
        checkpoint_allocated_compaction_task(&handler, &tasks, &comp_cfg, chunk_id).await;

    let resolver = SegmentOwnerResolver::new(Arc::clone(&handler), Arc::clone(&tasks));
    let target_seg = match alloc_targets[0].strip.as_ref().unwrap() {
        Strip::MirrorStrip(m) => m.segments[0],
        Strip::EcStrip(e) => e.segments[0],
    };
    assert_eq!(
        resolver.resolve(&chunk_id, &target_seg).await.unwrap(),
        SegmentOwnerDisposition::TaskPending
    );

    handler
        .delete_chunk_range(&DeleteChunkRangeRequest::one(
            chunk_id,
            10 * BITMAP_UNIT_BYTES,
            10 * BITMAP_UNIT_BYTES,
        ))
        .await
        .unwrap();

    let task_handler = CompactChunkTaskHandler::new(
        Arc::clone(&handler),
        Arc::clone(&tasks),
        Arc::clone(&io) as Arc<dyn CompactionIo>,
        Arc::clone(&metrics.compaction),
        comp_cfg.clone(),
        8,
        4,
    );
    let outcome = task_handler.execute(&checkpointed).await;
    assert!(matches!(outcome, TaskOutcome::Complete), "got {outcome:?}");
    verify_post_compaction_lifecycle_and_scanner(
        &handler,
        &tasks,
        &comp_cfg,
        chunk_id,
        &alloc_payload,
        &alloc_targets,
    )
    .await;
}

#[path = "compaction_test/recovery.rs"]
mod recovery;
