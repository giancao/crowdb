// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::*;

struct CompactionFixture {
    _cluster: KvCluster,
    _diskdb: DiskdbServer,
    harness: ChunkdbHarness,
    tasks: Arc<TaskStore>,
    metrics: Arc<ChunkdbMetrics>,
    handler: Arc<crowdb_chunkdb::lifecycle::LifecycleHandler>,
    comp_cfg: CompactionConfig,
}

async fn start_compaction_fixture() -> CompactionFixture {
    let cluster = KvCluster::start_pinned().await;
    seed_hardware(&cluster.make_hardware_client()).await;
    let diskdb = DiskdbServer::start(&cluster).await;
    let harness = ChunkdbHarness::start(&cluster).await;
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let tasks = Arc::new(TaskStore::new(cluster.make_crowdb_client(), bindings));
    let mut registry = MetricsRegistry::new();
    let metrics = Arc::new(ChunkdbMetrics::register(&mut registry));
    let comp_cfg = CompactionConfig::default();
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
    CompactionFixture {
        _cluster: cluster,
        _diskdb: diskdb,
        harness,
        tasks,
        metrics,
        handler,
        comp_cfg,
    }
}

async fn seed_two_sparse_mirrors_and_claim(
    fx: &CompactionFixture,
    copies: u32,
    owner: u64,
    claim_generation: u64,
    fill: impl Fn(&[Segment], &MemoryCompactionIo),
) -> (
    ChunkId,
    Arc<MemoryCompactionIo>,
    crowdb_protocol::chunk_task::ChunkTaskValue,
) {
    let chunk = fx
        .handler
        .allocate_chunk_owned(
            None,
            UNIT_SIZE_BYTES / 1024,
            2,
            StripType::Mirror,
            0,
            0,
            copies,
            ChunkType::S3Shared,
            1,
            30_000,
            Vec::new(),
            BITMAP_UNIT_BYTES,
        )
        .await
        .unwrap();
    let chunk_id = chunk.id.unwrap();
    let io = Arc::new(MemoryCompactionIo::default());
    for strip in &chunk.strips {
        let Strip::MirrorStrip(m) = strip.strip.as_ref().unwrap() else {
            panic!("expected mirror");
        };
        fill(&m.segments, &io);
    }
    let _ = fx
        .handler
        .seal_chunk_bytes(&chunk_id, 2 * u64::from(UNIT_SIZE_BYTES))
        .await
        .unwrap();
    for offset in [64_u32, 256 + 64] {
        fx.handler
            .delete_chunk_range(&DeleteChunkRangeRequest::one(
                chunk_id,
                offset * BITMAP_UNIT_BYTES,
                (256 - 64) * BITMAP_UNIT_BYTES,
            ))
            .await
            .unwrap();
    }
    let admitted = fx
        .tasks
        .get(&chunk_id, TASK_KIND_COMPACT_CHUNK, &chunk_id)
        .await
        .unwrap()
        .expect("merge task admitted");
    let mut running = admitted.clone();
    running.state = ChunkTaskState::Running;
    running.claim_owner = owner;
    running.claim_generation = claim_generation;
    running.revision += 1;
    fx.tasks
        .write_transition(Some(&admitted), &running)
        .await
        .unwrap();
    (chunk_id, io, running)
}

#[tokio::test]
async fn compaction_intercepts_corrupt_source_data_without_publishing() {
    let fx = start_compaction_fixture().await;
    let garbage = Bytes::from(vec![0xDE_u8; UNIT_SIZE_BYTES as usize]);
    let (chunk_id, io, running) = seed_two_sparse_mirrors_and_claim(&fx, 2, 9, 1, |segs, io| {
        for seg in segs {
            io.put(seg, garbage.clone());
        }
    })
    .await;

    let task_handler = CompactChunkTaskHandler::new(
        Arc::clone(&fx.handler),
        Arc::clone(&fx.tasks),
        Arc::clone(&io) as Arc<dyn CompactionIo>,
        Arc::clone(&fx.metrics.compaction),
        fx.comp_cfg,
        8,
        4,
    );
    let outcome = task_handler.execute(&running).await;
    assert!(matches!(outcome, TaskOutcome::Fail { .. }), "got {outcome:?}");
    assert_eq!(fx.metrics.compaction.snapshot().crc_failures, 1);
    let unchanged = fx.handler.query_chunk(&chunk_id).await.unwrap();
    assert_eq!(unchanged.strips.len(), 2);
    assert!(!chunk_bitmap::is_compacted(&unchanged.strips[0]));

    let current_task = fx
        .tasks
        .get(&chunk_id, TASK_KIND_COMPACT_CHUNK, &chunk_id)
        .await
        .unwrap()
        .unwrap();
    let mut failed_task = current_task.clone();
    failed_task.state = ChunkTaskState::Failed;
    failed_task.revision += 1;
    failed_task.source_revision = unchanged.modify_ts;
    fx.tasks
        .write_transition(Some(&current_task), &failed_task)
        .await
        .unwrap();
    assert!(!admit_chunk_if_eligible(
        &fx.handler,
        &fx.tasks,
        &unchanged,
        8,
        4,
        &CompactionConfig::default(),
        None,
        None,
        1_700_000_000_000,
    )
    .await
    .unwrap());

    // Stale expected_modify_ts is a safe no-op; matching Sealed modify_ts lifts the fence.
    let noop = fx
        .handler
        .touch_chunk_modify_ts(&chunk_id, unchanged.modify_ts.saturating_sub(1))
        .await
        .unwrap();
    assert_eq!(noop.modify_ts, unchanged.modify_ts);
    let touched = fx
        .handler
        .touch_chunk_modify_ts(&chunk_id, unchanged.modify_ts)
        .await
        .unwrap();
    assert_eq!(touched.modify_ts, unchanged.modify_ts + 1);
    assert!(admit_chunk_if_eligible(
        &fx.handler,
        &fx.tasks,
        &touched,
        8,
        4,
        &CompactionConfig::default(),
        None,
        None,
        1_700_000_000_000,
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn compaction_handles_heartbeat_revision_bump_published_crash_and_3copy_mirror_bitrot() {
    let fx = start_compaction_fixture().await;
    let unit = BITMAP_UNIT_BYTES as usize;
    let (chunk_id, io, running) = seed_two_sparse_mirrors_and_claim(&fx, 3, 55, 4, |segs, io| {
        let cid = segs[0].owner_chunk.unwrap();
        let mut valid_strip = Vec::with_capacity(UNIT_SIZE_BYTES as usize);
        for u in 0..256_u32 {
            valid_strip.extend_from_slice(&encode_unit_frame(cid, &vec![(u % 200) as u8; 1024], unit));
        }
        let mut corrupt_strip = valid_strip.clone();
        corrupt_strip[100] ^= 0xFF;
        io.put(&segs[0], Bytes::from(corrupt_strip.clone()));
        io.put(&segs[1], Bytes::from(corrupt_strip));
        io.put(&segs[2], Bytes::from(valid_strip));
    })
    .await;

    let mut renewed = running.clone();
    renewed.revision += 1;
    fx.tasks.write_transition(Some(&running), &renewed).await.unwrap();

    let task_handler = CompactChunkTaskHandler::new(
        Arc::clone(&fx.handler),
        Arc::clone(&fx.tasks),
        Arc::clone(&io) as Arc<dyn CompactionIo>,
        Arc::clone(&fx.metrics.compaction),
        fx.comp_cfg,
        8,
        4,
    );
    let outcome = task_handler.execute(&running).await;
    assert!(matches!(outcome, TaskOutcome::Complete), "got {outcome:?}");
    assert!(fx.metrics.compaction.snapshot().crc_failures >= 1);
    let after = fx.handler.query_chunk(&chunk_id).await.unwrap();
    assert_eq!(after.strips.len(), 1);
    assert!(chunk_bitmap::is_compacted(&after.strips[0]));

    let mut overwritten = after.clone();
    overwritten.last_strip_replacement = Some(ChunkId { high: 999, low: 888 });
    overwritten.modify_ts += 1;
    fx.harness.store.put_chunk(&overwritten).await.unwrap();
    assert!(matches!(
        fx.handler
            .rollback_compaction_strips(&chunk_id, &after.strips)
            .await,
        Err(LifecycleError::StateConflict)
    ));
    let stored_after = fx
        .tasks
        .get(&chunk_id, TASK_KIND_COMPACT_CHUNK, &chunk_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored_after.claim_generation, 4);
}

fn fill_three_strip_crossing_stream(chunk: &Chunk, io: &MemoryCompactionIo) -> Segment {
    let chunk_id = chunk.id.unwrap();
    let unit = BITMAP_UNIT_BYTES as usize;
    let mut stream = Vec::with_capacity(3 * UNIT_SIZE_BYTES as usize);
    for u in 0..255_u32 {
        stream.extend_from_slice(&encode_unit_frame(chunk_id, &vec![(u % 200) as u8; 1024], unit));
    }
    stream.extend_from_slice(&encode_unit_frame(chunk_id, &vec![0xAB_u8; 5000], unit));
    while stream.len() < 3 * UNIT_SIZE_BYTES as usize {
        stream.extend_from_slice(&encode_unit_frame(chunk_id, &vec![0x42_u8; 1024], unit));
    }
    let s0_good = stream[..UNIT_SIZE_BYTES as usize].to_vec();
    let mut s0_bad = s0_good.clone();
    s0_bad[255 * unit + 20] ^= 0xFF;
    let Strip::MirrorStrip(m0) = chunk.strips[0].strip.as_ref().unwrap() else {
        panic!("expected mirror");
    };
    io.put(&m0.segments[0], Bytes::from(s0_bad));
    io.put(&m0.segments[1], Bytes::from(s0_good));
    for (idx, strip) in chunk.strips.iter().enumerate().skip(1) {
        let Strip::MirrorStrip(m) = strip.strip.as_ref().unwrap() else {
            panic!("expected mirror");
        };
        let slice = &stream[idx * UNIT_SIZE_BYTES as usize..(idx + 1) * UNIT_SIZE_BYTES as usize];
        for seg in &m.segments {
            io.put(seg, Bytes::copy_from_slice(slice));
        }
    }
    m0.segments[0]
}

#[tokio::test]
async fn compaction_boundary_peek_reports_corrupt_neighbor_and_admits_repair() {
    let fx = start_compaction_fixture().await;
    let repair = Arc::new(RepairCoordinator::new(
        Arc::clone(&fx.handler),
        Arc::clone(&fx.tasks),
    ));
    let chunk = fx
        .handler
        .allocate_chunk_owned(
            None,
            UNIT_SIZE_BYTES / 1024,
            3,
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
    let chunk_id = chunk.id.unwrap();
    let io = Arc::new(MemoryCompactionIo::default());
    let bad_neighbor_seg = fill_three_strip_crossing_stream(&chunk, &io);
    let _ = fx
        .handler
        .seal_chunk_bytes(&chunk_id, 3 * u64::from(UNIT_SIZE_BYTES))
        .await
        .unwrap();
    for offset in [256 + 64_u32, 512 + 64] {
        fx.handler
            .delete_chunk_range(&DeleteChunkRangeRequest::one(
                chunk_id,
                offset * BITMAP_UNIT_BYTES,
                (256 - 64) * BITMAP_UNIT_BYTES,
            ))
            .await
            .unwrap();
    }
    let admitted = fx
        .tasks
        .get(&chunk_id, TASK_KIND_COMPACT_CHUNK, &chunk_id)
        .await
        .unwrap()
        .expect("compaction task admitted");
    let mut running = admitted.clone();
    running.state = ChunkTaskState::Running;
    running.claim_owner = 88;
    running.claim_generation = 1;
    running.revision += 1;
    fx.tasks
        .write_transition(Some(&admitted), &running)
        .await
        .unwrap();

    let task_handler = CompactChunkTaskHandler::new(
        Arc::clone(&fx.handler),
        Arc::clone(&fx.tasks),
        Arc::clone(&io) as Arc<dyn CompactionIo>,
        Arc::clone(&fx.metrics.compaction),
        fx.comp_cfg,
        8,
        4,
    )
    .with_repair(Arc::clone(&repair));
    let outcome = task_handler.execute(&running).await;
    assert!(matches!(outcome, TaskOutcome::Complete), "got {outcome:?}");

    let updated = fx.handler.query_chunk(&chunk_id).await.unwrap();
    assert_eq!(updated.strips.len(), 2);
    assert!(updated.strips[0].unavailable_segments.contains(&bad_neighbor_seg));
    let ready = fx.tasks.scan_ready(u64::MAX, 16).await.unwrap();
    assert!(ready.iter().any(|task| {
        task.partition_id == chunk_id && task.kind == crowdb_protocol::chunk_task::TASK_KIND_REPAIR_STRIP
    }));
}
