// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Follow the same mirrored strip from the old root to the reusable zone bitmap.
use super::*;
use common::cluster::ZONE_SIZE_UNITS;
use crowdb_chunk_kv::{CrowdbPartitionTree, PartitionTree};
use crowdb_chunkdb::{
    cleanup::CleanupChunkTaskHandler,
    task::{TaskExecutor, TaskManager},
};
use crowdb_protocol::{
    chunkdb::rpc::{Chunk, ChunkStrip, Strip},
    diskdb::rpc::{CompactZoneRequest, Segment},
};
use std::{path::Path, time::Duration};

async fn drain(partition: &Partition) {
    for _ in 0..128 {
        if !partition.maintain_serving_metadata(1).await.unwrap() {
            return;
        }
    }
    panic!("partition GC never completed");
}

fn sparse_strips(chunks: &[Chunk]) -> Vec<(crowdb_protocol::common::ChunkId, ChunkStrip)> {
    let mut found = vec![];
    for chunk in chunks
        .iter()
        .filter(|c| c.chunk_type == ChunkType::BtreePage as i32)
    {
        for strip in &chunk.strips {
            let used = strip
                .usage_bitmap
                .iter()
                .map(|b| u64::from(b.count_ones()))
                .sum::<u64>()
                * u64::from(chunk.bitmap_unit_bytes);
            if chunk
                .closed_strip_sequence
                .is_some_and(|seq| strip.strip_sequence <= seq)
                && (u64::from(strip.chunk_offset) + u64::from(strip.capacity)) * 1024
                    <= chunk.acknowledged_cursor
                && used > 0
                && used * 100 < u64::from(strip.capacity) * 1024 * 30
            {
                found.push((chunk.id.unwrap(), strip.clone()));
            }
        }
    }
    found
}

async fn assert_free(stack: &TestRuntimeStack, segment: &Segment, expected: bool) {
    let records = stack
        .cluster
        .make_ddb_kv_client()
        .read_zone_records((0, 1), &segment.disk_id.unwrap(), segment.zone_index)
        .await
        .unwrap();
    let found = records.free.iter().any(|record| {
        record.key.allocation_ts == segment.allocation_ts && record.key.unit_offset == segment.unit_offset
    });
    assert_eq!(found, expected, "{segment:?}");
}

async fn reclaim_and_compact(
    stack: &TestRuntimeStack,
    tasks: Arc<crowdb_chunkdb::task::TaskStore>,
    candidates: Vec<(crowdb_protocol::common::ChunkId, ChunkStrip)>,
) -> (usize, usize) {
    let mut released = vec![];
    let mut owners = std::collections::HashSet::new();
    for (id, source) in candidates {
        let current = stack.harness.store.get_chunk(&id).await.unwrap();
        if current
            .strips
            .iter()
            .any(|strip| strip.strip_sequence == source.strip_sequence)
        {
            continue;
        }
        let Some(Strip::MirrorStrip(mirror)) = source.strip else {
            panic!("expected mirrors");
        };
        assert_eq!(mirror.segments.len(), 2);
        for segment in &mirror.segments {
            assert!(current
                .cleanup_intents
                .iter()
                .any(|i| i.retired_segments.contains(segment)));
            assert_free(stack, segment, false).await;
        }
        owners.insert(id);
        released.extend(mirror.segments);
    }
    assert!(
        !released.is_empty(),
        "no pinned sparse strip was withdrawn after unpin"
    );
    let manager = Arc::new(TaskManager::new(tasks.clone(), 97, 30_000));
    let executor = TaskExecutor::new(
        manager.clone(),
        1,
        vec![Arc::new(CleanupChunkTaskHandler::new(
            stack.harness.handler.clone(),
        ))],
    )
    .unwrap();
    let run = || async {
        let now = StreamRecord::creation_time_ms();
        for ready in tasks.scan_ready(now, 1024).await.unwrap() {
            if let Some(claim) = manager.claim(&ready, now).await.unwrap() {
                executor.execute(claim).await.unwrap();
            }
        }
    };
    let observed = StreamRecord::creation_time_ms();
    run().await;
    let mut deadline = 0;
    for id in owners {
        let chunk = stack.harness.store.get_chunk(&id).await.unwrap();
        for intent in chunk
            .cleanup_intents
            .iter()
            .filter(|i| i.retired_segments.iter().any(|s| released.contains(s)))
        {
            assert!(intent.not_before_ms >= stack.harness.handler.reuse_not_before_ms(observed));
            deadline = deadline.max(intent.not_before_ms);
        }
    }
    assert!(deadline > observed);
    for segment in &released {
        assert_free(stack, segment, false).await;
    }
    tokio::time::sleep(Duration::from_millis(
        deadline.saturating_sub(StreamRecord::creation_time_ms()) + 1,
    ))
    .await;
    run().await;
    (released.len(), compact_and_check_zones(stack, &released).await)
}

async fn compact_and_check_zones(stack: &TestRuntimeStack, released: &[Segment]) -> usize {
    let rpc = crowdb_diskdb_client::DiskdbRpcTransport::new();
    for segment in released {
        assert_free(stack, segment, true).await;
    }
    let mut zones = std::collections::HashSet::new();
    for segment in released {
        let disk = segment.disk_id.unwrap();
        if zones.insert((disk, segment.zone_index)) {
            let response = rpc
                .compact_zone(
                    &stack.diskdb.rpc_endpoint,
                    &CompactZoneRequest {
                        disk_id: Some(disk),
                        zone_indices: vec![segment.zone_index],
                    },
                )
                .await
                .unwrap();
            assert_eq!(response.zones.len(), 1);
            assert!(response.zones[0].success);
        }
    }
    for segment in released {
        use crowdb_protocol::ZoneValueExt;
        let records = stack
            .cluster
            .make_ddb_kv_client()
            .read_zone_records((0, 1), &segment.disk_id.unwrap(), segment.zone_index)
            .await
            .unwrap();
        let bitmap = records
            .zone_value
            .unwrap()
            .bitmap_bytes(u32::try_from(ZONE_SIZE_UNITS).unwrap())
            .unwrap();
        for offset in segment.unit_offset..segment.unit_offset + u64::from(segment.unit_count) {
            assert_eq!(
                bitmap[usize::try_from(offset / 8).unwrap()] & (1 << (offset % 8)),
                0
            );
        }
        assert_free(stack, segment, false).await;
    }
    zones.len()
}

async fn page_ids(partition: &Partition) -> Vec<u64> {
    let mut ids = Vec::new();
    let mut paths = vec![vec![]];
    while let Some(path) = paths.pop() {
        let page = partition.inspect_page(&path, None).await.unwrap();
        ids.push(page.page);
        if page.inner {
            for index in 0..page.len() {
                let mut child = path.clone();
                child.push(u32::try_from(index).unwrap());
                paths.push(child);
            }
        }
    }
    ids
}

async fn serving_tree(stack: &TestRuntimeStack, strip_bytes: u32) -> (ChunkKvStorage, Partition) {
    let host = ChunkKvStorage::from_parts_with_tuning_for_tests(
        stack.cluster.make_crowdb_client(),
        stack.io.clone(),
        0,
        300_000,
        2,
        strip_bytes,
        crowdb_tree_ffi::TreeTuningOptions {
            leaf_split_bytes: 4096,
            leaf_merge_bytes: 1024,
            inner_max_keys: 8,
            inner_merge_keys: 2,
            min_retained_roots: 1,
            root_retention_duration_ms: 0,
            page_relocation_min_age_ms: 0,
            page_relocation_interval_ms: 1,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    host.bind_owner_process(stack.process.clone()).unwrap();
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let partition = host.bootstrap_partition(&bootstrap).await.unwrap();
    partition.activate_recovered(1).unwrap();
    (host, partition)
}

async fn verify_reopen(
    stack: &TestRuntimeStack,
    old_generation: u64,
    final_generation: u64,
    expected: &[Vec<u8>],
) {
    // Read through a newly opened Tree after the old physical blocks have become reusable.
    assert!(matches!(root_value(stack, 1, old_generation).await, Err(error) if error.contains("NotFound")));
    let reopened_host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let config = runtime_tree_config(&reopened_host, 42).await;
    let reopened = tokio::task::spawn_blocking(move || CrowdbPartitionTree::open(42, &config))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reopened.root_manifest_generation().unwrap(), final_generation);
    assert!(!reopened.page_relocation_due());
    for (key, value) in expected.iter().enumerate() {
        assert_eq!(
            &reopened
                .get(format!("key-{key:08}").as_bytes())
                .await
                .unwrap()
                .unwrap()
                .value,
            value
        );
    }
    tokio::task::spawn_blocking(move || drop(reopened)).await.unwrap();
    reopened_host.drain_pin_releases().await;
}

async fn check_flow(binary: Option<&Path>) {
    let (stack, tasks) = TestRuntimeStack::configured(true, binary).await;
    let tasks = tasks.unwrap();
    let strip_bytes = if binary.is_some() {
        4 * 1024 * 1024
    } else {
        1024 * 1024
    };
    let (host, partition) = serving_tree(&stack, strip_bytes).await;
    let idle_checkpoints = partition.metrics().snapshot().checkpoints;
    drain(&partition).await;
    assert_eq!(partition.metrics().snapshot().checkpoints, idle_checkpoints);
    let mut seq = 0;
    let mut rng = 0x9e37_79b9_7f4a_7c15;
    let mut expected = Vec::new();
    let keys = if binary.is_some() { 720_u64 } else { 240 };
    for key in 0..keys {
        let mut saved = rng;
        expected.push(random_bytes(&mut saved, 20_000));
        put_random_value(&partition, &mut seq, &mut rng, key, 20_000).await;
    }
    partition.checkpoint(1).await.unwrap();
    for key in (0..keys).filter(|k| k % 16 != 0) {
        let mut saved = rng;
        expected[usize::try_from(key).unwrap()] = random_bytes(&mut saved, 20_000);
        put_random_value(&partition, &mut seq, &mut rng, key, 20_000).await;
    }
    let old = partition.checkpoint(1).await.unwrap();
    let tree = partition.tree_for_tests();
    let (_, _, view) = tree.flush_with_persistent_view(old.replay_offset).await.unwrap();
    let old_generation = view.root_manifest_generation().unwrap();
    let pin = crowdb_chunk_kv::TransitionId { high: 17, low: 31 };
    tree.pin_generation(pin, old_generation).await.unwrap();
    let pids = page_ids(&partition).await;
    assert!(pids.len() > 2, "expected an inner root with multiple leaves");
    let before = partition.metrics().snapshot().checkpoints;
    drain(&partition).await;
    let pinned = stack.harness.store.list_chunks(None, 1024).await.unwrap();
    let candidates = sparse_strips(&pinned);
    assert!(candidates
        .iter()
        .all(|(_, strip)| strip.capacity * 1024 == strip_bytes));
    let indexes: Vec<_> = pinned
        .iter()
        .filter(|chunk| chunk.chunk_type == ChunkType::PageIndex as i32)
        .collect();
    assert!(!indexes.is_empty());
    assert!(indexes
        .iter()
        .flat_map(|chunk| &chunk.strips)
        .all(|strip| strip.capacity == 1024));
    print_closed_page_density(&pinned, keys - keys.div_ceil(16), keys);
    assert!(!candidates.is_empty(), "expected closed sparse page strips");
    assert!(
        partition.metrics().snapshot().checkpoints > before,
        "idle maintenance did not trigger relocation"
    );
    assert_eq!(page_ids(&partition).await, pids);
    let idle_generation = tree.root_manifest_generation().unwrap();
    assert!(idle_generation > old_generation);
    let after = partition.checkpoint(1).await.unwrap();
    assert_eq!(after.root_manifest_generation, idle_generation);
    assert_eq!(
        (old.applied_seq, old.replay_offset),
        (after.applied_seq, after.replay_offset)
    );
    for (key, value) in expected.iter().enumerate() {
        let k = format!("key-{key:08}");
        assert_eq!(&view.get(k.as_bytes()).await.unwrap().unwrap().value, value);
        assert_eq!(
            &partition.get(1, k.as_bytes(), None).await.unwrap().unwrap().value,
            value
        );
    }
    drop(view);
    drain(&partition).await;
    for (id, strip) in &candidates {
        let chunk = stack.harness.store.get_chunk(id).await.unwrap();
        assert!(
            chunk
                .strips
                .iter()
                .any(|s| s.strip_sequence == strip.strip_sequence && s.usage_bitmap == strip.usage_bitmap),
            "catalog pin alone must protect the source"
        );
    }
    tree.unpin_generation(pin).await.unwrap();
    drain(&partition).await;
    let (segments, zones) = reclaim_and_compact(&stack, tasks, candidates).await;
    partition.suspend_for_shutdown(1).await.unwrap();
    // Maintenance after releasing the read view and catalog pin can publish another root.
    let final_generation = tree.root_manifest_generation().unwrap();
    assert!(final_generation >= idle_generation);
    eprintln!("pinned_generation={old_generation} idle_generation={idle_generation} final_generation={final_generation} applied={} replay={} reclaimed_mirror_segments={segments} compacted_zones={zones}", after.applied_seq, after.replay_offset);
    tokio::task::spawn_blocking(move || drop(partition))
        .await
        .unwrap();
    host.drain_pin_releases().await;
    drop(host);
    verify_reopen(&stack, old_generation, final_generation, &expected).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_tree_relocates_pinned_pages_and_reclaims_their_disk_blocks() {
    Box::pin(check_flow(None)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "set CROWDB_TEST_DISKIO_BINARY to the file-backed DiskIO executable"]
async fn file_diskio_tree_gc_reclaims_the_pinned_strip_after_unpin() {
    let binary = std::env::var_os("CROWDB_TEST_DISKIO_BINARY").expect("set CROWDB_TEST_DISKIO_BINARY");
    Box::pin(check_flow(Some(Path::new(&binary)))).await;
}
