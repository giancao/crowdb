// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Real KV, `ChunkDB` and `DiskDB` handlers with the existing volatile `DiskIO` wire
//! fixture. This proves the host factory/catalog/Tree path, not disk durability.

mod common;

use common::cluster::{seed_hardware, ChunkdbHarness, DiskdbServer, KvCluster};
use common::diskio_stub::TestDiskio;
use crowdb_chunk_client::{ChunkIoClient, ChunkIoClientConfig, SmallWritePolicy};
use crowdb_chunk_kv::{
    MutationOperation, Partition, PartitionConfig, PartitionId, PartitionRange, RequestId,
};
use crowdb_chunk_kv_server::{BootstrapPartitionConfig, ChunkKvStorage};
use crowdb_chunk_stream::{StreamName, StreamPurpose, StreamRecord, StreamRecordState, StreamRegistry};
use crowdb_chunkdb::{metrics::ChunkdbMetrics, service::ChunkdbRpcService};
use crowdb_common::metrics::{MetricsRegistry, MetricsSampler};
use crowdb_paxos_kv_client::{
    PaxosKvClient, StreamProcessAuthority, StreamProcessLeaseClient, StreamProcessLeaseTiming,
};
use crowdb_protocol::chunk_kv::Id128;
use crowdb_protocol::chunkdb::rpc::{ChunkState, ChunkType};
use crowdb_tree_ffi::{ChunkRuntimeOptions, Config};
use std::{sync::Arc, time::Instant};

async fn storage(
    cluster: &KvCluster,
    io: &ChunkIoClient,
    process: &Arc<StreamProcessAuthority>,
) -> ChunkKvStorage {
    storage_retaining_roots(cluster.make_crowdb_client(), io, process, 1).await
}

async fn storage_retaining_roots(
    kv: Arc<PaxosKvClient>,
    io: &ChunkIoClient,
    process: &Arc<StreamProcessAuthority>,
    min_retained_roots: u32,
) -> ChunkKvStorage {
    let storage = ChunkKvStorage::from_parts_with_root_retention_for_tests(
        kv,
        io.clone(),
        0,
        300_000,
        2,
        min_retained_roots,
        0,
    )
    .await
    .unwrap();
    storage.bind_owner_process(process.clone()).unwrap();
    storage
}

struct TestRuntimeStack {
    cluster: KvCluster,
    _diskdb: DiskdbServer,
    _disks: Vec<TestDiskio>,
    harness: ChunkdbHarness,
    rpc: Arc<crowdb_rpc_ffi::RpcServer>,
    io: ChunkIoClient,
    process: Arc<StreamProcessAuthority>,
}
impl TestRuntimeStack {
    async fn start() -> Self {
        let cluster = KvCluster::start_pinned().await;
        seed_hardware(&cluster.make_hardware_client()).await;
        let diskdb = DiskdbServer::start(&cluster).await;
        let mut disks = Vec::new();
        for index in 0..4_u64 {
            disks.push(
                TestDiskio::start(
                    &cluster.make_service_registry_client(),
                    2000 + index,
                    100 + index,
                    10 + index,
                    1000 + index,
                )
                .await,
            );
        }
        let harness = ChunkdbHarness::start(&cluster).await;
        let rpc = Arc::new(crowdb_rpc_ffi::RpcServer::new(None));
        rpc.listen("127.0.0.1", 0).unwrap();
        let mut metrics = MetricsRegistry::new();
        let service = Arc::new(ChunkdbRpcService::new(
            harness.handler.clone(),
            Arc::new(ChunkdbMetrics::register(&mut metrics)),
            tokio::runtime::Handle::current(),
        ));
        service.register_handlers(&rpc);
        rpc.start();
        cluster
            .make_service_registry_client()
            .heartbeat_chunkdb(100, &format!("http://127.0.0.1:{}", rpc.port()))
            .await
            .unwrap();
        let hash_slots = crowdb_paxos_kv_client::ChunkHashSlotMapClient::new(cluster.make_crowdb_client());
        hash_slots
            .initialize_layout(&crowdb_protocol::chunk_hash_slot::ChunkHashSlotBootstrap {
                service_instances: vec![100],
                storage_groups: vec![crowdb_protocol::chunk_hash_slot::ChunkStorageGroup {
                    store_id: 0,
                    group_id: 1,
                }],
            })
            .await
            .unwrap();
        hash_slots.initialize_service_epochs().await.unwrap();
        let (io, process) = runtime_clients(cluster.make_crowdb_client(), 71).await;
        Self {
            cluster,
            _diskdb: diskdb,
            _disks: disks,
            harness,
            rpc,
            io,
            process,
        }
    }
}

/// After allocation, independent durable batches within one mirror strip need
/// disk writes but no further Paxos commits. Closing the writer commits the bitmap once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_batches_within_allocated_capacity_commit_the_bitmap_only_at_seal() {
    use crowdb_chunk_client::ChunkIoWriter;
    let stack = TestRuntimeStack::start().await;
    let policy = SmallWritePolicy {
        conversion_enabled: false,
        small_strip_prefetch_count: 1,
        min_pipelines: 1,
        max_pipelines: 1,
        ..SmallWritePolicy::new(ChunkType::DatasetShared)
    };
    let io = stack.io.with_writer_policy(policy).unwrap();
    let mut first = None;
    let mut baseline = 0;
    for index in 0..16 {
        let mut writer = io
            .prepare_shared_object_write_for_key(1024, b"batch-test")
            .await
            .unwrap();
        writer
            .on_data(bytes::Bytes::from(vec![index; 1024]))
            .await
            .unwrap();
        let locations = writer.finish_durable().await.unwrap();
        assert_eq!(locations.len(), 1);
        let id = locations[0].chunk_id.unwrap();
        if let Some(first) = first {
            assert_eq!(id, first);
            assert_eq!(stack.cluster.data_group_chosen_slot(), baseline);
        } else {
            first = Some(id);
            stack.harness.wait_for_committed_blocks(2).await;
            baseline = stack.cluster.data_group_chosen_slot();
        }
    }
    let metrics = io.small_write_metrics();
    assert_eq!(metrics.batches, 16);
    assert_eq!(metrics.completed, 16);
    io.shutdown_small_writes().await.unwrap();
    assert_eq!(stack.cluster.data_group_chosen_slot() - baseline, 1);
    let chunk = stack.harness.store.get_chunk(&first.unwrap()).await.unwrap();
    assert_eq!(chunk.chunk_type, ChunkType::DatasetShared as i32);
    assert_eq!(chunk.acknowledged_cursor, 16 * 4096);
    assert_eq!(&chunk.strips[0].usage_bitmap[..2], &[0xff; 2]);
}

async fn runtime_clients(
    kv: Arc<PaxosKvClient>,
    instance: u64,
) -> (ChunkIoClient, Arc<StreamProcessAuthority>) {
    let io = ChunkIoClient::connect_with_kv(
        ChunkIoClientConfig {
            management_seeds: vec![],
            diskio_connections_per_endpoint: 1,
            diskio_rpc_workers: 1,
            small_write: SmallWritePolicy::new(ChunkType::Wal),
        },
        kv.clone(),
    )
    .await
    .unwrap();
    let now = StreamRecord::creation_time_ms();
    let lease = StreamProcessLeaseClient::new(kv)
        .claim(StreamPurpose::Wal, instance, [7; 16], None, now, 300_000)
        .await
        .unwrap();
    let process = Arc::new(
        StreamProcessAuthority::new(lease, StreamProcessLeaseTiming::default(), now, Instant::now()).unwrap(),
    );
    (io, process)
}

impl Drop for TestRuntimeStack {
    fn drop(&mut self) {
        self.rpc.stop();
    }
}

/// Writes `rounds` values of one key, each filled with its round number, and
/// checkpoints after every write.
async fn checkpoint_values(
    host: &ChunkKvStorage,
    bootstrap: &BootstrapPartitionConfig,
    rounds: u64,
) -> (
    Partition,
    Arc<crowdb_tree_ffi::PageStore>,
    Vec<crowdb_chunk_kv::Checkpoint>,
) {
    host.streams()
        .registry()
        .create(StreamRecord {
            purpose: StreamPurpose::Wal,
            stream_name: bootstrap.stream_name,
            metadata_group_id: 1,
            record_version: 1,
            state: StreamRecordState::Active,
            consumer_kind: Some("chunk-kv-partition".into()),
            consumer_id: Some(format!(
                "{:016x}{:016x}",
                bootstrap.partition_id.high, bootstrap.partition_id.low
            )),
            created_at_ms: StreamRecord::creation_time_ms(),
        })
        .await
        .unwrap();
    let stream = host
        .create_registered_stream(bootstrap.stream_name, 1)
        .await
        .unwrap();
    let pages = host
        .open_durable_tree_page_store(
            ChunkRuntimeOptions {
                tree_id: 42,
                owner_epoch: 1,
                open_generation: 0,
                iu_size: 0,
                max_chunk_bytes: 0,
                mirror_copies: 0,
            },
            1,
        )
        .await
        .unwrap();
    let owned_pages = pages.clone();
    let config = Config {
        runtime: Some(host.tree_runtime().clone()),
        ..Default::default()
    };
    let partition = tokio::task::spawn_blocking(move || {
        Partition::open_native(
            PartitionId { high: 17, low: 18 },
            PartitionRange {
                start: Some(vec![]),
                end: None,
            },
            1,
            PartitionConfig {
                retained_results: 1,
                ..Default::default()
            },
            42,
            config,
            owned_pages,
            stream,
        )
    })
    .await
    .unwrap()
    .unwrap();
    let mut checkpoints = Vec::new();
    for sequence in 1..=rounds {
        partition
            .mutate(
                1,
                RequestId {
                    client_high: 99,
                    client_low: 1,
                    client_sequence: sequence,
                },
                MutationOperation::Put {
                    key: b"key".to_vec(),
                    value: vec![u8::try_from(sequence).unwrap(); 20_000],
                },
            )
            .await
            .unwrap();
        checkpoints.push(partition.checkpoint(1).await.unwrap());
    }
    (partition, pages, checkpoints)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runtime_host_recovers_root_wal_pair_and_collects_real_allocations() {
    let stack = TestRuntimeStack::start().await;
    let host = Arc::new(storage(&stack.cluster, &stack.io, &stack.process).await);
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let (partition, pages, checkpoints) = checkpoint_values(&host, &bootstrap, 4).await;
    let checkpoint = checkpoints.last().unwrap();
    let service = Arc::new(crowdb_chunk_kv_server::ChunkKvService::new(stack.process.clone(), 8).unwrap());
    service.install_partition(&partition).unwrap();
    let mut sampler =
        crowdb_chunk_kv_server::metrics::TreeResources::new(host.tree_runtime().clone(), &service)
            .with_storage(&host);
    sampler.sample();
    let mut resource_log = Vec::new();
    sampler.flush(&mut resource_log, "test").unwrap();
    let resource_log = String::from_utf8(resource_log).unwrap();
    let pins = resource_log
        .lines()
        .find(|line| line.contains("host.tree.resource.chunk_pin_release_slots "))
        .unwrap();
    assert!(pins.contains("limit=1048576"), "{pins}");
    let registered: u64 = pins
        .split_whitespace()
        .find_map(|field| field.strip_prefix("used="))
        .unwrap()
        .parse()
        .unwrap();
    assert!(registered > 0, "{pins}");
    assert!(pins.contains("allocated_sample_max="), "{pins}");
    drop((sampler, service));
    assert!(checkpoint.replay_offset > 0);
    assert_eq!(pages.wal_replay_offset().unwrap(), checkpoint.replay_offset);
    assert!(
        pages
            .reclaim_chunk_generations_before_async(42, checkpoint.root_manifest_generation)
            .await
            .unwrap()
            > 0
    );
    let before = stack.harness.store.list_chunks(None, 100).await.unwrap();
    assert!(before
        .iter()
        .any(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32));
    partition.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop((partition, pages)))
        .await
        .unwrap();
    host.drain_pin_releases().await;
    drop(host);

    let reopened_host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let recovered = reopened_host.bootstrap_partition(&bootstrap).await.unwrap();
    recovered.activate_recovered(1).unwrap();
    assert_eq!(
        recovered.get(1, b"key", None).await.unwrap().unwrap().value,
        vec![4; 20_000]
    );
    let stable = recovered.checkpoint(1).await.unwrap();
    assert_eq!(stable.replay_offset, checkpoint.replay_offset);
    let frontier = recovered.snapshot();
    for _ in 0..64 {
        if !recovered.maintain_serving_metadata(1).await.unwrap() {
            break;
        }
    }
    let after = stack.harness.store.list_chunks(None, 100).await.unwrap();
    // The pages only the retired roots listed are marked deleted in the page
    // chunk the first writer filled and sealed on close. The chunk stays: it
    // still holds the pages of the newest root.
    assert!(
        after
            .iter()
            .any(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32
                && chunk.state == ChunkState::Sealed as i32
                && cleared_units(chunk) > 0),
        "{after:?}"
    );
    assert_eq!(recovered.snapshot().applied_seq, frontier.applied_seq);
    assert_eq!(
        recovered.snapshot().journal_durable_offset,
        frontier.journal_durable_offset
    );
    recovered.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop(recovered))
        .await
        .unwrap();
    reopened_host.drain_pin_releases().await;
}

/// Bitmap units of a chunk that its writer confirmed and a range deletion
/// cleared afterwards.
fn cleared_units(chunk: &crowdb_protocol::chunkdb::rpc::Chunk) -> u64 {
    let unit = u64::from(chunk.bitmap_unit_bytes);
    if unit == 0 {
        return 0;
    }
    let cursor = chunk.acknowledged_cursor.div_ceil(unit) * unit;
    chunk
        .strips
        .iter()
        .map(|strip| {
            let start = u64::from(strip.chunk_offset) * 1024;
            let end = start + u64::from(strip.capacity) * 1024;
            let confirmed = (cursor.clamp(start, end) - start) / unit;
            let live: u64 = strip
                .usage_bitmap
                .iter()
                .map(|byte| u64::from(byte.count_ones()))
                .sum();
            confirmed.saturating_sub(live)
        })
        .sum()
}

/// Opens the root stored as `generation` on a host of its own and reads the
/// test key from it, returning the value's length and its fill byte. The host
/// is drained before returning, so the next writer of the tree finds this one
/// closed.
async fn root_value(
    stack: &TestRuntimeStack,
    min_retained_roots: u32,
    generation: u64,
) -> Result<(usize, u8), String> {
    let value = read_root_bytes(stack, min_retained_roots, generation, 1).await?;
    assert!(value.iter().all(|byte| *byte == value[0]));
    Ok((value.len(), value[0]))
}

async fn read_root_bytes(
    stack: &TestRuntimeStack,
    min_retained_roots: u32,
    generation: u64,
    owner_epoch: u64,
) -> Result<Vec<u8>, String> {
    use crowdb_chunk_kv::{CrowdbPartitionTree, PartitionTree};
    let host = storage_retaining_roots(
        stack.cluster.make_crowdb_client(),
        &stack.io,
        &stack.process,
        min_retained_roots,
    )
    .await;
    let pages = host
        .open_durable_tree_page_store(
            ChunkRuntimeOptions {
                tree_id: 42,
                owner_epoch,
                open_generation: generation,
                iu_size: 0,
                max_chunk_bytes: 0,
                mirror_copies: 0,
            },
            1,
        )
        .await
        .unwrap();
    let config = Config {
        page_store: Some(pages),
        runtime: Some(host.tree_runtime().clone()),
        ..Config::default()
    };
    let value = match tokio::task::spawn_blocking(move || CrowdbPartitionTree::open(42, &config))
        .await
        .unwrap()
    {
        Ok(tree) => {
            let value = tree.get(b"key").await.map(|found| found.unwrap().value);
            tokio::task::spawn_blocking(move || drop(tree)).await.unwrap();
            value.map_err(|error| error.to_string())
        }
        Err(error) => Err(error.to_string()),
    };
    host.drain_pin_releases().await;
    value
}

async fn checkpoint_generations(partition: &Partition, rounds: u64) -> Vec<u64> {
    let mut generations = Vec::new();
    for sequence in 1..=rounds {
        partition
            .mutate(
                1,
                RequestId {
                    client_high: 99,
                    client_low: 1,
                    client_sequence: sequence,
                },
                MutationOperation::Put {
                    key: b"key".to_vec(),
                    value: vec![u8::try_from(sequence).unwrap(); 20_000],
                },
            )
            .await
            .unwrap();
        generations.push(partition.checkpoint(1).await.unwrap().root_manifest_generation);
    }
    generations
}

/// Six checkpoints of one key, then reclamation at the last generation: the
/// catalog keeps exactly the newest `min_retained_roots` roots, each still
/// opens with its own value, and the newest one recovers after a restart.
async fn assert_retained_root_history(min_retained_roots: u32) {
    const ROUNDS: u64 = 6;
    let stack = TestRuntimeStack::start().await;
    let host = storage_retaining_roots(
        stack.cluster.make_crowdb_client(),
        &stack.io,
        &stack.process,
        min_retained_roots,
    )
    .await;
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let partition = host.bootstrap_partition(&bootstrap).await.unwrap();
    partition.activate_recovered(1).unwrap();
    let generations = checkpoint_generations(&partition, ROUNDS).await;
    let newest = *generations.last().unwrap();
    let retired_through = newest - u64::from(min_retained_roots);
    for _ in 0..64 {
        partition.maintain_serving_metadata(1).await.unwrap();
        if partition.metrics().snapshot().retired_tree_roots == retired_through {
            break;
        }
    }
    assert_eq!(partition.metrics().snapshot().retired_tree_roots, retired_through);
    partition.maintain_serving_metadata(1).await.unwrap();
    assert_eq!(partition.metrics().snapshot().retired_tree_roots, retired_through);
    partition.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop(partition))
        .await
        .unwrap();
    host.drain_pin_releases().await;
    drop(host);

    for (value_number, generation) in (1..=ROUNDS).zip(generations) {
        let value = root_value(&stack, min_retained_roots, generation).await;
        if generation <= retired_through {
            assert_eq!(
                value,
                Err("internal partition invariant failed: tree read failed: NotFound".into()),
                "generation {generation}"
            );
        } else {
            assert_eq!(
                value,
                Ok((20_000, u8::try_from(value_number).unwrap())),
                "generation {generation}"
            );
        }
    }

    let reopened_host = storage_retaining_roots(
        stack.cluster.make_crowdb_client(),
        &stack.io,
        &stack.process,
        min_retained_roots,
    )
    .await;
    let recovered = reopened_host.bootstrap_partition(&bootstrap).await.unwrap();
    recovered.activate_recovered(1).unwrap();
    assert_eq!(
        recovered.get(1, b"key", None).await.unwrap().unwrap().value,
        vec![u8::try_from(ROUNDS).unwrap(); 20_000]
    );
    recovered.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop(recovered))
        .await
        .unwrap();
    reopened_host.drain_pin_releases().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunk_catalog_keeps_the_newest_three_roots_readable_by_generation() {
    assert_retained_root_history(3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunk_catalog_keeps_a_single_root_when_one_is_configured() {
    assert_retained_root_history(1).await;
}

/// Nothing here asks for retirement except the partition's own maintenance.
/// With one retained root and no minimum age, its storage pass lets every
/// root but the newest go and marks the pages only they listed deleted in
/// the open page chunks, while the partition keeps serving. Afterwards only
/// the newest generation still opens.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partition_maintenance_alone_retires_old_roots_and_marks_their_pages_deleted() {
    const ROUNDS: u64 = 4;
    let stack = TestRuntimeStack::start().await;
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    // The production path: it records the completed recovery the catalog
    // requires before it lets a writer collect.
    let partition = host.bootstrap_partition(&bootstrap).await.unwrap();
    partition.activate_recovered(1).unwrap();
    let generations = checkpoint_generations(&partition, ROUNDS).await;
    assert!(
        generations.windows(2).all(|pair| pair[0] < pair[1]),
        "{generations:?}"
    );
    // The writer appends every checkpoint's pages to the page chunks it keeps
    // open, so the retired roots' pages show as cleared units of those chunks.
    let cleared_page_units = |chunks: &[crowdb_protocol::chunkdb::rpc::Chunk]| {
        chunks
            .iter()
            .filter(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32)
            .map(cleared_units)
            .sum::<u64>()
    };
    let before = stack.harness.store.list_chunks(None, 100).await.unwrap();
    assert_eq!(cleared_page_units(&before), 0);
    let page_chunks = before
        .iter()
        .filter(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32)
        .count();
    // Two write pipes: at most two page chunks for the four checkpoints.
    assert!((1..=2).contains(&page_chunks), "{before:?}");

    for _ in 0..64 {
        if !partition.maintain_serving_metadata(1).await.unwrap() {
            break;
        }
    }

    let after = stack.harness.store.list_chunks(None, 100).await.unwrap();
    assert!(cleared_page_units(&after) > 0, "{after:?}");
    // No chunk was deleted for it: the open chunks hold the newest root too.
    assert!(
        after
            .iter()
            .filter(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32)
            .all(|chunk| chunk.state == ChunkState::Active as i32),
        "{after:?}"
    );
    let newest = *generations.last().unwrap();
    // The count the Tree's pass reports reaches the partition's metrics:
    // every generation below the newest, the one bootstrap persisted included.
    let collected = partition.metrics().snapshot();
    assert_eq!(collected.retired_tree_roots, newest - 1);
    assert!(collected.removed_tree_stages > 0, "{collected:?}");
    assert_eq!(
        partition.get(1, b"key", None).await.unwrap().unwrap().value,
        vec![u8::try_from(ROUNDS).unwrap(); 20_000]
    );
    partition.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop(partition))
        .await
        .unwrap();
    host.drain_pin_releases().await;
    drop(host);

    for generation in generations {
        let value = root_value(&stack, 1, generation).await;
        if generation < newest {
            assert_eq!(
                value,
                Err("internal partition invariant failed: tree read failed: NotFound".into()),
                "generation {generation}"
            );
        } else {
            assert_eq!(
                value,
                Ok((20_000, u8::try_from(ROUNDS).unwrap())),
                "generation {generation}"
            );
        }
    }
}

/// A retired root's pages are cleared one by one. Every round overwrites one
/// key and writes another that stays, so the batches hold pages of both: the
/// kept values keep their stages referenced, and the overwritten ones still
/// have to go.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_clears_the_pages_a_retired_root_dropped_while_their_stages_stay() {
    const ROUNDS: u64 = 5;
    const VALUE_BYTES: usize = 20_000;
    let stack = TestRuntimeStack::start().await;
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let partition = host.bootstrap_partition(&bootstrap).await.unwrap();
    partition.activate_recovered(1).unwrap();
    // This lower bound counts physical units, so use values that fill those units with LZ4 enabled.
    let value_for = |mut seed| random_bytes(&mut seed, VALUE_BYTES);
    let mut sequence = 0;
    let mut newest = 0;
    for round in 1..=ROUNDS {
        for (key, value) in [
            (b"key".to_vec(), value_for(round)),
            (format!("keep-{round}").into_bytes(), value_for(100 + round)),
        ] {
            sequence += 1;
            partition
                .mutate(
                    1,
                    RequestId {
                        client_high: 99,
                        client_low: 1,
                        client_sequence: sequence,
                    },
                    MutationOperation::Put { key, value },
                )
                .await
                .unwrap();
        }
        newest = partition.checkpoint(1).await.unwrap().root_manifest_generation;
    }
    let cleared_page_units = |chunks: &[crowdb_protocol::chunkdb::rpc::Chunk]| {
        chunks
            .iter()
            .filter(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32)
            .map(cleared_units)
            .sum::<u64>()
    };
    let before = stack.harness.store.list_chunks(None, 100).await.unwrap();
    assert_eq!(cleared_page_units(&before), 0);

    for _ in 0..64 {
        if !partition.maintain_serving_metadata(1).await.unwrap() {
            break;
        }
    }

    let after = stack.harness.store.list_chunks(None, 100).await.unwrap();
    let unit = after
        .iter()
        .find(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32)
        .map(|chunk| u64::from(chunk.bitmap_unit_bytes))
        .unwrap();
    // The root of every round but the last was retired, and its successor
    // had dropped that round's value of the overwritten key: at least the
    // units its bytes took.
    let dropped_values = (ROUNDS - 1) * (VALUE_BYTES as u64).div_ceil(unit);
    assert!(
        cleared_page_units(&after) >= dropped_values,
        "{} cleared, {dropped_values} expected: {after:?}",
        cleared_page_units(&after)
    );
    let collected = partition.metrics().snapshot();
    assert_eq!(collected.retired_tree_roots, newest - 1);
    // Everything the newest root lists is still there.
    assert_eq!(
        partition.get(1, b"key", None).await.unwrap().unwrap().value,
        value_for(ROUNDS)
    );
    for round in 1..=ROUNDS {
        assert_eq!(
            partition
                .get(1, format!("keep-{round}").as_bytes(), None)
                .await
                .unwrap()
                .unwrap()
                .value,
            value_for(100 + round),
            "round {round}"
        );
    }
    partition.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop(partition))
        .await
        .unwrap();
    host.drain_pin_releases().await;
    drop(host);
    // A fresh open reads the newest root from storage, not from memory.
    assert_eq!(read_root_bytes(&stack, 1, newest, 1).await, Ok(value_for(ROUNDS)));
}

/// The Tree chunks of one writer that are still open.
async fn open_tree_chunks(stack: &TestRuntimeStack) -> Vec<crowdb_protocol::chunkdb::rpc::Chunk> {
    let mut chunks: Vec<_> = stack
        .harness
        .store
        .list_chunks(None, 100)
        .await
        .unwrap()
        .into_iter()
        .filter(|chunk| {
            chunk.state == ChunkState::Active as i32
                && (chunk.chunk_type == ChunkType::BtreePage as i32
                    || chunk.chunk_type == ChunkType::PageIndex as i32)
        })
        .collect();
    chunks.sort_by_key(|chunk| chunk.id.map(|id| (id.high, id.low)));
    chunks
}

/// Runs `ChunkDB`'s finalize task of `chunk` now instead of when it is due.
async fn finalize_now(stack: &TestRuntimeStack, chunk: &crowdb_protocol::chunkdb::rpc::Chunk) {
    use common::cluster::{DATA_GROUP_ID, STORE_ID};
    use crowdb_chunkdb::{
        conversion::io::ConversionDiskIo,
        finalize::FinalizeChunkTaskHandler,
        routing::{default_binding_table, BindingCache},
        task::{TaskHandler, TaskOutcome, TaskStore},
    };
    use crowdb_protocol::chunk_task::TASK_KIND_FINALIZE_CHUNK;
    let id = chunk.id.unwrap();
    let bindings = BindingCache::new();
    bindings
        .replace(default_binding_table(STORE_ID, DATA_GROUP_ID))
        .unwrap();
    let mut task = TaskStore::new(stack.cluster.make_crowdb_client(), bindings)
        .get(&id, TASK_KIND_FINALIZE_CHUNK, &id)
        .await
        .unwrap()
        .expect("an open chunk has its finalize task");
    task.eligible_at_ms = 0;
    let io = Arc::new(
        ConversionDiskIo::connect(
            &stack.cluster.make_service_registry_client(),
            &stack.cluster.make_hardware_client(),
        )
        .await
        .unwrap(),
    );
    let outcome = FinalizeChunkTaskHandler::new(Arc::clone(&stack.harness.handler), io)
        .execute(&task)
        .await;
    assert!(matches!(outcome, TaskOutcome::Complete), "{id:?}: {outcome:?}");
}

async fn verify_crashed_writer_roots(stack: &TestRuntimeStack) {
    for generation in 1..=3 {
        assert_eq!(
            read_root_bytes(stack, 3, generation, 2).await,
            Ok(vec![u8::try_from(generation).unwrap(); 20_000])
        );
    }
}

/// A writer in a separate process exits after three checkpoints without
/// running its destructors. The next owner reads each published root both
/// before and after Finalize recovers the lengths of the two page chunk types.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunkdb_finds_where_open_tree_chunks_end_and_every_published_root_reads_within_it() {
    use std::io::Write;
    use tokio::io::{AsyncBufReadExt, BufReader};

    const WRITER_KV: &str = "CROWDB_TEST_TREE_CHECKPOINT_WRITER_KV";
    const PUBLISHED: &str = "three tree roots published";

    if let Ok(endpoint) = std::env::var(WRITER_KV) {
        let kv = KvCluster::connect_client(&endpoint);
        let (io, process) = runtime_clients(kv.clone(), 72).await;
        let host = storage_retaining_roots(kv, &io, &process, 3).await;
        let bootstrap = BootstrapPartitionConfig {
            partition_id: Id128 { high: 17, low: 18 },
            tree_id: 42,
            stream_name: StreamName { high: 19, low: 20 },
            owner_epoch: 1,
            metadata_group_id: 1,
        };
        let (_partition, _pages, checkpoints) = checkpoint_values(&host, &bootstrap, 3).await;
        for (expected, checkpoint) in (1..=3).zip(&checkpoints) {
            assert_eq!(checkpoint.root_manifest_generation, expected);
        }
        println!("{PUBLISHED}");
        std::io::stdout().flush().unwrap();
        std::future::pending::<()>().await;
        return;
    }
    let stack = TestRuntimeStack::start().await;
    let name = std::thread::current().name().unwrap().to_owned();
    let mut writer = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", &name, "--nocapture"])
        .env(WRITER_KV, &stack.cluster.endpoint)
        .stdout(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(writer.stdout.take().unwrap()).lines();
    tokio::time::timeout(std::time::Duration::from_secs(90), async {
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.ends_with(PUBLISHED) {
                return;
            }
        }
        panic!("writer exited before publishing three roots");
    })
    .await
    .unwrap();
    writer.kill().await.unwrap();
    let open = open_tree_chunks(&stack).await;
    for purpose in [ChunkType::BtreePage, ChunkType::PageIndex] {
        assert!(
            open.iter().any(|chunk| chunk.chunk_type == purpose as i32),
            "{purpose:?}: {open:?}"
        );
    }
    // Three roots are published and nothing about them was persisted here.
    assert!(
        open.iter().all(|chunk| chunk.acknowledged_cursor == 0),
        "{open:?}"
    );
    verify_crashed_writer_roots(&stack).await;
    assert_eq!(open_tree_chunks(&stack).await, open);
    for chunk in &open {
        finalize_now(&stack, chunk).await;
        let sealed = stack
            .harness
            .handler
            .query_chunk(&chunk.id.unwrap())
            .await
            .unwrap();
        assert_eq!(sealed.state, ChunkState::Sealed as i32, "{sealed:?}");
        assert!(sealed.acknowledged_cursor > 0, "{sealed:?}");
    }
    verify_crashed_writer_roots(&stack).await;
}

/// What the chunks of one kind that still exist hold.
#[derive(Default)]
struct KindUsage {
    /// Bytes their writer confirmed.
    confirmed: u64,
    /// Confirmed bytes no range deletion has cleared.
    live: u64,
    /// Strips that lie wholly below the cursor.
    closed_strips: u64,
    /// Closed strips without a live unit: what a reclaim of emptied strips
    /// would give back.
    empty_strips: u64,
}

fn kind_usage(chunks: &[crowdb_protocol::chunkdb::rpc::Chunk], kind: ChunkType) -> KindUsage {
    let mut usage = KindUsage::default();
    for chunk in chunks {
        if chunk.chunk_type != kind as i32 || chunk.state == ChunkState::Deleted as i32 {
            continue;
        }
        let unit = u64::from(chunk.bitmap_unit_bytes).max(1);
        let cursor = chunk.acknowledged_cursor.div_ceil(unit) * unit;
        usage.confirmed += cursor;
        for strip in &chunk.strips {
            let set: u64 = strip
                .usage_bitmap
                .iter()
                .map(|byte| u64::from(byte.count_ones()))
                .sum();
            usage.live += set * unit;
            let end = (u64::from(strip.chunk_offset) + u64::from(strip.capacity)) * 1024;
            if end <= cursor {
                usage.closed_strips += 1;
                usage.empty_strips += u64::from(set == 0);
            }
        }
    }
    usage
}

/// One pseudo-random step; the measurement needs repeatable keys and values
/// that do not compress.
fn next_random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn random_bytes(random: &mut u64, bytes: usize) -> Vec<u8> {
    let mut value = Vec::with_capacity(bytes + 8);
    while value.len() < bytes {
        value.extend_from_slice(&next_random(random).to_le_bytes());
    }
    value.truncate(bytes);
    value
}

async fn put_random_value(
    partition: &Partition,
    sequence: &mut u64,
    random: &mut u64,
    key: u64,
    bytes: usize,
) {
    *sequence += 1;
    let value = random_bytes(random, bytes);
    partition
        .mutate(
            1,
            RequestId {
                client_high: 99,
                client_low: 1,
                client_sequence: *sequence,
            },
            MutationOperation::Put {
                key: format!("key-{key:08}").into_bytes(),
                value,
            },
        )
        .await
        .unwrap();
}

/// One writer keeps a page chunk open per write pipe and appends strips to it
/// as its checkpoints need them. Five checkpoints of two megabytes each land
/// in at most two page chunks, several times what a chunk is allocated with
/// for its first batch, and every byte of them lies below a cursor `ChunkDB`
/// persisted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn page_chunks_of_one_writer_grow_by_appended_strips() {
    const KEYS: u64 = 400;
    const VALUE_BYTES: usize = 5_000;
    const ROUNDS: u64 = 5;
    let stack = TestRuntimeStack::start().await;
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let partition = host.bootstrap_partition(&bootstrap).await.unwrap();
    partition.activate_recovered(1).unwrap();
    let mut sequence = 0;
    let mut random = 0x9E37_79B9_7F4A_7C15_u64;
    for _ in 0..ROUNDS {
        for key in 0..KEYS {
            put_random_value(&partition, &mut sequence, &mut random, key, VALUE_BYTES).await;
        }
        partition.checkpoint(1).await.unwrap();
    }
    let chunks = stack.harness.store.list_chunks(None, 1_000).await.unwrap();
    let pages: Vec<_> = chunks
        .iter()
        .filter(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32)
        .collect();
    assert!((1..=2).contains(&pages.len()), "{pages:?}");
    assert!(
        pages.iter().all(|chunk| chunk.state == ChunkState::Active as i32),
        "{pages:?}"
    );
    // The writer keeps where it wrote in memory. While its chunks are open
    // their records only show the strips they grew by.
    let written = ROUNDS * KEYS * u64::try_from(VALUE_BYTES).unwrap();
    let capacity: u64 = pages.iter().map(|chunk| u64::from(chunk.capacity) * 1024).sum();
    assert!(capacity >= written, "capacity={capacity} written={written}");
    assert!(pages.iter().any(|chunk| chunk.strips.len() > 1), "{pages:?}");
    for key in [0, KEYS / 2, KEYS - 1] {
        let value = partition
            .get(1, format!("key-{key:08}").as_bytes(), None)
            .await
            .unwrap()
            .unwrap()
            .value;
        assert_eq!(value.len(), VALUE_BYTES, "key {key}");
    }
    partition.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop(partition))
        .await
        .unwrap();
    host.drain_pin_releases().await;
    // Closing sealed each chunk where its writer stopped.
    let chunks = stack.harness.store.list_chunks(None, 1_000).await.unwrap();
    let pages: Vec<_> = chunks
        .iter()
        .filter(|chunk| chunk.chunk_type == ChunkType::BtreePage as i32)
        .collect();
    assert!(
        pages.iter().all(|chunk| chunk.state == ChunkState::Sealed as i32),
        "{pages:?}"
    );
    let sealed: u64 = pages.iter().map(|chunk| chunk.acknowledged_cursor).sum();
    assert!(sealed >= written, "sealed={sealed} written={written}");
}

/// A measurement, not a contract; run it by name with `--ignored --nocapture`.
/// One partition holds a fixed set of keys. Every round overwrites some of
/// them, checkpoints, and runs maintenance until nothing is left to do. The
/// catalog keeps one root with no minimum age, so whatever a collection that
/// marks whole stages deleted can mark is marked. `ratio` is the Tree storage
/// still allocated over the same data right after its first checkpoint. The
/// writer appends to chunks it keeps open, and `ChunkDB` gives back no strip
/// of an open chunk, so `allocated` only grows here. The other numbers tell
/// what marking has reached and what a reclaim of emptied strips could give
/// back: `confirmed` bytes the writer wrote, `live` those of them not marked
/// deleted (which stages with only some live pages keep), and how many of the
/// strips that are full hold no live unit at all.
///
/// Each workload runs on a stack of its own and stays short: nothing renews
/// the process lease of this fixture, and its WAL writer goes stale about
/// twenty seconds after the stack starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: prints the Tree storage that partly live stages keep allocated"]
async fn measure_tree_storage_kept_by_partly_live_stages() {
    const KEYS: u64 = 4_000;
    const VALUE_BYTES: usize = 500;
    const ROUNDS: u64 = 20;
    // Keys overwritten a round, and the width of the key range they fall in.
    for (updates, range) in [
        (2_u64, KEYS),
        (10, KEYS),
        (50, KEYS),
        (500, KEYS),
        (50, KEYS / 10),
    ] {
        let stack = TestRuntimeStack::start().await;
        let started = Instant::now();
        let host = storage(&stack.cluster, &stack.io, &stack.process).await;
        let bootstrap = BootstrapPartitionConfig {
            partition_id: Id128 { high: 17, low: 18 },
            tree_id: 42,
            stream_name: StreamName { high: 19, low: 20 },
            owner_epoch: 1,
            metadata_group_id: 1,
        };
        let partition = host.bootstrap_partition(&bootstrap).await.unwrap();
        partition.activate_recovered(1).unwrap();
        let mut sequence = 0;
        let mut random = 0x9E37_79B9_7F4A_7C15_u64;
        for key in 0..KEYS {
            put_random_value(&partition, &mut sequence, &mut random, key, VALUE_BYTES).await;
        }
        let mut first = 0;
        for round in 0..=ROUNDS {
            for _ in 0..if round == 0 { 0 } else { updates } {
                let key = next_random(&mut random) % range;
                put_random_value(&partition, &mut sequence, &mut random, key, VALUE_BYTES).await;
            }
            partition.checkpoint(1).await.unwrap();
            let mut passes = 0;
            while partition.maintain_serving_metadata(1).await.unwrap() {
                passes += 1;
                assert!(passes < 1_024, "maintenance did not finish");
            }
            let allocated = partition.estimated_bytes().unwrap();
            if round == 0 {
                first = allocated;
            }
            if round % 4 == 0 {
                let chunks = stack.harness.store.list_chunks(None, 100_000).await.unwrap();
                let live = |kind: ChunkType| {
                    chunks
                        .iter()
                        .filter(|chunk| {
                            chunk.chunk_type == kind as i32 && chunk.state != ChunkState::Deleted as i32
                        })
                        .count()
                };
                let metrics = partition.metrics().snapshot();
                let hundredths = (allocated * 100 + first / 2) / first;
                let pages = kind_usage(&chunks, ChunkType::BtreePage);
                let index = kind_usage(&chunks, ChunkType::PageIndex);
                println!(
                    "updates={updates} range={range} round={round} allocated={allocated} ratio={}.{:02} page_chunks={} index_chunks={} page_confirmed={} page_live={} page_closed_strips={} page_empty_strips={} index_confirmed={} index_live={} retired_roots={} removed_stages={} elapsed_ms={}",
                    hundredths / 100,
                    hundredths % 100,
                    live(ChunkType::BtreePage),
                    live(ChunkType::PageIndex),
                    pages.confirmed,
                    pages.live,
                    pages.closed_strips,
                    pages.empty_strips,
                    index.confirmed,
                    index.live,
                    metrics.retired_tree_roots,
                    metrics.removed_tree_stages,
                    started.elapsed().as_millis(),
                );
            }
        }
        partition.suspend_for_shutdown(1).await.unwrap();
        tokio::task::spawn_blocking(move || drop(partition))
            .await
            .unwrap();
        host.drain_pin_releases().await;
    }
}

async fn runtime_tree_config(host: &ChunkKvStorage, tree_id: u64) -> Config {
    let pages = host
        .open_durable_tree_page_store(
            ChunkRuntimeOptions {
                tree_id,
                owner_epoch: 1,
                open_generation: 0,
                iu_size: 0,
                max_chunk_bytes: 0,
                mirror_copies: 0,
            },
            1,
        )
        .await
        .unwrap();
    Config {
        page_store: Some(pages),
        runtime: Some(host.tree_runtime().clone()),
        ..Config::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunk_partition_snapshot_rebuilds_after_writer_close_without_reopening_source() {
    use crowdb_chunk_kv::{ChunkKvError, CrowdbPartitionTree, PartitionTree};
    let stack = TestRuntimeStack::start().await;
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let config = runtime_tree_config(&host, 42).await;
    let source = tokio::task::spawn_blocking(move || CrowdbPartitionTree::open(42, &config))
        .await
        .unwrap()
        .unwrap();
    source
        .apply(
            1,
            &MutationOperation::Put {
                key: b"a".to_vec(),
                value: b"left".to_vec(),
            },
        )
        .await
        .unwrap();
    source
        .apply(
            2,
            &MutationOperation::Put {
                key: b"z".to_vec(),
                value: vec![b'v'; 9000],
            },
        )
        .await
        .unwrap();
    let (_, coverage, snapshot) = source.flush_with_persistent_view(0).await.unwrap();
    source
        .apply(
            3,
            &MutationOperation::Put {
                key: b"z".to_vec(),
                value: b"new".to_vec(),
            },
        )
        .await
        .unwrap();
    tokio::task::spawn_blocking(move || drop(source)).await.unwrap();
    assert_eq!(snapshot.get(b"z").await.unwrap().unwrap().value, vec![b'v'; 9000]);
    assert!(matches!(
        snapshot.advance_noop(4).await,
        Err(ChunkKvError::InvalidRequest(_))
    ));
    let config = runtime_tree_config(&host, 43).await;
    let (child, stats) = snapshot
        .rebuild_range(
            43,
            &PartitionRange {
                start: Some(b"m".to_vec()),
                end: None,
            },
            config,
        )
        .await
        .unwrap();
    assert_eq!(stats.entries_emitted, 1);
    assert_eq!(child.last_applied_seq(), coverage);
    assert_eq!(child.get(b"z").await.unwrap().unwrap().value, vec![b'v'; 9000]);
    tokio::task::spawn_blocking(move || drop((child, snapshot)))
        .await
        .unwrap();
    host.drain_pin_releases().await;
}

/// A split of the bootstrap partition at `m`, entered into parent preparation.
fn live_split_transition(bootstrap: &BootstrapPartitionConfig) -> crowdb_protocol::chunk_kv::SplitTransition {
    use crowdb_protocol::chunk_kv::{
        KeyRange, OwnerDescriptor, PartitionArtifact, SplitChildAssignment, SplitPhase, SplitTransition,
    };
    let owner = OwnerDescriptor {
        instance_id: 71,
        rpc_endpoint: "127.0.0.1:1".into(),
    };
    let parent_artifact = PartitionArtifact {
        tree_id: bootstrap.tree_id,
        stream_name: bootstrap.stream_name,
        tail_overlay: None,
    };
    SplitTransition {
        transition_id: Id128 { high: 5, low: 6 },
        parent_id: bootstrap.partition_id,
        parent_range: KeyRange {
            start: Vec::new(),
            end: None,
        },
        parent_owner: owner.clone(),
        parent_epoch: 1,
        parent_artifact: parent_artifact.clone(),
        retained_parent_artifact: parent_artifact,
        parent_next_epoch: 2,
        split_key: b"m".to_vec(),
        child: SplitChildAssignment {
            partition_id: Id128 { high: 17, low: 19 },
            range: KeyRange {
                start: b"m".to_vec(),
                end: None,
            },
            owner,
            owner_epoch: 1,
            artifact: PartitionArtifact {
                tree_id: 43,
                stream_name: StreamName { high: 19, low: 21 },
                tail_overlay: None,
            },
        },
        planned_at_ms: 0,
        phase: SplitPhase::ParentPreparing,
        handoff_proof: None,
        readiness_proof: None,
        failure: None,
    }
}

/// A partition is split while it serves. The child is built by this process
/// and gets no request afterwards: its Tree storage is still collected, which
/// requires the child's writer to have recorded its completed recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn child_of_a_live_split_collects_its_tree_storage_without_a_restart() {
    use crowdb_chunk_kv::TransitionId;
    use crowdb_chunk_kv_server::Group0ControlStore;

    let stack = TestRuntimeStack::start().await;
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let parent = host.bootstrap_partition(&bootstrap).await.unwrap();
    parent.activate_recovered(1).unwrap();
    for (sequence, key) in [(1, b"a"), (2, b"z")] {
        parent
            .mutate(
                1,
                RequestId {
                    client_high: 99,
                    client_low: 1,
                    client_sequence: sequence,
                },
                MutationOperation::Put {
                    key: key.to_vec(),
                    value: vec![b'v'; 20_000],
                },
            )
            .await
            .unwrap();
    }
    parent.checkpoint(1).await.unwrap();

    let transition = live_split_transition(&bootstrap);
    Group0ControlStore::from_client(stack.cluster.make_crowdb_client())
        .persist_split_transition(&transition, 0)
        .await
        .unwrap();

    let prepared = host.prepare_split(&parent, &transition, 8).await.unwrap();
    let artifact = prepared.artifact.clone();
    let child = prepared.child.open_warmed(PartitionConfig::default()).unwrap();
    parent.complete_local_split_handoff(&artifact).await.unwrap();
    let pin = TransitionId { high: 5, low: 6 };
    parent.release_generation_pin(pin).await.unwrap();
    child.release_generation_pin(pin).await.unwrap();
    assert_eq!(
        child.get(1, b"z", None).await.unwrap().unwrap().value,
        vec![b'v'; 20_000]
    );

    for _ in 0..64 {
        if !child.maintain_serving_metadata(1).await.unwrap() {
            break;
        }
    }

    let retained = parent.split_ingress().unwrap().retained_parent();
    child.suspend_for_shutdown(1).await.unwrap();
    retained.suspend_for_shutdown(2).await.unwrap();
    tokio::task::spawn_blocking(move || drop((child, retained, parent)))
        .await
        .unwrap();
    host.drain_pin_releases().await;
}

/// The catalog entry of a committed split's child while it still reads
/// through its parent: the overlay names the base root and the parent's tail.
fn split_child_entry_with_overlay(
    transition: &crowdb_protocol::chunk_kv::SplitTransition,
    base: &crowdb_chunk_kv::PreparedSplitWriterArtifact,
) -> crowdb_protocol::chunk_kv::ChunkKvRangeCatalogEntry {
    use crowdb_protocol::chunk_kv::{
        ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogPartitionState, PartitionArtifact, TailOverlayArtifact,
    };
    ChunkKvRangeCatalogEntry {
        partition_id: transition.child.partition_id,
        range: transition.child.range.clone(),
        owner: transition.child.owner.clone(),
        owner_epoch: transition.child.owner_epoch,
        state: ChunkKvRangeCatalogPartitionState::Serving,
        artifact: PartitionArtifact {
            tail_overlay: Some(TailOverlayArtifact {
                source_partition_id: transition.parent_id,
                source_epoch: base.parent_epoch,
                source_stream_name: base.parent_stream_name,
                source_stream_generation: base.parent_stream_generation,
                replay_offset: base.parent_replay_offset,
                cutover_offset: base.parent_cutover_offset,
                base_tree_manifest: base.tree_manifest,
                base_root_manifest_generation: base.root_manifest_generation,
                base_applied_seq: base.base_applied_seq,
                cutover_seq: base.applied_seq,
                target_stream_start_seq: base.child_stream_start_seq,
            }),
            ..transition.child.artifact.clone()
        },
        transition_id: Some(transition.transition_id),
    }
}

/// The owner of a split child copies what the child inherited, checkpoints,
/// and only then does the catalog drop the child's overlay. Here the owner
/// restarts in between: the entry it recovers still names the overlay and its
/// base root, while the catalog already holds the newer root. Recovery starts
/// from that root, without the overlay, and the child goes on checkpointing;
/// opened at the base it could never persist another root.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_child_restarted_after_its_materialization_checkpoint_keeps_checkpointing() {
    use crowdb_chunk_kv_server::Group0ControlStore;

    let stack = TestRuntimeStack::start().await;
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let bootstrap = BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    };
    let put = |sequence, key: &[u8], fill| {
        (
            RequestId {
                client_high: 99,
                client_low: 1,
                client_sequence: sequence,
            },
            MutationOperation::Put {
                key: key.to_vec(),
                value: vec![fill; 20_000],
            },
        )
    };
    let parent = host.bootstrap_partition(&bootstrap).await.unwrap();
    parent.activate_recovered(1).unwrap();
    for (sequence, key) in [(1, b"a"), (2, b"z")] {
        let (request, operation) = put(sequence, key, b'v');
        parent.mutate(1, request, operation).await.unwrap();
    }
    parent.checkpoint(1).await.unwrap();
    let transition = live_split_transition(&bootstrap);
    Group0ControlStore::from_client(stack.cluster.make_crowdb_client())
        .persist_split_transition(&transition, 0)
        .await
        .unwrap();
    let prepared = host.prepare_split(&parent, &transition, 8).await.unwrap();
    let artifact = prepared.artifact.clone();
    let child = prepared.child.open_warmed(PartitionConfig::default()).unwrap();
    parent.complete_local_split_handoff(&artifact).await.unwrap();

    let mut passes = 0;
    while !child.materialize_split_ownership(1).await.unwrap().complete {
        passes += 1;
        assert!(passes < 1_024, "materialization did not finish");
    }
    let materialized = child.checkpoint(1).await.unwrap();
    assert!(materialized.root_manifest_generation > artifact.child.root_manifest_generation);
    assert!(materialized.applied_seq >= artifact.cutover_seq);
    // One record that only the child's own WAL holds.
    let (request, operation) = put(3, b"zz", b'w');
    child.mutate(1, request, operation).await.unwrap();

    let retained = parent.split_ingress().unwrap().retained_parent();
    child.suspend_for_shutdown(1).await.unwrap();
    retained.suspend_for_shutdown(2).await.unwrap();
    tokio::task::spawn_blocking(move || drop((child, retained, parent)))
        .await
        .unwrap();
    host.drain_pin_releases().await;
    drop(host);

    // The catalog was not republished: the child still reads through its parent.
    let entry = split_child_entry_with_overlay(&transition, &artifact.child);
    let host = storage(&stack.cluster, &stack.io, &stack.process).await;
    let recovered = host.recover_partition(&entry).await.unwrap();
    assert!(
        !recovered.is_prepared_split_child(),
        "the child was recovered at its base, through the overlay"
    );
    recovered.activate_recovered(1).unwrap();
    for (key, fill) in [(b"z".as_slice(), b'v'), (b"zz", b'w')] {
        assert_eq!(
            recovered.get(1, key, None).await.unwrap().unwrap().value,
            vec![fill; 20_000]
        );
    }
    let (request, operation) = put(4, b"zzz", b'x');
    recovered.mutate(1, request, operation).await.unwrap();
    let next = recovered.checkpoint(1).await.unwrap();
    assert!(next.root_manifest_generation > materialized.root_manifest_generation);

    recovered.suspend_for_shutdown(1).await.unwrap();
    tokio::task::spawn_blocking(move || drop(recovered))
        .await
        .unwrap();
    host.drain_pin_releases().await;
}

#[test]
fn diskio_fixture_only_acknowledges_valid_fixed_read_ages() {
    use common::diskio_stub::checked_read_age;
    use crowdb_protocol::diskio_fb::FBDiskIoRetCode;
    use crowdb_protocol::timing::{MAX_WRITE_CLOCK_SKEW_MS, MAX_WRITE_REQUEST_AGE_MS};
    let now = 1_000_000;
    assert_eq!(checked_read_age(now, true, 0, now), Ok(true));
    assert_eq!(checked_read_age(now, false, 16, now), Ok(true));
    assert_eq!(checked_read_age(0, false, 16, now), Ok(false));
    for (created, probe, size) in [
        (0, true, 0),
        (now, true, 1),
        (
            now - MAX_WRITE_REQUEST_AGE_MS - MAX_WRITE_CLOCK_SKEW_MS,
            false,
            16,
        ),
        (now + MAX_WRITE_CLOCK_SKEW_MS + 1, false, 16),
        (u64::MAX, false, 16),
    ] {
        assert_eq!(
            checked_read_age(created, probe, size, now),
            Err(FBDiskIoRetCode::OldRequest)
        );
    }
}
