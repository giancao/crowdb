// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Kill the original process after both writers acknowledge, before readiness.

use super::*;
use crowdb_chunk_kv_server::{
    ChunkKvRangeCatalogPublisher, ChunkKvService, Group0ControlStore, TransitionExecutor, TransitionProcessor,
};
use crowdb_paxos_kv_server::{
    background::domain_monitor::{ChunkKvRangeMonitorDriver, DomainMonitorDriver},
    group0_control_plane::Group0ControlPlane,
};
use crowdb_protocol::{
    chunk_kv::*,
    common::{InstanceValue, ServiceExtra},
    key::{InstanceKey, StreamProcessLeaseKey, TextKey},
};
use std::time::Duration;

const SOURCE: u64 = 73;
const TARGET: u64 = 72;
const FIRST_RECOVERY: u64 = 74;
const CHILD_ENDPOINT: &str = "CROWDB_TEST_HANDOFF_KV";

fn bootstrap() -> BootstrapPartitionConfig {
    BootstrapPartitionConfig {
        partition_id: Id128 { high: 17, low: 18 },
        tree_id: 42,
        stream_name: StreamName { high: 19, low: 20 },
        owner_epoch: 1,
        metadata_group_id: 1,
    }
}

async fn run_original_writer(endpoint: &str, before_handoff: bool) {
    let kv = KvCluster::connect_client(endpoint);
    let (io, process) = runtime_clients(kv.clone(), SOURCE).await;
    let host = storage_retaining_roots(kv.clone(), &io, &process, 1).await;
    let config = bootstrap();
    let parent = host.bootstrap_partition(&config).await.unwrap();
    parent.activate_recovered(1).unwrap();
    let mut split = live_split_transition(&config);
    split.parent_owner.instance_id = SOURCE;
    split.child.owner = split.parent_owner.clone();
    let store = Group0ControlStore::from_client(kv);
    store.persist_split_transition(&split, 0).await.unwrap();
    for (seq, key) in [(1, b"a"), (2, b"z")] {
        let (id, op) = put(seq, key, b'v');
        parent.mutate(1, id, op).await.unwrap();
    }
    if before_handoff {
        wait_for_kill().await;
        return;
    }
    parent.checkpoint(1).await.unwrap();
    let prepared = host.prepare_split(&parent, &split, 8).await.unwrap();
    let child = prepared.child.open_warmed(PartitionConfig::default()).unwrap();
    parent
        .complete_local_split_handoff(&prepared.artifact)
        .await
        .unwrap();
    let (id, op) = put(3, b"zz", b'w');
    child.mutate(1, id, op).await.unwrap();
    let (id, op) = put(4, b"aa", b'l');
    parent
        .split_ingress()
        .unwrap()
        .retained_parent()
        .mutate(2, id, op)
        .await
        .unwrap();
    wait_for_kill().await;
}

async fn wait_for_kill() {
    tokio::fs::write(std::env::var_os("CROWDB_TEST_HANDOFF_ACK").unwrap(), b"ack")
        .await
        .unwrap();
    std::future::pending::<()>().await;
}

async fn run_first_recovery(endpoint: &str, publish_ready: bool) {
    let kv = KvCluster::connect_client(endpoint);
    let (io, process) = runtime_clients(kv.clone(), FIRST_RECOVERY).await;
    let host = Arc::new(storage_retaining_roots(kv.clone(), &io, &process, 1).await);
    let service = Arc::new(ChunkKvService::new(process, 4).unwrap());
    let worker = TransitionExecutor::new(FIRST_RECOVERY, service, host, 8).unwrap();
    let store = Arc::new(Group0ControlStore::from_client(kv));
    let (split, _) = store.list_split_transitions().await.unwrap().pop().unwrap();
    assert_eq!(split.preparing_owner().instance_id, FIRST_RECOVERY);
    let proof = worker.prepare_split_parent(&split).await.unwrap();
    assert_eq!(worker.prepare_split_parent(&split).await.unwrap(), proof);
    if publish_ready {
        let processor = TransitionProcessor::new(FIRST_RECOVERY, store.clone(), Arc::new(worker));
        processor.tick().await.unwrap();
    }
    assert!(store.load_serving_grant(FIRST_RECOVERY).await.unwrap().is_none());
    wait_for_kill().await;
}

async fn writer_at_frontier(endpoint: &str, role: &str) -> tokio::process::Child {
    let dir = tempfile::tempdir().unwrap();
    let ack = dir.path().join("ack");
    let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "split_owner::crash_handoff::killed_owner_before_readiness_recovers_both_wals",
            "--nocapture",
        ])
        .env(CHILD_ENDPOINT, endpoint)
        .env("CROWDB_TEST_HANDOFF_ROLE", role)
        .env("CROWDB_TEST_HANDOFF_ACK", &ack)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(45), async {
        while !tokio::fs::try_exists(&ack).await.unwrap() {
            assert!(
                child.try_wait().unwrap().is_none(),
                "writer exited before acknowledging"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    child
}

async fn kill_at_frontier(endpoint: &str, role: &str) {
    writer_at_frontier(endpoint, role).await.kill().await.unwrap();
}

fn policy() -> DomainMonitorDescriptor {
    DomainMonitorDescriptor {
        domain: "chunk-kv".into(),
        service_registry_name: "chunk-kv".into(),
        driver_version: 1,
        capability_version: 1,
        heartbeat_interval_ms: 1000,
        suspect_after_ms: 5000,
        dead_after_ms: 10000,
        lease_duration_ms: 30000,
        max_clock_skew_ms: 1000,
        self_fence_margin_ms: 1000,
        failure_policy: DomainFailurePolicy::AutomaticSharedStorage,
        balance_policy: "test-v1".into(),
        chunk_kv_range_balance: None,
    }
}

async fn tick(control: &Group0ControlPlane, service: &ChunkKvService) {
    let instance = InstanceValue {
        instance_id: TARGET,
        rpc_endpoint: "127.0.0.1:17072".into(),
        last_heartbeat_ms: StreamRecord::creation_time_ms(),
        ttl_ms: 30000,
        extra: Some(ServiceExtra {
            chunk_kv: Some(
                service
                    .registry_observation_with_load_samples(1 << 30, 0, 0)
                    .await
                    .unwrap(),
            ),
            ..Default::default()
        }),
    };
    observe(control, instance).await;
    ChunkKvRangeMonitorDriver::new()
        .tick(control, &policy())
        .await
        .unwrap();
}

async fn observe(control: &Group0ControlPlane, instance: InstanceValue) {
    let key = InstanceKey {
        service: "chunk-kv".into(),
        instance_id: instance.instance_id,
    }
    .to_path();
    let current = control.get(key.as_bytes()).await.unwrap();
    control
        .compare_and_put(
            key.into(),
            serde_json::to_vec(&instance).unwrap().into(),
            current.revision,
        )
        .await
        .unwrap();
}

async fn publish_initial(publisher: &ChunkKvRangeCatalogPublisher, split: &SplitTransition) {
    let mut page = ChunkKvRangeCatalogPage {
        generation: 1,
        entries: vec![ChunkKvRangeCatalogEntry {
            partition_id: split.parent_id,
            range: split.parent_range.clone(),
            owner: split.parent_owner.clone(),
            owner_epoch: split.parent_epoch,
            artifact: split.parent_artifact.clone(),
            state: ChunkKvRangeCatalogPartitionState::Serving,
            transition_id: None,
        }],
        ..Default::default()
    };
    page.seal().unwrap();
    let mut head = ChunkKvRangeCatalogHead {
        generation: 1,
        pages: vec![ChunkKvRangeCatalogPageRef {
            page_generation: 1,
            page_index: 0,
            first_key: Vec::new(),
            page_checksum: page.checksum,
        }],
        ..Default::default()
    };
    head.seal().unwrap();
    publisher.publish(head, vec![page]).await.unwrap();
}

async fn expire_killed_process(control: &Group0ControlPlane, instance_id: u64) {
    // Advance only the killed process's persisted lease past the skew and request-age bound.
    let key = StreamProcessLeaseKey {
        purpose: StreamPurpose::Wal,
        instance_id,
    }
    .to_path();
    let row = control.get(key.as_bytes()).await.unwrap();
    let mut lease: crowdb_protocol::chunk_stream::StreamProcessLease =
        serde_json::from_slice(&row.value.unwrap()).unwrap();
    lease.expires_at_ms = 1;
    control
        .compare_and_put(
            key.into(),
            serde_json::to_vec(&lease).unwrap().into(),
            row.revision,
        )
        .await
        .unwrap();
}

async fn interrupt_first_recovery(
    control: &Group0ControlPlane,
    endpoint: &str,
    store: &Arc<Group0ControlStore>,
    split_id: Id128,
    publish_before_kill: bool,
) {
    expire_killed_process(control, SOURCE).await;
    let standby = InstanceValue {
        instance_id: FIRST_RECOVERY,
        rpc_endpoint: "127.0.0.1:17074".into(),
        last_heartbeat_ms: StreamRecord::creation_time_ms(),
        ttl_ms: 30000,
        extra: Some(ServiceExtra {
            chunk_kv: Some(crowdb_protocol::common::ChunkKvExtra {
                process_epoch: 1,
                max_hosted_partitions: 4,
                ..Default::default()
            }),
            ..Default::default()
        }),
    };
    // Only the first recovery instance is available for this attempt.
    observe(
        control,
        InstanceValue {
            last_heartbeat_ms: 1,
            instance_id: TARGET,
            ..standby.clone()
        },
    )
    .await;
    observe(control, standby.clone()).await;
    ChunkKvRangeMonitorDriver::new()
        .tick(control, &policy())
        .await
        .unwrap();
    let role = if publish_before_kill {
        "ready-recovery"
    } else {
        "recovery"
    };
    let mut writer = writer_at_frontier(endpoint, role).await;
    if publish_before_kill {
        ChunkKvRangeMonitorDriver::new()
            .tick(control, &policy())
            .await
            .unwrap();
        let (committed, _) = store.load_split_transition(split_id).await.unwrap().unwrap();
        assert_eq!(committed.phase, SplitPhase::CatalogCommitted);
        let publisher = ChunkKvRangeCatalogPublisher::new(store.clone());
        let (_, pages) = publisher.load_current().await.unwrap().unwrap();
        assert!(committed.matches_marked_pair(&pages[0].entries[0], &pages[0].entries[1]));
        assert_eq!(pages[0].entries[0].owner.instance_id, FIRST_RECOVERY);
    }
    writer.kill().await.unwrap();
    let (interrupted, _) = store.load_split_transition(split_id).await.unwrap().unwrap();
    assert_eq!(interrupted.preparing_owner().instance_id, FIRST_RECOVERY);
    assert_eq!(interrupted.readiness_proof.is_some(), publish_before_kill);
    expire_killed_process(control, FIRST_RECOVERY).await;
    observe(
        control,
        InstanceValue {
            last_heartbeat_ms: 1,
            ..standby
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_owner_before_readiness_recovers_both_wals() {
    if let Ok(endpoint) = std::env::var(CHILD_ENDPOINT) {
        match std::env::var("CROWDB_TEST_HANDOFF_ROLE").unwrap().as_str() {
            "source" => Box::pin(run_original_writer(&endpoint, false)).await,
            "before-handoff" => Box::pin(run_original_writer(&endpoint, true)).await,
            "recovery" => Box::pin(run_first_recovery(&endpoint, false)).await,
            "ready-recovery" => Box::pin(run_first_recovery(&endpoint, true)).await,
            role => panic!("unexpected crash role {role}"),
        }
        return;
    }
    let stack = TestRuntimeStack::start().await;
    kill_at_frontier(&stack.cluster.endpoint, "source").await;
    let kv = stack.cluster.make_crowdb_client();
    let control = Group0ControlPlane::acquire(&stack.cluster.memory_store)
        .await
        .unwrap();
    let store = Arc::new(Group0ControlStore::from_client(kv.clone()));
    let publisher = ChunkKvRangeCatalogPublisher::new(store.clone());
    let (old, _) = store.list_split_transitions().await.unwrap().pop().unwrap();
    assert!(old.handoff_proof.is_some() && old.readiness_proof.is_none());
    publish_initial(&publisher, &old).await;
    let (io, process) = runtime_clients(kv, TARGET).await;
    let host = Arc::new(storage(&stack.cluster, &io, &process).await);
    let service = Arc::new(ChunkKvService::new(process, 4).unwrap());
    let executor = Arc::new(TransitionExecutor::new(TARGET, service.clone(), host.clone(), 8).unwrap());
    let processor = TransitionProcessor::new(TARGET, store.clone(), executor);
    tick(&control, &service).await;
    assert_eq!(
        store
            .load_split_transition(old.transition_id)
            .await
            .unwrap()
            .unwrap()
            .0,
        old
    );
    interrupt_first_recovery(
        &control,
        &stack.cluster.endpoint,
        &store,
        old.transition_id,
        false,
    )
    .await;
    tick(&control, &service).await;
    let (assigned, _) = store
        .load_split_transition(old.transition_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(assigned.preparing_owner().instance_id, TARGET);
    retry_after_missing_pin(&stack.cluster.make_crowdb_client(), &processor, &assigned).await;
    processor.tick().await.unwrap();
    let (ready, _) = store
        .load_split_transition(old.transition_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ready.phase, SplitPhase::ChildPrepared);
    assert_eq!(ready.handoff_proof, old.handoff_proof);
    assert_eq!(publisher.load_current().await.unwrap().unwrap().0.generation, 1);
    assert!(store.load_serving_grant(TARGET).await.unwrap().is_none());
    tick(&control, &service).await;
    let (committed, _) = store
        .load_split_transition(old.transition_id)
        .await
        .unwrap()
        .unwrap();
    let (head, pages) = publisher.load_current().await.unwrap().unwrap();
    assert!(committed.matches_marked_pair(&pages[0].entries[0], &pages[0].entries[1]));
    service
        .install_catalog_and_reconcile(&head, &pages, &[])
        .await
        .unwrap();
    let grant = store.load_serving_grant(TARGET).await.unwrap().unwrap();
    service
        .authority()
        .install(
            grant,
            &policy(),
            StreamRecord::creation_time_ms(),
            service.monotonic_ms(),
        )
        .unwrap();
    read_acknowledged_values(&service, &committed, &head, &pages).await;
    verify_clean_parent(
        &stack,
        &control,
        &publisher,
        processor,
        service,
        &host,
        committed.parent_id,
    )
    .await;
}

async fn verify_clean_parent(
    stack: &TestRuntimeStack,
    control: &Group0ControlPlane,
    publisher: &ChunkKvRangeCatalogPublisher,
    processor: TransitionProcessor,
    service: Arc<ChunkKvService>,
    host: &ChunkKvStorage,
    parent_id: Id128,
) {
    for _ in 0..32 {
        service.materialize_split_overlays().await.unwrap();
        tick(control, &service).await;
        let (head, pages) = publisher.load_current().await.unwrap().unwrap();
        if pages[0]
            .entries
            .iter()
            .all(|e| e.transition_id.is_none() && e.artifact.tail_overlay.is_none())
        {
            service
                .install_catalog_and_reconcile(&head, &pages, &[])
                .await
                .unwrap();
            processor.tick().await.unwrap();
            drop(processor);
            service.drain_writers().await.unwrap();
            service.release_hosted_trees().await.unwrap();
            drop(service);
            host.drain_pin_releases().await;
            // Reopen the parent's own storage with its original range. A
            // normal routed read would hide stale child keys even if the
            // persisted parent checkpoint still contained them.
            let parent = &pages[0].entries[0];
            assert_eq!(parent.partition_id, parent_id);
            let (reader_io, reader_process) = runtime_clients(stack.cluster.make_crowdb_client(), 75).await;
            let reader = storage(&stack.cluster, &reader_io, &reader_process).await;
            let page_store = reader
                .open_durable_tree_page_store(
                    ChunkRuntimeOptions {
                        tree_id: parent.artifact.tree_id,
                        owner_epoch: parent.owner_epoch + 1,
                        open_generation: 0,
                        iu_size: 0,
                        max_chunk_bytes: 0,
                        mirror_copies: 0,
                    },
                    1,
                )
                .await
                .unwrap();
            let config = Config {
                runtime: Some(reader.tree_runtime().clone()),
                page_store: Some(page_store),
                ..Default::default()
            };
            tokio::task::spawn_blocking(move || {
                let tree = crowdb_tree_ffi::Crowdbtree::open(&config).unwrap();
                assert_eq!(tree.get(b"a").unwrap().unwrap().1, vec![b'v'; 20_000]);
                assert!(
                    tree.get(b"z").unwrap().is_none(),
                    "the cleaned parent checkpoint still contains a pre-split child key"
                );
                assert_eq!(tree.get(b"aa").unwrap().unwrap().1, vec![b'l'; 20_000]);
            })
            .await
            .unwrap();
            return;
        }
    }
    panic!("split markers remained after materialization");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_owner_after_catalog_publication_recovers_the_marked_pair_at_startup() {
    let stack = TestRuntimeStack::start().await;
    let endpoint = &stack.cluster.endpoint;
    kill_at_frontier(endpoint, "source").await;
    let kv = stack.cluster.make_crowdb_client();
    let control = Group0ControlPlane::acquire(&stack.cluster.memory_store)
        .await
        .unwrap();
    let store = Arc::new(Group0ControlStore::from_client(kv.clone()));
    let publisher = ChunkKvRangeCatalogPublisher::new(store.clone());
    let (old, _) = store.list_split_transitions().await.unwrap().pop().unwrap();
    publish_initial(&publisher, &old).await;
    interrupt_first_recovery(&control, endpoint, &store, old.transition_id, true).await;
    let (io, process) = runtime_clients(kv, TARGET).await;
    let host = storage(&stack.cluster, &io, &process).await;
    let service = ChunkKvService::new(process, 4).unwrap();
    tick(&control, &service).await;
    let (committed, _) = store
        .load_split_transition(old.transition_id)
        .await
        .unwrap()
        .unwrap();
    let (head, pages, recovered) = publisher
        .recover_current_for_instance(
            TARGET,
            std::time::Instant::now() + Duration::from_secs(10),
            |pages| {
                let (service, host) = (&service, &host);
                async move { service.recover_assigned_partitions(host, &pages).await }
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.len(), 2);
    assert!(committed.matches_marked_pair(&pages[0].entries[0], &pages[0].entries[1]));
    assert!(pages[0].entries.iter().all(|e| e.owner.instance_id == TARGET));
    assert!(store.load_serving_grant(TARGET).await.unwrap().is_none());
    service
        .install_catalog_and_reconcile(&head, &pages, &recovered)
        .await
        .unwrap();
    drop(recovered);
    tick(&control, &service).await;
    let grant = store.load_serving_grant(TARGET).await.unwrap().unwrap();
    assert_eq!(grant.assignments.len(), 2);
    service
        .authority()
        .install(
            grant,
            &policy(),
            StreamRecord::creation_time_ms(),
            service.monotonic_ms(),
        )
        .unwrap();
    read_acknowledged_values(&service, &committed, &head, &pages).await;
    service.drain_writers().await.unwrap();
    service.release_hosted_trees().await.unwrap();
    host.drain_pin_releases().await;
}

async fn retry_after_missing_pin(
    kv: &PaxosKvClient,
    processor: &TransitionProcessor,
    split: &SplitTransition,
) {
    use crowdb_paxos_kv_client::{GetOutcome, ReadMode};
    let mut key = b"\0crowdb/chunk-kv/root/v1/".to_vec();
    key.extend_from_slice(&split.parent_artifact.tree_id.to_be_bytes());
    key.extend_from_slice(b"/pin/");
    key.extend_from_slice(&split.transition_id.high.to_be_bytes());
    key.extend_from_slice(&split.transition_id.low.to_be_bytes());
    let GetOutcome::Found { value, revision } =
        kv.get(0, 1, &key, ReadMode::Linearizable, None).await.unwrap()
    else {
        panic!("parent pin is absent")
    };
    kv.put_cas(0, 1, &key, &[0; 8], revision).await.unwrap();
    let error = processor.tick().await.unwrap_err();
    assert!(error.to_string().contains("no valid durable root pin"), "{error}");
    kv.put(0, 1, &key, &value, None).await.unwrap();
}

async fn read_acknowledged_values(
    service: &ChunkKvService,
    committed: &SplitTransition,
    head: &ChunkKvRangeCatalogHead,
    pages: &[ChunkKvRangeCatalogPage],
) {
    for (entry, key, fill) in [
        (&pages[0].entries[0], b"aa", b'l'),
        (&pages[0].entries[1], b"zz", b'w'),
    ] {
        service
            .activate_recovered_split_partition(entry.partition_id, entry.owner_epoch, committed)
            .unwrap();
        assert_value(service, head, entry, key, fill).await;
    }
}

async fn assert_value(
    service: &ChunkKvService,
    head: &ChunkKvRangeCatalogHead,
    entry: &ChunkKvRangeCatalogEntry,
    key: &[u8],
    fill: u8,
) {
    let now = StreamRecord::creation_time_ms();
    let request = PointRequest {
        routing: RequestRouting {
            request_id: ClientRequestId {
                client_instance_id: Id128 { high: 9, low: 9 },
                client_sequence: 1,
            },
            map_revision: head.generation,
            partition_id: entry.partition_id,
            owner_epoch: entry.owner_epoch,
            min_journal_position: None,
            deadline_ms: Some(now + 30000),
        },
        operation: PointOperation::Get { key: key.to_vec() },
    };
    let response = service.handle_point(request, now, service.monotonic_ms()).await;
    let Ok(OperationResult::Value(Some(value))) = response.result else {
        panic!("read after takeover failed: {response:?}")
    };
    assert_eq!(value.value, vec![fill; 20000]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_owner_before_handoff_transfers_the_full_acked_parent() {
    let stack = TestRuntimeStack::start().await;
    kill_at_frontier(&stack.cluster.endpoint, "before-handoff").await;
    let kv = stack.cluster.make_crowdb_client();
    let control = Group0ControlPlane::acquire(&stack.cluster.memory_store)
        .await
        .unwrap();
    let store = Arc::new(Group0ControlStore::from_client(kv.clone()));
    let publisher = ChunkKvRangeCatalogPublisher::new(store.clone());
    let (old, _) = store.list_split_transitions().await.unwrap().pop().unwrap();
    assert!(old.handoff_proof.is_none());
    publish_initial(&publisher, &old).await;
    expire_killed_process(&control, SOURCE).await;
    let (io, process) = runtime_clients(kv, TARGET).await;
    let host = Arc::new(storage(&stack.cluster, &io, &process).await);
    let service = Arc::new(ChunkKvService::new(process, 4).unwrap());
    let worker = Arc::new(TransitionExecutor::new(TARGET, service.clone(), host.clone(), 8).unwrap());
    let processor = TransitionProcessor::new(TARGET, store.clone(), worker);
    tick(&control, &service).await;
    assert_eq!(
        store
            .load_split_transition(old.transition_id)
            .await
            .unwrap()
            .unwrap()
            .0
            .phase,
        SplitPhase::Aborted
    );
    processor.tick().await.unwrap();
    tick(&control, &service).await;
    let (head, pages) = publisher.load_current().await.unwrap().unwrap();
    assert_eq!(pages[0].entries.len(), 1);
    let parent = &pages[0].entries[0];
    assert_eq!(parent.range, old.parent_range);
    assert_eq!(parent.owner.instance_id, TARGET);
    assert_eq!(parent.owner_epoch, old.parent_epoch + 1);
    service
        .install_catalog_and_reconcile(&head, &pages, &[])
        .await
        .unwrap();
    let grant = store.load_serving_grant(TARGET).await.unwrap().unwrap();
    service
        .authority()
        .install(
            grant,
            &policy(),
            StreamRecord::creation_time_ms(),
            service.monotonic_ms(),
        )
        .unwrap();
    service
        .activate_recovered_partition(parent.partition_id, parent.owner_epoch)
        .unwrap();
    for key in [b"a", b"z"] {
        assert_value(&service, &head, parent, key, b'v').await;
    }
    service.drain_writers().await.unwrap();
    service.release_hosted_trees().await.unwrap();
    host.drain_pin_releases().await;
}
