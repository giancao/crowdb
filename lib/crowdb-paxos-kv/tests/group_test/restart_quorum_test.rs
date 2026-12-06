// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Each voter has its own journal and Tree. Replica 1 misses the chosen value
//! of slot 1, but receives slot 2 in the same term as the other voters.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::common::net_lock;
use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::PxGroup;
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::kv_store::KvStore;
use crowdb_paxos_kv::cluster::{
    ElectionGatePoint, PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole, PxRemoteReplica,
};
use crowdb_paxos_kv::common::config::{PxElectionConfig, WalConfig};
use crowdb_paxos_kv::kv::{CrowdbTreeConfig, CrowdbTreeEngine, KVEngine};
use crowdb_paxos_kv::metrics::MetricsRegistry;
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry};
use crowdb_paxos_kv::rpc::{KvErrorCode, ReadMode};
use crowdb_paxos_kv::wal::{replay::replay_group_after, IoBackend, MemBlockDevice, WalEngine};

const LIMIT: Duration = Duration::from_secs(10);

fn entry(slot: u64, term: u64, key: &[u8], value: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot,
        term,
        ballot: PxBallot::new(0, term),
        payload: encode_put_payload(key, value).into(),
    }
}

async fn open(root: &Path, device: &MemBlockDevice, id: u64) -> PxLocalReplica {
    open_journal(
        root,
        id,
        Arc::new(IoBackend::MemBlock(device.clone())),
        WalConfig::with_root("/journal"),
    )
    .await
}

async fn open_file(root: &Path, id: u64) -> PxLocalReplica {
    open_journal(
        root,
        id,
        Arc::new(IoBackend::File),
        WalConfig::with_root(root.join("wal").join(id.to_string())),
    )
    .await
}

async fn open_journal(root: &Path, id: u64, backend: Arc<IoBackend>, config: WalConfig) -> PxLocalReplica {
    let path = root.join(id.to_string());
    std::fs::create_dir_all(&path).unwrap();
    let names = std::fs::read_dir(&path)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    let runtime = crowdb_tree_ffi::TreeRuntime::new(crowdb_tree_ffi::TreeRuntimeOptions {
        workers: 1,
        ..Default::default()
    })
    .unwrap();
    let engine = CrowdbTreeEngine::open_block_from_names(
        &CrowdbTreeConfig {
            runtime: Some(Arc::new(runtime)),
            path: Some(path.display().to_string()),
            ..Default::default()
        },
        &names,
    )
    .await
    .unwrap();
    let mut replay = replay_group_after(&backend, &config.wal_disks, 1, engine.resume_from_slot())
        .await
        .unwrap();
    let wal = WalEngine::create_from_replay(
        backend,
        config,
        1,
        replay.max_segment_id,
        std::mem::take(&mut replay.index),
        &replay.pending_entries,
    )
    .await
    .unwrap();
    let mut replica = PxLocalReplica::restore_from_replay_with_engine(
        id,
        PxLocalReplicaRole::Follower,
        &replay,
        Box::new(engine),
    )
    .await
    .unwrap();
    replica.set_wal(wal);
    replica
}

async fn seed(root: &Path, devices: &[MemBlockDevice; 3]) -> [PxLocalReplica; 3] {
    let replicas = [
        open(root, &devices[0], 1).await,
        open(root, &devices[1], 2).await,
        open(root, &devices[2], 3).await,
    ];
    for replica in &replicas {
        accept_initial(replica).await;
    }
    replicas
}

async fn accept_initial(replica: &PxLocalReplica) {
    let first = if replica.id == 1 {
        entry(1, 1, b"key", b"X")
    } else {
        entry(1, 2, b"key", b"Y")
    };
    for accepted in [first, entry(2, 2, b"next", b"Z")] {
        assert!(matches!(
            replica.on_accept(&accepted).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
}

async fn checkpoint_chosen(replica: &PxLocalReplica) {
    for chosen in [entry(1, 2, b"key", b"Y"), entry(2, 2, b"next", b"Z")] {
        replica.learn_chosen(&chosen, &[]).await;
    }
    assert_eq!(replica.contiguous_applied(), 2);
    assert!(replica.shutdown(LIMIT).await.is_clean());
}

async fn serve(replica: PxLocalReplica, ports: &[u16; 3]) -> Arc<PxKvStore> {
    let id = replica.id;
    let mut group = PxGroup::new(1, replica);
    group.set_election_config(PxElectionConfig::for_tests());
    group.set_remote_replicas(
        (1..=3u64)
            .filter(|peer| *peer != id)
            .map(|peer| {
                PxRemoteReplica::new(
                    peer,
                    format!("127.0.0.1:{}", ports[usize::try_from(peer - 1).unwrap()]),
                )
            })
            .collect(),
    );
    let store = Arc::new(PxKvStore::new(
        id,
        ([127, 0, 0, 1], ports[usize::try_from(id - 1).unwrap()]).into(),
    ));
    store.add_group_without_election(group);
    store.start().await.unwrap();
    store.wire_rpc_transport();
    store
}

async fn wait_until(mut ready: impl FnMut() -> bool) {
    tokio::time::timeout(LIMIT, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("replicas reach the expected state");
}

async fn assert_gap(replica: &PxLocalReplica) {
    assert_eq!(replica.contiguous_applied(), 0);
    assert_eq!(replica.contiguous_chosen(), 0);
    for key in [b"key".as_slice(), b"next"] {
        assert!(replica.learner.engine_get(key).await.is_none());
    }
}

async fn assert_chosen(replica: &PxLocalReplica) {
    assert_eq!(replica.learner.engine_get(b"key").await, Some((1, b"Y".to_vec())));
    assert_eq!(
        replica.learner.engine_get(b"next").await,
        Some((2, b"Z".to_vec()))
    );
    let late = entry(1, replica.current_term_snapshot(), b"key", b"X");
    assert_eq!(replica.on_accept(&late).await, PxAcceptReply::Decided { slot: 1 });
}

async fn elect_and_check(replicas: [PxLocalReplica; 3], peer_coverage: u64) {
    let ports = std::array::from_fn(|_| net_lock::unique_port());
    let mut stores = Vec::new();
    for replica in replicas {
        assert_eq!(
            replica.contiguous_applied(),
            if replica.id == 1 { 0 } else { peer_coverage }
        );
        assert_eq!(replica.accepted_log_tip(), (2, 2));
        stores.push(serve(replica, &ports).await);
    }
    let group = stores[0].get_group(1).unwrap();
    assert_eq!(group.local_replica().accepted_log_tip(), (2, 2));
    let (won, release) = group.set_election_gate_for_tests(ElectionGatePoint::BeforeLeader);
    group.start_election_loop().await;
    tokio::time::timeout(LIMIT, won)
        .await
        .expect("candidate wins actual votes")
        .unwrap();
    assert_gap(group.local_replica()).await;
    assert!(!group.leader_read_ready());
    assert!(stores[1..]
        .iter()
        .any(|s| s.get_group(1).unwrap().local_replica().voted_for() == Some(1)));
    release.send(()).unwrap();
    wait_until(|| group.leader_read_ready()).await;
    assert!(group.local_replica().is_leader());
    for store in &stores {
        let group = store.get_group(1).unwrap();
        group.start_resolve_driver().await;
        wait_until(|| group.local_replica().contiguous_applied() == 2).await;
        assert_chosen(group.local_replica()).await;
    }
    for store in stores {
        store.shutdown(LIMIT).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lagging_candidate_recovers_after_its_voters_restart() {
    let _network = net_lock::lock().await;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("restart-quorum");
    let devices = std::array::from_fn(|_| MemBlockDevice::new());
    let [candidate, second, third] = seed(root.path(), &devices).await;
    checkpoint_chosen(&second).await;
    checkpoint_chosen(&third).await;
    drop((second, third));
    let second = open(root.path(), &devices[1], 2).await;
    let third = open(root.path(), &devices[2], 3).await;
    elect_and_check([candidate, second, third], 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_cold_voters_recover_only_the_chosen_value() {
    use tokio::io::{AsyncBufReadExt, BufReader};
    const DIR: &str = "CROWDB_TEST_QUORUM_CRASH_DIR";
    const ID: &str = "CROWDB_TEST_QUORUM_CRASH_ID";
    const READY: &str = "durable accepts before apply";
    if let Some(root) = std::env::var_os(DIR) {
        let id = std::env::var(ID).unwrap().parse().unwrap();
        let replica = open_file(Path::new(&root), id).await;
        accept_initial(&replica).await;
        assert_gap(&replica).await;
        println!("{READY}");
        // The parent kills this process without closing the journal or Tree.
        std::future::pending::<()>().await;
        return;
    }
    let _network = net_lock::lock().await;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("crash-quorum");
    let mut children = Vec::new();
    for id in 1..=3 {
        let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "restart_quorum::three_cold_voters_recover_only_the_chosen_value",
                "--nocapture",
            ])
            .env(DIR, root.path())
            .env(ID, id.to_string())
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
        tokio::time::timeout(LIMIT, async {
            loop {
                let line = output
                    .next_line()
                    .await
                    .unwrap()
                    .expect("voter exited before its durable accepts");
                if line == READY {
                    break;
                }
            }
        })
        .await
        .expect("voter acknowledges its durable accepts");
        children.push(child);
    }
    for child in &mut children {
        child.start_kill().unwrap();
    }
    for mut child in children {
        assert!(!child.wait().await.unwrap().success());
    }
    let first = open_file(root.path(), 1).await;
    let second = open_file(root.path(), 2).await;
    let third = open_file(root.path(), 3).await;
    elect_and_check([first, second, third], 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follower_resolves_its_gap_when_only_a_fellow_voter_returns() {
    let _network = net_lock::lock().await;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("resolve-offline-leader");
    let devices = std::array::from_fn(|_| MemBlockDevice::new());
    let ports = std::array::from_fn(|_| net_lock::unique_port());
    let [first, old_leader, third] = seed(root.path(), &devices).await;
    drop(old_leader);
    checkpoint_chosen(&third).await;
    drop(third);
    first.set_believed_leader(2);
    let registry = Arc::new(Mutex::new(MetricsRegistry::new()));
    first.set_metrics_registry(&registry, 1, 1);
    let rounds = registry
        .lock()
        .unwrap()
        .register_counter("s.1.g.1.paxos.resolve.rounds.c");
    let store = serve(first, &ports).await;
    let group = store.get_group(1).unwrap();
    let replica = group.local_replica();
    let writes = devices[0].write_count();
    // A notice for the higher slot wakes catch-up across the hole.
    assert!(replica.on_chosen_notice(2, entry(2, 2, b"next", b"Z").number()));
    group.start_resolve_driver().await;
    wait_until(|| rounds.snapshot().total > 0).await;
    assert_gap(replica).await;
    let returning = open(root.path(), &devices[2], 3).await;
    let started = std::time::Instant::now();
    let surviving = serve(returning, &ports).await;
    wait_until(|| replica.contiguous_applied() == 2).await;
    assert_chosen(replica).await;
    eprintln!(
        "voter return through apply: {:?}, {} resolve rounds including the outage",
        started.elapsed(),
        rounds.snapshot().total
    );
    assert_eq!(replica.accepted_at(1).await, Some(entry(1, 1, b"key", b"X")));
    assert_eq!(devices[0].write_count(), writes);
    for member in [store, surviving] {
        member.shutdown(LIMIT).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn journal_scan_after_three_checkpoints_returns_chosen_history_or_a_gap() {
    let _network = net_lock::lock().await;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("scan-three-checkpoints");
    let devices = std::array::from_fn(|_| MemBlockDevice::new());
    let ports = std::array::from_fn(|_| net_lock::unique_port());
    let replicas = seed(root.path(), &devices).await;
    for replica in &replicas {
        checkpoint_chosen(replica).await;
    }
    drop(replicas);
    let mut stores = Vec::new();
    for (idx, device) in devices.iter().enumerate() {
        let replica = open(root.path(), device, idx as u64 + 1).await;
        assert_eq!(replica.contiguous_applied(), 2);
        assert_eq!(replica.acceptor.retained_slots(), 1);
        stores.push(serve(replica, &ports).await);
    }
    let first = stores.remove(0);
    let group = first.get_group(1).unwrap();
    let replica = group.local_replica();
    assert_eq!(replica.accepted_at(1).await, Some(entry(1, 1, b"key", b"X")));
    let scan = || first.kv_journal_scan(1, 1, 0, b"", 0, ReadMode::MinSlot as i32, 1, 1);
    let reply = scan().await;
    assert!(reply.ok, "{reply:?}");
    let ops: Vec<_> = reply.ops.iter().map(|op| (op.slot, op.value.as_ref())).collect();
    assert_eq!(ops, [(1, b"Y".as_slice()), (2, b"Z")]);
    assert_eq!(replica.acceptor.retained_slots(), 1);
    for store in stores {
        store.shutdown(LIMIT).await;
    }
    let reply = scan().await;
    assert_eq!(
        reply.error_code,
        KvErrorCode::KvErrorJournalScanGcGap as i32,
        "{reply:?}"
    );
    assert!(!reply.ok && reply.ops.is_empty());
    assert_eq!(replica.acceptor.retained_slots(), 1);
    first.shutdown(LIMIT).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_fetch_respects_a_higher_promise_and_an_imported_snapshot() {
    let _network = net_lock::lock().await;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("resolve-after-snapshot");
    let devices = std::array::from_fn(|_| MemBlockDevice::new());
    let ports = std::array::from_fn(|_| net_lock::unique_port());
    let [first, second, third] = seed(root.path(), &devices).await;
    let chosen = entry(1, 2, b"key", b"Y");
    for replica in [&second, &third] {
        replica.learn_chosen(&chosen, &[]).await;
        replica.learn_chosen(&entry(2, 2, b"next", b"Z"), &[]).await;
    }
    let source = serve(second, &ports).await;
    let witness = serve(third, &ports).await;
    let store = serve(first, &ports).await;
    let group = store.get_group(1).unwrap();
    let (received, release) = group.hold_resolve_fetch_for_tests();
    let asking = group.clone();
    let resolve = tokio::spawn(async move { asking.resolve_range_for_tests(1, 1, 1).await });
    tokio::time::timeout(LIMIT, received).await.unwrap().unwrap();
    let replica = group.local_replica();
    assert_gap(replica).await;
    let ballot = PxBallot::new(4, 1);
    assert!(matches!(
        replica.on_prepare(1, ballot, 5).await,
        crowdb_paxos_kv::paxos::roles::PxPrepareReply::Promised { .. }
    ));
    assert_eq!(
        group
            .join_via_snapshot(&source.listen_addr().unwrap().to_string())
            .await
            .unwrap(),
        2
    );
    let writes = devices[0].write_count();
    release.send(()).unwrap();
    assert_eq!(
        tokio::time::timeout(LIMIT, resolve)
            .await
            .unwrap()
            .unwrap()
            .fetched,
        1
    );
    assert_eq!(replica.contiguous_applied(), 2);
    assert_eq!(group.staged_bytes_for_tests(), 0);
    assert_eq!(
        replica.promised_at(1).await,
        Some(crowdb_paxos_kv::paxos::roles::PxProposalNumber::new(5, ballot))
    );
    assert_eq!(devices[0].write_count(), writes);
    assert_chosen(replica).await;
    for member in [store, source, witness] {
        member.shutdown(LIMIT).await;
    }
}
