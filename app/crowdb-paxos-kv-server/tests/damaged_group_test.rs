// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A group whose journal is damaged does not start; the rest of the node does.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[cfg(target_os = "linux")]
#[path = "damaged_group/archive_crash.rs"]
mod archive_crash;
#[cfg(unix)]
#[path = "damaged_group/two_volumes.rs"]
mod two_volumes;
#[cfg(target_os = "linux")]
#[path = "damaged_group/wipe_crash.rs"]
mod wipe_crash;

use bytes::Bytes;
use crowdb_paxos_kv::cluster::group::{ProposeResult, PxGroup};
use crowdb_paxos_kv::cluster::node_config::NodeConfigStore;
use crowdb_paxos_kv::cluster::replica::{PxReplicaError, ReplicaClient, VoteRequestPayload};
use crowdb_paxos_kv::cluster::{
    PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole, PxRemoteReplica,
};
use crowdb_paxos_kv::common::config::{PaxosKvConfig, WalConfig};
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry};
use crowdb_paxos_kv::rpc::PxRpcTransport;
use crowdb_paxos_kv::wal::record::WALRecord;
use crowdb_paxos_kv::wal::replay::journal_damage;
use crowdb_paxos_kv::wal::{IoBackend, WalEngine};
use crowdb_paxos_kv_server::mgmt::{self, operation_registry::AppState};
use crowdb_paxos_kv_server::recovery::damaged::{replay_confirmed, replica_to_give_up, set_journal_aside};
use crowdb_paxos_kv_server::recovery::restore::{load_local_groups, LocalGroup};
use crowdb_paxos_kv_server::recovery::startup::{store_crowdb_tree_path, store_wal_root};
use crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry;
use crowdb_protocol::mgmt::{GroupCreationStatus, StatusLevel, TopologyResponse};
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};

fn config(root: &Path, wal_backend: &str) -> PaxosKvConfig {
    PaxosKvConfig {
        wal_root: root.join("wal"),
        config_root: root.join("conf"),
        data_root: root.join("data"),
        crowtree_store_kind: "mem-block".into(),
        wal_backend: wal_backend.into(),
        ..PaxosKvConfig::for_tests()
    }
}

/// Slots 1 to 3 of `group` accepted and sealed in segment 1 of store 0,
/// under the group entry of replica 7: a creation writes the entry before
/// the journal directory, and a restore reads the replica's identity there.
async fn journal(backend: &Arc<IoBackend>, config: &PaxosKvConfig, group: u64) {
    use crowdb_paxos_kv::cluster::group_config::{PxGroupConfig, PxGroupMember};
    let entry = PxGroupConfig {
        group_id: group,
        members: vec![PxGroupMember {
            replica_id: 7,
            endpoint: String::new(),
            voting: true,
        }],
        ..PxGroupConfig::default()
    };
    NodeConfigStore::new(&config.config_root)
        .save_group(0, &entry, 7)
        .await
        .unwrap();
    let wal_config = WalConfig::with_root(store_wal_root(&config.wal_root, 0));
    let wal = WalEngine::create(backend.clone(), wal_config, group)
        .await
        .unwrap();
    for slot in 1..=3 {
        let entry = PxLogEntry {
            slot,
            ballot: PxBallot::new(0, 1),
            term: 1,
            payload: Bytes::from(encode_put_payload(b"key", format!("value-{slot}").as_bytes())).into(),
        };
        wal.append(&WALRecord::from_accepted(group, &entry))
            .await
            .unwrap();
    }
    wal.seal_all().await.unwrap();
}

fn segment(config: &PaxosKvConfig, group: u64, segment: u64) -> PathBuf {
    store_wal_root(&config.wal_root, 0).join(format!("group{group}/seg-{segment:07}.ck"))
}

fn flip(path: &Path, offset: usize) {
    let mut bytes = std::fs::read(path).unwrap();
    bytes[offset] ^= 1;
    std::fs::write(path, bytes).unwrap();
}

fn pre_vote() -> VoteRequestPayload {
    VoteRequestPayload {
        term: 9,
        candidate_id: 9,
        accepted_log_tip_slot: u64::MAX,
        accepted_log_tip_term: u64::MAX,
        membership_epoch: 0,
    }
}

/// Group 1 of the node has a damaged journal, group 2 a healthy one. The
/// restore succeeds: group 2 runs, group 1 is listed as damaged, is reported
/// by the topology and answers no consensus request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_with_a_damaged_journal_is_set_aside_and_the_others_start() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-restore");
    let config = config(root.path(), "file");
    let backend = Arc::new(IoBackend::File);
    journal(&backend, &config, 1).await;
    journal(&backend, &config, 2).await;
    flip(&segment(&config, 1, 1), 40);

    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config));
    let groups = [1, 2].map(|group_id| LocalGroup {
        store_id: 0,
        group_id,
    });
    load_local_groups(&groups, &registry).await.unwrap();

    let store = registry.get_store(0).expect("the store starts");
    assert!(store.get_group(1).is_none());
    assert!(store.get_group(2).is_some());
    let damaged = registry.damaged_group(0, 1).expect("group 1 is damaged");
    assert_eq!(damaged.replica_id, 7);
    assert!(
        damaged.reason.starts_with("segment 1 has invalid regions"),
        "{}",
        damaged.reason
    );
    assert!(registry.damaged_group(0, 2).is_none());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let router = mgmt::router(AppState::new(Arc::clone(&registry)));
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let topology: TopologyResponse = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!("{origin}/topology"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    server.abort();
    let [status] = topology.stores.as_slice() else {
        panic!("one store: {topology:?}");
    };
    assert_eq!(status.status, StatusLevel::Degraded);
    assert_eq!(
        status
            .groups
            .iter()
            .map(|group| group.group_id)
            .collect::<Vec<_>>(),
        [2]
    );
    let [reported] = status.damaged_groups.as_slice() else {
        panic!("one damaged group: {status:?}");
    };
    assert_eq!((reported.group_id, reported.replica_id), (1, 7));
    assert_eq!(reported.reason, damaged.reason);
    assert_eq!(reported.detected_unix_ms, damaged.detected_unix_ms);
    assert!(status
        .messages
        .iter()
        .any(|message| message.starts_with("group#1: journal damaged")));

    // The damaged group does not exist for a member that asks for its vote.
    let remote = PxRemoteReplica::new(7, store.listen_addr().unwrap().to_string());
    remote.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
    let refused = remote.send_pre_vote(pre_vote(), 1).await;
    assert!(
        matches!(refused, Err(PxReplicaError::GroupNotFound(_))),
        "{refused:?}"
    );
    assert!(remote.send_pre_vote(pre_vote(), 2).await.is_ok());
    store.shutdown(Duration::from_secs(2)).await;
}

/// A missing seal index can be rebuilt from healthy frames without removing
/// the replica or discarding any accepted value.
#[tokio::test]
async fn a_repairable_seal_index_keeps_its_voting_identity_and_records() {
    use crowdb_paxos_kv::wal::scan::{repair_group, RepairMode};
    use crowdb_paxos_kv::wal::segment_meta::SEGMENT_META_FILE;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("repairable-group-index");
    let config = config(root.path(), "file");
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
    journal(&registry.wal_backend, &config, 1).await;
    let disk = store_wal_root(&config.wal_root, 0);
    let metadata = disk.join("group1").join(SEGMENT_META_FILE);
    let segment = segment(&config, 1, 1);
    let before = std::fs::read(&segment).unwrap();
    std::fs::remove_file(&metadata).unwrap();
    let repaired = repair_group(&registry.wal_backend, &[disk], 1, RepairMode::Partial)
        .await
        .unwrap();
    assert!(repaired.entries_written > 0);
    assert!(metadata.is_file());
    assert_eq!(std::fs::read(&segment).unwrap(), before);
    load_local_groups(
        &[LocalGroup {
            store_id: 0,
            group_id: 1,
        }],
        &registry,
    )
    .await
    .unwrap();
    assert!(registry.damaged_group(0, 1).is_none());
    let store = registry.get_store(0).unwrap();
    let group = store.get_group(1).unwrap();
    assert_eq!(
        (group.local_replica().id, group.local_replica().voting),
        (7, true)
    );
    for slot in 1..=3 {
        let entry = group.local_replica().accepted_at(slot).await.unwrap();
        assert_eq!(
            entry.payload.to_bytes().as_ref(),
            encode_put_payload(b"key", format!("value-{slot}").as_bytes())
        );
    }
    store.shutdown(Duration::from_secs(2)).await;
}

/// A journal that cannot be read is not damaged: the restore fails as it
/// did before, and nothing is listed.
#[tokio::test]
async fn a_journal_that_cannot_be_read_fails_the_restore() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-read-error");
    let config = config(root.path(), "mem-block");
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
    journal(&registry.wal_backend, &config, 1).await;
    let IoBackend::MemBlock(device) = registry.wal_backend.as_ref() else {
        panic!("the registry uses the in-memory device");
    };
    device.controller().inject_io_error(true);

    let error = load_local_groups(
        &[LocalGroup {
            store_id: 0,
            group_id: 1,
        }],
        &registry,
    )
    .await
    .expect_err("a read error fails the restore");
    assert!(error.contains("failed to load store 0 group 1"), "{error}");
    assert!(registry.damaged_group(0, 1).is_none());
    assert!(registry.get_store(0).is_none());
}

/// Damage is believed only when every reading reports the same one. A
/// journal that reads valid again is replayed; one that reads damaged in
/// another way is unreadable, not damaged.
#[tokio::test]
async fn damage_is_confirmed_by_reading_the_journal_again() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-confirm");
    let config = config(root.path(), "file");
    let backend = Arc::new(IoBackend::File);
    let disks = [store_wal_root(&config.wal_root, 0)];
    journal(&backend, &config, 1).await;
    // A second sealed segment, so that damage can move.
    let wal_config = WalConfig::with_root(disks[0].clone());
    let replay = crowdb_paxos_kv::wal::replay::replay_group(&backend, &disks, 1)
        .await
        .unwrap();
    let wal =
        WalEngine::create_with_next_segment_id(backend.clone(), wal_config, 1, replay.max_segment_id + 1)
            .await
            .unwrap();
    let entry = PxLogEntry {
        slot: 4,
        ballot: PxBallot::new(0, 1),
        term: 1,
        payload: Bytes::from_static(b"value-4").into(),
    };
    let second = wal
        .append(&WALRecord::from_accepted(1, &entry))
        .await
        .unwrap()
        .segment_id;
    wal.seal_all().await.unwrap();
    drop(wal);
    let (first, second) = (segment(&config, 1, 1), segment(&config, 1, second));
    let healthy = std::fs::read(&first).unwrap();

    // Damaged every time.
    flip(&first, 40);
    let started = std::time::Instant::now();
    let error = replay_confirmed(&backend, &disks, 1, 0).await.unwrap_err();
    assert!(journal_damage(&error).is_some(), "{error}");
    assert!(started.elapsed() >= Duration::from_millis(1000));

    // Valid on the second reading.
    let restore = {
        let (first, healthy) = (first.clone(), healthy.clone());
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(250)).await;
            std::fs::write(first, healthy).unwrap();
        })
    };
    let replay = replay_confirmed(&backend, &disks, 1, 0).await.unwrap();
    restore.await.unwrap();
    assert_eq!(replay.records.len(), 4);

    // Damaged in another way on the second reading.
    flip(&first, 40);
    let change = {
        let second = second.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(250)).await;
            flip(&second, 40);
        })
    };
    let error = replay_confirmed(&backend, &disks, 1, 0).await.unwrap_err();
    change.await.unwrap();
    assert!(journal_damage(&error).is_none(), "{error}");
    assert!(
        error.to_string().contains("reads differently each time"),
        "{error}"
    );
}

fn encode_put_payload(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&1u16.to_le_bytes());
    buf.push(0);
    buf.extend_from_slice(&u32::try_from(key.len()).unwrap().to_le_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(&u32::try_from(value.len()).unwrap().to_le_bytes());
    buf.extend_from_slice(value);
    buf
}

/// A node's management API over `registry`.
struct Management {
    origin: String,
    server: tokio::task::JoinHandle<()>,
}

impl Management {
    async fn start(registry: &Arc<PaxosKvStoreRegistry>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let router = mgmt::router(AppState::new(Arc::clone(registry)));
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { origin, server }
    }

    async fn request(&self, method: Method, path: &str, body: Option<&Value>) -> (StatusCode, String) {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()
            .unwrap();
        let mut request = client.request(method, format!("{}{path}", self.origin));
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.unwrap();
        (response.status(), response.text().await.unwrap())
    }
}

impl Drop for Management {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// The directories the journal of group 1 was renamed to.
fn set_aside(config: &PaxosKvConfig) -> Vec<PathBuf> {
    std::fs::read_dir(store_wal_root(&config.wal_root, 0))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("group1.damaged-r7-")
        })
        .collect()
}

/// A node restored with a damaged group 1 (replica 7) and a healthy group 2.
async fn node_with_a_damaged_group(root: &Path) -> (PaxosKvConfig, Arc<PaxosKvStoreRegistry>) {
    let config = config(root, "file");
    let backend = Arc::new(IoBackend::File);
    journal(&backend, &config, 1).await;
    journal(&backend, &config, 2).await;
    flip(&segment(&config, 1, 1), 40);
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
    let groups = [1, 2].map(|group_id| LocalGroup {
        store_id: 0,
        group_id,
    });
    load_local_groups(&groups, &registry).await.unwrap();
    assert!(registry.damaged_group(0, 1).is_some());
    (config, registry)
}

/// Deleting a damaged group keeps its journal under another name, removes
/// its Tree and the node's record of it. The node restarts without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleting_a_damaged_group_keeps_its_journal_under_another_name() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-delete");
    let (config, registry) = node_with_a_damaged_group(root.path()).await;
    let management = Management::start(&registry).await;
    let tree = store_crowdb_tree_path(&config.data_root, 0, 1);
    assert!(tree.exists());
    let damaged_segment = std::fs::read(segment(&config, 1, 1)).unwrap();

    let (status, body) = management
        .request(Method::DELETE, "/stores/0/groups/1", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    assert!(registry.damaged_group(0, 1).is_none());
    assert!(!segment(&config, 1, 1).parent().unwrap().exists());
    let [aside] = set_aside(&config).try_into().expect("one journal set aside");
    assert_eq!(
        std::fs::read(aside.join("seg-0000001.ck")).unwrap(),
        damaged_segment
    );
    assert!(!tree.exists());
    let node = NodeConfigStore::new(&config.config_root).load().await.unwrap();
    assert!(node.group(0, 1).is_none());
    assert!(node.group(0, 2).is_some());
    let (status, _) = management
        .request(Method::DELETE, "/stores/0/groups/1", None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // The next start finds group 2 only.
    registry
        .get_store(0)
        .unwrap()
        .shutdown(Duration::from_secs(2))
        .await;
    drop(management);
    let found = crowdb_paxos_kv_server::recovery::restore::scan_local_groups(&config.wal_root)
        .await
        .unwrap();
    assert_eq!(
        found,
        [LocalGroup {
            store_id: 0,
            group_id: 2
        }]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn giving_up_a_damaged_replica_forgets_it_before_deleting_the_tree() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-delete-order");
    let (config, registry) = node_with_a_damaged_group(root.path()).await;
    let management = Management::start(&registry).await;
    let tree = store_crowdb_tree_path(&config.data_root, 0, 1);
    let held = root.path().join("held-tree");
    std::fs::rename(&tree, &held).unwrap();
    std::fs::write(&tree, b"not a directory").unwrap();
    let (status, body) = management
        .request(Method::DELETE, "/stores/0/groups/1", None)
        .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{body}");
    assert!(body.contains("failed to delete engine dir"), "{body}");
    let node = NodeConfigStore::new(&config.config_root).load().await.unwrap();
    assert!(node.group(0, 1).is_none());
    assert!(node.group(0, 2).is_some());
    assert_eq!(set_aside(&config).len(), 1);
    registry
        .get_store(0)
        .unwrap()
        .shutdown(Duration::from_secs(2))
        .await;
}

/// A member of group 1 that holds one value, to join from.
async fn source_member() -> Arc<PxKvStore> {
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.add_group(PxGroup::new(
        1,
        PxLocalReplica::new(1, PxLocalReplicaRole::Leader),
    ));
    store.start().await.unwrap();
    let group = store.get_group(1).unwrap();
    let result = group
        .propose(encode_put_payload(b"key", b"from-the-group"), None, None)
        .await;
    assert!(matches!(result, ProposeResult::Chosen { .. }), "{result:?}");
    store
}

/// The node joins the damaged group again under another replica id. The
/// replica that lost its journal cannot: it is refused. The damaged journal
/// is kept under another name, and the node restarts as the new replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_group_is_joined_again_under_another_replica_id() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-join");
    let (config, registry) = node_with_a_damaged_group(root.path()).await;
    let management = Management::start(&registry).await;
    let source = source_member().await;
    let join = |replica_id: u64| json!({"replica_id": replica_id, "peer_endpoint": source.listen_addr().unwrap().to_string()});

    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join(7)))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(registry.damaged_group(0, 1).is_some());
    assert!(set_aside(&config).is_empty());

    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join(8)))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert!(registry.damaged_group(0, 1).is_none());
    assert_eq!(set_aside(&config).len(), 1);
    let store = registry.get_store(0).unwrap();
    let group = store.get_group(1).expect("the group runs again");
    assert_eq!(group.local_replica().id, 8);
    assert_eq!(
        group
            .local_replica()
            .learner
            .engine_get(b"key")
            .await
            .map(|(_, value)| value),
        Some(b"from-the-group".to_vec())
    );
    // What it imported is durable when the join returns: the membership
    // change that adds it counts the slots its Tree holds durably.
    let applied = group.local_replica().contiguous_applied();
    assert!(applied > 0);
    assert_eq!(group.local_replica().learner.engine().resume_from_slot(), applied);
    assert_eq!(
        group.local_replica().wal().map(|wal| wal.snapshot_slot()),
        Some(applied)
    );
    // Nothing of the lost identity came along: the acceptor is empty.
    assert_eq!(group.local_replica().acceptor.retained_slots(), 0);
    let node = NodeConfigStore::new(&config.config_root).load().await.unwrap();
    assert_eq!(node.group(0, 1).map(|entry| entry.replica_id), Some(8));

    // A restart restores the new replica, whatever the command line says.
    // The shutdown does not complete while group 2 has chosen slots it has
    // not applied, and the store goes on serving. The restarted store
    // listens on the port the join persisted: close the listeners as the
    // exit of the process would.
    store.shutdown(Duration::from_secs(5)).await;
    store.stop();
    store.join().await;
    source.shutdown(Duration::from_secs(2)).await;
    drop(management);
    let restarted = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
    let groups = [1, 2].map(|group_id| LocalGroup {
        store_id: 0,
        group_id,
    });
    load_local_groups(&groups, &restarted).await.unwrap();
    assert!(restarted.damaged_group(0, 1).is_none());
    let store = restarted.get_store(0).unwrap();
    assert_eq!(store.get_group(1).unwrap().local_replica().id, 8);
    store.shutdown(Duration::from_secs(2)).await;
}

/// The node's creation ownership of the group follows the new replica id;
/// without that the restore would refuse the group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_creation_ownership_follows_the_replacing_replica() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-ownership");
    let config = config(root.path(), "file");
    let ownership = config.config_root.join("group-creation-0-1.json");
    let read =
        || -> GroupCreationStatus { serde_json::from_slice(&std::fs::read(&ownership).unwrap()).unwrap() };

    // The group is created through the management API with a deployment
    // identity, journals two values and stops.
    {
        let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
        let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
        store.start().await.unwrap();
        registry.add_store(0, &store);
        let management = Management::start(&registry).await;
        let create = json!({"group_id":1,"replica_id":7,"initial_role":"leader","start_election":false,
            "deployment":{"cluster_id":uuid::Uuid::new_v4().to_string(),"operation_id":uuid::Uuid::new_v4().to_string()}});
        let (status, body) = management
            .request(Method::POST, "/stores/0/groups", Some(&create))
            .await;
        assert!(status.is_success(), "{status}: {body}");
        let group = store.get_group(1).unwrap();
        for value in [b"one", b"two"] {
            let result = group.propose(encode_put_payload(b"key", value), None, None).await;
            assert!(matches!(result, ProposeResult::Chosen { .. }), "{result:?}");
        }
        store.shutdown(Duration::from_secs(5)).await;
    }
    assert_eq!(read().replica_id, 7);
    let deployment = read().deployment;
    assert!(deployment.is_some());

    // The first record is damaged and a valid one follows it.
    flip(&segment(&config, 1, 1), 40);
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
    load_local_groups(
        &[LocalGroup {
            store_id: 0,
            group_id: 1,
        }],
        &registry,
    )
    .await
    .unwrap();
    assert_eq!(
        registry.damaged_group(0, 1).map(|group| group.replica_id),
        Some(7)
    );

    let management = Management::start(&registry).await;
    let source = source_member().await;
    let join = json!({"replica_id": 8, "peer_endpoint": source.listen_addr().unwrap().to_string()});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let owner = read();
    assert_eq!((owner.replica_id, owner.retired), (8, false));
    assert_eq!(owner.deployment, deployment);
    registry
        .get_store(0)
        .unwrap()
        .shutdown(Duration::from_secs(5))
        .await;
    source.shutdown(Duration::from_secs(2)).await;
}

/// A crash after the journal was renamed leaves the node recording a
/// replica whose journal is set aside. That replica is still given up; a
/// replica the node records without a journal of its own is not.
#[tokio::test]
async fn a_replica_whose_journal_was_set_aside_is_given_up_after_a_crash() {
    archive_across_restart("file").await;
}

#[tokio::test]
async fn block_device_archive_survives_restart_without_affecting_a_sibling() {
    archive_across_restart("block-device").await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn uring_archive_survives_restart_without_affecting_a_sibling() {
    if let Err(error) = IoBackend::uring() {
        eprintln!("io_uring unavailable: {error}");
        return;
    }
    archive_across_restart("uring").await;
}

#[cfg(unix)]
#[tokio::test]
async fn an_unreadable_archive_parent_does_not_authorize_giving_up_the_replica() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("archive-parent");
    std::fs::write(store_wal_root(root.path(), 0), b"not a directory").unwrap();
    let error = set_journal_aside(&IoBackend::File, root.path(), 0, 1, 7)
        .await
        .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::NotADirectory);
}

async fn archive_across_restart(wal_backend: &str) {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-crash");
    let config = config(root.path(), wal_backend);
    let registry = Arc::new(PaxosKvStoreRegistry::try_with_config(config.clone()).unwrap());
    let backend = registry.wal_backend.clone();
    for group in [1, 2] {
        journal(&backend, &config, group).await;
    }
    flip(&segment(&config, 1, 1), 40);
    let damaged_bytes = std::fs::read(segment(&config, 1, 1)).unwrap();
    let sibling = std::fs::read(segment(&config, 2, 1)).unwrap();
    let node = NodeConfigStore::new(&config.config_root);
    let members = |replica_id| crowdb_paxos_kv::cluster::PxGroupConfig {
        group_id: 1,
        members: vec![crowdb_paxos_kv::cluster::PxGroupMember {
            replica_id,
            endpoint: String::new(),
            voting: true,
        }],
        ..Default::default()
    };
    node.save_group(0, &members(7), 7).await.unwrap();
    // The journal is in place: nothing to give up.
    assert_eq!(replica_to_give_up(&registry, 0, 1).await.unwrap(), None);

    let aside = set_journal_aside(&backend, &config.wal_root, 0, 1, 7)
        .await
        .unwrap()
        .expect("the journal is renamed");
    drop(backend);
    drop(registry);
    let registry = PaxosKvStoreRegistry::try_with_config(config.clone()).unwrap();
    let backend = &registry.wal_backend;
    assert_eq!(
        std::fs::read(aside.join("seg-0000001.ck")).unwrap(),
        damaged_bytes
    );
    assert_eq!(std::fs::read(segment(&config, 2, 1)).unwrap(), sibling);
    let history =
        crowdb_paxos_kv::wal::replay::replay_group(backend, &[store_wal_root(&config.wal_root, 0)], 2)
            .await
            .unwrap();
    assert_eq!(
        history
            .records
            .iter()
            .filter_map(WALRecord::to_log_entry)
            .map(|e| e.slot)
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(set_aside(&config), [aside]);
    assert_eq!(replica_to_give_up(&registry, 0, 1).await.unwrap(), Some(7));
    // Nothing is left to rename the second time.
    assert_eq!(
        set_journal_aside(backend, &config.wal_root, 0, 1, 7)
            .await
            .unwrap(),
        None
    );

    // Replica 8 took the group over and has not written a journal yet.
    node.remove_group(0, 1).await.unwrap();
    node.save_group(0, &members(8), 8).await.unwrap();
    assert_eq!(replica_to_give_up(&registry, 0, 1).await.unwrap(), None);
}

/// A node whose group 1 (replica 7) holds `key = local` durably in its Tree
/// at slot 2 and then finds its journal damaged.
async fn node_with_a_durable_tree(root: &Path) -> (PaxosKvConfig, Arc<PaxosKvStoreRegistry>) {
    let (config, registry, _) = node_with_durable_roots(root, false, b"local").await;
    (config, registry)
}

/// As [`node_with_a_durable_tree`], with `local` as the value of slot 2.
/// With `a_root_per_slot` the Tree keeps two roots: `key = first` at slot 1
/// and `key = local` at slot 2; the bytes of the Tree after the first of
/// them are returned.
async fn node_with_durable_roots(
    root: &Path,
    a_root_per_slot: bool,
    local: &[u8],
) -> (PaxosKvConfig, Arc<PaxosKvStoreRegistry>, Vec<u8>) {
    let config = PaxosKvConfig {
        crowtree_store_kind: "block".into(),
        ..config(root, "file")
    };
    let after_first_root = write_durable_roots(&config, a_root_per_slot, local).await;
    flip(&segment(&config, 1, 1), 40);
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
    let groups = [LocalGroup {
        store_id: 0,
        group_id: 1,
    }];
    load_local_groups(&groups, &registry).await.unwrap();
    assert!(registry.damaged_group(0, 1).is_some());
    (config, registry, after_first_root)
}

async fn write_durable_roots(config: &PaxosKvConfig, a_root_per_slot: bool, local: &[u8]) -> Vec<u8> {
    let mut after_first_root = Vec::new();
    {
        let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
        let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
        store.start().await.unwrap();
        registry.add_store(0, &store);
        let management = Management::start(&registry).await;
        let create = json!({"group_id":1,"replica_id":7,"initial_role":"leader","start_election":false});
        let (status, body) = management
            .request(Method::POST, "/stores/0/groups", Some(&create))
            .await;
        assert!(status.is_success(), "{status}: {body}");
        let group = store.get_group(1).unwrap();
        for (slot, value) in [(1, &b"first"[..]), (2, local)] {
            let result = group.propose(encode_put_payload(b"key", value), None, None).await;
            assert!(matches!(result, ProposeResult::Chosen { .. }), "{result:?}");
            if !a_root_per_slot && slot == 1 {
                continue;
            }
            let report = crowdb_paxos_kv::kv::checkpoint_engine(group.local_replica().learner.engine_arc())
                .await
                .unwrap();
            assert!(
                report.durable_committed && report.durable_coverage == slot,
                "{report:?}"
            );
            if slot == 1 {
                let [(file, _)] = tree_files(config).try_into().expect("the Tree is one file");
                after_first_root = std::fs::read(file).unwrap();
            }
        }
        store.shutdown(Duration::from_secs(5)).await;
    }
    // The fixture has released its ephemeral listener. Its next simulated
    // node can bind a fresh port while other tests are running.
    let node = NodeConfigStore::new(&config.config_root);
    let mut membership = node.load_group(0, 1).await.unwrap().unwrap();
    let [local_member] = membership.members.as_mut_slice() else {
        panic!("expected a single-member fixture");
    };
    local_member.endpoint.clear();
    let id = local_member.replica_id;
    node.save_group(0, &membership, id).await.unwrap();
    after_first_root
}

async fn value_of(group: &PxGroup) -> Option<Vec<u8>> {
    group
        .local_replica()
        .learner
        .engine_get(b"key")
        .await
        .map(|(_, value)| value)
}

async fn assert_applied_value(group: &PxGroup, slot: u64, value: &[u8]) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while group.local_replica().contiguous_applied() < slot {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("replica applies the retained journal suffix");
    assert_eq!(value_of(group).await.as_deref(), Some(value));
}

/// The Tree of the lost replica holds chosen values only. While the source
/// member still holds the history after the Tree's coverage, the replacing
/// replica starts from the Tree and imports no snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_replacing_replica_starts_from_the_local_tree_when_the_source_holds_what_follows() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-reuse");
    let (config, registry) = node_with_a_durable_tree(root.path()).await;
    let management = Management::start(&registry).await;
    let source = source_member().await;
    // The Tree ends at slot 2, which is where the members' epoch begins to
    // judge: a boundary of 2 leaves nothing below the Tree to decide.
    let join = json!({"replica_id": 8, "peer_endpoint": source.listen_addr().unwrap().to_string(),
        "membership_boundary_slot": 2});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let start: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(start["start"], "local_tree");
    assert_eq!(start["start_slot"], 2);

    let store = registry.get_store(0).unwrap();
    let group = store.get_group(1).unwrap();
    assert_eq!(group.local_replica().id, 8);
    // The local value, not the source's: nothing was imported.
    assert_eq!(value_of(&group).await, Some(b"local".to_vec()));
    assert_eq!(group.local_replica().contiguous_applied(), 2);
    assert_eq!(group.local_replica().learner.engine().resume_from_slot(), 2);
    assert_eq!(
        group.local_replica().wal().map(|wal| wal.snapshot_slot()),
        Some(2)
    );
    assert_eq!(group.local_replica().acceptor.retained_slots(), 0);
    assert_eq!(set_aside(&config).len(), 1);
    store.shutdown(Duration::from_secs(5)).await;
    source.shutdown(Duration::from_secs(2)).await;
}

/// A source that reclaimed the history after the Tree's coverage cannot
/// bring the replica up from there: the Tree is discarded and a snapshot is
/// imported.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_replacing_replica_imports_a_snapshot_when_the_source_reclaimed_what_follows() {
    use crowdb_paxos_kv::paxos::roles::Acceptor;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-reimport");
    let (_config, registry) = node_with_a_durable_tree(root.path()).await;
    let management = Management::start(&registry).await;
    let source = source_member().await;
    // The source no longer answers for slots below 10.
    source.get_group(1).unwrap().local_replica().acceptor.trim(10);
    let join = json!({"replica_id": 8, "peer_endpoint": source.listen_addr().unwrap().to_string()});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let store = registry.get_store(0).unwrap();
    let group = store.get_group(1).unwrap();
    assert_eq!(group.local_replica().id, 8);
    assert_eq!(value_of(&group).await, Some(b"from-the-group".to_vec()));
    assert_eq!(group.local_replica().contiguous_applied(), 1);
    store.shutdown(Duration::from_secs(5)).await;
    source.shutdown(Duration::from_secs(2)).await;
}

/// Every file of the Tree of group 1, with its length.
fn tree_files(config: &PaxosKvConfig) -> Vec<(PathBuf, u64)> {
    fn walk(dir: &Path, files: &mut Vec<(PathBuf, u64)>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if path.is_dir() {
                walk(&path, files);
            } else {
                files.push((path, entry.metadata().unwrap().len()));
            }
        }
    }
    let mut files = Vec::new();
    walk(&store_crowdb_tree_path(&config.data_root, 0, 1), &mut files);
    files.sort();
    files
}

/// A Tree none of whose roots passes its open validation cannot be started
/// from: the replacing replica discards it and imports a snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_replacing_replica_imports_a_snapshot_when_the_local_tree_does_not_open() {
    use crowdb_paxos_kv_server::recovery::startup::create_group_with_wal;
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-tree-lost");
    let (config, registry) = node_with_a_durable_tree(root.path()).await;
    // The two commit record slots at the start are kept; every block after
    // them, the root catalog and the pages among them, is damaged.
    let files = tree_files(&config);
    assert!(!files.is_empty());
    for (path, len) in &files {
        let mut bytes = std::fs::read(path).unwrap();
        for block in (8192..usize::try_from(*len).unwrap()).step_by(4096) {
            bytes[block + 64] ^= 1;
        }
        std::fs::write(path, bytes).unwrap();
    }
    // The Tree is opened before the journal is read: this is the Tree's
    // failure, not the journal's.
    let Err(unopened) = create_group_with_wal(
        0,
        1,
        7,
        PxLocalReplicaRole::Follower,
        &config,
        registry.wal_backend.clone(),
        registry.crowtree_store_kind,
    )
    .await
    else {
        panic!("the damaged Tree opened");
    };
    assert!(journal_damage(&unopened).is_none(), "{unopened}");

    let management = Management::start(&registry).await;
    let source = source_member().await;
    let join = json!({"replica_id": 8, "peer_endpoint": source.listen_addr().unwrap().to_string()});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    let store = registry.get_store(0).unwrap();
    let group = store.get_group(1).unwrap();
    assert_eq!(group.local_replica().id, 8);
    assert_eq!(value_of(&group).await, Some(b"from-the-group".to_vec()));
    assert_eq!(group.local_replica().contiguous_applied(), 1);
    assert_eq!(group.local_replica().acceptor.retained_slots(), 0);
    assert_eq!(set_aside(&config).len(), 1);
    store.shutdown(Duration::from_secs(5)).await;
    source.shutdown(Duration::from_secs(2)).await;
}

/// A new WAL identity on a shared interval can replace a damaged native Tree
/// from a peer snapshot. The archived journal stays addressable.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shared_interval_imports_a_peer_snapshot_after_both_tree_roots_lose_their_pages(
) -> Result<(), Box<dyn std::error::Error>> {
    use crowdb_common::local_disk::{open_local_disk, LocalStore::Tree, LocalVolume};
    use crowdb_paxos_kv::{common::config::LocalIntervalConfig, wal::local_host::format_empty_intervals};
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("shared-tree-lost");
    let mut cfg = config(tmp.path(), "local-volume");
    cfg.crowtree_store_kind = "block".into();
    cfg.node.wal_backend = cfg.wal_backend.clone();
    cfg.wal.wal_segment_size = 65536;
    let path = tmp.path().join("image");
    let limit = 16 * 1024 * 1024;
    std::fs::File::create(&path)?.set_len(limit)?;
    cfg.node.local_intervals.push(LocalIntervalConfig {
        path: path.clone(),
        start: 4096,
        end: limit - 4096,
        alignment: 4096,
        uuid: [71; 16],
        block_bytes: 16384,
    });
    format_empty_intervals(&cfg.node.local_intervals)?;
    write_durable_roots(&cfg, false, b"previous").await;
    {
        let interval = 4096..limit - 4096;
        let volumes = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match open_local_disk(&path, std::slice::from_ref(&interval), 4096, true) {
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => tokio::task::yield_now().await,
                    result => break result,
                }
            }
        })
        .await??;
        let v = LocalVolume::open(volumes.into_iter().next().unwrap())?;
        let owner = v
            .instances(Tree)
            .find(|(id, archived)| id.replica == 7 && !archived)
            .unwrap()
            .0;
        let zeros = [0; 4096];
        for (key, _) in v.bindings(Tree, owner)? {
            let block = v.binding(Tree, owner, key)?;
            let start = if key == 0 { 8192 } else { 0 };
            for offset in (start..v.block_size()).step_by(4096) {
                block.write_at(offset, &zeros)?;
            }
            block.sync()?;
        }
    }
    let registry = Arc::new(PaxosKvStoreRegistry::try_with_config(cfg)?);
    load_local_groups(
        &[LocalGroup {
            store_id: 0,
            group_id: 1,
        }],
        &registry,
    )
    .await?;
    assert!(registry.damaged_group(0, 1).is_some());
    let management = Management::start(&registry).await;
    let source = source_member().await;
    let join = json!({"replica_id": 8, "peer_endpoint": source.listen_addr().unwrap().to_string()});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let store = registry.get_store(0).unwrap();
    let group = store.get_group(1).unwrap();
    assert_eq!(group.local_replica().id, 8);
    assert_eq!(value_of(&group).await.as_deref(), Some(&b"from-the-group"[..]));
    assert_eq!(group.local_replica().contiguous_applied(), 1);
    let IoBackend::LocalHost(host) = registry.wal_backend.as_ref() else {
        unreachable!()
    };
    assert!(host.archived(0, 1, 7)?);
    store.shutdown(Duration::from_secs(5)).await;
    source.shutdown(Duration::from_secs(2)).await;
    Ok(())
}

/// Damage one B-tree page that only the newest root of the Tree holds: a
/// page frame written after `before` was read. The previous root stays intact.
fn damage_a_page_of_the_newest_root(config: &PaxosKvConfig, before: &[u8]) {
    use crowdb_protocol::frame::{parse_header, FrameType};
    let [(file, _)] = tree_files(config).try_into().expect("the Tree is one file");
    let mut bytes = std::fs::read(&file).unwrap();
    let page = (8192..bytes.len())
        .step_by(4096)
        .find(|&at| {
            let block = &bytes[at..(at + 4096).min(bytes.len())];
            before.get(at..at + block.len()) != Some(block)
                && parse_header(block).is_ok_and(|header| header.frame_type == FrameType::BtreePage)
        })
        .expect("the newest root wrote a page of its own");
    bytes[page + 64] ^= 1;
    std::fs::write(file, bytes).unwrap();
}

/// Normal startup must report the damaged latest root before replaying the
/// journal. The explicit replacement join can then import the peer's snapshot.
async fn join_after_the_newest_root_is_lost(
    root: &Path,
    source: &Arc<PxKvStore>,
) -> (Arc<PaxosKvStoreRegistry>, Arc<PxGroup>) {
    let (config, registry, after_first_root) = node_with_durable_roots(root, true, b"local").await;
    damage_a_page_of_the_newest_root(&config, &after_first_root);
    let management = Management::start(&registry).await;
    let join = json!({"replica_id": 8, "peer_endpoint": source.listen_addr().unwrap().to_string()});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let start: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(start["start"], "snapshot", "{body}");
    assert_eq!(set_aside(&config).len(), 1);
    let group = registry.get_store(0).unwrap().get_group(1).unwrap();
    assert_eq!(group.local_replica().id, 8);
    (registry, group)
}

/// Even with a healthy root at the same coverage as the peer, the explicit
/// replacement join imports the peer's value when the latest root is damaged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacement_imports_the_peer_snapshot_even_when_an_older_local_root_matches_its_slot() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-fallback-reuse");
    let source = source_member().await;
    let (registry, group) = join_after_the_newest_root_is_lost(root.path(), &source).await;
    assert_eq!(value_of(&group).await, Some(b"from-the-group".to_vec()));
    assert_eq!(group.local_replica().contiguous_applied(), 1);
    assert_eq!(group.local_replica().learner.engine().resume_from_slot(), 1);
    registry
        .get_store(0)
        .unwrap()
        .shutdown(Duration::from_secs(5))
        .await;
    source.shutdown(Duration::from_secs(2)).await;
}

/// A newer peer snapshot establishes its own coverage and value after the
/// replacement join, even though an older local root is readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replacement_imports_the_latest_peer_snapshot_when_the_local_root_is_damaged() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-fallback-behind");
    let source = source_member().await;
    let later = source
        .get_group(1)
        .unwrap()
        .propose(encode_put_payload(b"key", b"from-the-group-later"), None, None)
        .await;
    assert!(matches!(later, ProposeResult::Chosen { .. }), "{later:?}");
    assert_eq!(
        source.get_group(1).unwrap().local_replica().contiguous_applied(),
        2
    );
    let (registry, group) = join_after_the_newest_root_is_lost(root.path(), &source).await;
    assert_eq!(value_of(&group).await, Some(b"from-the-group-later".to_vec()));
    assert_eq!(group.local_replica().contiguous_applied(), 2);
    assert_eq!(group.local_replica().learner.engine().resume_from_slot(), 2);
    registry
        .get_store(0)
        .unwrap()
        .shutdown(Duration::from_secs(5))
        .await;
    source.shutdown(Duration::from_secs(2)).await;
}

/// A Tree that ends below the boundary of the members' epoch is not used:
/// that epoch judges no slot at or below its boundary, so the replica could
/// not get the slots between the Tree and the boundary. A snapshot is
/// imported.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_replacing_replica_imports_a_snapshot_when_the_tree_ends_below_the_boundary() {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("damaged-group-below-boundary");
    let (_config, registry) = node_with_a_durable_tree(root.path()).await;
    let management = Management::start(&registry).await;
    let source = source_member().await;
    for _ in 0..2 {
        let more = source
            .get_group(1)
            .unwrap()
            .propose(encode_put_payload(b"key", b"from-the-group"), None, None)
            .await;
        assert!(matches!(more, ProposeResult::Chosen { .. }), "{more:?}");
    }
    // The Tree covers slot 2; the source holds everything after it.
    let join = json!({"replica_id": 8, "peer_endpoint": source.listen_addr().unwrap().to_string(),
        "membership_boundary_slot": 3});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let start: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(start["start"], "snapshot");
    assert_eq!(start["start_slot"], 3);

    let store = registry.get_store(0).unwrap();
    let group = store.get_group(1).unwrap();
    assert_eq!(value_of(&group).await, Some(b"from-the-group".to_vec()));
    assert_eq!(group.local_replica().contiguous_applied(), 3);
    store.shutdown(Duration::from_secs(5)).await;
    source.shutdown(Duration::from_secs(2)).await;
}

/// A member with a journal that leads group 1 and has decided `values`,
/// one slot each, under `key`.
async fn journaled_source(root: &Path, values: &[Vec<u8>]) -> (Arc<PaxosKvStoreRegistry>, Arc<PxKvStore>) {
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config(root, "file")));
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.start().await.unwrap();
    registry.add_store(0, &store);
    let management = Management::start(&registry).await;
    let create = json!({"group_id":1,"replica_id":1,"initial_role":"leader","start_election":false});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups", Some(&create))
        .await;
    assert!(status.is_success(), "{status}: {body}");
    let group = store.get_group(1).unwrap();
    for value in values {
        let result = group.propose(encode_put_payload(b"key", value), None, None).await;
        assert!(matches!(result, ProposeResult::Chosen { .. }), "{result:?}");
    }
    (registry, store)
}

/// The node's Tree holds `local` at slot 2. It joins as replica 8 from a
/// member whose journal holds `journal`, one value a slot. Returns where
/// the join says the replica starts and the value it then holds.
async fn join_from_a_journaled_source(
    name: &str,
    local: &[u8],
    journal: &[Vec<u8>],
) -> (Value, Option<Vec<u8>>) {
    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data(name);
    let (_config, registry, _) = node_with_durable_roots(&root.path().join("node"), false, local).await;
    let management = Management::start(&registry).await;
    let (_source_registry, source) = journaled_source(&root.path().join("source"), journal).await;
    let join = json!({"replica_id": 8, "peer_endpoint": source.listen_addr().unwrap().to_string()});
    let (status, body) = management
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let store = registry.get_store(0).unwrap();
    let value = value_of(&store.get_group(1).unwrap()).await;
    store.shutdown(Duration::from_secs(5)).await;
    source.shutdown(Duration::from_secs(5)).await;
    (serde_json::from_str(&body).unwrap(), value)
}

/// Catching up from the Tree means fetching the journal after its coverage.
/// When that journal is more than twice the Tree's live bytes the Tree is
/// discarded and a snapshot imported; up to that it is used. The member's
/// journal here is one segment of three slots, counted whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_replacing_replica_imports_a_snapshot_when_the_journal_outweighs_the_tree() {
    let journal: Vec<Vec<u8>> = (0..3u8).map(|slot| vec![b'a' + slot; 4096]).collect();

    // A Tree of a few bytes against a journal of some 12 KiB.
    let (start, value) =
        join_from_a_journaled_source("damaged-group-journal-heavy", b"local", &journal).await;
    assert_eq!(start["start"], "snapshot", "{start}");
    assert_eq!(start["start_slot"], 3);
    assert_eq!(value, Some(journal[2].clone()));

    // A Tree of 64 KiB against the same journal.
    let local = vec![b'L'; 64 * 1024];
    let (start, value) = join_from_a_journaled_source("damaged-group-journal-light", &local, &journal).await;
    assert_eq!(start["start"], "local_tree", "{start}");
    assert_eq!(start["start_slot"], 2);
    assert_eq!(value, Some(local));
}

/// Normal startup isolates only the replica with a damaged Tree. The same
/// management operations also work on a healthy, serving replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_local_root_selection_restarts_from_root_and_retained_journal() {
    for damaged in [true, false] {
        let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("online-root-restart");
        let mut config = config(dir.path(), "file");
        config.crowtree_store_kind = "block".into();
        let before = write_durable_roots(&config, true, b"from-journal").await;
        if damaged {
            damage_a_page_of_the_newest_root(&config, &before);
        }
        journal(&Arc::new(IoBackend::File), &config, 2).await;
        let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
        let groups = [1, 2].map(|group_id| LocalGroup {
            store_id: 0,
            group_id,
        });
        load_local_groups(&groups, &registry).await.unwrap();
        let store = registry.get_store(0).unwrap();
        let sibling = store.get_group(2).unwrap();
        assert_eq!(registry.damaged_group(0, 1).is_some(), damaged);
        let management = Management::start(&registry).await;
        let base = "/stores/0/groups/1/replicas/7/roots";
        let (status, body) = management.request(Method::GET, base, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let roots: Vec<crowdb_protocol::mgmt::LocalRootInfo> = serde_json::from_str(&body).unwrap();
        assert_eq!(
            roots.iter().map(|r| r.last_applied_slot).collect::<Vec<_>>(),
            [1, 2]
        );
        let old = roots[0].snapshot_seq;
        let latest = roots[1].snapshot_seq;
        assert_eq!(
            management
                .request(Method::GET, &format!("{base}/{old}/check"), None)
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            management
                .request(Method::GET, &format!("{base}/{latest}/check"), None)
                .await
                .0,
            if damaged {
                StatusCode::UNPROCESSABLE_ENTITY
            } else {
                StatusCode::OK
            }
        );
        assert_eq!(
            management
                .request(
                    Method::POST,
                    "/stores/0/groups/1/replicas/99/roots/1/latest",
                    None
                )
                .await
                .0,
            StatusCode::NOT_FOUND
        );
        if damaged {
            assert_eq!(
                management
                    .request(Method::POST, &format!("{base}/{latest}/latest"), None)
                    .await
                    .0,
                StatusCode::UNPROCESSABLE_ENTITY
            );
            assert!(store.get_group(1).is_none());
        } else {
            let original = store.get_group(1).unwrap();
            assert_eq!(
                management
                    .request(Method::POST, &format!("{base}/9999/latest"), None)
                    .await
                    .0,
                StatusCode::NOT_FOUND
            );
            assert!(Arc::ptr_eq(&original, &store.get_group(1).unwrap()));
        }
        let (status, body) = management
            .request(Method::POST, &format!("{base}/{old}/latest"), None)
            .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        assert!(Arc::ptr_eq(&sibling, &store.get_group(2).unwrap()));
        assert!(registry.damaged_group(0, 1).is_none());
        assert_applied_value(&sibling, 3, b"value-3").await;
        let group = store.get_group(1).unwrap();
        assert_eq!(group.local_replica().id, 7);
        assert_eq!(group.local_replica().wal().unwrap().snapshot_slot(), 1);
        assert_applied_value(&group, 2, b"from-journal").await;
        store.shutdown(Duration::from_secs(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selecting_a_memory_tree_root_reuses_its_medium() {
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("online-memory-root");
    let config = config(dir.path(), "file");
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config));
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.start().await.unwrap();
    registry.add_store(0, &store);
    let management = Management::start(&registry).await;
    let create = json!({"group_id":1,"replica_id":7,"initial_role":"leader","start_election":false});
    assert!(management
        .request(Method::POST, "/stores/0/groups", Some(&create))
        .await
        .0
        .is_success());
    {
        let group = store.get_group(1).unwrap();
        for value in [b"one", b"two"] {
            assert!(matches!(
                group.propose(encode_put_payload(b"key", value), None, None).await,
                ProposeResult::Chosen { .. }
            ));
            crowdb_paxos_kv::kv::checkpoint_engine(group.local_replica().learner.engine_arc())
                .await
                .unwrap();
        }
    }
    let base = "/stores/0/groups/1/replicas/7/roots";
    let (status, rows) = management.request(Method::GET, base, None).await;
    assert_eq!(status, StatusCode::OK, "{rows}");
    let roots: Vec<crowdb_protocol::mgmt::LocalRootInfo> = serde_json::from_str(&rows).unwrap();
    assert_eq!(roots.len(), 2);
    let (status, body) = management
        .request(
            Method::POST,
            &format!("{base}/{}/latest", roots[0].snapshot_seq),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    let group = store.get_group(1).unwrap();
    assert_eq!(group.local_replica().wal().unwrap().snapshot_slot(), 1);
    assert_applied_value(&group, 2, b"two").await;
    store.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selecting_a_healthy_root_preserves_confirmed_journal_quarantine() {
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("journal-root-selection");
    let (_, registry, _) = node_with_durable_roots(dir.path(), true, b"latest").await;
    let management = Management::start(&registry).await;
    let roots = "/stores/0/groups/1/replicas/7/roots";
    let (_, rows) = management.request(Method::GET, roots, None).await;
    let before: Vec<crowdb_protocol::mgmt::LocalRootInfo> = serde_json::from_str(&rows).unwrap();
    assert_eq!(before.len(), 2);
    let seq = before[0].snapshot_seq;
    assert_eq!(
        management
            .request(Method::GET, &format!("{roots}/{seq}/check"), None)
            .await
            .0,
        StatusCode::OK
    );
    let (status, body) = management
        .request(Method::POST, &format!("{roots}/{seq}/latest"), None)
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(body.contains("root selected"), "{body}");
    let (_, rows) = management.request(Method::GET, roots, None).await;
    let after: Vec<crowdb_protocol::mgmt::LocalRootInfo> = serde_json::from_str(&rows).unwrap();
    assert_eq!(after, &before[..1]);
    let store = registry.get_store(0).unwrap();
    assert!(store.get_group(1).is_none());
    assert!(registry.damaged_group(0, 1).is_some());
    store.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn selection_reports_publication_if_reopening_discovers_journal_damage() {
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("tree-and-journal-damage");
    let config = PaxosKvConfig {
        crowtree_store_kind: "block".into(),
        ..config(dir.path(), "file")
    };
    let before = write_durable_roots(&config, true, b"latest").await;
    damage_a_page_of_the_newest_root(&config, &before);
    flip(&segment(&config, 1, 1), 40);
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config));
    load_local_groups(
        &[LocalGroup {
            store_id: 0,
            group_id: 1,
        }],
        &registry,
    )
    .await
    .unwrap();
    let management = Management::start(&registry).await;
    let base = "/stores/0/groups/1/replicas/7/roots";
    let (_, rows) = management.request(Method::GET, base, None).await;
    let roots: Vec<crowdb_protocol::mgmt::LocalRootInfo> = serde_json::from_str(&rows).unwrap();
    assert_eq!(roots.len(), 2);
    let seq = roots[0].snapshot_seq;
    let (status, body) = management
        .request(Method::POST, &format!("{base}/{seq}/latest"), None)
        .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(
        body.contains(&format!("root {seq} selected; replica restart failed")),
        "{body}"
    );
    let (_, rows) = management.request(Method::GET, base, None).await;
    let retained: Vec<crowdb_protocol::mgmt::LocalRootInfo> = serde_json::from_str(&rows).unwrap();
    assert_eq!(retained, &roots[..1]);
    let store = registry.get_store(0).unwrap();
    assert!(store.get_group(1).is_none());
    store.shutdown(Duration::from_secs(5)).await;
}
