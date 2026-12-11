// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/group_creation.rs"]
mod common;
#[path = "group_creation/damaged_system_quorum.rs"]
mod damaged_system_quorum;
#[cfg(target_os = "linux")]
#[path = "group_creation/install_durability.rs"]
mod install_durability;
#[path = "common/system_bootstrap.rs"]
mod system_bootstrap;
#[path = "group_creation/system_install_requests.rs"]
mod system_install_requests;

use common::{request, TestGroupCreation};
use crowdb_paxos_kv::cluster::group::ProposeResult;
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::{
    group::PxGroup, PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole,
};
use crowdb_paxos_kv::common::config::PaxosKvConfig;
use crowdb_paxos_kv::paxos::membership_epoch_floor;
use crowdb_paxos_kv_server::recovery::restore::{load_local_groups, scan_local_groups};
use crowdb_paxos_kv_server::store_registry::PaxosKvStoreRegistry;
use reqwest::{Method, StatusCode};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn fixed_creation_identity_is_private_and_conflicting_retries_do_not_overwrite_it() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = TestGroupCreation::start(false).await;
    let body = request();
    fixture.create(&body, StatusCode::CREATED).await;
    let before = std::fs::read(fixture.ownership()).unwrap();
    assert_eq!(
        std::fs::metadata(fixture.ownership())
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let (status, bytes) = fixture
        .request(Method::GET, "/stores/0/groups/1/creation", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    let accepted: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(accepted["deployment"], body["deployment"]);
    assert_eq!(accepted["retired"], false);
    fixture.create(&body, StatusCode::CONFLICT).await;
    let mut changed_replica = body.clone();
    changed_replica["replica_id"] = 8.into();
    let mut changed_cluster = body.clone();
    changed_cluster["deployment"]["cluster_id"] = uuid::Uuid::new_v4().to_string().into();
    for changed in [request(), changed_replica, changed_cluster] {
        fixture.create(&changed, StatusCode::CONFLICT).await;
        assert_eq!(std::fs::read(fixture.ownership()).unwrap(), before);
    }
    let mut generic = body.clone();
    generic.as_object_mut().unwrap().remove("deployment");
    fixture.create(&generic, StatusCode::CONFLICT).await;
    assert_eq!(fixture.store.get_group(1).unwrap().local_replica().id, 7);
}

#[tokio::test]
async fn an_existing_unowned_replica_is_not_adopted_even_when_its_numeric_id_matches() {
    let fixture = TestGroupCreation::start(false).await;
    fixture.store.add_group_without_election(PxGroup::new(
        1,
        PxLocalReplica::new(7, PxLocalReplicaRole::Leader),
    ));
    fixture.create(&request(), StatusCode::CONFLICT).await;
    let mut generic = request();
    generic.as_object_mut().unwrap().remove("deployment");
    generic["replica_id"] = 99.into();
    fixture.create(&generic, StatusCode::CONFLICT).await;
    assert!(!fixture.ownership().exists());
    assert!(!fixture.registry.config.wal_root.exists());
}

#[tokio::test]
async fn failure_after_acceptance_resumes_the_same_operation_without_allocating_another_owner() {
    let fixture = TestGroupCreation::start(true).await;
    let body = request();
    fixture.create(&body, StatusCode::INTERNAL_SERVER_ERROR).await;
    let before = std::fs::read(fixture.ownership()).unwrap();
    fixture.create(&request(), StatusCode::CONFLICT).await;
    assert_eq!(std::fs::read(fixture.ownership()).unwrap(), before);
    std::fs::remove_file(&fixture.registry.config.data_root).unwrap();
    std::fs::create_dir(&fixture.registry.config.data_root).unwrap();
    fixture.create(&body, StatusCode::CREATED).await;
    assert_eq!(std::fs::read(fixture.ownership()).unwrap(), before);
}

#[tokio::test]
async fn explicit_removal_keeps_the_deployment_tombstone_and_restore_cannot_recreate_it() {
    let fixture = TestGroupCreation::start(false).await;
    let body = request();
    fixture.create(&body, StatusCode::CREATED).await;
    let (status, bytes) = fixture.request(Method::DELETE, "/stores/0/groups/1", None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    let tombstone = std::fs::read(fixture.ownership()).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&tombstone).unwrap()["retired"],
        true
    );
    fixture.create(&body, StatusCode::CONFLICT).await;
    let restored = crowdb_paxos_kv_server::recovery::startup::create_group_with_wal(
        0,
        1,
        7,
        PxLocalReplicaRole::Follower,
        &fixture.registry.config,
        fixture.registry.wal_backend.clone(),
        fixture.registry.crowtree_store_kind,
    )
    .await;
    assert!(matches!(restored, Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied));
    assert_eq!(std::fs::read(fixture.ownership()).unwrap(), tombstone);
    assert!(fixture.store.get_group(1).is_none());
}

#[tokio::test]
async fn corrupt_owner_cannot_be_replaced_or_open_group_storage() {
    let fixture = TestGroupCreation::start(false).await;
    std::fs::create_dir_all(&fixture.registry.config.config_root).unwrap();
    std::fs::write(fixture.ownership(), b"corrupt").unwrap();
    fixture.create(&request(), StatusCode::CONFLICT).await;
    assert_eq!(std::fs::read(fixture.ownership()).unwrap(), b"corrupt");
    assert!(!fixture.registry.config.wal_root.exists());
    assert!(!fixture.registry.config.data_root.exists());
}

#[tokio::test]
async fn asymmetric_coordinators_cannot_accept_two_manifests_before_or_after_restart() {
    use system_bootstrap::{identity, proposal, TestSystemBootstrap};
    let mut nodes = Vec::new();
    for _ in 0..4 {
        nodes.push(TestSystemBootstrap::start().await);
    }
    let first = identity();
    let second = identity();
    let (accepted_first, accepted_second) = tokio::join!(
        proposal(&nodes, [0, 1, 2], &first),
        proposal(&nodes, [1, 2, 3], &second)
    );
    assert!(!(accepted_first && accepted_second));
    let retained: Vec<_> = nodes
        .iter()
        .map(|node| std::fs::read(node.ownership()).unwrap())
        .collect();
    for node in &mut nodes {
        node.assert_no_execution();
        node.restart().await;
    }
    let (accepted_first, accepted_second) = tokio::join!(
        proposal(&nodes, [0, 1, 2], &first),
        proposal(&nodes, [1, 2, 3], &second)
    );
    assert!(!(accepted_first && accepted_second));
    let late = identity();
    assert!(!proposal(&nodes, [0, 1, 3], &late).await);
    for (node, bytes) in nodes.iter().zip(retained) {
        let rejected = serde_json::json!({"replica_id":1,"start_election":false,"bootstrap":late});
        assert_eq!(
            node.request("/system/init", &rejected).await,
            StatusCode::CONFLICT
        );
        assert_eq!(std::fs::read(node.ownership()).unwrap(), bytes);
        node.assert_no_execution();
    }
}

#[tokio::test]
async fn lost_prepare_reply_resumes_the_exact_durable_owner_without_storage_creation() {
    use std::{os::unix::fs::PermissionsExt, time::Duration};
    use system_bootstrap::{identity, TestSystemBootstrap};
    use tokio::io::AsyncWriteExt;
    let mut node = TestSystemBootstrap::start().await;
    let accepted = identity();
    let body = serde_json::to_vec(&serde_json::json!({"replica_id":2,"bootstrap":accepted})).unwrap();
    let mut connection = tokio::net::TcpStream::connect(node.origin.trim_start_matches("http://"))
        .await
        .unwrap();
    connection.write_all(format!("POST /system/prepare HTTP/1.1\r\nHost: local\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
    connection.write_all(&body).await.unwrap();
    // Discard the response once acceptance is durable, as a disconnected coordinator would.
    tokio::time::timeout(Duration::from_secs(3), async {
        while !node.ownership().exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(connection);
    let bytes = std::fs::read(node.ownership()).unwrap();
    assert_eq!(
        std::fs::metadata(node.ownership()).unwrap().permissions().mode() & 0o777,
        0o600
    );
    node.restart().await;
    assert_eq!(node.prepare(2, &accepted).await, StatusCode::OK);
    assert_eq!(node.prepare(3, &accepted).await, StatusCode::CONFLICT);
    assert_eq!(node.prepare(2, &identity()).await, StatusCode::CONFLICT);
    assert_eq!(std::fs::read(node.ownership()).unwrap(), bytes);
    node.assert_no_execution();
}

#[tokio::test]
async fn system_cleanup_releases_the_store_under_its_existing_operation_guard() {
    use system_bootstrap::{identity, TestSystemBootstrap};

    let node = TestSystemBootstrap::start().await;
    let bootstrap = identity();
    let init = serde_json::json!({"replica_id":1,"start_election":false,"bootstrap":bootstrap});
    assert_eq!(node.request("/system/init", &init).await, StatusCode::CREATED);
    assert!(node.registry.get_store(0).is_some());

    let cleanup = serde_json::json!({"bootstrap":bootstrap,"confirm_delete_system_store":true});
    assert_eq!(node.request("/system/cleanup", &cleanup).await, StatusCode::OK);
    assert!(node.registry.get_store(0).is_none());
    assert!(!node.ownership().exists());
    assert!(!node.registry.config.data_root.join("store0").exists());
    assert_eq!(node.request("/system/cleanup", &cleanup).await, StatusCode::OK);
}

/// The replica id a node's system ownership records.
fn owned_replica(node: &system_bootstrap::TestSystemBootstrap) -> u64 {
    let owner: serde_json::Value = serde_json::from_slice(&std::fs::read(node.ownership()).unwrap()).unwrap();
    owner["replica_id"].as_u64().unwrap()
}

/// Post a join of Group 0 whose source does not answer: what is under test is
/// the ownership the node accepts before it contacts the source.
async fn join_system(
    node: &system_bootstrap::TestSystemBootstrap,
    replica_id: u64,
    bootstrap: &crowdb_protocol::mgmt::SystemBootstrapIdentity,
) -> (reqwest::StatusCode, String) {
    let body = serde_json::json!({
        "replica_id": replica_id,
        "peer_endpoint": "127.0.0.1:1",
        "bootstrap": bootstrap,
        "membership_boundary_slot": 0,
    });
    let response = reqwest::Client::builder()
        .no_proxy()
        .timeout(std::time::Duration::from_secs(20))
        .build()
        .unwrap()
        .post(format!("{}/system/join", node.origin))
        .json(&body)
        .send()
        .await
        .unwrap();
    (response.status(), response.text().await.unwrap())
}

#[tokio::test]
async fn a_node_whose_system_replica_left_joins_again_under_a_new_replica_id() {
    use system_bootstrap::{identity, TestSystemBootstrap};
    const RESERVED: &str = "reserved by a conflicting bootstrap operation";

    // Prepared as replica 1, and no replica of Group 0 on the node: the
    // state of a node whose replica was removed from Group 0.
    let node = TestSystemBootstrap::start().await;
    let bootstrap = identity();
    assert_eq!(node.prepare(1, &bootstrap).await, StatusCode::OK);

    // Another bootstrap does not take the node over.
    let (status, answer) = join_system(&node, 5, &identity()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{answer}");
    assert!(answer.contains(RESERVED), "{answer}");
    assert_eq!(owned_replica(&node), 1);

    // The same bootstrap under a new replica id is accepted. The join then
    // fails at its source, which this case does not provide.
    let (_, answer) = join_system(&node, 5, &bootstrap).await;
    assert!(!answer.contains(RESERVED), "{answer}");
    assert_eq!(owned_replica(&node), 5);
    assert_eq!(node.prepare(1, &bootstrap).await, StatusCode::CONFLICT);
    assert_eq!(node.prepare(5, &bootstrap).await, StatusCode::OK);

    // A node that still holds a replica of Group 0 keeps its ownership.
    let member = TestSystemBootstrap::start().await;
    let init = serde_json::json!({"replica_id":1,"start_election":false,"bootstrap":bootstrap});
    assert_eq!(member.request("/system/init", &init).await, StatusCode::CREATED);
    let (status, answer) = join_system(&member, 5, &bootstrap).await;
    assert_eq!(status, StatusCode::CONFLICT, "{answer}");
    assert!(answer.contains(RESERVED), "{answer}");
    assert_eq!(owned_replica(&member), 1);
}

#[tokio::test]
async fn wiring_a_fresh_multireplica_group_requires_an_elected_leader() {
    let fixture = TestGroupCreation::start(false).await;
    fixture.create(&request(), StatusCode::CREATED).await;
    let remotes = serde_json::json!([
        {"replica_id":8,"endpoint":"127.0.0.1:1","voting":true},
        {"replica_id":9,"endpoint":"127.0.0.1:2","voting":true}
    ]);
    let (status, bytes) = fixture
        .request(Method::POST, "/stores/0/groups/1/remotes", Some(&remotes))
        .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    let group = fixture.store.get_group(1).unwrap();
    assert_eq!(group.quorum(), 2);
    assert_eq!(
        group.leader_id(),
        0,
        "a bootstrap role that won no election is not a quorum-elected leader"
    );
    assert_ne!(group.local_replica().role(), PxLocalReplicaRole::Leader);
}

/// An install carries the boundary that comes with its membership epoch.
/// The boundary is persisted with the epoch and never moves back, and a
/// replica that does not lead reports so when asked to decide up to one.
#[tokio::test]
async fn an_install_carries_the_membership_boundary() {
    let fixture = TestGroupCreation::start(false).await;
    fixture.create(&request(), StatusCode::CREATED).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let install = |replica_id: u64, epoch: u64, boundary: u64| {
        client
            .post(format!("{}/stores/0/groups/1/remotes", fixture.origin))
            .header("x-crowdb-membership-epoch", epoch)
            .header("x-crowdb-membership-boundary-slot", boundary)
            .json(&serde_json::json!([
                {"replica_id":replica_id,"endpoint":format!("127.0.0.1:{replica_id}"),"voting":true}
            ]))
            .send()
    };

    // The group holds the first epoch from its creation: its first install
    // is the next one.
    assert_eq!(fixture.store.get_group(1).unwrap().membership_epoch(), 1);
    assert_eq!(install(8, 2, 7).await.unwrap().status(), StatusCode::OK);
    let group = fixture.store.get_group(1).unwrap();
    assert_eq!(group.membership_epoch(), 2);
    assert_eq!(group.membership_boundary_slot(), 7);
    let persisted =
        std::fs::read_to_string(fixture.registry.config.config_root.join("node-config.json")).unwrap();
    assert!(
        persisted.contains("\"membership_boundary_slot\": 7"),
        "{persisted}"
    );

    assert_eq!(install(9, 3, 6).await.unwrap().status(), StatusCode::CONFLICT);
    let base = format!("{}/stores/0/groups/1/remotes", fixture.origin);
    let mut topology = fixture.store.status();
    topology.listen_addr = Some("127.0.0.1:8".into());
    topology.groups[0].local_replica_id = 8;
    let batch = json!({"stores": [topology]});
    for (boundary, expected) in [
        (7, StatusCode::OK),
        (6, StatusCode::CONFLICT),
        (8, StatusCode::CONFLICT),
    ] {
        assert_eq!(install(8, 2, boundary).await.unwrap().status(), expected);
        for request in [
            client.post(format!("{base}/batch")).json(&batch),
            client.delete(format!("{base}/9")),
        ] {
            let reply = request
                .header("x-crowdb-membership-epoch", 2)
                .header("x-crowdb-membership-boundary-slot", boundary)
                .send()
                .await
                .unwrap();
            assert_eq!(reply.status(), expected, "{}", reply.text().await.unwrap());
        }
    }
    assert_eq!(
        std::fs::read_to_string(fixture.registry.config.config_root.join("node-config.json")).unwrap(),
        persisted
    );
    let group = fixture.store.get_group(1).unwrap();
    assert_eq!(
        (group.membership_epoch(), group.membership_boundary_slot()),
        (2, 7)
    );

    let (status, bytes) = fixture
        .request(
            Method::POST,
            "/stores/0/groups/1/decide-through",
            Some(&serde_json::json!({"boundary_slot": 7})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&bytes));
    let result: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(result["leader"], false);
    assert_eq!(result["done"], false);
    assert_eq!(install(9, 3, 8).await.unwrap().status(), StatusCode::OK);
    let group = fixture.store.get_group(1).unwrap();
    assert_eq!(
        (group.membership_epoch(), group.membership_boundary_slot()),
        (3, 8)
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

/// The only member of group 1: it leads in membership epoch 2, which was
/// installed with boundary 1, and has two slots chosen.
async fn source_member() -> Arc<PxKvStore> {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    replica.restore_membership_epoch(2);
    let term = membership_epoch_floor(2) + 1;
    assert!(replica.become_candidate(term));
    replica.become_leader();
    let group = PxGroup::new(1, replica);
    group.set_membership_epoch(2);
    group.set_membership_boundary_slot(1);
    group.stamp_proposing_term(term);
    let store = Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
    store.add_group(group);
    store.start().await.unwrap();
    let group = store.get_group(1).unwrap();
    for value in [&b"one"[..], b"two"] {
        let result = group.propose(encode_put_payload(b"key", value), None, None).await;
        assert!(matches!(result, ProposeResult::Chosen { .. }), "{result:?}");
    }
    store
}

/// Restart the node of `config`: what its disk holds is restored into a new
/// registry. The command line names another replica id than any on disk.
async fn restart(config: &PaxosKvConfig) -> Arc<PaxosKvStoreRegistry> {
    let registry = Arc::new(PaxosKvStoreRegistry::with_config(config.clone()));
    let groups = scan_local_groups(&config.wal_root).await.unwrap();
    assert!(
        groups
            .iter()
            .any(|group| (group.store_id, group.group_id) == (0, 1)),
        "the journal directory of group 1 is found"
    );
    load_local_groups(&groups, &registry).await.unwrap();
    registry
}

/// `(voting, membership epoch, membership boundary)` of the local replica
/// of group 1, as the group status reports them.
fn identity(store: &PxKvStore) -> (bool, u64, u64) {
    let status = store.get_group(1).expect("group 1 runs").status();
    assert_eq!(status.local_replica.id, 8);
    (
        status.local_replica.voting,
        status.membership_epoch,
        status.membership_boundary_slot,
    )
}

/// A replica joins non-voting, in the membership epoch of the member it
/// joined from and under the boundary the request names. Registering the
/// members changes neither. The install that names the replica itself makes
/// it a voter in the next epoch. Each state survives a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_joining_replica_does_not_vote_until_an_install_names_it() {
    let fixture = TestGroupCreation::start_configured(false, |config| {
        config.crowtree_store_kind = "block".into();
    })
    .await;
    let config = fixture.registry.config.clone();
    let source = source_member().await;
    let source_endpoint = source.listen_addr().unwrap().to_string();
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let install = |origin: &str, body: Value, epoch: Option<(u64, u64)>| {
        let mut request = http.post(format!("{origin}/stores/0/groups/1/remotes"));
        if let Some((epoch, boundary)) = epoch {
            request = request
                .header("x-crowdb-membership-epoch", epoch)
                .header("x-crowdb-membership-boundary-slot", boundary);
        }
        request.json(&body).send()
    };
    let status_of = |response: reqwest::Result<reqwest::Response>| response.unwrap().status();

    let join = json!({"replica_id": 8, "peer_endpoint": source_endpoint, "membership_boundary_slot": 1});
    let (status, bytes) = fixture
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{}", String::from_utf8_lossy(&bytes));
    assert_eq!(identity(&fixture.store), (false, 2, 1));
    let group = fixture.store.get_group(1).unwrap();
    assert_eq!(group.local_replica().contiguous_applied(), 2);
    assert_eq!(group.local_replica().role(), PxLocalReplicaRole::Follower);
    let persisted = std::fs::read_to_string(config.config_root.join("node-config.json")).unwrap();
    let persisted: Value = serde_json::from_str(&persisted).unwrap();
    let entry = &persisted["stores"][0]["groups"][0];
    assert_eq!(entry["membership_epoch"], 2, "{entry}");
    assert_eq!(entry["membership_boundary_slot"], 1, "{entry}");
    assert_eq!(
        entry["members"],
        json!([{"replica_id": 8, "endpoint": entry["members"][0]["endpoint"], "voting": false}])
    );

    // The members are registered without a membership epoch.
    let members = json!([{"replica_id": 1, "endpoint": source_endpoint, "voting": true}]);
    assert_eq!(
        status_of(install(&fixture.origin, members.clone(), None).await),
        StatusCode::OK
    );
    assert_eq!(identity(&fixture.store), (false, 2, 1));
    assert_eq!(fixture.store.get_group(1).unwrap().remote_replica_info().len(), 1);

    // Its own entry is accepted only as its promotion.
    let own = |voting: bool| json!([{"replica_id": 8, "endpoint": "127.0.0.1:1", "voting": voting}]);
    assert_eq!(
        status_of(install(&fixture.origin, own(true), None).await),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        status_of(install(&fixture.origin, own(false), Some((3, 2))).await),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(identity(&fixture.store), (false, 2, 1));

    // Restarted before its promotion, the replica is the same non-voting
    // member and retains the imported Tree beyond the installed boundary.
    // The fixture stays: it owns the node's directories.
    fixture.store.shutdown(Duration::from_secs(5)).await;
    let registry = restart(&config).await;
    let store = registry.get_store(0).unwrap();
    assert_eq!(identity(&store), (false, 2, 1));
    assert_eq!(store.get_group(1).unwrap().remote_replica_info().len(), 1);
    let restored = store.get_group(1).unwrap();
    assert_eq!(restored.local_replica().contiguous_applied(), 2);
    assert_eq!(
        restored.local_replica().learner.engine_get(b"key").await,
        Some((2, b"two".to_vec()))
    );
    let management = common::serve(&registry).await;

    // The install of the next epoch names the replica itself.
    assert_eq!(
        status_of(install(&management.origin, own(true), Some((3, 2))).await),
        StatusCode::OK
    );
    assert_eq!(identity(&store), (true, 3, 2));
    let group = store.get_group(1).unwrap();
    assert_eq!(group.quorum(), 2);
    assert_eq!(group.local_replica().role(), PxLocalReplicaRole::Follower);
    assert!(group.local_replica().current_term() >= membership_epoch_floor(3));
    // The same request again is the same install; another one is not.
    assert_eq!(
        status_of(install(&management.origin, own(true), Some((3, 2))).await),
        StatusCode::OK
    );
    let other = json!([
        {"replica_id": 8, "endpoint": "127.0.0.1:1", "voting": true},
        {"replica_id": 9, "endpoint": "127.0.0.1:2", "voting": true}
    ]);
    assert_eq!(
        status_of(install(&management.origin, other, Some((3, 2))).await),
        StatusCode::CONFLICT
    );
    assert_eq!(identity(&store), (true, 3, 2));

    store.shutdown(Duration::from_secs(5)).await;
    drop(management);
    assert_promoted_after_restart(&config).await;
    source.shutdown(Duration::from_secs(2)).await;
}

/// The installed epoch, its boundary, and its covered values reopen together.
async fn assert_promoted_after_restart(config: &PaxosKvConfig) {
    let registry = restart(config).await;
    let store = registry.get_store(0).unwrap();
    assert_eq!(identity(&store), (true, 3, 2));
    let restored = store.get_group(1).unwrap();
    let replica = restored.local_replica();
    assert_eq!(replica.contiguous_applied(), 2);
    assert_eq!(
        replica.learner.engine_get(b"key").await,
        Some((2, b"two".to_vec()))
    );
    assert_eq!(
        replica
            .on_prepare(
                2,
                crowdb_paxos_kv::paxos::roles::PxBallot::new(1, 8),
                replica.current_term_snapshot()
            )
            .await,
        crowdb_paxos_kv::paxos::roles::PxPrepareReply::Decided { slot: 2 }
    );
    store.shutdown(Duration::from_secs(5)).await;
}

/// The request names a membership boundary above what the source member
/// holds: the replica would start below the boundary of the epoch it
/// catches up in, where it judges no slot. The join is refused and no
/// group is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_that_starts_below_the_membership_boundary_is_refused() {
    let fixture = TestGroupCreation::start(false).await;
    let source = source_member().await;
    let source_endpoint = source.listen_addr().unwrap().to_string();
    // The source has two slots chosen.
    let join = json!({"replica_id": 8, "peer_endpoint": source_endpoint, "membership_boundary_slot": 3});
    let (status, bytes) = fixture
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    let body = String::from_utf8_lossy(&bytes);
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    assert!(
        body.contains("starts at slot 2, below the membership boundary 3"),
        "{body}"
    );
    assert!(fixture.store.get_group(1).is_none());

    // At the boundary the source holds the same request is accepted.
    let join = json!({"replica_id": 8, "peer_endpoint": source_endpoint, "membership_boundary_slot": 2});
    let (status, bytes) = fixture
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{}", String::from_utf8_lossy(&bytes));
    assert_eq!(identity(&fixture.store), (false, 2, 2));
    fixture.store.shutdown(Duration::from_secs(5)).await;
    source.shutdown(Duration::from_secs(5)).await;
}

/// A join that stops before the replica is published leaves an identity
/// that does not vote: restored, the replica does not elect itself the
/// leader of a group of one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_that_does_not_complete_leaves_a_replica_that_does_not_vote() {
    let fixture = TestGroupCreation::start(false).await;
    let config = fixture.registry.config.clone();
    // Nothing listens on the peer endpoint: the import fails.
    let join = json!({"replica_id": 8, "peer_endpoint": "127.0.0.1:1"});
    let (status, bytes) = fixture
        .request(Method::POST, "/stores/0/groups/1/join", Some(&join))
        .await;
    assert_eq!(
        status,
        StatusCode::BAD_GATEWAY,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert!(fixture.store.get_group(1).is_none());
    // The fixture stays: it owns the node's directories.
    fixture.store.shutdown(Duration::from_secs(5)).await;

    let registry = restart(&config).await;
    let store = registry.get_store(0).unwrap();
    assert!(!identity(&store).0);
    // Several election deadlines pass.
    let election = store.get_group(1).unwrap().election_config();
    tokio::time::sleep(Duration::from_millis(election.election_max_ms * 8)).await;
    let group = store.get_group(1).unwrap();
    assert_eq!(group.local_replica().role(), PxLocalReplicaRole::Follower);
    assert_eq!(group.leader_id(), 0);
    store.shutdown(Duration::from_secs(5)).await;
}

/// The maintenance loop runs and none of its three persistence triggers can
/// fire. An ordinary flush leaves the durable coverage where it was; a
/// flush with `persistent` returns once the coverage includes what the
/// replica had applied, and the group status reports the same slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_persistent_flush_makes_what_the_replica_applied_durable() {
    let fixture = TestGroupCreation::start_configured(false, |config| {
        config.election.snapshot_slot_threshold = u64::MAX;
        config.election.snapshot_time_threshold_ms = u64::MAX;
        config.election.snapshot_flush_count_threshold = 0;
    })
    .await;
    let mut create = request();
    create["start_election"] = json!(true);
    fixture.create(&create, StatusCode::CREATED).await;
    let group = || fixture.store.get_group(1).unwrap();
    let mut chosen = 0;
    for value in [&b"one"[..], b"two", b"three"] {
        match group()
            .propose(encode_put_payload(b"key", value), None, None)
            .await
        {
            ProposeResult::Chosen { slot } => chosen = slot,
            other => panic!("expected Chosen, got {other:?}"),
        }
    }
    tokio::time::timeout(
        Duration::from_secs(5),
        group().local_replica().await_apply_fence(chosen),
    )
    .await
    .expect("the writes are applied");
    let applied = group().local_replica().contiguous_applied();
    let durable = group().status().durable_slot;
    assert!(durable < applied, "durable {durable}, applied {applied}");

    let node = &fixture;
    let flush = |body: Option<Value>| async move {
        let (status, bytes) = node
            .request(Method::POST, "/stores/0/groups/1/flush", body.as_ref())
            .await;
        let text = String::from_utf8_lossy(&bytes).into_owned();
        (
            status,
            serde_json::from_str::<Value>(&text).unwrap_or(Value::Null),
            text,
        )
    };
    for body in [
        None,
        Some(Value::Null),
        Some(json!({})),
        Some(json!({"persistent": false})),
    ] {
        let (status, reply, text) = flush(body).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        assert_eq!(reply["accepted"], true);
        assert_eq!(reply["durable_slot"], durable, "an ordinary flush is not durable");
    }
    assert_eq!(group().status().durable_slot, durable);

    let (status, _, text) = flush(Some(json!({"persistent": "yes"}))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{text}");

    let (status, reply, text) = flush(Some(json!({"persistent": true}))).await;
    assert_eq!(status, StatusCode::OK, "{text}");
    assert_eq!(group().local_replica().contiguous_applied(), applied);
    assert_eq!(reply["durable_slot"], applied);
    assert_eq!(group().status().durable_slot, applied);
    fixture.store.shutdown(Duration::from_secs(5)).await;
}
