// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::system_bootstrap::{identity, TestSystemBootstrap};
use super::{encode_put_payload, owned_replica};
use crowdb_paxos_kv::cluster::group::ProposeResult;
use crowdb_paxos_kv::cluster::replica::{PxReplicaError, ReplicaClient, VoteRequestPayload};
use crowdb_paxos_kv::cluster::{PaxosKvServer, PxRemoteReplica};
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry};
use crowdb_paxos_kv::rpc::PxRpcTransport;
use crowdb_paxos_kv_server::recovery::restore::{load_local_groups, LocalGroup};
use crowdb_protocol::mgmt::SystemBootstrapIdentity;
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};

async fn boot(identity: &SystemBootstrapIdentity) -> ([TestSystemBootstrap; 3], Vec<Value>) {
    let nodes = [
        TestSystemBootstrap::start().await,
        TestSystemBootstrap::start().await,
        TestSystemBootstrap::start().await,
    ];
    let mut members = Vec::new();
    for (idx, node) in nodes.iter().enumerate() {
        node.registry.set_port_pool(vec![0]);
        let id = idx as u64 + 1;
        assert_eq!(
            node.request(
                "/system/init",
                &json!({"replica_id": id, "start_election": false, "bootstrap": identity})
            )
            .await,
            StatusCode::CREATED
        );
        let port = node.registry.get_store(0).unwrap().listen_addr().unwrap().port();
        members.push(json!({"replica_id": id, "endpoint": format!("127.0.0.1:{port}"), "voting": true}));
    }
    for (idx, node) in nodes.iter().enumerate() {
        let peers: Vec<_> = members
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != idx)
            .map(|(_, peer)| peer)
            .collect();
        assert_eq!(
            node.request("/stores/0/groups/0/remotes", &json!(peers)).await,
            StatusCode::OK
        );
    }
    (nodes, members)
}

async fn put_quorum(nodes: &[TestSystemBootstrap], value: &[u8]) -> u64 {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            for node in nodes {
                let group = node.registry.get_store(0).unwrap().get_group(0).unwrap();
                if group.leader_read_ready() && group.local_replica().is_leader() {
                    if let ProposeResult::Chosen { slot } = group
                        .propose(encode_put_payload(b"witness", value), None, None)
                        .await
                    {
                        return slot;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the surviving majority can write Group 0")
}
async fn corrupt_and_reopen(node: &mut TestSystemBootstrap, slot: u64) -> (PathBuf, Vec<u8>, String) {
    let old = node.registry.get_store(0).unwrap();
    tokio::time::timeout(
        Duration::from_secs(8),
        old.get_group(0).unwrap().local_replica().await_apply_fence(slot),
    )
    .await
    .unwrap();
    old.shutdown(Duration::from_secs(5)).await;
    drop(old);
    let root = crowdb_paxos_kv_server::recovery::startup::store_wal_root(&node.registry.config.wal_root, 0);
    let segment = root.join("group0/seg-0000001.ck");
    let mut corrupt = std::fs::read(&segment).unwrap();
    corrupt[40] ^= 1;
    std::fs::write(&segment, &corrupt).unwrap();
    node.restart().await;
    load_local_groups(
        &[LocalGroup {
            store_id: 0,
            group_id: 0,
        }],
        &node.registry,
    )
    .await
    .unwrap();
    assert_eq!(node.registry.damaged_group(0, 0).unwrap().replica_id, 3);
    let store = node.registry.get_store(0).unwrap();
    assert!(store.get_group(0).is_none());
    let endpoint = format!("127.0.0.1:{}", store.listen_addr().unwrap().port());
    (root, corrupt, endpoint)
}

async fn assert_old_voter_quarantined(endpoint: &str, slot: u64) {
    let remote = PxRemoteReplica::new(3, endpoint.to_owned());
    remote.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
    let vote = VoteRequestPayload {
        term: 9,
        candidate_id: 2,
        accepted_log_tip_slot: slot,
        accepted_log_tip_term: 9,
        membership_epoch: 0,
    };
    assert!(matches!(
        remote.send_request_vote(vote, 0).await,
        Err(PxReplicaError::GroupNotFound(0))
    ));
    let ballot = PxBallot::new(1, 2);
    assert!(matches!(
        remote.send_prepare(slot + 1, ballot, 9, 0, 0).await,
        Err(PxReplicaError::GroupNotFound(0))
    ));
    let entry = PxLogEntry {
        slot: slot + 1,
        term: 9,
        ballot,
        payload: encode_put_payload(b"witness", b"wrong").into(),
    };
    assert!(matches!(
        remote.send_accept(&entry, 0, 0).await,
        Err(PxReplicaError::GroupNotFound(0))
    ));
}

async fn install(client: &Client, node: &TestSystemBootstrap, peers: Vec<Value>, epoch: u64, boundary: u64) {
    let response = client
        .post(format!("{}/stores/0/groups/0/remotes", node.origin))
        .header("x-crowdb-membership-epoch", epoch)
        .header("x-crowdb-membership-boundary-slot", boundary)
        .json(&peers)
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "{}",
        response.text().await.unwrap()
    );
}

async fn install_survivors(client: &Client, nodes: &[TestSystemBootstrap; 3], members: &[Value], slot: u64) {
    for idx in 0..2 {
        let local = nodes[idx].registry.get_store(0).unwrap().get_group(0).unwrap();
        tokio::time::timeout(
            Duration::from_secs(8),
            local.local_replica().await_apply_fence(slot),
        )
        .await
        .unwrap();
        let checkpoint = crowdb_paxos_kv::kv::checkpoint_engine(local.local_replica().learner.engine_arc())
            .await
            .unwrap();
        assert!(
            checkpoint.status.is_ok() && checkpoint.durable_coverage >= slot,
            "{checkpoint:?}"
        );
        install(client, &nodes[idx], vec![members[1 - idx].clone()], 1, 0).await;
    }
}

/// Boot the three original identities, then quarantine the third one's WAL.
/// The two remaining voters serve Group 0 while the node joins with a new id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_system_voter_rejoins_its_healthy_quorum() {
    let identity = identity();
    let (mut nodes, mut members) = boot(&identity).await;
    let first = put_quorum(&nodes, b"before").await;
    let second = put_quorum(&nodes, b"still healthy").await;
    assert!(second > first);
    let (root, corrupt, endpoint) = corrupt_and_reopen(&mut nodes[2], second).await;
    assert_old_voter_quarantined(&endpoint, second).await;
    let store = nodes[2].registry.get_store(0).unwrap();
    let slot = put_quorum(&nodes[..2], b"after loss").await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    install_survivors(&client, &nodes, &members, slot).await;
    let source = members[0]["endpoint"].as_str().unwrap();
    let join =
        json!({"replica_id":4,"peer_endpoint":source,"bootstrap":identity,"membership_boundary_slot":slot});
    let joined = client
        .post(format!("{}/system/join", nodes[2].origin))
        .json(&join)
        .send()
        .await
        .unwrap();
    assert_eq!(
        joined.status(),
        StatusCode::CREATED,
        "{}",
        joined.text().await.unwrap()
    );
    assert_eq!(owned_replica(&nodes[2]), 4);
    let joining = store.get_group(0).unwrap();
    assert!(!joining.local_replica().voting);
    assert_eq!(
        joining.local_replica().learner.engine_get(b"witness").await,
        Some((slot, b"after loss".to_vec()))
    );
    let archived = std::fs::read_dir(root)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            p.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("group0.damaged-r3-")
        })
        .unwrap();
    assert_eq!(std::fs::read(archived.join("seg-0000001.ck")).unwrap(), corrupt);
    members[2] = json!({"replica_id":4,"endpoint":endpoint,"voting":true});
    for (idx, node) in nodes.iter().enumerate() {
        let peers = members
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != idx || idx == 2)
            .map(|(_, p)| p.clone())
            .collect();
        install(&client, node, peers, 2, slot).await;
    }
    let promoted = store.get_group(0).unwrap();
    assert_eq!(
        (
            promoted.local_replica().id,
            promoted.local_replica().voting,
            promoted.quorum()
        ),
        (4, true, 2)
    );
    let after = put_quorum(&nodes, b"promoted").await;
    tokio::time::timeout(
        Duration::from_secs(8),
        promoted.local_replica().await_apply_fence(after),
    )
    .await
    .unwrap();
    assert_eq!(
        promoted.local_replica().learner.engine_get(b"witness").await,
        Some((after, b"promoted".to_vec()))
    );
    for node in nodes {
        node.registry
            .get_store(0)
            .unwrap()
            .shutdown(Duration::from_secs(3))
            .await;
    }
}
