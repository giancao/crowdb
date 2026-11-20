// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;
use std::time::Duration;

use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::{ProposeResult, PxGroup};
use crowdb_paxos_kv::cluster::{
    PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole, PxRemoteReplica,
};
use crowdb_paxos_kv::common::config::WalConfig;
use crowdb_paxos_kv::rpc::PxRpcTransport;
use crowdb_paxos_kv::wal::{IoBackend, MemBlockDevice, WalEngine};
use std::path::PathBuf;

#[tokio::test]
async fn completed_quorum_drains_release_groups_without_tenure_cancellation() {
    let _network = crate::common::net_lock::lock().await;
    let follower = Arc::new(PxKvStore::new(2, "127.0.0.1:0".parse().unwrap()));
    follower.add_group_without_election(PxGroup::new(
        1,
        PxLocalReplica::new(2, PxLocalReplicaRole::Follower),
    ));
    follower.start().await.unwrap();
    let remote = PxRemoteReplica::new(2, follower.listen_addr().unwrap().to_string());
    remote.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
    let mut group = PxGroup::new(1, PxLocalReplica::new(1, PxLocalReplicaRole::Leader));
    group.set_remote_replicas(vec![remote]);
    group.set_force_classic(true);
    let group = Arc::new(group);
    group.set_self_weak();
    // Both voters must answer before quorum: the detached prepare and
    // accept drains are already empty, without any tenure cancellation.
    assert!(matches!(
        group
            .propose_in_tenure(encode_put_payload(b"key", b"payload"), None, None, 0)
            .await,
        ProposeResult::Chosen { .. }
    ));
    let weak = Arc::downgrade(&group);
    drop(group);
    let released = tokio::time::timeout(Duration::from_secs(1), async {
        while weak.strong_count() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    follower.stop();
    follower.join().await;
    assert!(
        released.is_ok(),
        "completed drains retain the group: {} references",
        weak.strong_count()
    );
}

/// A success reply needs a quorum of accepts that are in their journals, and
/// the leader's own accept is one of them only once its record is written.
/// Here one follower is down and the leader's journal fails: the other
/// follower's accept alone must not make the value chosen. A restarted
/// leader and the follower that was down are a quorum that never saw it.
#[tokio::test]
async fn an_accept_the_leaders_journal_did_not_take_is_not_a_vote() {
    let _network = crate::common::net_lock::lock().await;
    let follower = Arc::new(PxKvStore::new(2, "127.0.0.1:0".parse().unwrap()));
    follower.add_group_without_election(PxGroup::new(
        1,
        PxLocalReplica::new(2, PxLocalReplicaRole::Follower),
    ));
    follower.start().await.unwrap();

    let device = MemBlockDevice::new();
    let controller = device.controller().clone();
    let config = WalConfig {
        wal_disks: vec![PathBuf::from("/journal")],
        ..WalConfig::default()
    };
    let wal = WalEngine::create(Arc::new(IoBackend::MemBlock(device)), config, 1)
        .await
        .unwrap();
    let mut leader = PxLocalReplica::new(1, PxLocalReplicaRole::Leader);
    leader.set_wal(wal);

    let live = PxRemoteReplica::new(2, follower.listen_addr().unwrap().to_string());
    live.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
    let down = PxRemoteReplica::new(3, "127.0.0.1:1".to_string());
    down.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
    let mut group = PxGroup::new(1, leader);
    group.set_remote_replicas(vec![live, down]);
    let group = Arc::new(group);
    group.set_self_weak();
    controller.set_full(true);

    let result = tokio::time::timeout(
        Duration::from_secs(60),
        group.propose(encode_put_payload(b"key", b"value"), None, None),
    )
    .await
    .expect("the proposal returns");
    assert!(
        !matches!(result, ProposeResult::Chosen { .. }),
        "one journal holds the value: {result:?}"
    );
    assert_eq!(group.local_replica().contiguous_chosen(), 0);
    let held = follower
        .get_group(1)
        .unwrap()
        .local_replica()
        .accepted_at(1)
        .await;
    assert!(held.is_some(), "the follower's accept is the one vote");
    follower.stop();
    follower.join().await;
}
