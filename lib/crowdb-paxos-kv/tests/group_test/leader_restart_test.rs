// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A leader that crashes before its own journal holds a value, and restarts.
//!
//! Replicas 1 (leader), 2 and 3, slot 1. Replica 3 is down when the leader
//! proposes Y; replica 2 journals it; the leader's own journal write fails.
//! One journal holds Y, so the client must not be told it succeeded. The
//! leader then restarts without Y while replica 2 is down: together with
//! replica 3 it is a quorum that never saw Y, and it has W chosen in slot 1.
//! When replica 2 comes back with Y in its journal it must end up with W.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::{ProposeResult, PxGroup};
use crowdb_paxos_kv::cluster::group_resolve::ResolveStep;
use crowdb_paxos_kv::cluster::{
    PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole, PxRemoteReplica,
};
use crowdb_paxos_kv::common::config::WalConfig;
use crowdb_paxos_kv::rpc::PxRpcTransport;
use crowdb_paxos_kv::wal::replay::replay_group;
use crowdb_paxos_kv::wal::{IoBackend, MemBlockDevice, WalEngine};

const GROUP: u64 = 1;

/// A replica rebuilt from what its journal device holds, as a restart does.
async fn restart(id: u64, role: PxLocalReplicaRole, device: &MemBlockDevice) -> PxLocalReplica {
    let backend = Arc::new(IoBackend::MemBlock(device.clone()));
    let config = WalConfig {
        wal_disks: vec![PathBuf::from(format!("/journal-{id}"))],
        ..WalConfig::default()
    };
    let replay = replay_group(&backend, &config.wal_disks, GROUP).await.unwrap();
    let wal = WalEngine::create_with_next_segment_id(backend, config, GROUP, replay.max_segment_id + 1)
        .await
        .unwrap();
    let mut replica = PxLocalReplica::restore_from_replay(id, role, &replay)
        .await
        .unwrap();
    replica.set_wal(wal);
    replica
}

fn remote(id: u64, endpoint: String) -> PxRemoteReplica {
    let remote = PxRemoteReplica::new(id, endpoint);
    remote.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
    remote
}

/// A replica that is down: nothing listens there.
fn down(id: u64) -> PxRemoteReplica {
    remote(id, "127.0.0.1:1".to_string())
}

async fn serve(id: u64, group: PxGroup) -> Arc<PxKvStore> {
    let store = Arc::new(PxKvStore::new(id, "127.0.0.1:0".parse().unwrap()));
    store.add_group_without_election(group);
    store.start().await.unwrap();
    store
}

async fn value(group: &PxGroup) -> Option<Vec<u8>> {
    group
        .local_replica()
        .learner
        .engine_get(b"key")
        .await
        .map(|(_, value)| value)
}

async fn wait_applied(group: &PxGroup, slot: u64) {
    let start = std::time::Instant::now();
    while group.local_replica().contiguous_applied() < slot {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "slot {slot} is not applied"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_only_one_journal_holds_is_not_acknowledged_and_does_not_survive_as_chosen() {
    let _network = crate::common::net_lock::lock().await;
    let devices = [
        MemBlockDevice::new(),
        MemBlockDevice::new(),
        MemBlockDevice::new(),
    ];

    // Replica 3 is down. The leader proposes Y; its own journal write fails.
    let second = serve(
        2,
        PxGroup::new(GROUP, restart(2, PxLocalReplicaRole::Follower, &devices[1]).await),
    )
    .await;
    let mut leader = PxGroup::new(GROUP, restart(1, PxLocalReplicaRole::Leader, &devices[0]).await);
    leader.set_remote_replicas(vec![
        remote(2, second.listen_addr().unwrap().to_string()),
        down(3),
    ]);
    let leader = Arc::new(leader);
    leader.set_self_weak();
    devices[0].controller().set_full(true);
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        leader.propose(encode_put_payload(b"key", b"Y"), None, None),
    )
    .await
    .expect("the proposal returns");
    assert!(
        !matches!(result, ProposeResult::Chosen { .. }),
        "one journal holds Y and the client was told it succeeded: {result:?}"
    );
    let held = second
        .get_group(GROUP)
        .unwrap()
        .local_replica()
        .accepted_at(1)
        .await
        .expect("replica 2 journaled Y");
    assert_eq!(held.payload.to_bytes().as_ref(), encode_put_payload(b"key", b"Y"));

    // The leader crashes; replica 2 goes down as well.
    leader.shutdown(Duration::from_secs(2)).await;
    drop(leader);
    devices[0].controller().set_full(false);
    second.shutdown(Duration::from_secs(2)).await;
    drop(second);

    // Replicas 1 and 3 restart. Neither journal holds Y. Replica 1 is
    // elected and has W chosen in the slot Y was proposed in.
    let third = serve(
        3,
        PxGroup::new(GROUP, restart(3, PxLocalReplicaRole::Follower, &devices[2]).await),
    )
    .await;
    let restarted = restart(1, PxLocalReplicaRole::Follower, &devices[0]).await;
    assert_eq!(restarted.accepted_at(1).await, None);
    let mut first = PxGroup::new(GROUP, restarted);
    first.set_remote_replicas(vec![down(2), remote(3, third.listen_addr().unwrap().to_string())]);
    let first = serve(1, first).await;
    let leader = first.get_group(GROUP).unwrap();
    leader.elect_and_recover_for_tests().await;
    let result = leader.propose(encode_put_payload(b"key", b"W"), None, None).await;
    assert!(
        matches!(result, ProposeResult::Chosen { slot: 1 }),
        "W is not chosen in slot 1: {result:?}"
    );
    wait_applied(&leader, 1).await;
    let third_group = third.get_group(GROUP).unwrap();
    wait_applied(&third_group, 1).await;

    // Replica 2 comes back with Y in its journal. It applies nothing from
    // it, proves the slot against the others, and takes W.
    let returned = restart(2, PxLocalReplicaRole::Follower, &devices[1]).await;
    assert_eq!(
        returned
            .accepted_at(1)
            .await
            .map(|entry| entry.payload.to_bytes()),
        Some(encode_put_payload(b"key", b"Y").into())
    );
    assert_eq!(returned.contiguous_applied(), 0);
    let mut second = PxGroup::new(GROUP, returned);
    second.set_remote_replicas(vec![
        remote(1, first.listen_addr().unwrap().to_string()),
        remote(3, third.listen_addr().unwrap().to_string()),
    ]);
    let second = Arc::new(second);
    assert_eq!(value(&second).await, None);
    assert_eq!(second.resolve_step_for_tests().await, ResolveStep::Progress);
    wait_applied(&second, 1).await;

    for group in [&leader, &third_group, &second] {
        assert_eq!(value(group).await.as_deref(), Some(b"W".as_slice()));
    }
    second.shutdown(Duration::from_secs(2)).await;
    for store in [first, third] {
        store.shutdown(Duration::from_secs(2)).await;
    }
}
