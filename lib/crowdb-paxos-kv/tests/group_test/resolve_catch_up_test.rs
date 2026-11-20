// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A follower that missed a chosen value catches up through resolve: the
//! value reaches its Tree, while its journal and its acceptor keep what it
//! accepted and promised itself, nothing more.

use crate::common::cluster::start_cluster;
use bytes::Bytes;
use crowdb_paxos_kv::{
    cluster::{
        group::PxGroup, group_resolve::ResolveStep, PaxosKvServer, PxLocalReplica, PxLocalReplicaRole,
        PxRemoteReplica,
    },
    paxos::roles::{Acceptor, Learner, PxBallot, PxLogEntry, PxProposalNumber},
    rpc::PxRpcTransport,
    wal::{replay::replay_group, IoBackend, MemBlockDevice, WalConfig, WalEngine},
};
use std::{path::PathBuf, sync::Arc, time::Duration};

/// What the follower holds for the slot before it resolves it.
#[derive(Clone, Copy, PartialEq)]
enum Held {
    Nothing,
    /// A value of the chosen value's term under a lower ballot, and a
    /// promise to a later term.
    LowerBallotAndHigherPromise,
    /// A value an earlier term left behind under a higher ballot.
    EarlierTermHigherBallot,
}

#[tokio::test]
async fn a_missed_chosen_value_is_applied_and_not_journaled() {
    catch_up(Held::Nothing).await;
}

#[tokio::test]
async fn a_chosen_value_is_applied_beside_a_lower_ballot_and_a_higher_promise() {
    catch_up(Held::LowerBallotAndHigherPromise).await;
}

#[tokio::test]
async fn a_chosen_value_is_applied_beside_an_earlier_terms_higher_ballot() {
    catch_up(Held::EarlierTermHigherBallot).await;
}

async fn catch_up(held: Held) {
    let higher_promise = held == Held::LowerBallotAndHigherPromise;
    let cluster = start_cluster(&[1, 2], 1).await;
    let leader = cluster.leader().get_group(1).unwrap();
    let entry = PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(1, 1),
        term: 2,
        payload: Bytes::from_static(b"\x01\x00\x00\x03\x00\x00\x00key\x05\x00\x00\x00value").into(),
    };
    leader.local_replica().acceptor.accept(&entry).await;
    leader
        .local_replica()
        .acceptor
        .mark_accepted_durable(entry.slot, entry.number());
    leader.local_replica().learner.learn(entry.clone(), &[]).await;
    let journal = MemBlockDevice::new();
    let backend = Arc::new(IoBackend::MemBlock(journal.clone()));
    let disks = vec![PathBuf::from("/resolve")];
    let wal = WalEngine::create(
        backend.clone(),
        WalConfig {
            wal_disks: disks.clone(),
            ..Default::default()
        },
        1,
    )
    .await
    .unwrap();
    let mut replica = PxLocalReplica::new(99, PxLocalReplicaRole::Follower);
    replica.become_follower(7);
    replica.set_believed_leader(1);
    let mut stale = None;
    if held != Held::Nothing {
        let mut accepted = PxLogEntry {
            ballot: PxBallot::new(0, 99),
            payload: Bytes::from_static(b"\x01\x00\x00\x03\x00\x00\x00key\x05\x00\x00\x00stale").into(),
            ..entry.clone()
        };
        if held == Held::EarlierTermHigherBallot {
            accepted.term = 1;
            accepted.ballot = PxBallot::new(5, 99);
        }
        replica.acceptor.accept(&accepted).await;
        replica
            .acceptor
            .mark_accepted_durable(accepted.slot, accepted.number());
        wal.append(&crowdb_paxos_kv::wal::WALRecord::from_accepted(1, &accepted))
            .await
            .unwrap();
        stale = Some(accepted);
    }
    if higher_promise {
        let promise = PxBallot::new(9, 99);
        replica.acceptor.prepare(1, 7, promise).await;
        wal.append(&crowdb_paxos_kv::wal::WALRecord::from_promised(1, 7, 1, promise))
            .await
            .unwrap();
    }
    replica.set_wal(wal.clone());
    replica.persist_current_vote().await.unwrap();
    let mut group = PxGroup::new(1, replica);
    group.set_remote_replicas(vec![PxRemoteReplica::new(
        1,
        cluster.leader().listen_addr().unwrap().to_string(),
    )]);
    let group = Arc::new(group);
    let writes = journal.write_count();
    let promised = group.local_replica().promised_at(1).await;

    resolve_after_transport_binding(&group, cluster.leader().rpc_transport().unwrap()).await;

    assert_eq!(
        group.local_replica().learner.engine_get(b"key").await,
        Some((1, b"value".to_vec()))
    );
    // The acceptor and the journal hold what this replica accepted and
    // promised itself.
    assert_eq!(group.local_replica().accepted_at(1).await, stale);
    assert_eq!(group.local_replica().promised_at(1).await, promised);
    if higher_promise {
        assert_eq!(promised, Some(PxProposalNumber::new(7, PxBallot::new(9, 99))));
    }
    assert_eq!(journal.write_count(), writes, "resolve wrote the journal");
    group.shutdown(Duration::from_secs(3)).await;
    wal.seal_all().await.unwrap();
    let replay = replay_group(&backend, &disks, 1).await.unwrap();
    assert!(
        !replay
            .records
            .iter()
            .any(|record| record.to_log_entry() == Some(entry.clone())),
        "the fetched entry is in the journal"
    );
    cluster.shutdown().await;
}

async fn resolve_after_transport_binding(group: &Arc<PxGroup>, transport: Arc<PxRpcTransport>) {
    tokio::time::pause();
    group.start_resolve_driver().await;
    group.note_missing_chosen_for_tests(1);
    // Let the driver see the slot before the leader's RPC transport is bound.
    tokio::time::sleep(Duration::from_millis(30)).await;
    tokio::time::resume();
    group.get_remote_replica(1).unwrap().set_rpc_transport(transport);
    tokio::time::timeout(Duration::from_secs(3), async {
        while group.local_replica().contiguous_applied() != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("resolve must recover the pending slot after transport binding");
}

/// Replica 3 accepted X alone and journaled it; replicas 1 and 2 then chose
/// Y in the slot. Replica 3 restarts: its journal's X is not applied, and it
/// resolves the slot against the others without waiting for a leader.
#[tokio::test]
async fn a_restarted_replica_does_not_apply_a_value_it_accepted_alone() {
    let cluster = start_cluster(&[1, 2], 1).await;
    let payload = |value: &'static [u8]| -> Bytes {
        let mut bytes = b"\x01\x00\x00\x03\x00\x00\x00key\x01\x00\x00\x00".to_vec();
        bytes.extend_from_slice(value);
        bytes.into()
    };
    let chosen = PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(0, 1),
        term: 2,
        payload: payload(b"Y").into(),
    };
    for node in cluster.nodes() {
        let replica = node.get_group(1).unwrap();
        replica.local_replica().acceptor.accept(&chosen).await;
        replica
            .local_replica()
            .acceptor
            .mark_accepted_durable(chosen.slot, chosen.number());
    }
    let leader = cluster.leader().get_group(1).unwrap();
    leader.local_replica().learner.learn(chosen.clone(), &[]).await;

    let stale = PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(0, 3),
        term: 1,
        payload: payload(b"X").into(),
    };
    let backend = Arc::new(IoBackend::MemBlock(MemBlockDevice::new()));
    let disks = vec![PathBuf::from("/restart")];
    let wal = WalEngine::create(
        backend.clone(),
        WalConfig {
            wal_disks: disks.clone(),
            ..Default::default()
        },
        1,
    )
    .await
    .unwrap();
    wal.append(&crowdb_paxos_kv::wal::WALRecord::from_accepted(1, &stale))
        .await
        .unwrap();
    wal.seal_all().await.unwrap();
    let replay = replay_group(&backend, &disks, 1).await.unwrap();
    let replica = PxLocalReplica::restore_from_replay(3, PxLocalReplicaRole::Follower, &replay)
        .await
        .unwrap();
    assert_eq!(replica.accepted_at(1).await, Some(stale.clone()));
    assert_eq!(replica.contiguous_applied(), 0);
    assert!(replica.learner.engine_get(b"key").await.is_none());

    let mut group = PxGroup::new(1, replica);
    group.set_remote_replicas(
        cluster
            .nodes()
            .iter()
            .map(|node| {
                let id = node.get_group(1).unwrap().local_replica().id;
                PxRemoteReplica::new(id, node.listen_addr().unwrap().to_string())
            })
            .collect(),
    );
    let group = Arc::new(group);
    for id in [1, 2] {
        group
            .get_remote_replica(id)
            .unwrap()
            .set_rpc_transport(cluster.leader().rpc_transport().unwrap());
    }

    assert_eq!(group.resolve_step_for_tests().await, ResolveStep::Progress);
    tokio::time::timeout(Duration::from_secs(3), group.local_replica().await_apply_fence(1))
        .await
        .expect("the chosen value is applied");
    assert_eq!(
        group.local_replica().learner.engine_get(b"key").await,
        Some((1, b"Y".to_vec()))
    );
    assert_eq!(group.local_replica().accepted_at(1).await, Some(stale));
    group.shutdown(Duration::from_secs(3)).await;
    cluster.shutdown().await;
}
