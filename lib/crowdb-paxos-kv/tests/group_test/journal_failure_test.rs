// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A replica whose journal fails. What it could not write it does not
//! acknowledge, so the proposer counts it as silent; it stays silent while
//! the journal is failed; and after a restart it holds nothing the journal
//! did not take.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::{ProposeResult, PxGroup};
use crowdb_paxos_kv::cluster::replica::{PxReplicaError, ReplicaHandler, VoteRequestPayload};
use crowdb_paxos_kv::cluster::{
    PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole, PxRemoteReplica,
};
use crowdb_paxos_kv::common::config::WalConfig;
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry, PxProposalNumber};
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

fn entry(slot: u64, term: u64, value: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot,
        ballot: PxBallot::new(0, 1),
        term,
        payload: bytes::Bytes::from(encode_put_payload(b"key", value)).into(),
    }
}

fn vote_request(term: u64) -> VoteRequestPayload {
    VoteRequestPayload {
        term,
        candidate_id: 3,
        accepted_log_tip_slot: u64::MAX,
        accepted_log_tip_term: u64::MAX,
        membership_epoch: 0,
    }
}

async fn serve(id: u64, replica: PxLocalReplica) -> Arc<PxKvStore> {
    let store = Arc::new(PxKvStore::new(id, "127.0.0.1:0".parse().unwrap()));
    store.add_group_without_election(PxGroup::new(GROUP, replica));
    store.start().await.unwrap();
    store
}

fn remote(id: u64, endpoint: String) -> PxRemoteReplica {
    let remote = PxRemoteReplica::new(id, endpoint);
    remote.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
    remote
}

/// The leader (replica 1) proposes one value while replica 2's journal
/// fails; replica 3 answers or is down. Returns the proposal's result and
/// whether replica 2 holds the value as one its journal took.
async fn propose_with_a_failing_follower(third_answers: bool) -> (ProposeResult, Option<bool>) {
    let failing = MemBlockDevice::new();
    let second = serve(2, restart(2, PxLocalReplicaRole::Follower, &failing).await).await;
    let third = serve(
        3,
        restart(3, PxLocalReplicaRole::Follower, &MemBlockDevice::new()).await,
    )
    .await;
    failing.controller().set_full(true);
    let third_endpoint = if third_answers {
        third.listen_addr().unwrap().to_string()
    } else {
        "127.0.0.1:1".to_string()
    };
    let mut group = PxGroup::new(
        GROUP,
        restart(1, PxLocalReplicaRole::Leader, &MemBlockDevice::new()).await,
    );
    group.set_remote_replicas(vec![
        remote(2, second.listen_addr().unwrap().to_string()),
        remote(3, third_endpoint),
    ]);
    let group = Arc::new(group);
    group.set_self_weak();
    let result = tokio::time::timeout(
        Duration::from_secs(60),
        group.propose(encode_put_payload(b"key", b"value"), None, None),
    )
    .await
    .expect("the proposal returns");
    let held = second
        .get_group(GROUP)
        .unwrap()
        .local_replica()
        .acceptor
        .accepted_with_durability(1)
        .map(|(_, durable)| durable);
    group.shutdown(Duration::from_secs(2)).await;
    for store in [second, third] {
        store.shutdown(Duration::from_secs(2)).await;
    }
    (result, held)
}

/// Replica 2's journal fails, so its accept is no vote. With replica 3
/// answering, the leader and replica 3 are a quorum and the value is
/// chosen. With replica 3 down, nothing is chosen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_whose_journal_fails_counts_as_silent() {
    let _network = crate::common::net_lock::lock().await;
    let (with_quorum, held) = propose_with_a_failing_follower(true).await;
    assert!(
        matches!(with_quorum, ProposeResult::Chosen { slot: 1 }),
        "{with_quorum:?}"
    );
    // Replica 2 has the entry in memory only: nothing says its journal holds it.
    assert_ne!(held, Some(true));

    let (without_quorum, held) = propose_with_a_failing_follower(false).await;
    assert!(
        !matches!(without_quorum, ProposeResult::Chosen { .. }),
        "the accept replica 2 could not journal was counted: {without_quorum:?}"
    );
    assert_ne!(held, Some(true));
}

/// Every Prepare, Accept and vote is refused: the journal takes none.
async fn refused_everything(replica: &PxLocalReplica, round: u64) {
    // Each round's terms are above the term the last refused vote left in
    // memory: the replica adopts a term before it writes the vote.
    let (slot, term) = (10 * round, 10 * (round + 1));
    let promise = replica.handle_prepare(slot + 2, PxBallot::new(1, 3), term).await;
    assert!(matches!(promise, Err(PxReplicaError::Journal(_))), "{promise:?}");
    let accept = replica.handle_accept(&entry(slot + 3, term, b"refused")).await;
    assert!(matches!(accept, Err(PxReplicaError::Journal(_))), "{accept:?}");
    let vote = <PxLocalReplica as ReplicaHandler>::on_request_vote(replica, vote_request(term + 5), GROUP)
        .await
        .unwrap();
    assert!(!vote.granted, "a vote the journal does not hold was granted");
}

/// The journal takes slot 1 and then fails. The replica answers no
/// Prepare, Accept or vote from then on, also once the device works again:
/// the failure stays until the replica restarts. After the restart it
/// holds what the journal took, and nothing of what it refused.
#[tokio::test]
async fn a_failed_journal_keeps_the_replica_silent_and_a_restart_forgets_what_it_refused() {
    let device = MemBlockDevice::new();
    let replica = restart(2, PxLocalReplicaRole::Follower, &device).await;
    replica.clear_vote_lockout();
    let kept = entry(1, 1, b"kept");
    replica.handle_accept(&kept).await.unwrap();

    device.controller().set_full(true);
    refused_everything(&replica, 0).await;
    // The device works again; the journal of this process does not.
    device.controller().set_full(false);
    assert!(replica.wal().unwrap().is_failed());
    refused_everything(&replica, 1).await;
    drop(replica);

    let restarted = restart(2, PxLocalReplicaRole::Follower, &device).await;
    assert_eq!(restarted.accepted_at(1).await, Some(kept.clone()));
    assert_eq!(restarted.promised_at(1).await, Some(kept.number()));
    for slot in [2, 3, 12, 13] {
        assert_eq!(restarted.accepted_at(slot).await, None, "slot {slot}");
        assert_eq!(restarted.promised_at(slot).await, None, "slot {slot}");
    }
    assert_eq!(restarted.accepted_log_tip(), (1, 1));
    // No vote was journaled: the term is the highest one a record carries.
    assert_eq!(restarted.current_term_snapshot(), 1);
    assert_eq!(restarted.voted_for(), None);

    // It answers again, and what it now acknowledges is in the journal.
    restarted.clear_vote_lockout();
    let number = PxProposalNumber::new(2, PxBallot::new(1, 3));
    let promise = restarted.handle_prepare(2, number.ballot, number.term).await;
    assert!(
        matches!(
            promise,
            Ok(crowdb_paxos_kv::paxos::roles::PxPrepareReply::Promised { .. })
        ),
        "{promise:?}"
    );
    assert!(
        <PxLocalReplica as ReplicaHandler>::on_request_vote(&restarted, vote_request(7), GROUP)
            .await
            .unwrap()
            .granted
    );
    drop(restarted);
    let again = restart(2, PxLocalReplicaRole::Follower, &device).await;
    assert_eq!(again.promised_at(2).await, Some(number));
    assert_eq!(again.current_term_snapshot(), 7);
    assert_eq!(again.voted_for(), Some(3));
}
