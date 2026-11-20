// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! An election attempt whose term or vote changes while it waits.
//!
//! Replica 1 runs one election attempt against the voters 2 and 3. A gate
//! holds the attempt at one point; meanwhile replica 1 answers a vote
//! request or a heartbeat as it would from the network. The attempt goes on
//! with a result that was won for a term the replica has since left.

use std::sync::Arc;
use std::time::Duration;

use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::{ProposeResult, PxGroup};
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::replica::{HeartbeatRequestPayload, ReplicaHandler, VoteRequestPayload};
use crowdb_paxos_kv::cluster::{
    ElectionGatePoint, PaxosKvServer, PxKvStore, PxLocalReplica, PxLocalReplicaRole, PxRemoteReplica,
};
use crowdb_paxos_kv::common::config::PxElectionConfig;
use crowdb_paxos_kv::rpc::PxRpcTransport;

const GROUP: u64 = 1;

struct Attempt {
    group: Arc<PxGroup>,
    voters: Vec<Arc<PxKvStore>>,
}

impl Attempt {
    /// Replica 1 as a follower of term 0 with the voters 2 and 3 reachable.
    async fn start() -> Self {
        let mut voters = Vec::new();
        let mut remotes = Vec::new();
        for id in [2, 3] {
            let store = Arc::new(PxKvStore::new(id, "127.0.0.1:0".parse().unwrap()));
            store.add_group_without_election(PxGroup::new(
                GROUP,
                PxLocalReplica::new(id, PxLocalReplicaRole::Follower),
            ));
            store.start().await.unwrap();
            let remote = PxRemoteReplica::new(id, store.listen_addr().unwrap().to_string());
            remote.set_rpc_transport(Arc::new(PxRpcTransport::with_peer_discovery_for_tests()));
            remotes.push(remote);
            voters.push(store);
        }
        let mut group = PxGroup::new(GROUP, PxLocalReplica::new(1, PxLocalReplicaRole::Follower));
        group.set_remote_replicas(remotes);
        group.set_election_config(PxElectionConfig::for_tests());
        let group = Arc::new(group);
        group.set_self_weak();
        Self { group, voters }
    }

    /// Run one election attempt up to `point` and hold it there.
    async fn hold_at(
        &self,
        point: ElectionGatePoint,
    ) -> (tokio::task::JoinHandle<()>, tokio::sync::oneshot::Sender<()>) {
        let (entered, release) = self.group.set_election_gate_for_tests(point);
        let group = Arc::clone(&self.group);
        let attempt = tokio::spawn(async move { group.run_election_attempt_for_tests().await });
        tokio::time::timeout(Duration::from_secs(10), entered)
            .await
            .expect("the attempt reaches the gate")
            .expect("the gate is entered");
        (attempt, release)
    }

    async fn stop(self) {
        for store in self.voters {
            store.stop();
            store.join().await;
        }
    }
}

fn heartbeat(term: u64, leader_id: u64) -> HeartbeatRequestPayload {
    HeartbeatRequestPayload {
        term,
        leader_id,
        prev_log_slot: 0,
        prev_log_term: 0,
        committed_safe_slot: 0,
        lease_grant_until_ms_mono: 0,
        t_send_ms_mono: 0,
        gc_before_slot: 0,
        gc_membership_epoch: 0,
    }
}

/// The `PreVote` round is won for term 1. Before the replica stands, it
/// gives its vote of term 1 to replica 3. It must not stand for term 1
/// then: it would vote twice in one term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vote_given_after_the_pre_vote_ends_the_attempt() {
    let _network = crate::common::net_lock::lock().await;
    let test = Attempt::start().await;
    let replica = test.group.local_replica();
    let (attempt, release) = test.hold_at(ElectionGatePoint::BeforeCandidacy).await;
    assert_eq!(replica.role(), PxLocalReplicaRole::PreCandidate);
    assert_eq!(replica.current_term_snapshot(), 0);

    let vote = replica
        .on_request_vote(
            VoteRequestPayload {
                term: 1,
                candidate_id: 3,
                accepted_log_tip_slot: 0,
                accepted_log_tip_term: 0,
                membership_epoch: 0,
            },
            GROUP,
        )
        .await
        .unwrap();
    assert!(vote.granted);

    release.send(()).unwrap();
    attempt.await.unwrap();
    assert_eq!(replica.role(), PxLocalReplicaRole::Follower);
    assert_eq!(replica.current_term_snapshot(), 1);
    assert_eq!(replica.voted_for(), Some(3));
    test.stop().await;
}

/// The `PreVote` round is won for term 1. Before the replica stands, a
/// heartbeat moves it to term 2. It must not go back to stand for term 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_term_after_the_pre_vote_ends_the_attempt() {
    let _network = crate::common::net_lock::lock().await;
    let test = Attempt::start().await;
    let replica = test.group.local_replica();
    let (attempt, release) = test.hold_at(ElectionGatePoint::BeforeCandidacy).await;

    let reply = replica.on_heartbeat(heartbeat(2, 3), GROUP).await.unwrap();
    assert!(reply.success);

    release.send(()).unwrap();
    attempt.await.unwrap();
    assert_eq!(replica.role(), PxLocalReplicaRole::Follower);
    assert_eq!(replica.current_term_snapshot(), 2);
    assert_eq!(replica.voted_for(), None);
    assert_eq!(replica.believed_leader_id(), Some(3));
    test.stop().await;
}

/// The candidate of term 1 has its quorum. Before it becomes leader, a
/// heartbeat moves it to term 2. The votes were for term 1: it must not
/// become leader, and must not propose in a term it did not win.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_term_after_the_votes_are_counted_discards_the_result() {
    let _network = crate::common::net_lock::lock().await;
    let test = Attempt::start().await;
    let replica = test.group.local_replica();
    let (attempt, release) = test.hold_at(ElectionGatePoint::BeforeLeader).await;
    assert_eq!(replica.role(), PxLocalReplicaRole::Candidate);
    assert_eq!(replica.current_term_snapshot(), 1);
    assert_eq!(replica.voted_for(), Some(1));

    let reply = replica.on_heartbeat(heartbeat(2, 3), GROUP).await.unwrap();
    assert!(reply.success);

    release.send(()).unwrap();
    attempt.await.unwrap();
    assert_eq!(replica.role(), PxLocalReplicaRole::Follower);
    assert!(!replica.is_leader());
    assert_eq!(replica.current_term_snapshot(), 2);
    assert_eq!(replica.believed_leader_id(), Some(3));
    assert_eq!(test.group.proposing_term(), 0);
    let result = test
        .group
        .propose(encode_put_payload(b"key", b"value"), None, None)
        .await;
    assert!(
        matches!(result, ProposeResult::NotLeader { .. }),
        "a proposal of a term that was not won: {result:?}"
    );
    // No voter heard a heartbeat of term 1 from it.
    for voter in &test.voters {
        let voter = voter.get_group(GROUP).unwrap();
        assert_eq!(voter.local_replica().believed_leader_id(), None);
        assert_eq!(voter.local_replica().highest_seen_slot(), 0);
    }
    test.stop().await;
}

/// Without an interleaving the same attempt elects the replica: the gates
/// above hold a path that otherwise succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_undisturbed_attempt_elects_the_replica() {
    let _network = crate::common::net_lock::lock().await;
    let test = Attempt::start().await;
    let replica = test.group.local_replica();
    let (attempt, release) = test.hold_at(ElectionGatePoint::BeforeLeader).await;
    release.send(()).unwrap();
    attempt.await.unwrap();
    assert!(replica.is_leader());
    assert_eq!(replica.current_term_snapshot(), 1);
    assert_eq!(test.group.proposing_term(), 1);
    test.stop().await;
}
