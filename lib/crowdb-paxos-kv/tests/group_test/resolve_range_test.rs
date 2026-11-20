// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! One resolve round as a replica runs it: what the members accepted proves
//! the chosen proposal of a slot, and a chosen entry this replica does not
//! hold is fetched and applied without entering its acceptor.
//!
//! Replicas 1, 2, 3 and slot 1. The acceptors are driven through their
//! request handlers; the round under test goes over the wire.

use std::sync::Arc;
use std::time::Duration;

use crate::common::cluster::{start_cluster_without_drivers, TestCluster};
use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::PxGroup;
use crowdb_paxos_kv::cluster::group_resolve::ResolveRound;
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry};

fn entry(term: u64, leader_id: u64, value: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(0, leader_id),
        term,
        payload: bytes::Bytes::from(encode_put_payload(b"key", value)).into(),
    }
}

fn group(cluster: &TestCluster, id: usize) -> Arc<PxGroup> {
    cluster.nodes()[id - 1].get_group(1).unwrap()
}

async fn accept(cluster: &TestCluster, ids: &[usize], entry: &PxLogEntry) {
    for id in ids {
        assert!(matches!(
            group(cluster, *id).local_replica().on_accept(entry).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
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

/// Y of term 2 is chosen by replicas 1 and 2 and applied on 2; replica 3
/// holds X of term 1. With replica 1 down, replica 3 learns from the first
/// round only that the slot is decided: the replies may predate the
/// decision. The second round takes the highest accepted proposal of the
/// quorum, fetches it from replica 2 and applies it. Replica 3's acceptor
/// still holds X.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_decided_slot_takes_the_highest_accepted_proposal_of_a_quorum() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (chosen, stale) = (entry(2, 1, b"Y"), entry(1, 3, b"X"));
    accept(&cluster, &[3], &stale).await;
    accept(&cluster, &[1, 2], &chosen).await;
    group(&cluster, 2)
        .local_replica()
        .learn_chosen(&chosen, &[])
        .await;
    cluster.nodes()[0].shutdown(Duration::from_secs(1)).await;
    let asker = group(&cluster, 3);

    assert_eq!(
        asker.resolve_range_for_tests(1, 1, 0).await,
        ResolveRound::default()
    );
    assert_eq!(asker.local_replica().contiguous_chosen(), 0);
    assert_eq!(value(&asker).await, None);

    assert_eq!(
        asker.resolve_range_for_tests(1, 1, 0).await,
        ResolveRound {
            proven: 1,
            fetched: 1
        }
    );
    wait_applied(&asker, 1).await;
    assert_eq!(value(&asker).await.as_deref(), Some(b"Y".as_slice()));
    let held = asker.local_replica().accepted_at(1).await.unwrap();
    assert_eq!(held.payload.to_bytes(), stale.payload.to_bytes());
    cluster.shutdown().await;
}

/// A slot that is not known to be decided is proven only by a quorum that
/// accepted one proposal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_undecided_slot_is_proven_by_a_quorum_of_one_proposal_only() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (chosen, stale) = (entry(2, 1, b"Y"), entry(1, 3, b"X"));
    accept(&cluster, &[3], &stale).await;
    accept(&cluster, &[2], &chosen).await;
    let asker = group(&cluster, 3);

    // Y on replica 2 and X on replica 3: either may still be chosen.
    assert_eq!(
        asker.resolve_range_for_tests(1, 1, 0).await,
        ResolveRound::default()
    );
    assert_eq!(asker.local_replica().contiguous_chosen(), 0);

    accept(&cluster, &[1], &chosen).await;
    assert_eq!(
        asker.resolve_range_for_tests(1, 1, 0).await,
        ResolveRound {
            proven: 1,
            fetched: 1
        }
    );
    wait_applied(&asker, 1).await;
    assert_eq!(value(&asker).await.as_deref(), Some(b"Y".as_slice()));
    cluster.shutdown().await;
}

/// The asker holds the chosen proposal itself: nothing is fetched, and its
/// own entry is applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_value_at_hand_is_used_when_it_is_the_chosen_one() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let chosen = entry(2, 1, b"Y");
    accept(&cluster, &[1, 3], &chosen).await;
    let asker = group(&cluster, 3);

    assert_eq!(
        asker.resolve_range_for_tests(1, 1, 0).await,
        ResolveRound {
            proven: 1,
            fetched: 0
        }
    );
    wait_applied(&asker, 1).await;
    assert_eq!(value(&asker).await.as_deref(), Some(b"Y".as_slice()));
    cluster.shutdown().await;
}

/// Fewer members than a quorum answer: the slot is decided, yet the value
/// at hand may be one that was not chosen. Nothing is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fewer_replies_than_a_quorum_prove_nothing() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (chosen, stale) = (entry(2, 1, b"Y"), entry(1, 3, b"X"));
    accept(&cluster, &[3], &stale).await;
    accept(&cluster, &[1, 2], &chosen).await;
    for node in &cluster.nodes()[..2] {
        node.shutdown(Duration::from_secs(1)).await;
    }
    let asker = group(&cluster, 3);

    assert_eq!(
        asker.resolve_range_for_tests(1, 1, 1).await,
        ResolveRound::default()
    );
    assert_eq!(asker.local_replica().contiguous_chosen(), 0);
    assert_eq!(value(&asker).await, None);
    cluster.shutdown().await;
}

/// A new leader finds what is decided before it proposes. Slot 1 holds Y on
/// replicas 2 and 3, a quorum: the leader takes it as it is. Slot 2 holds Z
/// on replica 2 only: nothing proves it, so the leader runs Phase 1 and 2
/// and Z is chosen under the leader's own proposal number.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_leader_proposes_only_for_the_slots_resolve_leaves_unproven() {
    use crowdb_paxos_kv::cluster::group_election::LeaderElection;
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let proven = entry(2, 1, b"Y");
    let unproven = PxLogEntry {
        slot: 2,
        ..entry(2, 1, b"Z")
    };
    accept(&cluster, &[2, 3], &proven).await;
    accept(&cluster, &[2], &unproven).await;
    cluster.nodes()[0].shutdown(Duration::from_secs(1)).await;
    let leader = group(&cluster, 3);
    assert!(leader.local_replica().become_candidate(3));
    leader.local_replica().become_leader();
    leader.stamp_proposing_term(3);

    tokio::time::timeout(
        Duration::from_secs(10),
        leader.run_bulk_phase1(
            3,
            0,
            2,
            leader.election_config(),
            tokio_util::sync::CancellationToken::new(),
        ),
    )
    .await
    .expect("recovery finishes");
    assert!(leader.leader_read_ready());
    assert_eq!(leader.local_replica().contiguous_applied(), 2);

    for id in [2, 3] {
        let replica = group(&cluster, id);
        let first = replica.local_replica().accepted_at(1).await.unwrap();
        assert_eq!(first.number(), proven.number(), "slot 1 was proposed again");
        let second = replica.local_replica().accepted_at(2).await.unwrap();
        assert_eq!(second.term, 3, "slot 2 was not chosen by the new leader");
        assert_eq!(second.payload.to_bytes(), unproven.payload.to_bytes());
    }
    cluster.shutdown().await;
}

/// Y is chosen by replicas 1 and 2 and applied on 2; replica 3 holds
/// nothing and becomes leader while replica 1 is down. Its Prepare for the
/// slot is answered `Decided` by replica 2: the leader takes the value by
/// resolve. It raises no ballot, so replica 2's promise stays as it was, and
/// it accepts nothing for the slot itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovering_leader_resolves_a_slot_a_member_has_applied() {
    use crowdb_paxos_kv::cluster::group_election::LeaderElection;
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let chosen = entry(2, 1, b"Y");
    accept(&cluster, &[1, 2], &chosen).await;
    let applied = group(&cluster, 2);
    applied.local_replica().learn_chosen(&chosen, &[]).await;
    let promised = applied.local_replica().promised_at(1).await;
    cluster.nodes()[0].shutdown(Duration::from_secs(1)).await;
    let leader = group(&cluster, 3);
    assert!(leader.local_replica().become_candidate(3));
    leader.local_replica().become_leader();
    leader.stamp_proposing_term(3);

    tokio::time::timeout(
        Duration::from_secs(10),
        leader.run_bulk_phase1(
            3,
            0,
            1,
            leader.election_config(),
            tokio_util::sync::CancellationToken::new(),
        ),
    )
    .await
    .expect("recovery finishes");
    assert!(leader.leader_read_ready());
    wait_applied(&leader, 1).await;
    assert_eq!(value(&leader).await.as_deref(), Some(b"Y".as_slice()));
    assert_eq!(leader.local_replica().accepted_at(1).await, None);
    assert_eq!(applied.local_replica().promised_at(1).await, promised);
    assert_eq!(applied.local_replica().accepted_at(1).await, Some(chosen));
    cluster.shutdown().await;
}
