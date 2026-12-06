// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A proposal is identified by its term together with its ballot.
//!
//! Steady-state proposals skip Phase 1 and use ballot `(0, leader_id)`, so
//! ballots of different terms say nothing about which proposal is newer, and
//! two terms of the same leader use the same ballot for different values. A
//! value left behind by an earlier term must neither win a new leader's
//! Phase 1 over a value a later term has chosen, nor pass for the value a
//! later term's `ChosenNotice` names.
//!
//! The acceptors are driven through their request handlers in the order of
//! the scenario; the recovery and the notice under test are the real ones.

use std::sync::Arc;
use std::time::Duration;

use crate::common::cluster::{start_cluster, start_cluster_without_drivers};
use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::ProposeResult;
use crowdb_paxos_kv::cluster::group_election::LeaderElection;
use crowdb_paxos_kv::cluster::replica::ReplicaClient;
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry};
use tokio_util::sync::CancellationToken;

/// Replicas 1, 2, 3 and one slot.
///
/// 1. Term 1: `stale_leader` proposes v1 with ballot `(0, stale_leader)`.
///    Only replica 2 accepts it, so v1 is not chosen.
/// 2. Term 2: leader 1 proposes v2 with ballot `(0, 1)` while replica 2 is
///    unreachable. Replicas 1 and 3 accept it: v2 is chosen, and leader 1
///    applies it.
/// 3. Replica 1 goes down. `recovering_leader` (2 or 3) leads term 3 with
///    the other one and recovers the slot through Phase 1: replica 3 holds
///    v2 and replica 2 holds v1, so the stale value is the leader's own
///    reply in one case and the peer's in the other.
///
/// The slot must stay v2 on every replica.
async fn chosen_value_survives_recovery(stale_leader: u64, recovering_leader: usize) {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let group = |id: usize| cluster.nodes()[id - 1].get_group(1).unwrap();
    let entry = |term: u64, leader_id: u64, value: &[u8]| PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(0, leader_id),
        term,
        payload: bytes::Bytes::from(encode_put_payload(b"key", value)).into(),
    };

    let v1 = entry(1, stale_leader, b"v1");
    assert!(matches!(
        group(2).local_replica().on_accept(&v1).await,
        PxAcceptReply::Accepted { .. }
    ));

    let v2 = entry(2, 1, b"v2");
    for id in [1, 3] {
        assert!(matches!(
            group(id).local_replica().on_accept(&v2).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
    group(1).local_replica().learn_chosen(&v2, &[]).await;

    cluster.nodes()[0].shutdown(Duration::from_secs(1)).await;
    let leader = group(recovering_leader);
    assert!(leader.local_replica().become_candidate(3));
    leader.local_replica().become_leader();
    leader.stamp_proposing_term(3);
    tokio::time::timeout(
        Duration::from_secs(10),
        leader.run_bulk_phase1(3, 0, 1, leader.election_config(), CancellationToken::new()),
    )
    .await
    .expect("recovery of one slot finishes");
    assert!(leader.leader_read_ready(), "recovery chose the slot");

    for id in [1, 2, 3] {
        let accepted = group(id).local_replica().accepted_at(1).await.unwrap();
        assert_eq!(
            accepted.payload.to_bytes(),
            v2.payload.to_bytes(),
            "replica {id} holds another value than the chosen one (stale leader {stale_leader})"
        );
    }
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_keeps_the_value_a_later_term_chose_over_a_higher_stale_ballot() {
    chosen_value_survives_recovery(3, 3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_by_the_holder_of_the_stale_value_adopts_the_chosen_one() {
    chosen_value_survives_recovery(3, 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_keeps_the_value_a_later_term_chose_over_an_equal_stale_ballot() {
    chosen_value_survives_recovery(1, 3).await;
}

/// Replica 2 holds v1 from term 1 of leader 1. Leader 1 leads term 2 as
/// well and has v2 chosen there with the same ballot `(0, 1)`. Its
/// `ChosenNotice` reaches replica 2 before the Accept of v2 does: replica 2
/// must not take its v1 for the chosen value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chosen_notice_of_a_later_term_does_not_confirm_an_earlier_terms_value() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let leader = cluster.nodes()[0].get_group(1).unwrap();
    let follower = cluster.nodes()[1].get_group(1).unwrap();
    let replica = follower.local_replica();
    let entry = |term: u64, value: &[u8]| PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(0, 1),
        term,
        payload: bytes::Bytes::from(encode_put_payload(b"key", value)).into(),
    };
    // The notice names v2 of term 2.
    let chosen = entry(2, b"v2").number();
    let notify = || {
        leader
            .get_remote_replica(2)
            .unwrap()
            .send_chosen_notice(1, chosen, 1)
            .unwrap();
    };

    // Sent over the wire, which also opens the connection the notice uses.
    assert!(matches!(
        leader
            .get_remote_replica(2)
            .unwrap()
            .send_accept(&entry(1, b"v1"), 1, 0)
            .await,
        Ok(PxAcceptReply::Accepted { .. })
    ));
    notify();
    wait_until("the notice is handled", || replica.last_chosen_slot() == 1).await;
    assert_eq!(
        replica.contiguous_chosen(),
        0,
        "v1 of term 1 passed for the chosen value"
    );
    assert_eq!(replica.contiguous_applied(), 0);

    // The Accept of v2 arrives; the same notice now names the value it holds.
    assert!(matches!(
        replica.on_accept(&entry(2, b"v2")).await,
        PxAcceptReply::Accepted { .. }
    ));
    notify();
    wait_until("v2 is applied", || replica.contiguous_applied() == 1).await;
    assert_eq!(replica.accepted_at(1).await.unwrap().term, 2);
    cluster.shutdown().await;
}

/// Leader 1 finds another proposer's value in its first slot, has it chosen
/// there and is about to take the next slot for its own value. Before it
/// does, it becomes a follower of term 5. It must stop there: a proposal of
/// term 5 with ballot `(0, 1)` would pass for one of that term's leader, who
/// alone may write to a new slot without a Prepare.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deposed_leader_does_not_propose_in_the_term_that_deposed_it() {
    let cluster = start_cluster(&[1, 2, 3], 1).await;
    let group = |id: usize| cluster.nodes()[id - 1].get_group(1).unwrap();
    let leader = group(1);
    for id in [2, 3] {
        let other = PxLogEntry {
            slot: 1,
            ballot: PxBallot::new(10, 99),
            term: 0,
            payload: bytes::Bytes::from(encode_put_payload(b"other", b"x")).into(),
        };
        assert!(matches!(
            group(id).local_replica().on_accept(&other).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
    // Holds the leader between the two slots: slot 1 is chosen, not applied.
    let between_slots = Arc::new(tokio::sync::Notify::new());
    leader
        .local_replica()
        .learner
        .set_apply_gate_for_tests(Arc::clone(&between_slots));

    let proposal = {
        let leader = leader.clone();
        tokio::spawn(async move {
            leader
                .propose(encode_put_payload(b"key", b"mine"), None, None)
                .await
        })
    };
    wait_until("slot 1 is chosen", || {
        leader.local_replica().contiguous_chosen() == 1
    })
    .await;
    leader.local_replica().become_follower(5);
    between_slots.notify_one();

    let result = tokio::time::timeout(Duration::from_secs(10), proposal)
        .await
        .expect("the proposal returns")
        .unwrap();
    assert!(
        matches!(result, ProposeResult::NotLeader { .. }),
        "a follower of term 5 proposed: {result:?}"
    );
    for id in [1, 2, 3] {
        let accepted = group(id).local_replica().accepted_at(2).await;
        assert!(
            accepted.is_none(),
            "replica {id} accepted {:?} from a follower",
            accepted.map(|entry| entry.number())
        );
    }
    cluster.shutdown().await;
}

async fn wait_until(what: &str, done: impl Fn() -> bool) {
    let start = std::time::Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(5), "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
