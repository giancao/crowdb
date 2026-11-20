// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Classic Paxos prepare/accept tracking on a bare `PxLocalReplica`.
//!
//! These tests exercise the full Phase-1 + Phase-2 cycle on a single replica
//! without peers: prepare → promise → accept → accepted, ballot fencing,
//! value-recovery on re-prepare, and frontier tracking (`highest_seen_slot`,
//! `accepted_at`, `promised_at`).

use crate::race::race_in_rounds;
use bytes::Bytes;
use crowdb_paxos_kv::cluster::local_replica::{PxLocalReplica, PxLocalReplicaRole};
use crowdb_paxos_kv::cluster::replica::{
    HeartbeatRequestPayload, PxReplicaError, ReplicaHandler, VoteRequestPayload,
};
use crowdb_paxos_kv::common::config::WalConfig;
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry, PxPrepareReply, PxProposalNumber};
use crowdb_paxos_kv::wal::{IoBackend, MemBlockDevice, WalEngine};
use futures::FutureExt;
use std::path::PathBuf;
use std::sync::Arc;

fn write_entry(slot: u64, ballot: PxBallot, term: u64, payload: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot,
        ballot,
        term,
        payload: Bytes::from(crate::test_util::encode_put_payload(b"key", payload)).into(),
    }
}

#[tokio::test]
async fn prepare_then_accept_succeeds() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    // Phase 1: prepare at ballot (1, 1).
    let reply = replica.on_prepare(1, PxBallot::new(1, 1), 1).await;
    assert!(matches!(
        reply,
        PxPrepareReply::Promised {
            slot: 1,
            accepted: None
        }
    ));
    assert_eq!(
        replica.promised_at(1).await,
        Some(PxProposalNumber::new(1, PxBallot::new(1, 1)))
    );

    // Phase 2: accept a value at the same ballot.
    let entry = write_entry(1, PxBallot::new(1, 1), 1, b"v1");
    let reply = replica.on_accept(&entry).await;
    assert!(matches!(reply, PxAcceptReply::Accepted { .. }));
    assert_eq!(replica.accepted_at(1).await, Some(entry));
}

#[tokio::test]
async fn prepare_rejects_lower_ballot() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    // Prepare at ballot (2, 1).
    let _ = replica.on_prepare(5, PxBallot::new(2, 1), 1).await;

    // A lower ballot (1, 1) is rejected.
    let reply = replica.on_prepare(5, PxBallot::new(1, 1), 1).await;
    assert!(matches!(reply, PxPrepareReply::Rejected { .. }));
    assert_eq!(
        replica.promised_at(5).await,
        Some(PxProposalNumber::new(1, PxBallot::new(2, 1)))
    );
}

#[tokio::test]
async fn accept_rejects_lower_ballot() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    let _ = replica.on_prepare(3, PxBallot::new(3, 1), 1).await;

    let stale = write_entry(3, PxBallot::new(2, 1), 1, b"stale");
    let reply = replica.on_accept(&stale).await;
    assert!(matches!(reply, PxAcceptReply::Rejected { .. }));
    assert!(replica.accepted_at(3).await.is_none());
}

#[tokio::test]
async fn re_prepare_returns_previously_accepted_value() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    // Prepare + accept at ballot (1, 1).
    let _ = replica.on_prepare(7, PxBallot::new(1, 1), 1).await;
    let v1 = write_entry(7, PxBallot::new(1, 1), 1, b"v1");
    let _ = replica.on_accept(&v1).await;

    // Re-prepare at a higher ballot — must return the previously accepted value.
    let reply = replica.on_prepare(7, PxBallot::new(2, 2), 2).await;
    match reply {
        PxPrepareReply::Promised { slot, accepted } => {
            assert_eq!(slot, 7);
            assert_eq!(accepted, Some(v1));
        }
        other => panic!("expected Promised with accepted value, got {other:?}"),
    }
}

#[tokio::test]
async fn highest_seen_slot_tracks_max_slot_prepared() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    assert_eq!(replica.highest_seen_slot(), 0);

    let _ = replica.on_prepare(5, PxBallot::new(1, 1), 1).await;
    assert_eq!(replica.highest_seen_slot(), 5);

    // A lower slot does not regress highest_seen_slot.
    let _ = replica.on_prepare(3, PxBallot::new(1, 1), 1).await;
    assert_eq!(replica.highest_seen_slot(), 5);

    // A higher slot advances it.
    let _ = replica.on_prepare(10, PxBallot::new(1, 1), 1).await;
    assert_eq!(replica.highest_seen_slot(), 10);
}

#[tokio::test]
async fn prepare_with_stale_term_returns_term_stale() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    replica.become_follower(5);
    assert_eq!(replica.current_term_snapshot(), 5);

    // Prepare stamped with term=1 < current_term=5.
    let reply = replica.on_prepare(1, PxBallot::new(1, 1), 1).await;
    assert!(matches!(reply, PxPrepareReply::TermStale { new_term: 5, .. }));
}

#[tokio::test]
async fn prepare_adopts_higher_term() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    assert_eq!(replica.current_term_snapshot(), 0);

    // Prepare stamped with term=9 > current_term=0.
    let reply = replica.on_prepare(1, PxBallot::new(1, 1), 9).await;
    assert!(matches!(reply, PxPrepareReply::Promised { .. }));
    assert_eq!(replica.current_term_snapshot(), 9);
}

#[tokio::test]
async fn multiple_slots_track_independently() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    // Slot 1: prepare + accept.
    let _ = replica.on_prepare(1, PxBallot::new(1, 1), 1).await;
    let e1 = write_entry(1, PxBallot::new(1, 1), 1, b"v1");
    let _ = replica.on_accept(&e1).await;

    // Slot 2: prepare + accept with a different value.
    let _ = replica.on_prepare(2, PxBallot::new(1, 1), 1).await;
    let e2 = write_entry(2, PxBallot::new(1, 1), 1, b"v2");
    let _ = replica.on_accept(&e2).await;

    // Both slots have independent accepted values.
    assert_eq!(replica.accepted_at(1).await, Some(e1));
    assert_eq!(replica.accepted_at(2).await, Some(e2));
    assert_eq!(replica.highest_seen_slot(), 2);
}

#[tokio::test]
async fn learn_chosen_advances_applied_frontier() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Leader);

    // Prepare + accept + learn slot 1.
    let _ = replica.on_prepare(1, PxBallot::new(0, 1), 1).await;
    let entry = write_entry(1, PxBallot::new(0, 1), 1, b"v1");
    let _ = replica.on_accept(&entry).await;
    replica.learn_chosen(&entry, &[]).await;

    assert_eq!(replica.contiguous_applied(), 1);
    assert_eq!(replica.contiguous_chosen(), 1);
}

#[tokio::test]
async fn note_chosen_advances_last_chosen_without_applying() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    // A chosen notice for slot 5 without a value — only the high-water mark moves.
    assert!(replica.note_chosen(5, 1));
    assert_eq!(replica.last_chosen_slot(), 5);
    assert_eq!(replica.contiguous_chosen(), 0, "no payload applied");
    assert_eq!(replica.contiguous_applied(), 0);
}

/// An Accept of one term and a vote for a later term race on a replica. The
/// vote is a promise to the later term for every slot, and its reply tells
/// the candidate the highest slot the replica has seen: a new leader takes
/// the slots above it for untouched and writes them without a Prepare. An
/// Accept that takes effect after that reply must be refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accept_that_a_later_terms_vote_does_not_cover_is_refused() {
    const ROUNDS: u64 = 100_000;
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    // A vote does not hold back the next one.
    replica.set_lease_duration_ms(0);
    let runtime = tokio::runtime::Handle::current();
    // Round `slot`: an Accept of term `2 * slot - 1` on that slot, and a
    // vote for term `2 * slot`.
    let (ceilings, accepted) = race_in_rounds(
        ROUNDS,
        |slot| {
            let _runtime = runtime.enter();
            let reply = replica
                .on_request_vote(vote_request(2 * slot), 1)
                .now_or_never()
                .unwrap()
                .unwrap();
            assert!(reply.granted);
            reply.highest_seen_slot
        },
        |slot| {
            let _runtime = runtime.enter();
            let entry = write_entry(slot, PxBallot::new(0, 3), 2 * slot - 1, b"v");
            replica.on_accept(&entry).now_or_never().unwrap()
        },
        |_| {},
    );
    let uncovered: Vec<_> = ceilings
        .iter()
        .zip(&accepted)
        .zip(1..)
        .filter(|((ceiling, accepted), slot)| {
            matches!(accepted, PxAcceptReply::Accepted { .. }) && **ceiling < *slot
        })
        .map(|(_, slot): (_, u64)| slot)
        .collect();
    assert!(
        uncovered.is_empty(),
        "{} of {ROUNDS} accepts took effect after a later term's vote reply left their slot out, first {:?}",
        uncovered.len(),
        uncovered.first()
    );
}

/// A vote and a heartbeat of two terms race. Each publishes its term to the
/// lock-free snapshot the Prepare and Accept fences read, after releasing
/// the election state: the snapshot must end at the higher of the two.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_term_snapshot_follows_the_election_state_under_racing_handlers() {
    const ROUNDS: u64 = 400_000;
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    replica.set_lease_duration_ms(0);
    let runtime = tokio::runtime::Handle::current();
    let mut behind = Vec::new();
    // Round `n`: a vote for term `2 * n - 1` and a heartbeat of term `2 * n`.
    race_in_rounds(
        ROUNDS,
        |round| {
            let _runtime = runtime.enter();
            let _ = replica
                .on_request_vote(vote_request(2 * round - 1), 1)
                .now_or_never()
                .unwrap();
        },
        |round| {
            let _runtime = runtime.enter();
            let request = HeartbeatRequestPayload {
                term: 2 * round,
                leader_id: 2,
                prev_log_slot: 0,
                prev_log_term: 0,
                committed_safe_slot: 0,
                lease_grant_until_ms_mono: 0,
                t_send_ms_mono: 0,
                gc_before_slot: 0,
                gc_membership_epoch: 0,
            };
            let _ = replica.on_heartbeat(request, 1).now_or_never().unwrap();
        },
        |round| {
            if replica.current_term_snapshot() != replica.current_term() {
                behind.push((round, replica.current_term_snapshot(), replica.current_term()));
            }
        },
    );
    assert!(
        behind.is_empty(),
        "the term snapshot fell behind the election state in {} of {ROUNDS} rounds, first {:?}",
        behind.len(),
        behind.first()
    );
}

/// Two leaders write one slot: the leader of a term with ballot `(0, 1)`,
/// and the leader of the term before it with the higher ballot `(0, 3)`.
/// The replica's term check and its acceptor write are two steps, so the
/// earlier term's Accept may pass the check and reach the acceptor last.
/// The acceptor itself refuses it: the slot keeps the later term's value,
/// which the replica has acknowledged. The later term's Accept is accepted
/// in either order, without a Prepare.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_earlier_terms_higher_ballot_does_not_replace_an_acknowledged_value() {
    const ROUNDS: u64 = 100_000;
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    let runtime = tokio::runtime::Handle::current();
    let mut held_terms = Vec::new();
    // Round `slot`: terms `2 * slot - 1` and `2 * slot` write that slot.
    let (later, _) = race_in_rounds(
        ROUNDS,
        |slot| {
            let _runtime = runtime.enter();
            let entry = write_entry(slot, PxBallot::new(0, 1), 2 * slot, b"later");
            replica.on_accept(&entry).now_or_never().unwrap()
        },
        |slot| {
            let _runtime = runtime.enter();
            let entry = write_entry(slot, PxBallot::new(0, 3), 2 * slot - 1, b"earlier");
            replica.on_accept(&entry).now_or_never().unwrap()
        },
        |slot| held_terms.push(replica.acceptor.accepted_with_durability(slot).unwrap().0.term),
    );
    let replaced: Vec<_> = later
        .iter()
        .zip(&held_terms)
        .zip(1..)
        .filter(|((reply, held_term), slot)| {
            matches!(reply, PxAcceptReply::Accepted { .. }) && **held_term != 2 * *slot
        })
        .map(|(_, slot): (_, u64)| slot)
        .collect();
    assert!(
        replaced.is_empty(),
        "{} of {ROUNDS} slots hold the earlier term's value after the later term's was acknowledged, first {:?}",
        replaced.len(),
        replaced.first()
    );
    let refused = later
        .iter()
        .filter(|reply| !matches!(reply, PxAcceptReply::Accepted { .. }))
        .count();
    assert_eq!(refused, 0, "the later term's Accept needed a Prepare first");
}

/// A promise, an accept or a vote that the journal did not take is not
/// given: after a restart the replica would not know of it.
#[tokio::test]
async fn nothing_is_acknowledged_that_the_journal_did_not_take() {
    let device = MemBlockDevice::new();
    let controller = device.controller().clone();
    let config = WalConfig {
        wal_disks: vec![PathBuf::from("/journal")],
        ..WalConfig::default()
    };
    let wal = WalEngine::create(Arc::new(IoBackend::MemBlock(device)), config, 1)
        .await
        .unwrap();
    let mut replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    replica.set_wal(wal);
    replica.clear_vote_lockout();
    controller.set_full(true);

    let promise = replica.handle_prepare(1, PxBallot::new(1, 2), 1).await;
    assert!(matches!(promise, Err(PxReplicaError::Journal(_))), "{promise:?}");

    let accept = replica
        .handle_accept(&write_entry(2, PxBallot::new(0, 2), 1, b"v"))
        .await;
    assert!(matches!(accept, Err(PxReplicaError::Journal(_))), "{accept:?}");
    let (_, durable) = replica.acceptor.accepted_with_durability(2).unwrap();
    assert!(!durable, "the entry passes for one the journal holds");

    let vote = <PxLocalReplica as ReplicaHandler>::on_request_vote(&replica, vote_request(2), 1)
        .await
        .unwrap();
    assert!(!vote.granted, "a vote the journal does not hold was granted");
}

fn vote_request(term: u64) -> VoteRequestPayload {
    VoteRequestPayload {
        term,
        candidate_id: 2,
        accepted_log_tip_slot: u64::MAX,
        accepted_log_tip_term: u64::MAX,
        membership_epoch: 0,
    }
}

/// An applied slot is decided: the replica makes no promise and accepts
/// nothing for it, whatever the number, and says so.
#[tokio::test]
async fn an_applied_slot_answers_prepare_and_accept_with_decided() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    let chosen = PxLogEntry {
        slot: 1,
        ballot: PxBallot::new(0, 2),
        term: 1,
        payload: bytes::Bytes::new().into(),
    };
    assert!(matches!(
        replica.on_accept(&chosen).await,
        PxAcceptReply::Accepted { .. }
    ));
    replica.learn_chosen(&chosen, &[]).await;
    let promised = replica.promised_at(1).await;

    assert_eq!(
        replica.on_prepare(1, PxBallot::new(9, 3), 5).await,
        PxPrepareReply::Decided { slot: 1 }
    );
    let later = PxLogEntry {
        ballot: PxBallot::new(9, 3),
        term: 5,
        ..chosen.clone()
    };
    assert_eq!(
        replica.on_accept(&later).await,
        PxAcceptReply::Decided { slot: 1 }
    );
    assert_eq!(replica.promised_at(1).await, promised);
    assert_eq!(replica.accepted_at(1).await, Some(chosen));
}
