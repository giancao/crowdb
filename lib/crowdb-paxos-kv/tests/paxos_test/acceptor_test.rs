// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Integration tests for the Paxos acceptor.
//!
//! Covers acceptor state machine invariants and ballot monotonicity.
//! Key work: prepare/promise, accept/accepted, ballot ordering, idempotency.

use crowdb_paxos_kv::paxos::acceptor::PxAcceptor;
use crowdb_paxos_kv::paxos::roles::{
    Acceptor, PxAcceptReply, PxBallot, PxLogEntry, PxPrepareReply, PxProposalNumber, SlotIndex,
};

/// The term of every proposal in the tests of ballot order.
const TERM: u64 = 1;

fn entry(slot: SlotIndex, ballot: PxBallot, payload: &[u8]) -> PxLogEntry {
    entry_of_term(slot, TERM, ballot, payload)
}

fn entry_of_term(slot: SlotIndex, term: u64, ballot: PxBallot, payload: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot,
        ballot,
        term,
        payload: bytes::Bytes::copy_from_slice(payload).into(),
    }
}

fn number(round: u64, leader_id: u64) -> PxProposalNumber {
    PxProposalNumber::new(TERM, PxBallot::new(round, leader_id))
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn prepare_promise() {
    let acc = PxAcceptor::new();
    let reply = acc.prepare(7, TERM, PxBallot::new(1, 1)).await;
    assert_eq!(
        reply,
        PxPrepareReply::Promised {
            slot: 7,
            accepted: None
        }
    );
    assert_eq!(acc.promised_at(7), Some(number(1, 1)));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn reject_lower_ballot() {
    let acc = PxAcceptor::new();
    let _ = acc.prepare(7, TERM, PxBallot::new(2, 1)).await;
    let reply = acc.prepare(7, TERM, PxBallot::new(1, 1)).await;
    assert_eq!(
        reply,
        PxPrepareReply::Rejected {
            slot: 7,
            current_promised: PxBallot::new(2, 1),
        }
    );
    assert_eq!(acc.promised_at(7), Some(number(2, 1)));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn accept_after_promise() {
    let acc = PxAcceptor::new();
    let _ = acc.prepare(7, TERM, PxBallot::new(1, 1)).await;
    let e = entry(7, PxBallot::new(1, 1), b"v1");
    let reply = acc.accept(&e).await;
    assert_eq!(
        reply,
        PxAcceptReply::Accepted {
            slot: 7,
            ballot: PxBallot::new(1, 1),
        }
    );
    assert_eq!(acc.accepted_at(7), Some(e));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn accept_rejects_lower_ballot() {
    let acc = PxAcceptor::new();
    let _ = acc.prepare(7, TERM, PxBallot::new(5, 1)).await;
    let stale = entry(7, PxBallot::new(4, 1), b"stale");
    let reply = acc.accept(&stale).await;
    assert_eq!(
        reply,
        PxAcceptReply::Rejected {
            slot: 7,
            current_promised: PxBallot::new(5, 1),
        }
    );
    assert!(acc.accepted_at(7).is_none());
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn prepare_returns_previously_accepted_value() {
    let acc = PxAcceptor::new();
    let _ = acc.prepare(7, TERM, PxBallot::new(1, 1)).await;
    let v1 = entry(7, PxBallot::new(1, 1), b"v1");
    let _ = acc.accept(&v1).await;
    let reply = acc.prepare(7, TERM, PxBallot::new(2, 2)).await;
    assert_eq!(
        reply,
        PxPrepareReply::Promised {
            slot: 7,
            accepted: Some(v1)
        }
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn ballot_ordering_is_total() {
    assert!(PxBallot::new(1, 99) < PxBallot::new(2, 0));
    assert!(PxBallot::new(2, 1) < PxBallot::new(2, 2));
    assert_eq!(PxBallot::new(3, 7), PxBallot::new(3, 7));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn equal_ballot_accept_is_idempotent() {
    let acc = PxAcceptor::new();
    let _ = acc.prepare(7, TERM, PxBallot::new(1, 1)).await;
    let e1 = entry(7, PxBallot::new(1, 1), b"v1");
    let reply1 = acc.accept(&e1).await;
    assert_eq!(
        reply1,
        PxAcceptReply::Accepted {
            slot: 7,
            ballot: PxBallot::new(1, 1),
        }
    );
    // Second accept with the same ballot must also return Accepted (C2 invariant).
    let e2 = entry(7, PxBallot::new(1, 1), b"v2");
    let reply2 = acc.accept(&e2).await;
    assert_eq!(
        reply2,
        PxAcceptReply::Accepted {
            slot: 7,
            ballot: PxBallot::new(1, 1),
        }
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn accept_without_prior_prepare() {
    let acc = PxAcceptor::new();
    let e = entry(7, PxBallot::new(3, 2), b"v1");
    let reply = acc.accept(&e).await;
    assert_eq!(
        reply,
        PxAcceptReply::Accepted {
            slot: 7,
            ballot: PxBallot::new(3, 2),
        }
    );
    assert_eq!(acc.accepted_at(7), Some(e));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn multi_slot_isolation() {
    let acc = PxAcceptor::new();
    let _ = acc.prepare(7, TERM, PxBallot::new(1, 1)).await;
    let e7 = entry(7, PxBallot::new(1, 1), b"v7");
    let _ = acc.accept(&e7).await;

    let _ = acc.prepare(8, TERM, PxBallot::new(2, 2)).await;
    let e8 = entry(8, PxBallot::new(2, 2), b"v8");
    let _ = acc.accept(&e8).await;

    // Slot 7 state is untouched by slot 8 operations.
    assert_eq!(acc.promised_at(7), Some(number(1, 1)));
    assert_eq!(acc.accepted_at(7), Some(e7));
    // Slot 8 state is independent.
    assert_eq!(acc.promised_at(8), Some(number(2, 2)));
    assert_eq!(acc.accepted_at(8), Some(e8));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn highest_seen_slot_is_monotonic_max() {
    let acc = PxAcceptor::new();
    let _ = acc.prepare(3, TERM, PxBallot::new(1, 1)).await;
    let _ = acc.prepare(7, TERM, PxBallot::new(1, 1)).await;
    let _ = acc.prepare(5, TERM, PxBallot::new(1, 1)).await;
    assert_eq!(acc.highest_seen_slot(), 7);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn accepted_log_tip_returns_highest_accepted_slot() {
    let acc = PxAcceptor::new();
    // No accepts yet.
    assert!(acc.accepted_log_tip().is_none());

    let _ = acc.accept(&entry(1, PxBallot::new(1, 1), b"v1")).await;
    let _ = acc.accept(&entry(3, PxBallot::new(1, 1), b"v3")).await;
    let _ = acc.accept(&entry(5, PxBallot::new(1, 1), b"v5")).await;

    let tip = acc.accepted_log_tip();
    assert_eq!(tip, Some((1, 5)));
}

/// Every accepted slot is below the trim point and reclaimed. The entry of
/// the highest accepted slot stays for the log tip alone: the slot itself
/// reads as trimmed.
#[tokio::test]
async fn the_log_tip_survives_a_trim_above_every_accepted_slot() {
    let acc = PxAcceptor::new();
    for slot in 1..=5 {
        acc.accept(&entry_of_term(slot, slot, PxBallot::new(0, 1), b"v"))
            .await;
    }
    acc.trim(10);
    assert_eq!(acc.reclaim(), 4);
    assert_eq!(acc.retained_slots(), 1);
    assert_eq!(acc.accepted_log_tip(), Some((5, 5)));
    assert!(acc.accepted_at(5).is_none());
    assert!(matches!(
        acc.accept(&entry_of_term(5, 9, PxBallot::new(0, 1), b"late"))
            .await,
        PxAcceptReply::Rejected { .. }
    ));

    // A later accept moves the tip; the former tip entry is reclaimed.
    acc.accept(&entry_of_term(12, 7, PxBallot::new(0, 1), b"v")).await;
    assert_eq!(acc.accepted_log_tip(), Some((7, 12)));
    assert_eq!(acc.reclaim(), 1);
    assert_eq!(acc.retained_slots(), 1);
    assert_eq!(acc.accepted_log_tip(), Some((7, 12)));
}

/// Accepts, trims and reclaims run against a reader of the tip: what it
/// reads is always the term and slot of one accepted entry, and never goes
/// back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_log_tip_is_read_from_one_entry_while_accepts_and_reclaims_run() {
    const SLOTS: u64 = 20_000;
    let acc = std::sync::Arc::new(PxAcceptor::new());
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = tokio::spawn({
        let acc = acc.clone();
        async move {
            for slot in 1..=SLOTS {
                // The term of an entry is its slot: a tip mixed from two
                // entries would show.
                acc.accept(&entry_of_term(slot, slot, PxBallot::new(0, 1), b"v"))
                    .await;
                acc.trim(slot + 1);
            }
        }
    });
    let reclaimer = tokio::spawn({
        let (acc, done) = (acc.clone(), done.clone());
        async move {
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                acc.reclaim();
                tokio::task::yield_now().await;
            }
        }
    });
    let reader = tokio::spawn({
        let (acc, done) = (acc.clone(), done.clone());
        async move {
            let mut last = 0;
            while !done.load(std::sync::atomic::Ordering::Acquire) {
                if let Some((term, slot)) = acc.accepted_log_tip() {
                    assert_eq!(term, slot, "the tip is not one entry's term and slot");
                    assert!(slot >= last, "the tip went back from {last} to {slot}");
                    last = slot;
                } else {
                    assert_eq!(last, 0, "the tip was lost after slot {last}");
                }
                tokio::task::yield_now().await;
            }
        }
    });
    writer.await.unwrap();
    done.store(true, std::sync::atomic::Ordering::Release);
    reclaimer.await.unwrap();
    reader.await.unwrap();
    acc.reclaim();
    assert_eq!(acc.accepted_log_tip(), Some((SLOTS, SLOTS)));
    assert_eq!(acc.retained_slots(), 1);
}

/// Accepts run against the clearing of applied slots and a reader of the
/// tip: every slot is applied and its record written as soon as it is
/// accepted, so the clearing may take any entry but the tip's. What the
/// reader sees is always the term and slot of one accepted entry, and
/// never goes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_log_tip_is_read_from_one_entry_while_accepts_and_applied_clears_run() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    const SLOTS: u64 = 20_000;
    let acc = std::sync::Arc::new(PxAcceptor::new());
    let applied = std::sync::Arc::new(AtomicU64::new(0));
    let done = std::sync::Arc::new(AtomicBool::new(false));
    let writer = tokio::spawn({
        let (acc, applied) = (acc.clone(), applied.clone());
        async move {
            let ballot = PxBallot::new(0, 1);
            for slot in 1..=SLOTS {
                // The term of an entry is its slot: a tip mixed from two
                // entries would show.
                acc.accept(&entry_of_term(slot, slot, ballot, b"v")).await;
                acc.mark_accepted_durable(slot, PxProposalNumber::new(slot, ballot));
                applied.store(slot, Ordering::Release);
            }
        }
    });
    let clearer = tokio::spawn({
        let (acc, applied, done) = (acc.clone(), applied.clone(), done.clone());
        async move {
            while !done.load(Ordering::Acquire) {
                acc.clear_applied(applied.load(Ordering::Acquire));
                tokio::task::yield_now().await;
            }
        }
    });
    let reader = tokio::spawn({
        let (acc, done) = (acc.clone(), done.clone());
        async move {
            let mut last = 0;
            while !done.load(Ordering::Acquire) {
                if let Some((term, slot)) = acc.accepted_log_tip() {
                    assert_eq!(term, slot, "the tip is not one entry's term and slot");
                    assert!(slot >= last, "the tip went back from {last} to {slot}");
                    last = slot;
                } else {
                    assert_eq!(last, 0, "the tip was lost after slot {last}");
                }
                tokio::task::yield_now().await;
            }
        }
    });
    writer.await.unwrap();
    done.store(true, Ordering::Release);
    clearer.await.unwrap();
    reader.await.unwrap();
    acc.clear_applied(SLOTS);
    assert_eq!(acc.accepted_log_tip(), Some((SLOTS, SLOTS)));
    assert_eq!(acc.retained_slots(), 1);
}

/// Applied slots leave memory once their record is in the journal. What
/// stays: an entry whose record is not written, until it is; and the entry
/// of the highest accepted slot, until a higher slot is accepted.
#[tokio::test]
async fn applied_slots_leave_memory_once_their_record_is_written() {
    let acc = PxAcceptor::new();
    let ballot = PxBallot::new(0, 1);
    for slot in 1..=5 {
        acc.accept(&entry(slot, ballot, b"v")).await;
    }
    acc.prepare(6, TERM, ballot).await;
    for slot in [1, 2, 4, 5] {
        acc.mark_accepted_durable(slot, number(0, 1));
    }

    // Slots 1..=4 are applied; the record of slot 3 is not written yet.
    assert_eq!(acc.clear_applied(4), 3);
    assert_eq!(acc.retained_slots(), 3);
    assert!(acc.accepted_at(1).is_none() && acc.accepted_at(4).is_none());
    assert!(!acc.accepted_with_durability(3).unwrap().1);
    acc.mark_accepted_durable(3, number(0, 1));
    assert!(
        acc.accepted_at(3).is_none(),
        "slot 3 left once its record was written"
    );

    // Slot 5 is the highest accepted slot: applied and written, it stays
    // for the log tip. The promise-only slot 6 goes.
    assert_eq!(acc.clear_applied(6), 1);
    assert_eq!(acc.retained_slots(), 1);
    assert_eq!(acc.accepted_log_tip(), Some((TERM, 5)));

    // A higher accept takes the tip, and the former tip entry leaves.
    acc.accept(&entry(9, ballot, b"v")).await;
    assert!(acc.accepted_at(5).is_none());
    assert_eq!(acc.retained_slots(), 1);
    assert_eq!(acc.accepted_log_tip(), Some((TERM, 9)));
    // Slots above what is applied are untouched.
    assert_eq!(acc.clear_applied(8), 0);
    assert!(acc.accepted_at(9).is_some());
}

#[tokio::test]
async fn reclaimed_prefix_rejects_late_requests_and_preserves_owned_payloads() {
    let acc = PxAcceptor::new();
    for slot in 1..=2049 {
        acc.accept(&entry(slot, PxBallot::new(1, 1), b"retained")).await;
    }
    let held = acc.accepted_at(1).unwrap();
    acc.trim(2048);
    acc.reclaim();
    assert_eq!(acc.retained_slots(), 2);
    assert!(acc.accepted_at(1).is_none());
    assert!(acc.accepted_at(2048).is_some());
    assert_eq!(acc.accepted_log_tip(), Some((1, 2049)));
    assert_eq!(held.payload.to_bytes().as_ref(), b"retained");
    assert!(matches!(
        acc.prepare(1, TERM, PxBallot::new(9, 9)).await,
        PxPrepareReply::Rejected { .. }
    ));
    assert!(matches!(
        acc.accept(&entry(1, PxBallot::new(9, 9), b"late")).await,
        PxAcceptReply::Rejected { .. }
    ));
    assert!(acc.accepted_at(1).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_readers_and_reclaimers_keep_live_slots_and_owned_payloads() {
    let acc = std::sync::Arc::new(PxAcceptor::new());
    for slot in 1..=2049 {
        acc.accept(&entry(slot, PxBallot::new(1, 1), b"retained")).await;
    }
    let held = acc.accepted_at(1).unwrap();
    let barrier = std::sync::Arc::new(tokio::sync::Barrier::new(5));
    let mut workers = tokio::task::JoinSet::new();
    for worker in 0..4 {
        let acc = acc.clone();
        let barrier = barrier.clone();
        workers.spawn(async move {
            barrier.wait().await;
            for slot in 1..2049 {
                if worker < 2 {
                    acc.trim(slot);
                    acc.reclaim();
                } else {
                    if let Some(value) = acc.accepted_at(slot) {
                        assert_eq!(value.payload.to_bytes().as_ref(), b"retained");
                    }
                    acc.prepare(slot, TERM, PxBallot::new(2, worker)).await;
                    acc.accept(&entry(slot, PxBallot::new(2, worker), b"retained"))
                        .await;
                }
                tokio::task::yield_now().await;
            }
        });
    }
    barrier.wait().await;
    while let Some(result) = workers.join_next().await {
        result.unwrap();
    }
    acc.reclaim();
    assert_eq!(acc.trim_slot(), 2048);
    assert_eq!(acc.retained_slots(), 2);
    assert_eq!(acc.accepted_log_tip(), Some((1, 2049)));
    assert_eq!(held.payload.to_bytes().as_ref(), b"retained");
}

#[tokio::test]
async fn reclaimed_slots_release_payload_owners_while_acceptor_stays_live() {
    use crate::payload_owner::TestPayload;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let dropped = Arc::new(AtomicUsize::new(0));
    let acc = PxAcceptor::new();
    for slot in 1..=8192 {
        acc.accept(&PxLogEntry {
            slot,
            ballot: PxBallot::new(1, 1),
            term: 1,
            payload: bytes::Bytes::from_owner(TestPayload {
                bytes: vec![42; 1024],
                dropped: dropped.clone(),
            })
            .into(),
        })
        .await;
        if slot % 128 == 0 {
            let scanned = acc.accepted_iter_range(slot - 127, slot + 1);
            assert_eq!(scanned.len(), 128);
            drop(scanned);
            acc.trim(slot);
            acc.reclaim();
        }
    }
    assert_eq!(acc.retained_slots(), 1);
    // SkipMap unlinks a slot immediately, but its default epoch collector
    // releases the payload only after readers pinned before removal leave.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while dropped.load(Ordering::Relaxed) < 8191 && std::time::Instant::now() < deadline {
        crossbeam_epoch::pin().flush();
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    assert_eq!(dropped.load(Ordering::Relaxed), 8191);
    assert!(acc.accepted_at(8192).is_some());
}

/// Steady-state proposals of every term use ballot `(0, leader_id)`. The
/// leader of a later term with a smaller id is not held back by the promise
/// an earlier term left behind.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_later_term_passes_a_higher_ballot_of_an_earlier_term() {
    let acc = PxAcceptor::new();
    let old = entry_of_term(7, 1, PxBallot::new(0, 3), b"old");
    acc.accept(&old).await;
    let _ = acc.prepare(8, 1, PxBallot::new(5, 3)).await;

    let new = entry_of_term(7, 2, PxBallot::new(0, 1), b"new");
    assert_eq!(
        acc.accept(&new).await,
        PxAcceptReply::Accepted {
            slot: 7,
            ballot: PxBallot::new(0, 1),
        }
    );
    assert_eq!(acc.accepted_at(7), Some(new.clone()));
    assert_eq!(acc.promised_at(7), Some(new.number()));
    assert_eq!(
        acc.prepare(8, 2, PxBallot::new(1, 1)).await,
        PxPrepareReply::Promised {
            slot: 8,
            accepted: None
        }
    );
}

/// A proposal of an earlier term is below the slot's promise whatever its
/// ballot. The reply names the later term, on which the proposer steps
/// down; raising its ballot would not help.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_earlier_term_is_refused_as_stale_whatever_its_ballot() {
    let acc = PxAcceptor::new();
    let new = entry_of_term(7, 2, PxBallot::new(0, 1), b"new");
    acc.accept(&new).await;

    assert_eq!(
        acc.prepare(7, 1, PxBallot::new(9, 3)).await,
        PxPrepareReply::TermStale { slot: 7, new_term: 2 }
    );
    assert_eq!(
        acc.accept(&entry_of_term(7, 1, PxBallot::new(9, 3), b"old"))
            .await,
        PxAcceptReply::TermStale { slot: 7, new_term: 2 }
    );
    assert_eq!(acc.accepted_at(7), Some(new.clone()));
    assert_eq!(acc.promised_at(7), Some(new.number()));
}

/// A Prepare and a lower Accept race on a fresh slot. Whichever takes effect
/// first decides: the promise reports the accepted value, or the Accept is
/// rejected. A promise that reports no value while the Accept is accepted
/// hides that value from the proposer of the higher ballot.
#[test]
fn a_promise_without_a_value_excludes_a_lower_accept() {
    use crate::race::race_in_rounds;
    use futures::FutureExt;
    const SLOTS: u64 = 200_000;
    let acc = PxAcceptor::new();
    let (promised, accepted) = race_in_rounds(
        SLOTS,
        |slot| {
            acc.prepare(slot, TERM, PxBallot::new(2, 2))
                .now_or_never()
                .unwrap()
        },
        |slot| {
            acc.accept(&entry(slot, PxBallot::new(1, 1), b"v"))
                .now_or_never()
                .unwrap()
        },
        |_| {},
    );
    let hidden: Vec<_> = promised
        .iter()
        .zip(&accepted)
        .zip(1..)
        .filter(|((promised, accepted), _)| {
            matches!(promised, PxPrepareReply::Promised { accepted: None, .. })
                && matches!(accepted, PxAcceptReply::Accepted { .. })
        })
        .map(|(_, slot): (_, u64)| slot)
        .collect();
    assert!(
        hidden.is_empty(),
        "{} of {SLOTS} slots accepted a ballot below a promise that reported no value, first {:?}",
        hidden.len(),
        hidden.first()
    );
}

/// Writers replace one slot's state concurrently. Every state the slot went
/// through is released with the slot, and each payload once.
#[test]
fn replaced_states_are_released_with_the_slot() {
    use crate::payload_owner::TestPayload;
    use futures::FutureExt;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    const WRITERS: u64 = 4;
    const ROUNDS: u64 = 2_000;
    let dropped = Arc::new(AtomicUsize::new(0));
    let acc = PxAcceptor::new();
    std::thread::scope(|scope| {
        for writer in 1..=WRITERS {
            let (acc, dropped) = (&acc, &dropped);
            scope.spawn(move || {
                for round in 1..=ROUNDS {
                    let ballot = PxBallot::new(round, writer);
                    let _ = acc.prepare(1, TERM, ballot).now_or_never().unwrap();
                    let payload = bytes::Bytes::from_owner(TestPayload {
                        bytes: vec![42; 16],
                        dropped: dropped.clone(),
                    });
                    let _ = acc
                        .accept(&PxLogEntry {
                            slot: 1,
                            ballot,
                            term: TERM,
                            payload: payload.into(),
                        })
                        .now_or_never()
                        .unwrap();
                }
            });
        }
    });
    let held = acc.accepted_at(1).unwrap();
    assert_eq!(held.ballot.round, ROUNDS);
    // Dropping the acceptor drops the slot at once; a reclaimed slot is
    // dropped whenever the map's deferred reclamation gets to it.
    drop(acc);
    assert_eq!(held.payload.to_bytes().as_ref(), [42; 16]);
    drop(held);
    assert_eq!(
        dropped.load(Ordering::Relaxed),
        usize::try_from(WRITERS * ROUNDS).unwrap()
    );
}

/// An entry is in the acceptor before its Accepted record is written. The
/// mark that the journal holds the record belongs to the proposal: a promise
/// that copies the entry keeps it, another proposal starts without it.
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_accepted_proposal_is_durable_once_its_record_is_written() {
    let acc = PxAcceptor::new();
    assert_eq!(acc.accepted_with_durability(7), None);
    let first = entry(7, PxBallot::new(1, 1), b"v1");
    acc.accept(&first).await;
    assert_eq!(acc.accepted_with_durability(7), Some((first.clone(), false)));

    // The record of another proposal says nothing about this one.
    acc.mark_accepted_durable(7, number(2, 1));
    assert_eq!(acc.accepted_with_durability(7), Some((first.clone(), false)));
    acc.mark_accepted_durable(7, first.number());
    assert_eq!(acc.accepted_with_durability(7), Some((first.clone(), true)));

    // A later promise and a repeated Accept hold the same proposal.
    let _ = acc.prepare(7, TERM, PxBallot::new(2, 2)).await;
    assert_eq!(acc.accepted_with_durability(7), Some((first.clone(), true)));
    let acc = PxAcceptor::new();
    acc.accept(&first).await;
    acc.mark_accepted_durable(7, first.number());
    acc.accept(&first).await;
    assert_eq!(acc.accepted_with_durability(7), Some((first.clone(), true)));

    // The next proposal is not durable; the late completion of the first
    // one's record does not mark it.
    let second = entry(7, PxBallot::new(3, 1), b"v2");
    acc.accept(&second).await;
    acc.mark_accepted_durable(7, first.number());
    assert_eq!(acc.accepted_with_durability(7), Some((second, false)));
}

/// The completion of an Accepted record and a Prepare race: the promise
/// replaces the slot's state by a copy of the entry. The mark is on the
/// state the slot ends up with, whichever of the two came first.
#[test]
fn the_durable_mark_survives_a_racing_promise() {
    use crate::race::race_in_rounds;
    use futures::FutureExt;
    const SLOTS: u64 = 200_000;
    let acc = PxAcceptor::new();
    for slot in 1..=SLOTS {
        let _ = acc
            .accept(&entry(slot, PxBallot::new(1, 1), b"v"))
            .now_or_never()
            .unwrap();
    }
    let mut lost = Vec::new();
    race_in_rounds(
        SLOTS,
        |slot| acc.mark_accepted_durable(slot, number(1, 1)),
        |slot| {
            let _ = acc
                .prepare(slot, TERM, PxBallot::new(2, 2))
                .now_or_never()
                .unwrap();
        },
        |slot| {
            if !acc.accepted_with_durability(slot).unwrap().1 {
                lost.push(slot);
            }
        },
    );
    assert!(
        lost.is_empty(),
        "{} of {SLOTS} marks were lost to a racing promise, first {:?}",
        lost.len(),
        lost.first()
    );
}
