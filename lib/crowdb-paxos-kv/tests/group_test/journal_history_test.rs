// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Applied slots leave the acceptor's memory once the journal holds their
//! record. What other members and `JournalScan` ask of them is then read
//! from the journal, the active segment included, and is the same as before.

use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use crowdb_paxos_kv::cluster::group::PxGroup;
use crowdb_paxos_kv::cluster::kv_store::KvStore;
use crowdb_paxos_kv::cluster::{PxKvStore, PxLocalReplica, PxLocalReplicaRole};
use crowdb_paxos_kv::common::config::WalConfig;
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry, PxPrepareReply};
use crowdb_paxos_kv::rpc::ReadMode;
use crowdb_paxos_kv::wal::{IoBackend, MemBlockDevice, WalEngine};

use crate::test_util::encode_put_payload;

fn entry(slot: u64) -> PxLogEntry {
    PxLogEntry {
        slot,
        ballot: PxBallot::new(0, 1),
        term: 1,
        payload: Bytes::from(encode_put_payload(b"key", &slot.to_le_bytes())).into(),
    }
}

async fn accept_and_apply(replica: &PxLocalReplica, slots: u64) {
    for slot in 1..=slots {
        assert!(matches!(
            replica.on_accept(&entry(slot)).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
    for slot in 1..=slots {
        replica.learn_chosen(&entry(slot), &[]).await;
    }
    assert_eq!(replica.contiguous_applied(), slots);
}

#[tokio::test]
async fn applied_slots_are_answered_from_the_journal_after_they_leave_memory() {
    let wal = WalEngine::create(
        Arc::new(IoBackend::MemBlock(MemBlockDevice::new())),
        WalConfig {
            wal_disks: vec![PathBuf::from("/journal")],
            ..WalConfig::default()
        },
        1,
    )
    .await
    .unwrap();
    let mut replica = PxLocalReplica::new(2, PxLocalReplicaRole::Follower);
    replica.set_wal(wal);
    accept_and_apply(&replica, 5).await;
    // Only the entry of the highest accepted slot stays, for the log tip.
    assert_eq!(replica.acceptor.retained_slots(), 1);
    assert_eq!(replica.accepted_log_tip(), (1, 5));

    let reply = replica.answer_resolve_query(1, 5).await.unwrap();
    assert_eq!(reply.contiguous_applied, 5);
    let reported: Vec<_> = reply
        .slots
        .iter()
        .map(|held| (held.slot, held.number, held.durable))
        .collect();
    let expected: Vec<_> = (1..=5).map(|slot| (slot, entry(slot).number(), true)).collect();
    assert_eq!(reported, expected);
    let wanted = [(2, entry(2).number()), (4, entry(4).number())];
    assert_eq!(
        replica.answer_resolve_fetch(&wanted).await.unwrap(),
        [entry(2), entry(4)]
    );
    assert_eq!(replica.accepted_at(3).await, Some(entry(3)));

    // A late Prepare or Accept for a cleared slot is answered `Decided` and
    // leaves nothing behind in memory.
    assert_eq!(
        replica.on_prepare(2, PxBallot::new(9, 3), 1).await,
        PxPrepareReply::Decided { slot: 2 }
    );
    assert_eq!(
        replica.on_accept(&entry(3)).await,
        PxAcceptReply::Decided { slot: 3 }
    );
    assert_eq!(replica.acceptor.retained_slots(), 1);

    let store = PxKvStore::new(0, "127.0.0.1:0".parse().unwrap());
    store.add_group_without_election(PxGroup::new(1, replica));
    let scan = store
        .kv_journal_scan(1, 1, 0, b"", 0, ReadMode::MinSlot as i32, 1, 1)
        .await;
    assert!(scan.ok, "{scan:?}");
    let ops: Vec<(u64, Vec<u8>)> = scan.ops.iter().map(|op| (op.slot, op.value.to_vec())).collect();
    let expected: Vec<(u64, Vec<u8>)> = (1..=5u64)
        .map(|slot| (slot, slot.to_le_bytes().to_vec()))
        .collect();
    assert_eq!(ops, expected);
}

/// A replica without a journal has only its memory: nothing leaves it.
#[tokio::test]
async fn a_replica_without_a_journal_keeps_its_applied_slots_in_memory() {
    let replica = PxLocalReplica::new(2, PxLocalReplicaRole::Follower);
    accept_and_apply(&replica, 5).await;
    assert_eq!(replica.acceptor.retained_slots(), 5);
    assert_eq!(replica.accepted_at(3).await, Some(entry(3)));
}

/// A vote compares the candidate's log with the replica's accepted tip.
/// The tip is the same once the applied slots have left memory: a replica
/// with a journal, which holds only the tip's entry, grants and refuses
/// the same candidates as one without a journal, which holds every entry.
#[tokio::test]
async fn a_vote_compares_the_same_log_tip_once_applied_slots_left_memory() {
    use crowdb_paxos_kv::cluster::replica::{ReplicaHandler, VoteRequestPayload};

    let wal = WalEngine::create(
        Arc::new(IoBackend::MemBlock(MemBlockDevice::new())),
        WalConfig {
            wal_disks: vec![PathBuf::from("/journal")],
            ..WalConfig::default()
        },
        1,
    )
    .await
    .unwrap();
    let mut cleared = PxLocalReplica::new(2, PxLocalReplicaRole::Follower);
    cleared.set_wal(wal);
    let kept = PxLocalReplica::new(2, PxLocalReplicaRole::Follower);
    for replica in [&cleared, &kept] {
        accept_and_apply(replica, 5).await;
        replica.clear_vote_lockout();
    }
    assert_eq!(cleared.acceptor.retained_slots(), 1);
    assert_eq!(kept.acceptor.retained_slots(), 5);
    assert_eq!(cleared.accepted_log_tip(), kept.accepted_log_tip());

    // The tip of both is (term 1, slot 5).
    let candidate = |tip_term, tip_slot| VoteRequestPayload {
        term: 2,
        candidate_id: 3,
        accepted_log_tip_slot: tip_slot,
        accepted_log_tip_term: tip_term,
        membership_epoch: 0,
    };
    for (tip_term, tip_slot, up_to_date) in [(1, 4, false), (0, 9, false), (1, 5, true), (1, 6, true)] {
        for replica in [&cleared, &kept] {
            let reply = replica
                .on_pre_vote(candidate(tip_term, tip_slot), 1)
                .await
                .unwrap();
            assert_eq!(
                reply.granted,
                up_to_date,
                "candidate tip ({tip_term}, {tip_slot}) against {:?}",
                replica.accepted_log_tip()
            );
        }
    }
    for replica in [&cleared, &kept] {
        let refused = replica.on_request_vote(candidate(1, 4), 1).await.unwrap();
        assert!(!refused.granted);
        let granted = replica.on_request_vote(candidate(1, 5), 1).await.unwrap();
        assert!(granted.granted);
    }
}

/// A restart does not load the journal behind the engine's coverage: the
/// sealed segment that holds only covered slots is not read, and the
/// covered slots of the other segments are not kept in memory. What other
/// members ask of those slots is read from the journal.
#[tokio::test]
async fn a_restart_leaves_the_covered_history_in_the_journal_and_answers_from_it() {
    use crowdb_paxos_kv::kv::{Batch, BatchOp, CrowdbTreeConfig, CrowdbTreeEngine, KVEngine, Op};
    use crowdb_paxos_kv::wal::record::WALRecord;
    use crowdb_paxos_kv::wal::replay::replay_group_after;

    let root = crowdb_test_harness::test_dirs::tempdir_in_test_data("journal-history-restart");
    let backend = Arc::new(IoBackend::File);
    let config = WalConfig::with_root(root.path().to_path_buf());
    let disks = config.wal_disks.clone();
    // Segment 1 holds slots 1..=3, segment 2 slots 4..=6.
    let wal = WalEngine::create(backend.clone(), config.clone(), 1)
        .await
        .unwrap();
    for slot in 1..=6 {
        wal.append(&WALRecord::from_accepted(1, &entry(slot)))
            .await
            .unwrap();
        if slot == 3 {
            wal.seal_all().await.unwrap();
        }
    }
    wal.seal_all().await.unwrap();
    drop(wal);

    // The engine durably holds slots 1..=4.
    let engine = CrowdbTreeEngine::open(&CrowdbTreeConfig {
        page_store: Some(Arc::new(crowdb_tree_ffi::PageStore::open_mem(4096).unwrap())),
        ..Default::default()
    })
    .unwrap();
    for slot in 1..=4u64 {
        let batch = Batch {
            ops: vec![BatchOp {
                key: Bytes::from_static(b"key"),
                op: Op::Put(Bytes::copy_from_slice(&slot.to_le_bytes())),
            }],
        };
        engine.apply(slot, &batch).await.unwrap();
    }
    engine.handle().flush().unwrap();
    assert!(
        engine
            .persist_snapshot_async()
            .unwrap()
            .await
            .unwrap()
            .durable_committed
    );
    assert_eq!(engine.resume_from_slot(), 4);

    let mut journal = replay_group_after(&backend, &disks, 1, engine.resume_from_slot())
        .await
        .unwrap();
    assert_eq!(journal.unread_segments, [1]);
    let wal = WalEngine::create_from_replay(
        backend,
        config,
        1,
        journal.max_segment_id,
        std::mem::take(&mut journal.index),
        &journal.pending_entries,
    )
    .await
    .unwrap();
    let mut replica = PxLocalReplica::restore_from_replay_with_engine(
        2,
        PxLocalReplicaRole::Follower,
        &journal,
        Box::new(engine),
    )
    .await
    .unwrap();
    replica.set_wal(wal);
    assert_eq!(replica.contiguous_applied(), 4);
    // Slots 5 and 6: accepted after the coverage, not proven yet.
    assert_eq!(replica.acceptor.retained_slots(), 2);
    assert_eq!(replica.accepted_log_tip(), (1, 6));

    let reply = replica.answer_resolve_query(1, 6).await.unwrap();
    let reported: Vec<_> = reply
        .slots
        .iter()
        .map(|held| (held.slot, held.number, held.durable))
        .collect();
    let expected: Vec<_> = (1..=6).map(|slot| (slot, entry(slot).number(), true)).collect();
    assert_eq!(reported, expected);
    let wanted = [
        (2, entry(2).number()),
        (4, entry(4).number()),
        (6, entry(6).number()),
    ];
    assert_eq!(
        replica.answer_resolve_fetch(&wanted).await.unwrap(),
        [entry(2), entry(4), entry(6)]
    );
    assert_eq!(replica.acceptor.retained_slots(), 2);
}
