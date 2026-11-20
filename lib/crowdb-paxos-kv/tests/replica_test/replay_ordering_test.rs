// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Multi-slot WAL replay ordering edge cases.
//!
//! `restore_from_replay` rebuilds a `PxLocalReplica` from WAL replay output.
//! The journal holds what the replica accepted, not what was chosen, so the
//! restore puts the accepted entries into the acceptor and applies nothing:
//! the learner starts at the engine's durable coverage. The accepted slots
//! are applied once they are proven, here by the recovery of the replica
//! elected alone in its group.
//!
//! These tests verify:
//! - Accepted slots: in the acceptor, not applied by the restore, applied by
//!   the recovery.
//! - A hole: the recovery decides it, a no-op where nothing was accepted.
//! - Out-of-order WAL records: acceptor state rebuilt regardless of record
//!   order.
//! - Empty WAL: zero state, no panic.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use crowdb_paxos_kv::cluster::group::PxGroup;
use crowdb_paxos_kv::cluster::local_replica::{PxLocalReplica, PxLocalReplicaRole};
use crowdb_paxos_kv::common::config::WalConfig;
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry};
use crowdb_paxos_kv::wal::record::WALRecord;
use crowdb_paxos_kv::wal::replay::replay_group;
use crowdb_paxos_kv::wal::{IoBackend, WalEngine};

const GROUP: u64 = 1;
const REPLICA_ID: u64 = 7;

fn encode_put_payload(key: &[u8], value: &[u8]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(&1u16.to_le_bytes()); // op_count = 1
    buf.push(0); // flags
    let key_len = u32::try_from(key.len()).expect("key length exceeds u32");
    buf.extend_from_slice(&key_len.to_le_bytes());
    buf.extend_from_slice(key);
    let value_len = u32::try_from(value.len()).expect("value length exceeds u32");
    buf.extend_from_slice(&value_len.to_le_bytes());
    buf.extend_from_slice(value);
    buf
}

fn write_entry(slot: u64, key: &[u8], value: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot,
        ballot: PxBallot::new(1, REPLICA_ID),
        term: 1,
        payload: Bytes::from(encode_put_payload(key, value)).into(),
    }
}

async fn create_file_wal(wal_dir: PathBuf) -> Arc<WalEngine> {
    let backend = Arc::new(IoBackend::File);
    let config = WalConfig::with_root(wal_dir);
    WalEngine::create(backend, config, GROUP)
        .await
        .expect("create file-backed wal")
}

/// Commit `n` slots through the replica (accept + learn + persist watermark),
/// then seal the WAL so all records are durable on disk.
async fn commit_slots(replica: &PxLocalReplica, wal: &WalEngine, n: u64) {
    for slot in 1..=n {
        let entry = write_entry(slot, b"k", &slot.to_string().into_bytes());
        let reply = replica.on_accept(&entry).await;
        assert!(
            matches!(reply, PxAcceptReply::Accepted { .. }),
            "slot {slot} should be accepted"
        );
        replica.learn_chosen(&entry, &[]).await;
    }
    wal.seal_all().await.expect("seal");
}

async fn replay_and_restore(wal_dir: &Path) -> PxLocalReplica {
    let backend = Arc::new(IoBackend::File);
    let disks = vec![wal_dir.to_path_buf()];
    let replay = replay_group(&backend, &disks, GROUP).await.expect("replay");
    PxLocalReplica::restore_from_replay(REPLICA_ID, PxLocalReplicaRole::Leader, &replay)
        .await
        .expect("restore")
}

// ── Contiguous slots (no snapshot) ────────────────────────────

#[tokio::test]
async fn restore_contiguous_slots_all_applied() {
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("replay-ordering");
    let wal_dir = tmp.path().join("wal");

    {
        let wal = create_file_wal(wal_dir.clone()).await;
        let mut replica = PxLocalReplica::new(REPLICA_ID, PxLocalReplicaRole::Leader);
        replica.set_wal(Arc::clone(&wal));
        commit_slots(&replica, &wal, 5).await;
        assert_eq!(replica.contiguous_applied(), 5);
    }

    let restored = replay_and_restore(&wal_dir).await;
    assert_eq!(restored.contiguous_applied(), 0, "the restore applies nothing");
    assert_eq!(restored.contiguous_chosen(), 0);
    assert!(restored.learner.engine_get(b"k").await.is_none());
    let group = PxGroup::recover_single_for_tests(GROUP, restored).await;
    let restored = group.local_replica();

    // The recovery proves and applies all 5 contiguous slots, with
    // highest-slot-wins for key "k".
    assert_eq!(
        restored.contiguous_applied(),
        5,
        "all 5 slots applied after recovery"
    );
    assert_eq!(
        restored.learner.engine_get(b"k").await.map(|(_, v)| v),
        Some(b"5".to_vec()),
        "k = slot-5 value (highest-slot-wins)"
    );
    for slot in 1..=5 {
        assert!(
            restored.accepted_at(slot).await.is_some(),
            "slot {slot} in acceptor"
        );
    }
}

// ── Hole in slot range (no snapshot) ──────────────────────────

#[tokio::test]
async fn recovery_decides_a_hole_in_the_accepted_slots() {
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("replay-ordering");
    let wal_dir = tmp.path().join("wal");

    {
        let wal = create_file_wal(wal_dir.clone()).await;
        let mut replica = PxLocalReplica::new(REPLICA_ID, PxLocalReplicaRole::Leader);
        replica.set_wal(Arc::clone(&wal));

        // Accept slots 1, 2, 3 and learn all.
        for slot in 1..=3u64 {
            let entry = write_entry(slot, b"k", &slot.to_string().into_bytes());
            let _ = replica.on_accept(&entry).await;
            replica.learn_chosen(&entry, &[]).await;
        }
        assert_eq!(replica.contiguous_applied(), 3);

        // Persist slot 5 across a gap.
        let entry5 = write_entry(5, b"k", b"5");
        let _ = replica.on_accept(&entry5).await;

        wal.seal_all().await.expect("seal");
    }

    let restored = replay_and_restore(&wal_dir).await;
    assert_eq!(restored.contiguous_applied(), 0, "the restore applies nothing");
    assert!(restored.accepted_at(5).await.is_some(), "slot 5 in acceptor");
    assert!(restored.accepted_at(4).await.is_none(), "slot 4 not accepted");
    let group = PxGroup::recover_single_for_tests(GROUP, restored).await;
    let restored = group.local_replica();

    // Slot 4 is decided as a no-op; slot 5 keeps its accepted value.
    assert_eq!(restored.contiguous_applied(), 5);
    assert!(restored.accepted_at(4).await.unwrap().payload.is_empty());
    assert_eq!(
        restored.learner.engine_get(b"k").await.map(|(_, v)| v),
        Some(b"5".to_vec())
    );
}

// ── Out-of-order WAL records ──────────────────────────────────

#[tokio::test]
async fn restore_out_of_order_accepted_records() {
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("replay-ordering");
    let wal_dir = tmp.path().join("wal");

    {
        let wal = create_file_wal(wal_dir.clone()).await;

        // Manually append Accepted records out of slot order: slot 3, then 1, then 2.
        // The WAL stores them in append order; replay sorts by slot.
        let entry3 = write_entry(3, b"k", b"3");
        let entry1 = write_entry(1, b"k", b"1");
        let entry2 = write_entry(2, b"k", b"2");

        wal.append(&WALRecord::from_accepted(GROUP, &entry3))
            .await
            .expect("append 3");
        wal.append(&WALRecord::from_accepted(GROUP, &entry1))
            .await
            .expect("append 1");
        wal.append(&WALRecord::from_accepted(GROUP, &entry2))
            .await
            .expect("append 2");

        wal.seal_all().await.expect("seal");
    }

    let restored = replay_and_restore(&wal_dir).await;

    // Replay sorts by slot; the recovery applies all 3 slots in order.
    for slot in 1..=3 {
        assert!(
            restored.accepted_at(slot).await.is_some(),
            "slot {slot} in acceptor"
        );
    }
    assert_eq!(restored.contiguous_applied(), 0, "the restore applies nothing");
    let group = PxGroup::recover_single_for_tests(GROUP, restored).await;
    let restored = group.local_replica();
    assert_eq!(
        restored.contiguous_applied(),
        3,
        "all 3 slots applied after out-of-order replay"
    );
    assert_eq!(
        restored.learner.engine_get(b"k").await.map(|(_, v)| v),
        Some(b"3".to_vec()),
        "k = slot-3 value (highest-slot-wins)"
    );
}

// ── Accepted and never chosen ────────────────────────────────

/// Slots 4 and 5 were accepted and never learned: the restore does not
/// apply them, and it does not apply slots 1-3 either, since the journal
/// does not say which of its accepted values were chosen.
#[tokio::test]
async fn restore_applies_no_accepted_slot() {
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("replay-ordering");
    let wal_dir = tmp.path().join("wal");

    {
        let wal = create_file_wal(wal_dir.clone()).await;
        let mut replica = PxLocalReplica::new(REPLICA_ID, PxLocalReplicaRole::Leader);
        replica.set_wal(Arc::clone(&wal));

        // Commit slots 1-3.
        for slot in 1..=3u64 {
            let entry = write_entry(slot, b"k", &slot.to_string().into_bytes());
            let _ = replica.on_accept(&entry).await;
            replica.learn_chosen(&entry, &[]).await;
        }

        // Accept slots 4, 5 but DON'T learn them.
        let entry4 = write_entry(4, b"k", b"4");
        let entry5 = write_entry(5, b"k", b"5");
        let _ = replica.on_accept(&entry4).await;
        let _ = replica.on_accept(&entry5).await;

        wal.seal_all().await.expect("seal");
    }

    let restored = replay_and_restore(&wal_dir).await;
    assert_eq!(restored.contiguous_applied(), 0);
    assert_eq!(restored.contiguous_chosen(), 0);
    assert_eq!(restored.last_chosen_slot(), 0);
    assert!(restored.learner.engine_get(b"k").await.is_none());
    let group = PxGroup::recover_single_for_tests(GROUP, restored).await;
    let restored = group.local_replica();

    // Alone in its group, the replica's own accepts are a quorum: the
    // recovery chooses all five.
    assert_eq!(
        restored.contiguous_applied(),
        5,
        "all 5 slots applied after recovery"
    );
    assert_eq!(
        restored.learner.engine_get(b"k").await.map(|(_, v)| v),
        Some(b"5".to_vec()),
        "k = slot-5 value (highest-slot-wins)"
    );
    // All slots are in the acceptor (durable).
    assert!(restored.accepted_at(4).await.is_some(), "slot 4 in acceptor");
    assert!(restored.accepted_at(5).await.is_some(), "slot 5 in acceptor");
}

// ── Empty WAL ─────────────────────────────────────────────────

#[tokio::test]
async fn restore_empty_wal_produces_zero_state() {
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("replay-ordering");
    let wal_dir = tmp.path().join("wal");

    {
        let _wal = create_file_wal(wal_dir.clone()).await;
        // No records appended. Seal empty WAL.
        // WalEngine drops here.
    }

    let restored = replay_and_restore(&wal_dir).await;

    assert_eq!(restored.contiguous_applied(), 0);
    assert_eq!(restored.contiguous_chosen(), 0);
    assert_eq!(restored.current_term_snapshot(), 0);
    assert!(restored.accepted_at(1).await.is_none());
}
