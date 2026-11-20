// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! `JournalScan` reads the chosen op of every applied slot. Where the
//! replica applied an entry it took from another member, its own acceptor
//! holds another proposal or nothing: the scan resolves such a slot against
//! the members, and fails with the journal-gap code when they do not prove
//! it. It never returns the acceptor's other proposal.

use std::sync::Arc;
use std::time::Duration;

use crate::common::cluster::{start_cluster_without_drivers, TestCluster};
use crate::test_util::encode_put_payload;
use crowdb_paxos_kv::cluster::group::PxGroup;
use crowdb_paxos_kv::cluster::kv_store::KvStore;
use crowdb_paxos_kv::paxos::roles::{PxAcceptReply, PxBallot, PxLogEntry};
use crowdb_paxos_kv::rpc::{KvErrorCode, KvJournalScanResponse, ReadMode};

fn entry(slot: u64, term: u64, leader_id: u64, value: &[u8]) -> PxLogEntry {
    PxLogEntry {
        slot,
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

/// The ops of the applied slots from `min_slot` on, read on replica 3.
async fn scan(cluster: &TestCluster, min_slot: u64) -> KvJournalScanResponse {
    cluster.nodes()[2]
        .kv_journal_scan(1, min_slot, 0, b"", 0, ReadMode::MinSlot as i32, 1, 1)
        .await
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

/// Slot 1: replica 3 accepted X alone; replicas 1 and 2 chose Y, which
/// replica 3 applies from replica 2's entry. Slot 2: replica 3 accepted Z
/// and the leader named it chosen.
///
/// The scan gives Y for slot 1, taken from the members. With both of them
/// down slot 1 cannot be proven: the scan reports a journal gap, not X.
/// Slot 2 needs no member: the acceptor's entry there is the chosen one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slot_applied_from_another_member_is_resolved_and_never_read_from_the_acceptor() {
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let (stale, chosen) = (entry(1, 1, 3, b"X"), entry(1, 2, 1, b"Y"));
    accept(&cluster, &[3], &stale).await;
    accept(&cluster, &[1, 2], &chosen).await;
    group(&cluster, 2)
        .local_replica()
        .learn_chosen(&chosen, &[])
        .await;
    let reader = group(&cluster, 3);
    // The first round learns that the slot is decided, the second takes Y.
    reader.resolve_range_for_tests(1, 1, 0).await;
    reader.resolve_range_for_tests(1, 1, 0).await;
    wait_applied(&reader, 1).await;
    assert_eq!(reader.local_replica().accepted_at(1).await, Some(stale));

    let named = entry(2, 2, 1, b"Z");
    accept(&cluster, &[3], &named).await;
    assert!(reader.local_replica().on_chosen_notice(2, named.number()));
    wait_applied(&reader, 2).await;

    let response = scan(&cluster, 1).await;
    assert!(response.ok, "{response:?}");
    let ops: Vec<(u64, &[u8])> = response
        .ops
        .iter()
        .map(|op| (op.slot, op.value.as_ref()))
        .collect();
    assert_eq!(ops, [(1, b"Y".as_slice()), (2, b"Z".as_slice())]);

    for node in &cluster.nodes()[..2] {
        node.shutdown(Duration::from_secs(1)).await;
    }
    let response = scan(&cluster, 1).await;
    assert!(!response.ok);
    assert_eq!(
        response.error_code,
        KvErrorCode::KvErrorJournalScanGcGap as i32,
        "{response:?}"
    );
    assert!(response.ops.is_empty());

    let response = scan(&cluster, 2).await;
    assert!(response.ok, "{response:?}");
    assert_eq!(response.ops.len(), 1);
    assert_eq!(response.ops[0].value.as_ref(), b"Z");
    cluster.shutdown().await;
}
