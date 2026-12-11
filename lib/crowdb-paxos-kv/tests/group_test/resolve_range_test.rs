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
use crowdb_paxos_kv::wal::{segment::WalSegment, IoBackend, WALRecord};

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

/// Leave segment 1 as it would be after a crash between the durable write and its seal.
async fn write_unsealed_promise(backend: &IoBackend, root: &std::path::Path, promise: &WALRecord) {
    let mut segment = WalSegment::create(backend, &root.join("group1"), 1, 1)
        .await
        .unwrap();
    segment.append(promise).await.unwrap();
    segment.fdatasync().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repairing_a_segment_fetches_chosen_bytes_without_replaying_a_minority_vote() {
    use crowdb_paxos_kv::wal::{replay::replay_group, SegmentRepairWal, WalConfig};
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let chosen = entry(7, 1, b"original");
    accept(&cluster, &[1, 2], &chosen).await;
    let healthy = group(&cluster, 2);
    healthy.local_replica().learn_chosen(&chosen, &[]).await;
    wait_applied(&healthy, 1).await;
    let pending = PxLogEntry {
        slot: 2,
        ..entry(9, 2, b"in flight")
    };
    accept(&cluster, &[2], &pending).await;
    let distant = PxLogEntry {
        slot: 1027,
        ..entry(9, 2, b"later window")
    };
    accept(&cluster, &[2, 3], &distant).await;
    let broken = group(&cluster, 1);
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("peer-segment-repair");
    let disks = [temp.path().to_path_buf()];
    let backend = Arc::new(IoBackend::block_device());
    let promise = WALRecord::from_promised(1, 1, 21, PxBallot::new(4, 3));
    write_unsealed_promise(&backend, temp.path(), &promise).await;
    let reopen = || async {
        let replay = replay_group(&backend, &disks, 1).await.unwrap();
        assert!(replay
            .pending_entries
            .iter()
            .any(|e| e.unsealed && e.entry.segment_id == 1));
        SegmentRepairWal::from_replay(
            backend.clone(),
            WalConfig::with_root(disks[0].clone()),
            1,
            &replay,
        )
        .unwrap()
    };
    let mut repair = reopen().await;
    let report = broken.repair_segment_window(&mut repair, 1, 4096).await.unwrap();
    assert!(report.trusted_quorum);
    assert_eq!(report.peer_tip, distant.slot);
    assert_eq!(report.last_queried, 1024);
    assert_eq!(report.written, 1);
    assert_eq!(report.unproven, (2..=1024).collect::<Vec<_>>());
    let second = broken
        .repair_segment_window(&mut repair, report.last_queried + 1, report.peer_tip)
        .await
        .unwrap();
    assert_eq!(second.written, 1);
    assert_eq!(second.unproven, [1025, 1026]);
    drop(repair);
    let mut repair = reopen().await;
    assert_eq!(
        broken
            .repair_segment_window(&mut repair, 1, 2)
            .await
            .unwrap()
            .written,
        0
    );
    cluster.nodes()[2].shutdown(Duration::from_secs(1)).await;
    let alone = broken.repair_segment_window(&mut repair, 1, 2).await.unwrap();
    assert!(!alone.trusted_quorum);
    assert_eq!(alone.written, 0);
    assert_eq!(alone.unproven, [1, 2]);
    broken.set_membership_boundary_slot(2);
    assert_eq!(
        broken
            .repair_segment_window(&mut repair, 2, 3)
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidInput
    );
    let repaired = replay_group(&backend, &disks, 1).await.unwrap();
    assert!(repaired.records.contains(&promise));
    assert!(repaired.records.contains(&WALRecord::from_accepted(1, &chosen)));
    assert!(repaired.records.contains(&WALRecord::from_accepted(1, &distant)));
    assert_eq!(repaired.records.len(), 3);
    assert_eq!(broken.local_replica().contiguous_applied(), 0);
    cluster.shutdown().await;
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sigkill_between_repair_windows_keeps_the_original_promise_and_each_chosen_payload_once() {
    use crowdb_paxos_kv::{
        cluster::{PxLocalReplica, PxLocalReplicaRole},
        paxos::roles::PxProposalNumber,
        wal::{replay::replay_group, SegmentRepairWal, WalConfig},
    };
    const ROOT: &str = "CROWDB_TEST_INTERRUPTED_SEGMENT_REPAIR";
    const PHASE: &str = "CROWDB_TEST_SEGMENT_REPAIR_WINDOW";
    let chosen = entry(7, 2, b"chosen before first cut");
    let second = PxLogEntry {
        slot: 1025,
        ..entry(8, 2, b"chosen before second cut")
    };
    if let Some(root) = std::env::var_os(ROOT) {
        let root = std::path::PathBuf::from(root);
        let phase = std::env::var(PHASE).unwrap();
        let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
        accept(&cluster, &[2, 3], &chosen).await;
        accept(&cluster, &[2, 3], &second).await;
        let repairer = group(&cluster, 1);
        let backend = Arc::new(IoBackend::block_device());
        let replay = replay_group(&backend, std::slice::from_ref(&root), 1)
            .await
            .unwrap();
        let mut wal =
            SegmentRepairWal::from_replay(backend, WalConfig::with_root(root.clone()), 1, &replay).unwrap();
        let first = repairer.repair_segment_window(&mut wal, 1, 1024).await.unwrap();
        assert!(first.trusted_quorum);
        assert_eq!(first.written, usize::from(phase == "1"));
        if phase == "2" {
            let tail = repairer
                .repair_segment_window(&mut wal, 1025, first.peer_tip)
                .await
                .unwrap();
            assert_eq!(tail.written, 1);
        }
        std::fs::write(root.join(format!("ack-{phase}")), []).unwrap();
        std::future::pending::<()>().await;
        return;
    }
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("killed-during-segment-repair");
    let root = tmp.path().to_path_buf();
    let backend = Arc::new(IoBackend::block_device());
    let higher = PxProposalNumber::new(21, PxBallot::new(4, 3));
    let promise = WALRecord::from_promised(1, higher.term, 1, higher.ballot);
    write_unsealed_promise(&backend, &root, &promise).await;
    for phase in 1..=2 {
        let mut child=tokio::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","resolve_range::sigkill_between_repair_windows_keeps_the_original_promise_and_each_chosen_payload_once"])
            .env(ROOT,&root).env(PHASE,phase.to_string()).kill_on_drop(true).spawn().unwrap();
        tokio::time::timeout(Duration::from_secs(40), async {
            while !root.join(format!("ack-{phase}")).is_file() {
                assert!(
                    child.try_wait().unwrap().is_none(),
                    "child exited before durable repair"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        child.kill().await.unwrap();
        let recovered = replay_group(&backend, std::slice::from_ref(&root), 1)
            .await
            .unwrap();
        assert!(recovered
            .pending_entries
            .iter()
            .any(|p| p.unsealed && p.entry.segment_id == 1));
        let mut expected = vec![promise.clone(), WALRecord::from_accepted(1, &chosen)];
        if phase == 2 {
            expected.push(WALRecord::from_accepted(1, &second));
        }
        assert_eq!(recovered.records, expected);
        let replica = PxLocalReplica::restore_from_replay(1, PxLocalReplicaRole::Follower, &recovered)
            .await
            .unwrap();
        assert_eq!(replica.promised_at(1).await, Some(higher));
        assert_eq!(replica.contiguous_applied(), 0);
    }
}
