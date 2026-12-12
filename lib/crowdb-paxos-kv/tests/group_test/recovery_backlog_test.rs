// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crate::common::cluster::start_cluster;
use crowdb_paxos_kv::{
    cluster::group_election::LeaderElection,
    common::config::PxElectionConfig,
    paxos::resolve::MAX_RESOLVE_QUERY_SLOTS,
    paxos::roles::{Learner, PxAcceptReply, PxBallot, PxLogEntry},
};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn bulk_recovery_fills_its_bounded_window_before_waiting_for_peer_io() {
    let cluster = start_cluster(&[1, 2, 3], 1).await;
    let group = cluster.leader().get_group(1).unwrap();
    let config = PxElectionConfig {
        bulk_prepare_window: 4,
        ..group.election_config()
    };
    let recovery = group.run_bulk_phase1(0, 0, 12, config, CancellationToken::new());
    tokio::pin!(recovery);
    // The recovery first asks the peers what is already decided: nothing.
    // On this current-thread runtime the peers cannot answer until the test
    // yields, so the poll that follows their answers dispatches the window
    // and returns before any Prepare is answered. Slow IO at the first slot
    // must leave all four slots dispatched.
    for _ in 0..1024 {
        assert!(futures::poll!(&mut recovery).is_pending());
        if group.local_replica().highest_seen_slot() != 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    // From the first Prepare on, the test does not yield: no peer answers.
    for _ in 0..16 {
        if group.local_replica().highest_seen_slot() == 4 {
            break;
        }
        assert!(futures::poll!(&mut recovery).is_pending());
    }
    assert_eq!(group.local_replica().highest_seen_slot(), 4);
    tokio::time::timeout(Duration::from_secs(3), recovery)
        .await
        .expect("bounded recovery must finish");
    assert_eq!(group.local_replica().contiguous_applied(), 12);
    assert!(group.leader_read_ready());
    cluster.shutdown().await;
}

#[tokio::test]
async fn recovery_proves_the_open_prefix_while_its_first_apply_waits() {
    let cluster = start_cluster(&[1, 2, 3], 1).await;
    let group = cluster.leader().get_group(1).unwrap();
    let replica = group.local_replica();
    let gate = Arc::new(tokio::sync::Notify::new());
    replica.learner.set_apply_gate_for_tests(gate.clone());
    let config = PxElectionConfig {
        bulk_prepare_window: 2,
        ..group.election_config()
    };
    let recovering = group.clone();
    let recovery = tokio::spawn(async move {
        recovering
            .run_bulk_phase1(0, 0, 12, config, CancellationToken::new())
            .await;
    });
    tokio::time::timeout(Duration::from_secs(3), async {
        while replica.contiguous_chosen() < 12 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("a stalled engine must not occupy the Paxos recovery window");
    assert_eq!(replica.contiguous_applied(), 0);
    assert!(!recovery.is_finished(), "read readiness waits for apply");
    tokio::time::timeout(Duration::from_secs(3), async {
        while !recovery.is_finished() {
            gate.notify_one();
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("recovery finishes after all chosen slots are applied");
    recovery.await.unwrap();
    assert_eq!(replica.contiguous_applied(), 12);
    assert!(group.leader_read_ready());
    cluster.shutdown().await;
}

#[tokio::test]
async fn cancelling_a_pending_bulk_window_does_not_accept_its_prepared_slots() {
    let cluster = start_cluster(&[1, 2, 3], 1).await;
    let group = cluster.leader().get_group(1).unwrap();
    let config = PxElectionConfig {
        bulk_prepare_window: 4,
        ..group.election_config()
    };
    let cancel = CancellationToken::new();
    let recovery = group.run_bulk_phase1(0, 0, 12, config, cancel.clone());
    tokio::pin!(recovery);
    assert!(futures::poll!(&mut recovery).is_pending());
    cancel.cancel();
    recovery.await;
    assert_eq!(group.local_replica().contiguous_applied(), 0);
    for slot in 1..=12 {
        assert!(group.local_replica().accepted_at(slot).await.is_none());
    }
    cluster.shutdown().await;
}

/// A backlog larger than one resolve query is caught up range by range.
#[tokio::test]
async fn follower_catches_up_on_a_backlog_larger_than_one_resolve_query() {
    let cluster = start_cluster(&[1, 2, 3], 1).await;
    let leader = cluster.leader().get_group(1).unwrap();
    let follower = cluster.followers()[0].get_group(1).unwrap();
    let last = MAX_RESOLVE_QUERY_SLOTS + 1;
    for slot in 1..=last {
        let entry = PxLogEntry {
            slot,
            ballot: PxBallot::new(1, 1),
            term: 0,
            payload: bytes::Bytes::new().into(),
        };
        assert!(matches!(
            leader.local_replica().on_accept(&entry).await,
            PxAcceptReply::Accepted { .. }
        ));
        leader.local_replica().learner.learn(entry, &[]).await;
        follower.note_missing_chosen_for_tests(slot);
    }
    tokio::time::timeout(Duration::from_secs(3), async {
        while follower.local_replica().contiguous_applied() != last {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the backlog is caught up");
    // The fetched entries are applied without entering the acceptor.
    assert!(follower.local_replica().accepted_at(last).await.is_none());
    cluster.shutdown().await;
}

#[tokio::test]
async fn recovery_with_two_remote_votes_applies_their_value_over_a_stale_local_accept() {
    use crate::{common::cluster::start_cluster_without_drivers, test_util::encode_put_payload};
    let cluster = start_cluster_without_drivers(&[1, 2, 3]).await;
    let group = cluster.nodes()[0].get_group(1).unwrap();
    let local = group.local_replica();
    let entry = |term: u64, value: &[u8]| PxLogEntry {
        slot: 1,
        term,
        ballot: PxBallot::new(0, term),
        payload: bytes::Bytes::from(encode_put_payload(b"key", value)).into(),
    };
    let old = entry(1, b"X");
    assert!(matches!(
        local.on_accept(&old).await,
        PxAcceptReply::Accepted { .. }
    ));
    for (peer, term) in cluster.nodes()[1..].iter().zip([2, 3]) {
        let other = peer.get_group(1).unwrap();
        assert!(matches!(
            other.local_replica().on_accept(&entry(term, b"Y")).await,
            PxAcceptReply::Accepted { .. }
        ));
    }
    assert!(local.become_candidate(4));
    local.become_leader();
    group.stamp_proposing_term(4);
    let recovery = group.run_bulk_phase1(4, 0, 1, group.election_config(), CancellationToken::new());
    tokio::pin!(recovery);
    // Drive until local Prepare has answered but remote promises are still
    // in flight. A higher promise now excludes this replica from Phase 2.
    let promise = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            assert!(futures::poll!(&mut recovery).is_pending());
            if let Some(n) = local.promised_at(1).await.filter(|n| n.term == 4) {
                break n;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    local
        .on_prepare(1, PxBallot::new(promise.ballot.round + 1, 1), 4)
        .await;
    tokio::time::timeout(Duration::from_secs(5), recovery)
        .await
        .unwrap();
    assert!(group.leader_read_ready());
    assert_eq!(local.contiguous_applied(), 1);
    assert_eq!(local.accepted_at(1).await, Some(old));
    assert_eq!(local.learner.engine_get(b"key").await, Some((1, b"Y".to_vec())));
    cluster.shutdown().await;
}
