// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Heartbeat handler tests for `PxLocalReplica`.
//!
//! `handle_heartbeat` is the follower-side handler for leader heartbeats.
//! It adopts a higher term, records the leader id, extends vote lockout,
//! and records the leader's commit prefix: the slots that are decided. A
//! value is applied once it is proven to be the chosen one (apply is async,
//! so tests await the apply fence before checking `contiguous_applied`).

use crowdb_paxos_kv::cluster::local_replica::{PxLocalReplica, PxLocalReplicaRole};
use crowdb_paxos_kv::cluster::replica::{HeartbeatRequestPayload, ReplicaHandler};
use crowdb_paxos_kv::metrics::MetricsRegistry;
use crowdb_paxos_kv::paxos::roles::{PxBallot, PxLogEntry, PxProposalNumber};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn heartbeat(term: u64, leader_id: u64, commit_slot: u64) -> HeartbeatRequestPayload {
    HeartbeatRequestPayload {
        term,
        leader_id,
        prev_log_slot: 0,
        prev_log_term: 0,
        committed_safe_slot: commit_slot,
        lease_grant_until_ms_mono: 0,
        t_send_ms_mono: 0,
        gc_before_slot: 0,
        gc_membership_epoch: 0,
    }
}

#[allow(clippy::cast_possible_truncation)]
fn write_entry(slot: u64, key: &[u8], value: &[u8]) -> PxLogEntry {
    let mut payload = Vec::new();
    payload.extend_from_slice(&1u16.to_le_bytes()); // op_count
    payload.push(0u8); // Put
    payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
    payload.extend_from_slice(key);
    payload.extend_from_slice(&(value.len() as u32).to_le_bytes());
    payload.extend_from_slice(value);

    PxLogEntry {
        slot,
        ballot: PxBallot::new(0, 1),
        term: 1,
        payload: bytes::Bytes::from(payload).into(),
    }
}

#[tokio::test]
async fn heartbeat_adopts_higher_term() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    assert_eq!(replica.current_term_snapshot(), 0);

    let reply = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(5, 2, 0), 1)
        .await
        .expect("heartbeat reply");

    assert!(reply.success);
    assert_eq!(replica.current_term_snapshot(), 5, "term adopted from heartbeat");
}

#[tokio::test]
async fn heartbeat_records_leader_id() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    let _ = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(1, 7, 0), 1)
        .await
        .expect("reply");

    assert_eq!(replica.believed_leader_id(), Some(7));
    assert_eq!(replica.role(), PxLocalReplicaRole::Follower);
}

#[tokio::test]
async fn heartbeat_rejects_lower_term() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    replica.become_follower(5);

    let reply = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(3, 2, 0), 1)
        .await
        .expect("reply");

    assert!(!reply.success, "lower term heartbeat → reject");
    assert_eq!(reply.term, 5, "reply reports current term");
    assert_eq!(
        replica.believed_leader_id(),
        None,
        "leader id not updated on reject"
    );
}

#[tokio::test]
async fn heartbeat_accepts_equal_term() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    replica.become_follower(3);

    let reply = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(3, 2, 0), 1)
        .await
        .expect("reply");

    assert!(reply.success, "equal term heartbeat → accept");
    assert_eq!(replica.believed_leader_id(), Some(2));
}

/// The commit prefix says that slots 1–3 are decided. The values this
/// replica accepted there may be ones that were not chosen: they are applied
/// only once the leader names the proposal it had chosen.
#[tokio::test]
async fn heartbeat_commit_prefix_does_not_apply_an_accepted_value_without_proof() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    let registry = Arc::new(Mutex::new(MetricsRegistry::new()));
    replica.set_metrics_registry(&registry, 1, 1);
    let unproven = registry
        .lock()
        .unwrap()
        .register_counter("s.1.g.1.paxos.apply_loop.skip.c");
    let entries: Vec<PxLogEntry> = (1..=3u64)
        .map(|slot| write_entry(slot, b"k", &format!("v{slot}").into_bytes()))
        .collect();
    for entry in &entries {
        let _ = replica.on_accept(entry).await;
    }

    let _ = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(1, 2, 3), 1)
        .await
        .expect("reply");
    tokio::time::timeout(Duration::from_secs(2), async {
        while unproven.snapshot().total == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the apply loop sees the decided slot");
    assert_eq!(replica.contiguous_applied(), 0);
    assert!(replica.learner.engine_get(b"k").await.is_none());

    for entry in &entries {
        assert!(replica.on_chosen_notice(entry.slot, entry.number()));
    }
    replica.await_apply_fence(3).await;
    assert_eq!(
        replica.learner.engine_get(b"k").await.map(|(_, v)| v),
        Some(b"v3".to_vec()),
        "latest value applied"
    );
}

/// A notice that names another proposal than the one accepted here proves
/// nothing about the value at hand.
#[tokio::test]
async fn a_notice_for_another_proposal_does_not_apply_the_accepted_value() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    let entry = write_entry(1, b"k", b"v1");
    let _ = replica.on_accept(&entry).await;
    let held = entry.number();
    let another = PxProposalNumber::new(entry.term + 1, entry.ballot);

    assert!(!replica.on_chosen_notice(1, another));
    let _ = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(1, 2, 1), 1)
        .await
        .expect("reply");
    tokio::task::yield_now().await;
    assert_eq!(replica.contiguous_applied(), 0);
    assert!(replica.learner.engine_get(b"k").await.is_none());

    assert!(replica.on_chosen_notice(1, held));
    replica.await_apply_fence(1).await;
    assert_eq!(
        replica.learner.engine_get(b"k").await.map(|(_, v)| v),
        Some(b"v1".to_vec())
    );
}

/// A notice for a slot this replica has applied is ignored: it records no
/// gap, whatever proposal it names.
#[tokio::test]
async fn a_notice_for_an_applied_slot_is_ignored() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);
    let registry = Arc::new(Mutex::new(MetricsRegistry::new()));
    replica.set_metrics_registry(&registry, 1, 1);
    let counter = |name: &str| {
        registry
            .lock()
            .unwrap()
            .register_counter(format!("s.1.g.1.paxos.{name}"))
    };
    let entry = write_entry(1, b"k", b"v1");
    let _ = replica.on_accept(&entry).await;
    assert!(replica.on_chosen_notice(1, entry.number()));
    replica.await_apply_fence(1).await;

    let other = write_entry(1, b"k", b"v2").number();
    assert!(!replica.on_chosen_notice(1, other));
    assert!(!replica.on_chosen_notice(1, entry.number()));
    assert_eq!(replica.noted_gap_count(), 0);
    assert_eq!(counter("chosen_notice.stale_ballot.c").snapshot().total, 0);
    assert_eq!(counter("chosen_notice.missing_value.c").snapshot().total, 0);
    assert_eq!(replica.contiguous_applied(), 1);
}

#[tokio::test]
async fn heartbeat_does_not_apply_beyond_accepted_log() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    // Accept only slot 1.
    let entry = write_entry(1, b"k", b"v1");
    let _ = replica.on_accept(&entry).await;
    assert!(replica.on_chosen_notice(1, entry.number()));

    // Heartbeat claims commit_slot=5 but we only have slot 1.
    let _ = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(1, 2, 5), 1)
        .await
        .expect("reply");
    // R63: apply is async — wait for the background loop to apply slot 1.
    replica.await_apply_fence(1).await;

    assert_eq!(
        replica.contiguous_applied(),
        1,
        "applied up to the first hole in accepted log"
    );
}

#[tokio::test]
async fn heartbeat_idempotent_for_repeated_commit_slot() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Follower);

    let entry = write_entry(1, b"k", b"v1");
    let _ = replica.on_accept(&entry).await;
    assert!(replica.on_chosen_notice(1, entry.number()));

    let _ = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(1, 2, 1), 1)
        .await
        .expect("reply");
    // R63: apply is async — wait for the background loop to apply slot 1.
    replica.await_apply_fence(1).await;
    assert_eq!(replica.contiguous_applied(), 1);

    // Repeated heartbeat with same commit_slot — no change.
    let _ = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(1, 2, 1), 1)
        .await
        .expect("reply");
    assert_eq!(replica.contiguous_applied(), 1);
}

#[tokio::test]
async fn heartbeat_from_leader_stepping_down_via_higher_term() {
    let replica = PxLocalReplica::new(1, PxLocalReplicaRole::Leader);
    replica.become_leader();
    assert!(replica.is_leader());

    // A heartbeat from a higher-term leader should step us down.
    let _ = <PxLocalReplica as ReplicaHandler>::on_heartbeat(&replica, heartbeat(10, 2, 0), 1)
        .await
        .expect("reply");

    assert_eq!(replica.role(), PxLocalReplicaRole::Follower, "stepped down");
    assert_eq!(replica.current_term_snapshot(), 10);
    assert_eq!(replica.believed_leader_id(), Some(2));
}
