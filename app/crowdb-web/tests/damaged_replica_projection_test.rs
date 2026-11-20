// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A replica its node reports as damaged is shown as damaged, not as running.

use crowdb_console_shared::cluster::{GroupHealth, ReplicaDamage, ReplicaRole, ReplicaState};
use crowdb_protocol::common::ReplicaValue;
use crowdb_protocol::mgmt::{DamagedGroupStatus, GroupStatus, ReplicaStatus, StoreStatus};
use crowdb_web::project_group_for_tests;

fn member(replica_id: u64) -> ReplicaValue {
    ReplicaValue {
        store_id: 1,
        group_id: 5,
        replica_id,
        node_id: replica_id,
        role: String::new(),
        voting: true,
        endpoint: String::new(),
    }
}

/// The topology of a node that runs `replica_id` of group 5 in store 1.
fn running(replica_id: u64, leader_id: u64) -> Vec<StoreStatus> {
    vec![StoreStatus {
        store_id: 1,
        groups: vec![GroupStatus {
            group_id: 5,
            leader_id,
            local_replica_id: replica_id,
            local_replica: ReplicaStatus {
                id: replica_id,
                role: if replica_id == leader_id {
                    "Leader"
                } else {
                    "Follower"
                }
                .into(),
                ..Default::default()
            },
            ..Default::default()
        }],
        ..Default::default()
    }]
}

/// The topology of a node that holds `replica_id` of `group_id` and does not run it.
fn damaged(group_id: u64, replica_id: u64) -> Vec<StoreStatus> {
    vec![StoreStatus {
        store_id: 1,
        damaged_groups: vec![DamagedGroupStatus {
            group_id,
            replica_id,
            reason: "segment 7 has invalid regions [40..133]".into(),
            detected_unix_ms: 1_700_000_000_000,
        }],
        ..Default::default()
    }]
}

#[test]
fn a_replica_reported_damaged_is_shown_damaged_and_the_group_degraded() {
    let members = vec![member(1), member(2), member(3)];
    let view = project_group_for_tests(
        1,
        5,
        members,
        &[Some(running(1, 1)), Some(damaged(5, 2)), Some(running(3, 1))],
    );

    assert_eq!(view.state, GroupHealth::Degraded);
    let [leader, lost, follower] = view.replicas.as_slice() else {
        panic!("three replicas: {view:?}");
    };
    assert_eq!(
        (leader.role, leader.state),
        (ReplicaRole::Leader, ReplicaState::Running)
    );
    assert_eq!(leader.damage, None);
    assert_eq!(
        (lost.role, lost.state),
        (ReplicaRole::Unknown, ReplicaState::Damaged)
    );
    assert_eq!(
        lost.damage,
        Some(ReplicaDamage {
            reason: "segment 7 has invalid regions [40..133]".into(),
            detected_unix_ms: 1_700_000_000_000,
        })
    );
    assert!(!lost.engine_healthy);
    assert_eq!(follower.state, ReplicaState::Running);

    let json = serde_json::to_value(&view).unwrap();
    assert_eq!(json["replicas"][1]["state"], "damaged");
    assert_eq!(
        json["replicas"][1]["damage"]["reason"],
        "segment 7 has invalid regions [40..133]"
    );
    assert!(json["replicas"][0].get("damage").is_none());
}

/// A damaged entry of another group or another replica id on the node says
/// nothing about this member; a node that does not answer is unknown.
#[test]
fn only_the_members_own_damaged_entry_counts() {
    let members = vec![member(1), member(2), member(3)];
    let view = project_group_for_tests(1, 5, members, &[Some(running(1, 1)), Some(damaged(6, 2)), None]);
    assert_eq!(view.replicas[1].state, ReplicaState::Unknown);
    assert_eq!(view.replicas[1].damage, None);
    assert_eq!(view.replicas[2].state, ReplicaState::Unknown);
    // One of three members observed: no quorum can be seen.
    assert_eq!(view.state, GroupHealth::Unavailable);

    let members = vec![member(1), member(2), member(3)];
    let view = project_group_for_tests(
        1,
        5,
        members,
        &[Some(running(1, 1)), Some(damaged(5, 9)), Some(running(3, 1))],
    );
    assert_eq!(view.replicas[1].state, ReplicaState::Unknown);
}

/// With two of three replicas damaged no quorum is left to replace them.
#[test]
fn a_group_without_a_running_majority_is_unavailable() {
    let members = vec![member(1), member(2), member(3)];
    let view = project_group_for_tests(
        1,
        5,
        members,
        &[Some(running(1, 1)), Some(damaged(5, 2)), Some(damaged(5, 3))],
    );
    assert_eq!(view.state, GroupHealth::Unavailable);
}
