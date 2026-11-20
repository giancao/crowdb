// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A replica that is joining a group is no member yet: the members hold it
//! as a non-voting remote. The group view lists it as catching up, with
//! what it has applied and what the leader has, and counts it in nothing.

use crowdb_console_shared::cluster::{GroupHealth, ReplicaRole, ReplicaState};
use crowdb_protocol::common::ReplicaValue;
use crowdb_protocol::mgmt::{GroupStatus, ReadStateView, RemoteStatus, ReplicaStatus, StoreStatus};
use crowdb_web::project_group_with_others_for_tests;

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

/// The topology of a node that runs `replica_id` of group 5 in store 1 and
/// has applied `applied`. `remotes` are the remotes it holds, with whether
/// each votes.
fn node(
    replica_id: u64,
    role: &str,
    voting: bool,
    applied: u64,
    remotes: &[(u64, bool)],
) -> Vec<StoreStatus> {
    vec![StoreStatus {
        store_id: 1,
        groups: vec![GroupStatus {
            group_id: 5,
            leader_id: 1,
            local_replica_id: replica_id,
            local_replica: ReplicaStatus {
                id: replica_id,
                role: role.into(),
                voting,
                ..Default::default()
            },
            remotes: remotes
                .iter()
                .map(|(id, voting)| RemoteStatus {
                    id: *id,
                    voting: *voting,
                    ..Default::default()
                })
                .collect(),
            read_state: Some(ReadStateView {
                contiguous_applied: applied,
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    }]
}

#[test]
fn a_replica_the_members_hold_as_a_non_voting_remote_is_shown_catching_up() {
    let members = vec![member(1), member(2)];
    let topologies = [
        Some(node(1, "Leader", true, 150, &[(2, true), (4, false)])),
        Some(node(2, "Follower", true, 150, &[(1, true), (4, false)])),
    ];
    // Node 9 runs the joining replica; node 8 holds nothing of the group.
    let others = [
        (8, Vec::new()),
        (9, node(4, "Follower", false, 120, &[(1, true), (2, true)])),
    ];
    let view = project_group_with_others_for_tests(1, 5, members, &topologies, &others);

    // The two members are all there is to the group's health.
    assert_eq!(view.state, GroupHealth::Healthy);
    let [leader, follower, joining] = view.replicas.as_slice() else {
        panic!("two members and the joining replica: {view:?}");
    };
    assert_eq!((leader.replica_id, leader.role), (1, ReplicaRole::Leader));
    assert_eq!((follower.replica_id, follower.role), (2, ReplicaRole::Follower));
    assert_eq!(leader.applied, None);
    assert_eq!(
        (joining.replica_id, joining.node_id, joining.state, joining.role),
        (4, 9, ReplicaState::CatchingUp, ReplicaRole::Unknown)
    );
    assert_eq!((joining.applied, joining.catch_up_target), (Some(120), Some(150)));
}

#[test]
fn a_joining_replica_whose_node_does_not_answer_is_still_listed() {
    let members = vec![member(1), member(2)];
    let topologies = [Some(node(1, "Leader", true, 150, &[(2, true), (4, false)])), None];
    let view = project_group_with_others_for_tests(1, 5, members, &topologies, &[]);
    let joining = view.replicas.last().unwrap();
    assert_eq!((joining.replica_id, joining.node_id), (4, 0));
    assert_eq!(joining.state, ReplicaState::CatchingUp);
    assert_eq!((joining.applied, joining.catch_up_target), (None, Some(150)));
    assert!(!joining.engine_healthy);
}

#[test]
fn a_voting_remote_and_a_member_are_not_listed_as_joining() {
    let members = vec![member(1), member(2)];
    // Replica 2 is a member the leader happens to hold as non-voting, and
    // replica 3 a voting remote no record names: neither is joining.
    let topologies = [
        Some(node(1, "Leader", true, 150, &[(2, false), (3, true)])),
        Some(node(2, "Follower", true, 150, &[(1, true)])),
    ];
    let view = project_group_with_others_for_tests(1, 5, members, &topologies, &[]);
    assert_eq!(view.replicas.len(), 2, "{view:?}");
}
