// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! A group may lose a replica only while it still tolerates that loss.

use crowdb_console_shared::cluster::{GroupHealth, GroupView, ReplicaRole, ReplicaState, ReplicaView};

fn replica(replica_id: u64, state: ReplicaState, engine_healthy: bool) -> ReplicaView {
    ReplicaView {
        replica_id,
        node_id: replica_id,
        role: ReplicaRole::Follower,
        state,
        engine_healthy,
        crowtree_stats: None,
        election: None,
        damage: None,
        applied: None,
        catch_up_target: None,
    }
}

fn group(replicas: Vec<ReplicaView>) -> GroupView {
    GroupView {
        store_id: 7,
        group_id: 70,
        replicas,
        state: GroupHealth::Healthy,
        read_state: None,
        voting_replica_ids: None,
        membership_epoch: None,
        membership_state: None,
        change: None,
    }
}

fn running(replica_id: u64) -> ReplicaView {
    replica(replica_id, ReplicaState::Running, true)
}

#[test]
fn three_running_members_can_lose_one_and_two_cannot() {
    assert_eq!(
        group(vec![running(1), running(2), running(3)]).loss_beyond_tolerance(3),
        None
    );
    assert_eq!(
        group(vec![running(1), running(2)]).loss_beyond_tolerance(2),
        Some((1, 2, 0))
    );
    assert_eq!(group(vec![running(1)]).loss_beyond_tolerance(1), Some((1, 1, 0)));
}

#[test]
fn another_member_that_is_out_uses_the_tolerance_up() {
    for other in [
        replica(2, ReplicaState::Failed, true),
        replica(2, ReplicaState::Unknown, true),
        replica(2, ReplicaState::Damaged, true),
        replica(2, ReplicaState::Running, false),
    ] {
        assert_eq!(
            group(vec![running(1), other, running(3)]).loss_beyond_tolerance(3),
            Some((2, 3, 1))
        );
    }
    // The replica that leaves counts once, whatever its own state.
    assert_eq!(
        group(vec![
            running(1),
            running(2),
            replica(3, ReplicaState::Failed, true)
        ])
        .loss_beyond_tolerance(3),
        None
    );
}

#[test]
fn a_joining_replica_is_no_member() {
    let joining = replica(4, ReplicaState::CatchingUp, true);
    assert_eq!(
        group(vec![running(1), running(2), running(3), joining.clone()]).loss_beyond_tolerance(3),
        None
    );
    assert_eq!(
        group(vec![running(1), running(2), joining]).loss_beyond_tolerance(2),
        Some((1, 2, 0))
    );
    // Five members tolerate two out.
    let five = group(vec![
        running(1),
        running(2),
        running(3),
        running(4),
        replica(5, ReplicaState::Failed, true),
    ]);
    assert_eq!(five.loss_beyond_tolerance(1), None);
}
