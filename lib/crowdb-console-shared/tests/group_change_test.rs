// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The change a group view shows is the membership operation Group 0
//! records for the group.

use crowdb_console_shared::cluster::{GroupChange, GroupChangeKind, GroupChangeStep};
use crowdb_protocol::kv_membership::{ChangeStep, GroupOperation, GroupOperationKind, GroupOperationState};

fn operation(kind: GroupOperationKind) -> GroupOperation {
    GroupOperation {
        store_id: 7,
        group_id: 70,
        id: 3,
        kind,
        state: GroupOperationState::Submitted,
        step: None,
        waiting: String::new(),
        replica_id: match kind {
            GroupOperationKind::RemoveReplica { replica_id, .. } => Some(replica_id),
            _ => None,
        },
        node_id: match kind {
            GroupOperationKind::AddReplica { node_id } => Some(node_id),
            _ => None,
        },
        executor: 0,
        error: None,
        cancel_requested: false,
        submitted_unix_ms: 100,
        updated_unix_ms: 100,
        finished_unix_ms: None,
    }
}

/// Replica 3 is the member on node 12.
fn node_of(replica_id: u64) -> Option<u64> {
    (replica_id == 3).then_some(12)
}

#[test]
fn an_addition_is_shown_from_its_submission_to_its_end() {
    let mut addition = operation(GroupOperationKind::AddReplica { node_id: 2 });
    let submitted = GroupChange::of_operation(&addition, node_of);
    assert_eq!(
        (submitted.id, submitted.state, submitted.kind),
        (
            Some(3),
            GroupOperationState::Submitted,
            GroupChangeKind::AddReplica
        )
    );
    // No executor has taken an id for the replica yet.
    assert_eq!((submitted.replica_id, submitted.node_id), (None, 2));
    assert_eq!(submitted.step, GroupChangeStep::Preparing);
    assert_eq!(
        (submitted.started_unix_ms, submitted.finished_unix_ms),
        (100, None)
    );
    let json = serde_json::to_value(&submitted).unwrap();
    assert_eq!(json["state"], "submitted");
    assert_eq!(json["id"], 3);
    assert!(json.get("replica_id").is_none(), "{json}");

    addition.state = GroupOperationState::Running;
    addition.step = Some(ChangeStep::CatchingUp);
    addition.replica_id = Some(4);
    addition.waiting = "waiting for replica 4 to apply slot 150: applied 120".into();
    let running = GroupChange::of_operation(&addition, node_of);
    assert_eq!(running.step, GroupChangeStep::CatchingUp);
    assert_eq!(running.replica_id, Some(4));
    assert_eq!(running.waiting, addition.waiting);

    // A stopped operation rests in the step it stopped in.
    addition.state = GroupOperationState::Stopped;
    addition.step = Some(ChangeStep::Promoting);
    addition.error = Some("node 2 refused the install: HTTP 409".into());
    let stopped = GroupChange::of_operation(&addition, node_of);
    assert_eq!(
        (stopped.state, stopped.step),
        (GroupOperationState::Stopped, GroupChangeStep::Promoting)
    );
    assert_eq!(stopped.error, addition.error);

    addition.finished_unix_ms = Some(900);
    for (state, step) in [
        (GroupOperationState::Succeeded, GroupChangeStep::Done),
        (GroupOperationState::Failed, GroupChangeStep::Failed),
        (GroupOperationState::Cancelled, GroupChangeStep::Failed),
    ] {
        addition.state = state;
        let ended = GroupChange::of_operation(&addition, node_of);
        assert_eq!((ended.state, ended.step), (state, step));
        assert_eq!(ended.finished_unix_ms, Some(900));
    }
}

#[test]
fn a_removal_and_a_replacement_name_the_node_of_their_member() {
    let removal = GroupChange::of_operation(
        &operation(GroupOperationKind::RemoveReplica {
            replica_id: 3,
            unreachable: false,
        }),
        node_of,
    );
    assert_eq!(removal.kind, GroupChangeKind::RemoveReplica);
    assert_eq!((removal.replica_id, removal.node_id), (Some(3), 12));
    assert_eq!(removal.replaced_replica_id, None);
    // A replica that is no member any more has no node to name.
    let gone = GroupChange::of_operation(
        &operation(GroupOperationKind::RemoveReplica {
            replica_id: 8,
            unreachable: false,
        }),
        node_of,
    );
    assert_eq!((gone.replica_id, gone.node_id), (Some(8), 0));

    let mut replacement = operation(GroupOperationKind::ReplaceReplica { replica_id: 3 });
    let submitted = GroupChange::of_operation(&replacement, node_of);
    assert_eq!(submitted.kind, GroupChangeKind::ReplaceReplica);
    assert_eq!(submitted.replaced_replica_id, Some(3));
    assert_eq!((submitted.replica_id, submitted.node_id), (None, 12));
    // Its executor writes the node and the new id before it removes the
    // member: the record tells them when the member is gone.
    replacement.node_id = Some(12);
    replacement.replica_id = Some(5);
    let begun = GroupChange::of_operation(&replacement, |_| None);
    assert_eq!((begun.replica_id, begun.node_id), (Some(5), 12));
    assert_eq!(begun.replaced_replica_id, Some(3));
}
