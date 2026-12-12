// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_protocol::key::{KvGroupMembersKey, KvNextReplicaKey, TextKey};
use crowdb_protocol::kv_membership::{
    canonical_members, uninstalled_majority, GroupMember, GroupMembership, GroupMembershipState,
};

fn member(replica_id: u64, node_id: u64) -> GroupMember {
    GroupMember {
        replica_id,
        node_id,
        endpoint: format!("127.0.0.1:{}", 10000 + node_id),
        voting: true,
    }
}

#[test]
fn complete_membership_rejects_conflicting_identities_and_missing_authority() {
    assert!(canonical_members(vec![member(1, 1), member(1, 2)]).is_err());
    assert!(canonical_members(vec![member(1, 1), member(2, 1)]).is_err());
    assert!(canonical_members(Vec::new()).is_err());
    let mut missing = member(1, 1);
    missing.endpoint.clear();
    assert!(canonical_members(vec![missing]).is_err());
    let mut nonvoting = member(1, 1);
    nonvoting.voting = false;
    assert!(canonical_members(vec![nonvoting]).is_err());
    assert!(serde_json::from_str::<GroupMembership>(r#"{"store_id":1,"group_id":2}"#).is_err());
}

#[test]
fn installed_and_previous_members_are_canonical_epoch_qualified_configuration() {
    let members = canonical_members(vec![member(2, 2), member(1, 1)]).unwrap();
    assert_eq!(members[0].replica_id, 1);
    let mut record = GroupMembership {
        store_id: 4,
        group_id: 5,
        epoch: 2,
        members,
        installation: GroupMembershipState::Installing {
            previous_members: vec![member(1, 1)],
        },
        boundary_slot: None,
    };
    record.validate().unwrap();
    let mut missing = serde_json::to_value(&record).unwrap();
    assert_eq!(
        serde_json::from_value::<GroupMembership>(missing.clone()).unwrap(),
        record
    );
    missing.as_object_mut().unwrap().remove("boundary_slot");
    assert!(serde_json::from_value::<GroupMembership>(missing).is_err());
    record.epoch = 0;
    assert!(record.validate().is_err());
    let key = KvGroupMembersKey {
        store_id: 4,
        group_id: 5,
    };
    assert_eq!(key.to_path(), "/kv/members/4/5");
    assert_eq!(KvGroupMembersKey::from_path(&key.to_path()).unwrap(), key);
    let next = KvNextReplicaKey {
        store_id: 4,
        group_id: 5,
    };
    assert_eq!(next.to_path(), "/kv/next_replica/4/5");
    assert_eq!(KvNextReplicaKey::from_path(&next.to_path()).unwrap(), next);
}

#[test]
fn the_operation_of_a_group_has_one_key_and_names_its_state() {
    use crowdb_protocol::key::KvGroupOperationKey;
    use crowdb_protocol::kv_membership::{
        ChangeStep, GroupOperation, GroupOperationKind, GroupOperationState,
    };
    use GroupOperationState::{Cancelled, Failed, Running, Stopped, Submitted, Succeeded};
    let key = KvGroupOperationKey {
        store_id: 4,
        group_id: 5,
    };
    assert_eq!(key.to_path(), "/kv/operation/4/5");
    assert_eq!(KvGroupOperationKey::from_path(&key.to_path()).unwrap(), key);
    assert!(key.to_path().starts_with(&KvGroupOperationKey::prefix_all()));

    let operation = GroupOperation {
        store_id: 4,
        group_id: 5,
        id: 2,
        kind: GroupOperationKind::AddReplica { node_id: 7 },
        state: Running,
        step: Some(ChangeStep::CatchingUp),
        waiting: "waiting for replica 4 to apply slot 150: applied 131".into(),
        replica_id: Some(4),
        node_id: Some(7),
        executor: 9,
        error: None,
        cancel_requested: false,
        submitted_unix_ms: 10,
        updated_unix_ms: 20,
        finished_unix_ms: None,
    };
    let encoded = serde_json::to_value(&operation).unwrap();
    assert_eq!(encoded["kind"]["add_replica"]["node_id"], 7);
    assert_eq!(encoded["state"], "running");
    assert_eq!(encoded["step"], "catching_up");
    for field in ["waiting", "executor", "cancel_requested"] {
        let mut partial = encoded.clone();
        partial.as_object_mut().unwrap().remove(field);
        assert!(
            serde_json::from_value::<GroupOperation>(partial).is_err(),
            "{field}"
        );
    }
    assert_eq!(
        serde_json::from_value::<GroupOperation>(encoded).unwrap(),
        operation
    );

    for state in [Submitted, Running, Stopped] {
        assert!(state.in_progress(), "{state:?}");
    }
    for state in [Succeeded, Failed, Cancelled] {
        assert!(!state.in_progress(), "{state:?}");
    }
}

#[test]
fn a_change_moves_at_most_one_voting_replica() {
    use crowdb_protocol::kv_membership::validate_single_voter_change;
    let three = vec![member(1, 1), member(2, 2), member(3, 3)];
    let learner = GroupMember {
        voting: false,
        ..member(4, 4)
    };
    let with = |extra: &[GroupMember]| [three.as_slice(), extra].concat();
    // One in, one out, or only a non-voting replica.
    validate_single_voter_change(&three, &with(&[member(4, 4)])).unwrap();
    validate_single_voter_change(&three, &three[..2]).unwrap();
    validate_single_voter_change(&three, &with(std::slice::from_ref(&learner))).unwrap();
    validate_single_voter_change(&with(&[learner]), &with(&[member(4, 4)])).unwrap();
    // Two out, two in, or a replacement in one step.
    assert!(validate_single_voter_change(&three, &three[..1]).is_err());
    assert!(validate_single_voter_change(&three, &with(&[member(4, 4), member(5, 5)])).is_err());
    assert!(validate_single_voter_change(&three, &[member(1, 1), member(2, 2), member(4, 4)]).is_err());
}

/// The members of the earlier configuration that did not install the new
/// epoch block the boundary only when they are one of its majorities. A
/// removed member never installs: removing one of two, or one of four,
/// leaves fewer than a majority behind.
#[test]
fn only_a_majority_of_the_earlier_configuration_left_behind_blocks_the_boundary() {
    let voters = |ids: &[u64]| -> Vec<GroupMember> {
        ids.iter()
            .map(|id| GroupMember {
                replica_id: *id,
                node_id: *id,
                endpoint: format!("127.0.0.1:{id}"),
                voting: true,
            })
            .collect()
    };
    // (earlier voters, installed, blocked)
    for (previous, installed, blocked) in [
        (vec![1, 2], vec![1], false),
        (vec![1, 2], vec![], true),
        (vec![1, 2, 3], vec![1, 2], false),
        (vec![1, 2, 3], vec![1], true),
        (vec![1, 2, 3, 4], vec![1, 2], false),
        (vec![1, 2, 3, 4], vec![1], true),
        (vec![1, 2, 3, 4, 5], vec![1, 2, 3], false),
        (vec![1, 2, 3, 4, 5], vec![1, 2], true),
        (vec![], vec![], false),
    ] {
        assert_eq!(
            uninstalled_majority(&voters(&previous), &installed),
            blocked,
            "{previous:?} installed on {installed:?}"
        );
    }
    // A learner of the earlier configuration has no vote in it.
    let mut with_learner = voters(&[1, 2, 3]);
    with_learner[2].voting = false;
    assert!(!uninstalled_majority(&with_learner, &[1]));
}
