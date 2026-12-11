// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Complete, epoch-qualified group membership authority.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMember {
    pub replica_id: u64,
    pub node_id: u64,
    pub endpoint: String,
    pub voting: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum GroupMembershipState {
    Installing { previous_members: Vec<GroupMember> },
    Ready,
}

/// The membership epoch of a group's first configuration: the record of it
/// carries this epoch, and its replicas hold it from their creation.
pub const FIRST_MEMBERSHIP_EPOCH: u64 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupMembership {
    pub store_id: u64,
    pub group_id: u64,
    pub epoch: u64,
    pub members: Vec<GroupMember>,
    pub installation: GroupMembershipState,
    /// Once ready: the highest slot the configuration before this epoch may
    /// have decided, fixed when enough of its members installed this epoch.
    /// The next change begins only once every member of the next
    /// configuration holds the slots up to it. While installing: the
    /// boundary of the change before, which this epoch is installed with.
    #[serde(default)]
    pub boundary_slot: Option<u64>,
}

impl GroupMembership {
    /// Validate a complete authoritative configuration without legacy defaults.
    ///
    /// # Errors
    /// Rejects epoch zero, unordered/duplicate identities, empty endpoints,
    /// or a membership with no voting replica.
    pub fn validate(&self) -> Result<(), String> {
        if self.epoch == 0 {
            return Err("membership epoch must be positive".into());
        }
        validate_members(&self.members)?;
        if let GroupMembershipState::Installing { previous_members } = &self.installation {
            if !previous_members.is_empty() {
                validate_members(previous_members)?;
            }
        }
        Ok(())
    }
}

/// Whether the voting members of `previous` that are not in `installed` are
/// a majority of `previous`: they could still decide slots in that
/// configuration, so its last slot is not known yet.
#[must_use]
pub fn uninstalled_majority(previous: &[GroupMember], installed: &[u64]) -> bool {
    let voters = previous.iter().filter(|member| member.voting);
    let behind = voters
        .clone()
        .filter(|member| !installed.contains(&member.replica_id))
        .count();
    behind > voters.count() / 2
}

/// A change moves at most one voting member in or out: only then does every
/// majority of the one configuration meet every majority of the other.
///
/// # Errors
/// Names the voting replicas that differ when there is more than one.
pub fn validate_single_voter_change(previous: &[GroupMember], next: &[GroupMember]) -> Result<(), String> {
    let voters = |members: &[GroupMember]| -> BTreeSet<u64> {
        members
            .iter()
            .filter(|member| member.voting)
            .map(|member| member.replica_id)
            .collect()
    };
    let (previous, next) = (voters(previous), voters(next));
    let changed: Vec<u64> = previous.symmetric_difference(&next).copied().collect();
    if changed.len() > 1 {
        return Err(format!(
            "a membership change moves one voting replica, not {changed:?}"
        ));
    }
    Ok(())
}

/// Sort members into canonical identity order and validate them.
///
/// # Errors
/// Rejects duplicate replica/node identities, empty endpoints or no voters.
pub fn canonical_members(mut members: Vec<GroupMember>) -> Result<Vec<GroupMember>, String> {
    members.sort_unstable_by_key(|member| member.replica_id);
    validate_members(&members)?;
    Ok(members)
}

fn validate_members(members: &[GroupMember]) -> Result<(), String> {
    let mut nodes = BTreeSet::new();
    let mut previous_replica = None;
    for member in members {
        if previous_replica.is_some_and(|previous| previous >= member.replica_id)
            || !nodes.insert(member.node_id)
        {
            return Err("membership identities must be unique and ordered".into());
        }
        if member.endpoint.trim().is_empty() {
            return Err("member endpoint must be present".into());
        }
        previous_replica = Some(member.replica_id);
    }
    if !members.iter().any(|member| member.voting) {
        return Err("membership needs a voting replica".into());
    }
    Ok(())
}

/// The step a membership change is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeStep {
    /// The leader decides the slots up to the boundary of the last change.
    Preparing,
    /// A replica leaves: it steps down, the others install the next epoch
    /// and its node deletes the group.
    Removing,
    /// The new replica is created from a snapshot or its node's Tree.
    Joining,
    /// The new replica applies and persists up to the boundary.
    CatchingUp,
    /// The change is recorded and the members install the next epoch.
    Promoting,
}

impl ChangeStep {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Removing => "removing",
            Self::Joining => "joining",
            Self::CatchingUp => "catching_up",
            Self::Promoting => "promoting",
        }
    }
}

/// What a membership operation does to its group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupOperationKind {
    /// Add a replica on the node.
    AddReplica { node_id: u64 },
    /// Remove the replica: a member, or one an addition left non-voting.
    /// With `unreachable` the member is taken out without its node: no
    /// request is sent there, and what the node holds is deleted later.
    RemoveReplica {
        replica_id: u64,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        unreachable: bool,
    },
    /// Replace the damaged replica by a new one on its node.
    ReplaceReplica { replica_id: u64 },
}

/// Where a membership operation stands. The first three states are in
/// progress, the last three are ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupOperationState {
    /// Recorded; no executor has begun it.
    Submitted,
    Running,
    /// Its change is recorded as `Installing` and cannot be carried on: it
    /// waits for the operator to have it tried again.
    Stopped,
    Succeeded,
    /// It failed before its change was recorded and was rolled back.
    Failed,
    /// It was cancelled before its change was recorded and was rolled back.
    Cancelled,
}

impl GroupOperationState {
    /// Whether the operation is in progress: its group takes no other.
    #[must_use]
    pub const fn in_progress(self) -> bool {
        matches!(self, Self::Submitted | Self::Running | Self::Stopped)
    }
}

/// The membership operation of a group: the one in progress, or the last
/// that ended. Group 0 holds at most one per group; the leader of Group 0
/// carries it out and records here how far it is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupOperation {
    pub store_id: u64,
    pub group_id: u64,
    /// Tells the operations of a group apart: each takes the next number.
    pub id: u64,
    pub kind: GroupOperationKind,
    pub state: GroupOperationState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<ChangeStep>,
    /// What the step waits for, with the values last read.
    #[serde(default)]
    pub waiting: String,
    /// The replica the operation adds, once its id is taken, or removes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica_id: Option<u64>,
    /// The node the operation adds a replica on, once it is known: a
    /// replacement adds it on the node of the replica it replaces.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_id: Option<u64>,
    /// The executor that holds the operation: the number it drew when it
    /// took the record. Zero while none has taken it.
    #[serde(default)]
    pub executor: u64,
    /// Why the operation failed or stopped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The submitter asks for the operation to be cancelled.
    #[serde(default)]
    pub cancel_requested: bool,
    pub submitted_unix_ms: u64,
    pub updated_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_unix_ms: Option<u64>,
}
