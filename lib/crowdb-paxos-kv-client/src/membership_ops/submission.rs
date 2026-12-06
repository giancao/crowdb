// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Submits the membership operations of a group to Group 0 and follows
//! them.
//!
//! A console checks an operation as far as Group 0 and the nodes tell at
//! once, records it and may leave: the leader of Group 0 carries it out.
//! The checks only make an error known at once; whoever carries the
//! operation out checks again.

use std::time::Duration;

use crowdb_protocol::kv_membership::{
    GroupMembership, GroupMembershipState, GroupOperation, GroupOperationKind, GroupOperationState,
};

use super::{
    check_add_replica, check_remove_replica, check_remove_unreachable_replica, check_replace_damaged_replica,
    MembershipContext,
};
use crate::mgmt::{Error, Result};

/// The operation in progress for the group, when it has one.
///
/// # Errors
/// Returns the error of the Group 0 read.
pub async fn in_progress(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
) -> Result<Option<GroupOperation>> {
    let current = ctx.operations().read(store_id, group_id).await?;
    Ok(current
        .map(|current| current.record().clone())
        .filter(|record| record.state.in_progress()))
}

/// An interrupted install belongs to the operation that moves that member.
/// A replacement may already be installing its allocated new identity.
pub(super) fn check_recorded_install(
    record: &GroupMembership,
    kind: GroupOperationKind,
    replacement: Option<(u64, u64)>,
) -> Result<()> {
    if record.installation == GroupMembershipState::Ready {
        return Ok(());
    }
    if super::change_of(record).is_some_and(|change| match kind {
        GroupOperationKind::AddReplica { node_id } => change.adds && change.node_id == node_id,
        GroupOperationKind::RemoveReplica { replica_id, .. } => {
            !change.adds && change.replica_id == replica_id
        }
        GroupOperationKind::ReplaceReplica { replica_id } => replacement.is_some_and(|(node_id, new_id)| {
            change.node_id == node_id
                && if change.adds {
                    change.replica_id == new_id
                } else {
                    change.replica_id == replica_id
                }
        }),
    }) {
        return Ok(());
    }
    Err(Error::Conflict {
        kind: "another membership change is installing".into(),
        id: format!("{}/{} epoch {}", record.store_id, record.group_id, record.epoch),
    })
}

/// Check `kind` and record it as the operation of the group.
///
/// # Errors
/// Returns what the check refuses. A group that has an operation in
/// progress, and Group 0 itself, return an operation conflict.
pub async fn submit(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    kind: GroupOperationKind,
) -> Result<GroupOperation> {
    if store_id == 0 && group_id == 0 {
        return Err(crate::operation::group_zero().into());
    }
    let active = in_progress(ctx, store_id, group_id).await?;
    if let GroupOperationKind::RemoveReplica {
        replica_id,
        unreachable: true,
    } = kind
    {
        // The way out of a change that is recorded and waits for a node:
        // this removal takes the place of the operation in progress.
        check_remove_unreachable_replica(ctx, store_id, group_id, replica_id).await?;
        let submitted = ctx.operations().supersede(store_id, group_id, kind).await?;
        return Ok(submitted.record().clone());
    }
    // Told before the checks: what they read is changing under an
    // operation in progress.
    if let Some(current) = active {
        return Err(Error::KvClient(crate::Error::OperationConflict {
            store_id,
            group_id,
            reason: format!("operation {} is in progress", current.id),
        }));
    }
    if let Some(recorded) = ctx.membership().read(store_id, group_id).await? {
        check_recorded_install(recorded.record(), kind, None)?;
    }
    match kind {
        GroupOperationKind::AddReplica { node_id } => {
            check_add_replica(ctx, store_id, group_id, node_id).await?;
        }
        GroupOperationKind::RemoveReplica { replica_id, .. } => {
            check_remove_replica(ctx, store_id, group_id, replica_id).await?;
        }
        GroupOperationKind::ReplaceReplica { replica_id } => {
            check_replace_damaged_replica(ctx, store_id, group_id, replica_id).await?;
        }
    }
    let submitted = ctx.operations().submit(store_id, group_id, kind).await?;
    Ok(submitted.record().clone())
}

/// Whether an operation in this state is no longer carried on: it ended,
/// or it stopped and waits for the operator.
#[must_use]
pub const fn at_rest(state: GroupOperationState) -> bool {
    !matches!(
        state,
        GroupOperationState::Submitted | GroupOperationState::Running
    )
}

/// How an operation at rest is reported: the line that says what it did
/// when it succeeded, otherwise the state it rests in and why.
///
/// # Errors
/// Returns the report of an operation that did not succeed.
pub fn outcome(operation: &GroupOperation) -> std::result::Result<String, String> {
    let (id, store_id, group_id) = (operation.id, operation.store_id, operation.group_id);
    let why = || {
        operation
            .error
            .as_ref()
            .map_or_else(String::new, |error| format!(": {error}"))
    };
    let replica = operation
        .replica_id
        .map_or_else(|| "a replica".to_owned(), |id| format!("replica {id}"));
    match operation.state {
        GroupOperationState::Succeeded => Ok(match operation.kind {
            GroupOperationKind::AddReplica { .. } => {
                format!("added {replica} to group {group_id} in store {store_id}")
            }
            GroupOperationKind::RemoveReplica { replica_id, .. } => {
                format!("removed replica {replica_id} from group {group_id} in store {store_id}")
            }
            GroupOperationKind::ReplaceReplica { replica_id } => {
                format!("replaced replica {replica_id} by {replica} in group {group_id} in store {store_id}")
            }
        }),
        GroupOperationState::Failed => Err(format!("operation {id} failed{}", why())),
        GroupOperationState::Stopped => Err(format!("operation {id} stopped{}", why())),
        GroupOperationState::Cancelled => Err(format!("operation {id} was cancelled")),
        GroupOperationState::Submitted | GroupOperationState::Running => {
            Err(format!("operation {id} is in progress"))
        }
    }
}

/// What [`follow`] tells its caller each time it looked at the operation.
#[derive(Debug)]
pub enum Followed<'a> {
    /// The record as it stands.
    Record(&'a GroupOperation),
    /// Group 0 did not answer: the operation is looked at again.
    Unread(&'a crate::Error),
}

/// Follow operation `id` of the group until it is at rest, reading its
/// record every `every`. `seen` is told every look. Returns the record at
/// rest.
///
/// # Errors
/// Returns [`Error::NotFound`] when the group no longer holds operation
/// `id`: it ended and the record of a later operation replaced it.
pub async fn follow(
    ctx: &MembershipContext,
    store_id: u64,
    group_id: u64,
    id: u64,
    every: Duration,
    mut seen: impl FnMut(Followed<'_>),
) -> Result<GroupOperation> {
    let operations = ctx.operations();
    loop {
        match operations.read(store_id, group_id).await {
            Ok(Some(current)) if current.record().id == id => {
                let record = current.record();
                seen(Followed::Record(record));
                if at_rest(record.state) {
                    return Ok(record.clone());
                }
            }
            Ok(_) => {
                return Err(Error::NotFound {
                    kind: "membership operation".into(),
                    id: format!("{id} of group {store_id}/{group_id}"),
                });
            }
            Err(error @ crate::Error::OperationConflict { .. }) => return Err(error.into()),
            Err(error) => seen(Followed::Unread(&error)),
        }
        tokio::time::sleep(every).await;
    }
}
