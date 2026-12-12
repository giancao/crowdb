// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! The membership operations of every group but Group 0. This console
//! submits them to Group 0, whose leader carries them out, and reads from
//! Group 0 where they stand: every console shows the same, and none of
//! them has to keep running for an operation to complete.

use std::time::Duration;

use crowdb_console_shared::cluster::{GroupChange, NodeId};
use crowdb_console_shared::error::{Error, Result};
use crowdb_console_shared::ops::{kv_logical, OpContext};
use crowdb_paxos_kv_client::membership_ops::submission;
use crowdb_protocol::kv_membership::{GroupOperation, GroupOperationKind, GroupOperationState};

/// How often a request that waits for an operation reads its record.
const FOLLOW_EVERY: Duration = Duration::from_millis(200);

/// Whether the group is Group 0, whose members change by the console that
/// receives the request: Group 0 records no operation for itself.
pub(crate) const fn by_this_console(store_id: u64, group_id: u64) -> bool {
    store_id == 0 && group_id == 0
}

/// Check the operation and record it in Group 0.
///
/// # Errors
/// Returns what the check refuses, and an operation conflict when the
/// group has an operation in progress.
pub(crate) async fn submit(
    ctx: &OpContext,
    (store_id, group_id): (u64, u64),
    kind: GroupOperationKind,
) -> Result<GroupOperation> {
    let submitted = submission::submit(&ctx.membership_ops(), store_id, group_id, kind).await?;
    tracing::info!(
        s = store_id,
        g = group_id,
        id = submitted.id,
        kind = ?submitted.kind,
        "membership operation submitted"
    );
    Ok(submitted)
}

/// How a removal stands when its request returns.
pub(crate) enum Removal {
    /// The replica is removed, or the group with its last replica.
    Done,
    /// The operation goes on: the group view reports where it stands.
    Going(RemovalProgress),
    /// The operation came to rest without removing the replica.
    Rested(GroupOperation),
}

#[derive(serde::Serialize)]
pub(crate) struct RemovalProgress {
    operation_id: u64,
    step: Option<crowdb_protocol::kv_membership::ChangeStep>,
    waiting: String,
}

/// Submit the removal of `replica_id` and follow it for up to `wait`. The
/// last replica of a group is not removed by an operation: its group is
/// deleted, as before. With `unreachable` the member is taken out without
/// its node.
///
/// # Errors
/// As [`submit`], and what deleting the group returns.
pub(crate) async fn remove(
    ctx: &OpContext,
    (store_id, group_id): (u64, u64),
    (replica_id, unreachable): (u64, bool),
    wait: Duration,
) -> Result<Removal> {
    let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
    if let ([last], false) = (replicas.as_slice(), unreachable) {
        if last.replica_id == replica_id {
            kv_logical::remove_last_replica(ctx, store_id, group_id, replica_id).await?;
            return Ok(Removal::Done);
        }
    }
    let kind = GroupOperationKind::RemoveReplica {
        replica_id,
        unreachable,
    };
    let submitted = submit(ctx, (store_id, group_id), kind).await?;
    followed(ctx, (store_id, group_id), submitted.id, wait).await
}

/// As [`remove`] of a member that answers, and a removal of the same
/// replica that is already in progress is followed instead of refused.
///
/// # Errors
/// As [`remove`].
pub(crate) async fn remove_or_follow(
    ctx: &OpContext,
    (store_id, group_id): (u64, u64),
    replica_id: u64,
    wait: Duration,
) -> Result<Removal> {
    let current = submission::in_progress(&ctx.membership_ops(), store_id, group_id).await?;
    if let Some(current) = current {
        if matches!(current.kind, GroupOperationKind::RemoveReplica { replica_id: removed, .. } if removed == replica_id)
        {
            return followed(ctx, (store_id, group_id), current.id, wait).await;
        }
    }
    remove(ctx, (store_id, group_id), (replica_id, false), wait).await
}

/// Follow removal `id` of the group for up to `wait`.
async fn followed(
    ctx: &OpContext,
    (store_id, group_id): (u64, u64),
    id: u64,
    wait: Duration,
) -> Result<Removal> {
    let ops = ctx.membership_ops();
    let mut progress = RemovalProgress {
        operation_id: id,
        step: None,
        waiting: String::new(),
    };
    let followed = submission::follow(&ops, store_id, group_id, id, FOLLOW_EVERY, |seen| {
        if let submission::Followed::Record(record) = seen {
            progress.step = record.step;
            progress.waiting.clone_from(&record.waiting);
        }
    });
    Ok(match tokio::time::timeout(wait, followed).await {
        Ok(Ok(rested)) if rested.state == GroupOperationState::Succeeded => Removal::Done,
        Ok(Ok(rested)) => Removal::Rested(rested),
        // Not at rest within the wait. Or the record of a later operation
        // has replaced this one's: how it ended is no longer recorded, and
        // the group view shows what the group holds now.
        Err(_) | Ok(Err(Error::NotFound { .. })) => Removal::Going(progress),
        Ok(Err(error)) => return Err(error),
    })
}

/// The change of the group as Group 0 records it. `members` are the
/// replica and node ids of the group's members.
///
/// # Errors
/// Returns the error of the Group 0 read.
pub(crate) async fn change(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    members: &[(u64, NodeId)],
) -> Result<Option<GroupChange>> {
    let recorded = match ctx.membership_ops().operations().read(store_id, group_id).await {
        // A deletion holds the slot but is not a membership change. The
        // group view remains readable so the operator can retry removal.
        Err(crowdb_paxos_kv_client::Error::OperationConflict { .. }) => return Ok(None),
        result => result?,
    };
    Ok(recorded.map(|recorded| {
        GroupChange::of_operation(recorded.record(), |replica_id| {
            members
                .iter()
                .find(|(member, _)| *member == replica_id)
                .map(|(_, node_id)| *node_id)
        })
    }))
}

/// Ask for the operation in progress to be cancelled.
///
/// # Errors
/// Returns an operation conflict when the group has no operation in
/// progress or its change is recorded already.
pub(crate) async fn cancel(ctx: &OpContext, store_id: u64, group_id: u64) -> Result<()> {
    let asked = ctx
        .membership_ops()
        .operations()
        .cancel(store_id, group_id)
        .await?;
    tracing::info!(
        s = store_id,
        g = group_id,
        id = asked.record().id,
        "cancellation of a membership operation requested"
    );
    Ok(())
}

/// Have the stopped operation of the group tried again.
///
/// # Errors
/// Returns an operation conflict when the group has no stopped operation.
pub(crate) async fn retry(ctx: &OpContext, store_id: u64, group_id: u64) -> Result<()> {
    let again = ctx
        .membership_ops()
        .operations()
        .retry(store_id, group_id)
        .await?;
    tracing::info!(
        s = store_id,
        g = group_id,
        id = again.record().id,
        "membership operation submitted again"
    );
    Ok(())
}

/// What a request says about an operation that came to rest without doing
/// what was asked.
pub(crate) fn rested(operation: &GroupOperation) -> String {
    let state = match operation.state {
        GroupOperationState::Stopped => "stopped",
        GroupOperationState::Cancelled => "was cancelled",
        _ => "failed",
    };
    match &operation.error {
        Some(error) => format!("membership operation {} {state}: {error}", operation.id),
        None => format!("membership operation {} {state}", operation.id),
    }
}
