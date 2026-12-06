// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Deletes the replicas that membership operations left behind.
//!
//! Two kinds are left on a node: the group of a member that a completed
//! change took out while its node did not answer, and a non-voting replica
//! that no operation in progress owns. Both are told from Group 0: from
//! the membership record and the operation record of the group, read
//! linearizably. Every delete names its replica, so one that reaches a
//! node that holds another replica of the group meanwhile deletes nothing.

use crowdb_protocol::kv_membership::GroupMembershipState;
use crowdb_protocol::mgmt::GroupStatus;

use super::{already_absent, no_progress, remove_replica_reporting, server_client, MembershipContext};
use crate::mgmt::{Error, Result, ServerClient};

/// A replica a cleanup pass deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Leftover {
    pub store_id: u64,
    pub group_id: u64,
    pub replica_id: u64,
    pub node_id: u64,
    /// It was a member that a completed change took out; otherwise it was
    /// a non-voting replica that no operation owned.
    pub removed_member: bool,
}

/// Whether the replica `group` reports on a node is left behind, and of
/// which kind. `None` for a replica that is to stay.
async fn left_behind(ctx: &MembershipContext, store_id: u64, group: &GroupStatus) -> Result<Option<bool>> {
    let group_id = group.group_id;
    // Group 0 changes by hand: nothing of it is recorded as an operation.
    if store_id == 0 && group_id == 0 {
        return Ok(None);
    }
    let Some(membership) = ctx.membership().read(store_id, group_id).await? else {
        return Ok(None);
    };
    let record = membership.record();
    if record.installation != GroupMembershipState::Ready {
        return Ok(None);
    }
    let operation = ctx.operations().read(store_id, group_id).await?;
    if operation.is_some_and(|operation| operation.record().state.in_progress()) {
        return Ok(None);
    }
    let replica_id = group.local_replica_id;
    if record
        .members
        .iter()
        .any(|member| member.replica_id == replica_id)
    {
        return Ok(None);
    }
    if !group.local_replica.voting {
        return Ok(Some(false));
    }
    // A voting replica is a member of the epoch it is in. A record of a
    // later epoch without it says that a change took it out.
    Ok((record.epoch > group.membership_epoch).then_some(true))
}

async fn delete(
    ctx: &MembershipContext,
    client: &ServerClient,
    store_id: u64,
    group: &GroupStatus,
    removed_member: bool,
) -> Result<()> {
    let (group_id, replica_id) = (group.group_id, group.local_replica_id);
    let deleted = if removed_member {
        // Fenced to the epoch after the replica's: the change that
        // installed it took the replica out.
        client
            .remove_replica_at_epoch(store_id, group_id, replica_id, group.membership_epoch + 1)
            .await
    } else {
        remove_replica_reporting(ctx, store_id, group_id, replica_id, &no_progress).await
    };
    match deleted {
        Err(error) if !already_absent(&error) && !matches!(error, Error::NotFound { .. }) => Err(error),
        _ => Ok(()),
    }
}

/// Look at the replicas every node reports and delete those that are left
/// behind. A node that does not answer and a group whose records cannot be
/// read are passed over: the next pass looks again.
pub async fn clean(ctx: &MembershipContext) -> Vec<Leftover> {
    let mut cleaned = Vec::new();
    // Pin operation revisions before observing the nodes. A later attempt or
    // a recreated group must not consume evidence for an earlier allocation.
    let operations = ctx.operations();
    let candidates = operations.cleanup_candidates().await.unwrap_or_default();
    let mut reported = std::collections::BTreeMap::new();
    let Ok(nodes) = ctx.kv_server_nodes().await else {
        return cleaned;
    };
    for node_id in nodes {
        let Ok(client) = server_client(ctx, node_id).await else {
            continue;
        };
        let Ok(stores) = client.topology().await else {
            continue;
        };
        for store in &stores {
            for group in &store.groups {
                let Ok(Some(removed_member)) = left_behind(ctx, store.store_id, group).await else {
                    continue;
                };
                let leftover = Leftover {
                    store_id: store.store_id,
                    group_id: group.group_id,
                    replica_id: group.local_replica_id,
                    node_id,
                    removed_member,
                };
                match delete(ctx, &client, store.store_id, group, removed_member).await {
                    Ok(()) => {
                        tracing::info!(?leftover, "a replica left by a membership operation was deleted");
                        cleaned.push(leftover);
                    }
                    Err(error) => {
                        tracing::warn!(?leftover, %error, "a replica left by a membership operation is not deleted yet");
                    }
                }
            }
        }
        if !candidates.is_empty() {
            reported.insert(node_id, stores);
        }
    }
    for snapshot in candidates {
        let record = snapshot.record();
        let still_possible = |node, replica| {
            reported.get(&node).map_or(true, |stores| {
                stores
                    .iter()
                    .filter(|s| s.store_id == record.store_id)
                    .any(|store| {
                        store
                            .groups
                            .iter()
                            .any(|g| g.group_id == record.group_id && g.local_replica_id == replica)
                            || store
                                .damaged_groups
                                .iter()
                                .any(|g| g.group_id == record.group_id && g.replica_id == replica)
                    })
            })
        };
        if let Err(error) = operations.confirm_absence(&snapshot, still_possible).await {
            tracing::debug!(%error,"replica cleanup confirmation will be checked again");
        }
    }
    cleaned
}
