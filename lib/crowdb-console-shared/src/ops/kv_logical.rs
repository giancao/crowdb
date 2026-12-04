// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! KV-cluster logical plane: store/group/replica orchestration.
//!
//! Stores and groups are created and removed here, by fan-out to the
//! kv-server management endpoints with rollback. The membership operations
//! of a group live in `crowdb_paxos_kv_client::membership_ops`; this module
//! runs them with the console's context.

use std::collections::HashSet;

use crowdb_paxos_kv_client::membership_ops::{self, already_absent};
use crowdb_protocol::key::{KvReplicaKey, KvStoreKey};
use crowdb_protocol::mgmt::{AddGroupInitialRole, AddGroupRequest, AddStoreRequest};

use crate::clients::http::ServerClient;
use crate::error::{Error, Result};
use crate::ops::OpContext;

mod default_group;
pub use crowdb_paxos_kv_client::membership_ops::{
    change_of, no_progress, ChangeProgress, ChangeStep, DetachedDamagedReplica, PlannedAddition,
    PlannedReplacement, ProgressLines, RecordedChange,
};
pub use default_group::ensure as ensure_default_group;

#[cfg(feature = "test-util")]
/// Exercise interrupted local-group creation against a management endpoint.
///
/// # Errors
/// Returns replica identity conflicts, transport errors, or invalid responses.
pub async fn create_local_group_for_tests(
    endpoint: &str,
    store_id: u64,
    request: &AddGroupRequest,
) -> Result<bool> {
    membership_ops::create_local(&ServerClient::new(endpoint)?, store_id, request).await
}

/// Exercise exact initial-membership replay against Group 0.
///
/// # Errors
/// Returns conflicts for other members or epochs and propagates storage errors.
#[cfg(feature = "test-util")]
pub async fn initial_membership_for_tests(
    authority: &crowdb_paxos_kv_client::GroupMembershipClient,
    members: Vec<crowdb_protocol::kv_membership::GroupMember>,
) -> Result<crowdb_paxos_kv_client::GroupMembershipSnapshot> {
    membership_ops::initial_membership(authority, 0, 1, members).await
}

/// Complete an exact initial-membership replay.
///
/// # Errors
/// Returns conflicts for changed authority and propagates storage errors.
#[cfg(feature = "test-util")]
pub async fn complete_initial_membership_for_tests(
    authority: &crowdb_paxos_kv_client::GroupMembershipClient,
    snapshot: &crowdb_paxos_kv_client::GroupMembershipSnapshot,
) -> Result<()> {
    membership_ops::complete_initial(authority, snapshot).await
}

/// Exercise how a write to Group 0 that follows an install is repeated.
///
/// # Errors
/// Returns what `write` returns once it is no longer repeated.
#[cfg(feature = "test-util")]
pub async fn group_zero_write_for_tests<T, F, Fut>(write: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    membership_ops::repeat_group_zero_write(write).await
}

/// Build a client from a node's live management registration.
async fn server_client(ctx: &OpContext, node_id: u64) -> Result<ServerClient> {
    membership_ops::server_client(&ctx.membership_ops(), node_id).await
}

// ── store ───────────────────────────────────────────────────────

/// Create an empty store across the listed nodes. Fans out `add_store`
/// to each node, rolls back on partial failure, and records the store
/// in group-0 sysdata.
///
/// If `nodes` is empty, picks the first node with a deployed server.
///
/// # Errors
/// Returns an error if no nodes are available or any upstream RPC fails.
pub async fn add_store(ctx: &OpContext, store_id: u64, nodes: &[u64]) -> Result<Vec<u64>> {
    if !ctx.is_test_scenario() && ctx.sysmd().get_store(store_id).await?.is_some() {
        return Err(Error::Conflict {
            kind: "store".into(),
            id: store_id.to_string(),
        });
    }
    let mut target_nodes = if nodes.is_empty() {
        let first = if ctx.is_test_scenario() {
            ctx.config().servers.iter().find_map(|server| server.node_id)
        } else {
            ctx.sysmd()
                .read_all_kv_server_instances()
                .await?
                .into_iter()
                .filter_map(|(_, instance)| instance.extra?.kv_server?.node_id)
                .min()
        }
        .ok_or_else(|| Error::Validation {
            field: "nodes".into(),
            message: "no live nodes with deployed servers".into(),
        })?;
        vec![first]
    } else {
        nodes.to_vec()
    };

    let mut seen = HashSet::new();
    target_nodes.retain(|nid| seen.insert(*nid));

    // Health-check + add_store on each node concurrently. Collect
    // successes; on any failure, roll back and return the first error.
    let results: Vec<Result<u64>> = futures::future::join_all(target_nodes.iter().map(|nid| {
        let nid = *nid;
        async move {
            let client = server_client(ctx, nid).await?;
            client.health().await.map_err(|e| Error::NodeUnreachable {
                node_id: nid.to_string(),
                reason: e.to_string(),
            })?;
            let req = AddStoreRequest { store_id, port: None };
            client
                .add_store(&req)
                .await
                .map(|_| nid)
                .map_err(|e| Error::UpstreamRpc {
                    node_id: nid.to_string(),
                    status: format!("store create failed: {e}"),
                })
        }
    }))
    .await;

    let mut succeeded: Vec<u64> = Vec::new();
    let mut first_err: Option<Error> = None;
    for res in results {
        match res {
            Ok(nid) => succeeded.push(nid),
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
    }
    if let Some(e) = first_err {
        // Roll back successful creations (concurrently).
        futures::future::join_all(succeeded.iter().map(|ok_nid| async move {
            if let Ok(client) = server_client(ctx, *ok_nid).await {
                let _ = client.remove_store(store_id).await;
            }
        }))
        .await;
        return Err(e);
    }

    // Record in group-0 sysdata. The sysdata write must
    // succeed — add_group reads sysdata to find the store, and a missing
    // store record causes a spurious 404.
    membership_ops::store(&ctx.membership_ops(), store_id, &succeeded).await?;
    Ok(succeeded)
}

/// Remove a store from every hosting node. Idempotent on per-node 404.
///
/// # Errors
/// Returns [`Error::Validation`] if `store_id` is 0 (the system store).
pub async fn remove_store(ctx: &OpContext, store_id: u64) -> Result<()> {
    if store_id == 0 {
        return Err(Error::Validation {
            field: "store_id".into(),
            message: "store 0 is the system store; use cluster destroy".into(),
        });
    }
    // Find hosting nodes from group-0 sysdata.
    let store = ctx
        .sysmd()
        .get_store(store_id)
        .await?
        .ok_or_else(|| Error::NotFound {
            kind: "store".into(),
            id: store_id.to_string(),
        })?;
    let groups = ctx.sysmd().list_groups_in_store(store_id).await?;
    let mut node_ids = store.node_ids;
    let group_ids: HashSet<_> = groups.iter().map(|group| group.group_id).collect();
    let mut deletions = Vec::with_capacity(groups.len());
    let operations = ctx.membership_ops().operations();
    for group in groups {
        let deletion = operations.begin_deletion(store_id, group.group_id, None).await?;
        node_ids.extend(deletion.replicas().map(|(node, _)| node));
        deletions.push(deletion);
    }
    let replicas = ctx.sysmd().list_replicas_in_store(store_id).await?;
    node_ids.extend(replicas.iter().map(|replica| replica.node_id));
    node_ids.sort_unstable();
    node_ids.dedup();
    for nid in &node_ids {
        let client = server_client(ctx, *nid).await?;
        if let Err(error) = client.remove_store(store_id).await {
            if !already_absent(&error) {
                return Err(error);
            }
        }
    }
    // A successful store deletion confirms every local replica on its node.
    for deletion in &mut deletions {
        let removed: Vec<_> = deletion.remaining().collect();
        operations.confirm_removals(deletion, removed).await?;
    }
    // Keep parent records until all node deletions and child cleanup succeed,
    // so a failed cleanup can be retried using the remaining authority.
    for replica in replicas.into_iter().filter(|r| !group_ids.contains(&r.group_id)) {
        membership_ops::remove(
            &ctx.membership_ops(),
            KvReplicaKey {
                store_id,
                group_id: replica.group_id,
                replica_id: replica.replica_id,
            },
        )
        .await?;
    }
    for deletion in deletions {
        operations.finish_deletion(&deletion).await?;
    }
    membership_ops::remove(&ctx.membership_ops(), KvStoreKey { store_id }).await?;
    Ok(())
}

/// Ids that a new store, and a new group of a store with its first
/// replica, can take: the defaults a console offers. They are above every
/// id that would refuse the creation: those Group 0 records, membership
/// records included, and those the nodes that answer hold, whether Group 0
/// knows of them or not. The id of what was deleted is free again.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct FreeIds {
    pub store_id: u64,
    /// For a group of the store that was asked for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_id: Option<u64>,
    /// For the first replica of that group: above every replica id of the
    /// store, so the replicas of a store are told apart by their ids.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replica_id: Option<u64>,
}

/// The ids a console offers for a new store and, with `store`, for a new
/// group of that store.
///
/// # Errors
/// Returns the error of a Group 0 read. A node that does not answer is
/// passed over.
pub async fn free_ids(ctx: &OpContext, store: Option<u64>) -> Result<FreeIds> {
    let mut stores: Vec<u64> = ctx
        .sysmd()
        .list_stores()
        .await?
        .iter()
        .map(|recorded| recorded.store_id)
        .collect();
    let (mut groups, mut replicas) = (Vec::new(), Vec::new());
    for record in ctx.membership().list().await? {
        stores.push(record.store_id);
        if Some(record.store_id) == store {
            groups.push(record.group_id);
            replicas.extend(record.members.iter().map(|member| member.replica_id));
        }
    }
    if let Some(store_id) = store {
        let recorded = ctx.sysmd().list_groups_in_store(store_id).await?;
        groups.extend(recorded.iter().map(|group| group.group_id));
        let recorded = ctx.sysmd().list_replicas_in_store(store_id).await?;
        replicas.extend(recorded.iter().map(|replica| replica.replica_id));
    }
    let nodes = ctx.membership_ops();
    let held = futures::future::join_all(nodes.kv_server_nodes().await?.into_iter().map(|node_id| {
        let nodes = &nodes;
        async move {
            let client = membership_ops::server_client(nodes, node_id).await.ok()?;
            client.topology().await.ok()
        }
    }))
    .await;
    for reported in held.into_iter().flatten().flatten() {
        stores.push(reported.store_id);
        if Some(reported.store_id) == store {
            for group in &reported.groups {
                groups.push(group.group_id);
                replicas.push(group.local_replica_id);
            }
            for damaged in &reported.damaged_groups {
                groups.push(damaged.group_id);
                replicas.push(damaged.replica_id);
            }
        }
    }
    let next = |ids: &[u64]| ids.iter().max().map_or(1, |highest| highest + 1);
    Ok(FreeIds {
        store_id: next(&stores),
        group_id: store.map(|_| next(&groups)),
        replica_id: store.map(|_| next(&replicas)),
    })
}

/// List stores from group-0 sysdata.
///
/// # Errors
/// Returns an error if the group-0 sysdata read fails.
pub async fn list_stores(ctx: &OpContext) -> Result<Vec<crowdb_protocol::common::StoreValue>> {
    ctx.sysmd().list_stores().await.map_err(Into::into)
}

// ── group ───────────────────────────────────────────────────────

/// Create a Paxos group across the listed nodes. Creates a local
/// `PxGroup` on each node, wires remote-replica entries, and records
/// the group in group-0 sysdata. Rolls back on
/// partial failure.
///
/// # Errors
/// Returns an error if `nodes` is empty or any upstream RPC fails.
#[allow(clippy::too_many_lines)]
pub async fn add_group(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    nodes: &[u64],
) -> Result<()> {
    if nodes.is_empty() {
        return Err(Error::Validation {
            field: "nodes".into(),
            message: "nodes list must not be empty".into(),
        });
    }
    if !ctx.is_test_scenario() {
        crate::deployment::preparation::check_group_creation(ctx, store_id, group_id).await?;
    }
    if !ctx.is_test_scenario()
        && (ctx.sysmd().get_group(store_id, group_id).await?.is_some()
            || !ctx
                .sysmd()
                .list_replicas_in_group(store_id, group_id)
                .await?
                .is_empty())
    {
        return Err(Error::Conflict {
            kind: "group".into(),
            id: format!("{store_id}/{group_id}"),
        });
    }

    // Phase 1: create the group on each node concurrently.
    let results: Vec<Result<(u64, u64, bool)>> =
        futures::future::join_all(nodes.iter().enumerate().map(|(i, nid)| {
            let nid = *nid;
            let rid = replica_id + i as u64;
            let single = nodes.len() <= 1;
            async move {
                let (client, _) =
                    membership_ops::ensure_replica_store(&ctx.membership_ops(), store_id, nid).await?;
                let req = AddGroupRequest {
                    group_id,
                    replica_id: rid,
                    initial_role: Some(if i == 0 {
                        AddGroupInitialRole::Leader
                    } else {
                        AddGroupInitialRole::Follower
                    }),
                    start_election: Some(single),
                    deployment: None,
                };
                membership_ops::create_local(&client, store_id, &req)
                    .await
                    .map(|created| (nid, rid, created))
                    .map_err(|e| Error::UpstreamRpc {
                        node_id: nid.to_string(),
                        status: format!("group create failed: {e}"),
                    })
            }
        }))
        .await;

    let mut succeeded: Vec<(u64, u64)> = Vec::new();
    let mut created: Vec<(u64, u64)> = Vec::new();
    let mut first_err: Option<Error> = None;
    for res in results {
        match res {
            Ok((node, replica, fresh)) => {
                succeeded.push((node, replica));
                if fresh {
                    created.push((node, replica));
                }
            }
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
        }
    }
    if let Some(e) = first_err {
        return Err(membership_ops::rollback(&ctx.membership_ops(), store_id, group_id, &created, e).await);
    }

    // Every peer must be wired before membership becomes authoritative.
    if let Err(error) = membership_ops::wire(&ctx.membership_ops(), store_id, group_id, &succeeded).await {
        return Err(
            membership_ops::rollback(&ctx.membership_ops(), store_id, group_id, &created, error).await,
        );
    }

    // Record in group-0 sysdata. The sysdata write must
    // succeed — add_replica reads sysdata to find existing replicas, and
    // a missing group record causes a spurious 404.
    if !ctx.is_test_scenario() {
        crate::deployment::preparation::check_group_creation(ctx, store_id, group_id).await?;
    }
    membership_ops::group(&ctx.membership_ops(), store_id, group_id, &succeeded).await?;
    Ok(())
}

/// Remove a Paxos group from every hosting node.
///
/// # Errors
/// Returns [`Error::Validation`] if removing group 0 in store 0.
pub async fn remove_group(ctx: &OpContext, store_id: u64, group_id: u64) -> Result<()> {
    remove_group_if(ctx, store_id, group_id, None).await
}

/// Remove the group only if this replica still constitutes its entire membership.
///
/// # Errors
/// Returns a conflict if a concurrent membership change has won.
pub async fn remove_last_replica(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<()> {
    remove_group_if(ctx, store_id, group_id, Some(replica_id)).await
}

async fn remove_group_if(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    last_replica: Option<u64>,
) -> Result<()> {
    if store_id == 0 && group_id == 0 {
        return Err(Error::Validation {
            field: "group_id".into(),
            message: "group 0 in store 0 is the system group; use cluster destroy".into(),
        });
    }
    // Find hosting nodes from group-0 sysdata.
    if ctx.sysmd().get_group(store_id, group_id).await?.is_none() {
        return Err(Error::NotFound {
            kind: "group".into(),
            id: format!("{store_id}/{group_id}"),
        });
    }
    let operations = ctx.membership_ops().operations();
    let mut deletion = operations
        .begin_deletion(store_id, group_id, last_replica)
        .await?;
    crate::deployment::preparation::retire_group(ctx, store_id, group_id).await?;
    let outstanding: Vec<_> = deletion.remaining().collect();
    for (node_id, replica_id) in outstanding {
        let client = server_client(ctx, node_id)
            .await
            .map_err(|error| Error::Conflict {
                kind: "group deletion waiting for replica cleanup".into(),
                id: format!("{store_id}/{group_id} replica {replica_id} on node {node_id}: {error}"),
            })?;
        if let Err(error) = client
            .remove_replica_for_deletion(store_id, group_id, replica_id, deletion.revision())
            .await
        {
            if !already_absent(&error) {
                return Err(Error::Conflict {
                    kind: "group deletion waiting for replica cleanup".into(),
                    id: format!("{store_id}/{group_id} replica {replica_id} on node {node_id}: {error}"),
                });
            }
        }
        operations
            .confirm_removals(&mut deletion, [(node_id, replica_id)])
            .await?;
    }
    operations.finish_deletion(&deletion).await?;
    Ok(())
}

/// List groups in a store from group-0 sysdata.
///
/// # Errors
/// Returns an error if the group-0 sysdata read fails.
pub async fn list_groups(ctx: &OpContext, store_id: u64) -> Result<Vec<crowdb_protocol::common::GroupValue>> {
    ctx.sysmd()
        .list_groups_in_store(store_id)
        .await
        .map_err(Into::into)
}

// ── replica ─────────────────────────────────────────────────────

/// Refresh transport addresses without changing replica IDs or voting flags.
///
/// # Errors
/// Fails when current membership or a peer endpoint is unavailable.
pub async fn refresh_node_endpoints(ctx: &OpContext, node_id: u64) -> Result<()> {
    membership_ops::refresh_node_endpoints(&ctx.membership_ops(), node_id).await
}

/// Add a replica to an existing group on a target node.
///
/// # Errors
/// Returns an error if the group or node is not found, or any RPC fails.
pub async fn add_replica(ctx: &OpContext, store_id: u64, group_id: u64, node_id: u64) -> Result<u64> {
    membership_ops::add_replica(&ctx.membership_ops(), store_id, group_id, node_id).await
}

/// Check that a replica can be added and fix what the addition works with.
///
/// # Errors
/// Returns what makes the addition impossible.
pub async fn plan_add_replica(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    node_id: u64,
) -> Result<PlannedAddition> {
    membership_ops::plan_add_replica(&ctx.membership_ops(), store_id, group_id, node_id).await
}

/// Carry out a planned addition.
///
/// # Errors
/// Returns what a node or Group 0 refused; an addition that failed before
/// its change was recorded is rolled back.
pub async fn run_add_replica(
    ctx: &OpContext,
    plan: &PlannedAddition,
    progress: ChangeProgress<'_>,
) -> Result<u64> {
    membership_ops::run_add_replica(&ctx.membership_ops(), plan, progress).await
}

/// Remove a replica from its group.
///
/// # Errors
/// Returns an error if the replica is not found or any RPC fails.
pub async fn remove_replica(ctx: &OpContext, store_id: u64, group_id: u64, replica_id: u64) -> Result<()> {
    remove_replica_reporting(ctx, store_id, group_id, replica_id, &no_progress).await
}

/// Remove a replica from its group, reporting the steps.
///
/// # Errors
/// Returns an error if the replica is not found or any RPC fails.
pub async fn remove_replica_reporting(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
    progress: ChangeProgress<'_>,
) -> Result<()> {
    // Removing the last replica leaves no valid Paxos membership. Treat the
    // request as removal of the now-empty group so the logical projection
    // cannot retain an orphaned group with zero voting members.
    let replicas = ctx.sysmd().list_replicas_in_group(store_id, group_id).await?;
    if let [last] = replicas.as_slice() {
        if last.replica_id == replica_id {
            return remove_last_replica(ctx, store_id, group_id, replica_id).await;
        }
    }
    membership_ops::remove_replica_reporting(&ctx.membership_ops(), store_id, group_id, replica_id, progress)
        .await
}

/// Replace a damaged replica by a new one on its node.
///
/// # Errors
/// Returns what makes the replacement impossible, or what a node refused.
pub async fn replace_damaged_replica(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<u64> {
    membership_ops::replace_damaged_replica(&ctx.membership_ops(), store_id, group_id, replica_id).await
}

/// Check that a damaged replica can be replaced.
///
/// # Errors
/// Returns what makes the replacement impossible.
pub async fn plan_replace_damaged_replica(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<PlannedReplacement> {
    membership_ops::plan_replace_damaged_replica(&ctx.membership_ops(), store_id, group_id, replica_id).await
}

/// Carry out a planned replacement.
///
/// # Errors
/// Returns what a node or Group 0 refused.
pub async fn run_replace_damaged_replica(
    ctx: &OpContext,
    plan: &PlannedReplacement,
    progress: ChangeProgress<'_>,
) -> Result<u64> {
    membership_ops::run_replace_damaged_replica(&ctx.membership_ops(), plan, progress).await
}

/// Take a damaged replica out of its group: the first step of its replacement.
///
/// # Errors
/// Returns what makes the removal impossible, or what a node refused.
pub async fn detach_damaged_replica(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<DetachedDamagedReplica> {
    membership_ops::detach_damaged_replica(&ctx.membership_ops(), store_id, group_id, replica_id).await
}

/// The change the membership record of a group names as begun and not
/// completed.
///
/// # Errors
/// Returns the error of the Group 0 read.
pub async fn recorded_change(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
) -> Result<Option<RecordedChange>> {
    membership_ops::recorded_change(&ctx.membership_ops(), store_id, group_id).await
}

/// Complete the change the membership record of a group names as begun
/// and not completed.
///
/// # Errors
/// Returns what a node or Group 0 refused.
pub async fn finish_recorded_change(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    progress: ChangeProgress<'_>,
) -> Result<Option<RecordedChange>> {
    membership_ops::finish_recorded_change(&ctx.membership_ops(), store_id, group_id, progress).await
}

/// List replicas in a group from group-0 sysdata.
///
/// # Errors
/// Returns an error if the group-0 sysdata read fails.
pub async fn list_replicas(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
) -> Result<Vec<crowdb_protocol::common::ReplicaValue>> {
    ctx.sysmd()
        .list_replicas_in_group(store_id, group_id)
        .await
        .map_err(Into::into)
}

/// Resolve the current host for a single replica's Tree management operations.
///
/// # Errors
/// Returns the membership or live node registration error.
pub async fn replica_root_client(
    ctx: &OpContext,
    store_id: u64,
    group_id: u64,
    replica_id: u64,
) -> Result<ServerClient> {
    let target = ctx
        .sysmd()
        .list_replicas_in_group(store_id, group_id)
        .await?
        .into_iter()
        .find(|r| r.replica_id == replica_id)
        .ok_or_else(|| Error::NotFound {
            kind: "replica".into(),
            id: replica_id.to_string(),
        })?;
    ServerClient::for_root_maintenance(ctx.membership_ops().node_mgmt_url(target.node_id).await?)
}
